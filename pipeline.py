"""Streams kpi_5min.csv as a live feed and writes out/results.json.

reader (this process) -> one queue per worker -> workers -> one result queue -> merge
All cells of a site go to the same worker, so each cell's history lives in one place.
"""
import argparse
import csv
import json
import multiprocessing as mp
import os
import pickle
import queue
import shutil
import time
from datetime import datetime, timezone

import rules

BATCH_LINES = 2000


class Worker:
    """State for one worker's share of the cells."""

    def __init__(self, vendors, keep_rows=False):
        self.vendors = vendors          # cell -> vendor
        self.kept = {} if keep_rows else None   # site -> clean rows, to save as state
        self.pending = {}               # ts -> {cell: (ingest_seq, fields)}, not yet final
        self.previous = {}              # cell -> last byte counter
        self.history = {}               # cell -> {ts: (bytes, users, attempts, avail)}
        self.stats = {"clean": 0, "duplicates": 0, "too_late": 0,
                      "bytes": 0, "prb_sum": 0.0, "prb_count": 0}
        self.finalised_before = 0
        self.timeline = {}              # ts -> [bytes, prb_sum, prb_count, cells_down]

    def add(self, line):
        seq, ts, cell, *fields = line.rstrip("\r\n").split(",")
        seq, ts = int(seq), rules.parse_utc(ts)
        if ts < self.finalised_before:
            self.stats["too_late"] += 1
            return
        interval = self.pending.setdefault(ts, {})
        if cell in interval:                      # R1: highest ingest_seq wins
            self.stats["duplicates"] += 1
            if seq < interval[cell][0]:
                return
        interval[cell] = (seq, fields)

    def finalise(self, before):
        """Process, in time order, every interval that can no longer change."""
        for ts in sorted(t for t in self.pending if t < before):
            slot = self.timeline.setdefault(ts, [0, 0.0, 0, 0])
            stamp = datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            for cell, (seq, fields) in self.pending.pop(ts).items():
                if self.kept is not None:
                    row = ",".join([str(seq), stamp, cell, *fields])
                    self.kept.setdefault(cell.split("-")[0], []).append(row)
                counter, prb, users, _drops, attempts, avail = fields
                counter = int(counter)
                carried = rules.volume(self.previous.get(cell), counter)
                self.previous[cell] = counter
                self.stats["clean"] += 1
                self.stats["bytes"] += carried
                percent = rules.prb_percent(self.vendors[cell], prb)
                if percent is not None:
                    self.stats["prb_sum"] += percent
                    self.stats["prb_count"] += 1
                    slot[1] += percent
                    slot[2] += 1
                slot[0] += carried
                slot[3] += rules.is_down(int(avail))
                self.history.setdefault(cell, {})[ts] = (
                    carried, float(users or 0), int(attempts or 0), int(avail))
        self.finalised_before = max(self.finalised_before, before)

    def result(self):
        down, sleepers, grid = {}, [], {}
        for cell, series in self.history.items():
            times = sorted(series)
            down[cell] = [t for t in times if rules.is_down(series[t][3])]
            codes = {t: ("D" if rules.is_down(series[t][3]) else "U") for t in times}
            suspect = find_sleeping(cell, series, times)
            if suspect:
                for t in suspect.pop("times"):
                    codes[t] = "S"
                sleepers.append(suspect)
            grid[cell] = codes
        return {"stats": self.stats, "down": down, "sleepers": sleepers, "grid": grid,
                "timeline": self.timeline}

    def save(self, state_dir):
        """One file of clean rows per site, in the feed's own format."""
        for site, rows in self.kept.items():
            with open(os.path.join(state_dir, site + ".csv"), "w") as f:
                f.write("\n".join(rows) + "\n")


def find_sleeping(cell, series, times):
    """Available, no users or traffic, at a time when it was busy 24 hours earlier."""
    best, current = [], []
    for t in times:
        carried, users, attempts, avail = series[t]
        if users > 0 or attempts > 0 or avail < 300:       # serving someone, or down: run ends
            current = []
            continue
        yesterday = series.get(t - 86400)
        if (yesterday is None or yesterday[0] < rules.MIN_BASELINE_BYTES
                or carried > rules.QUIET_FRACTION * yesterday[0]):
            continue        # nothing to compare with: neither extends nor ends the run
        if current and t - current[-1] > 3 * rules.STEP:   # allow up to 2 missing rows
            current = []
        current.append(t)
        if len(current) > len(best):
            best = list(current)
    if len(best) < rules.MIN_SLEEP_INTERVALS:
        return None
    before = [series[t - 86400] for t in best]   # every t in best has one
    return {
        "cell": cell, "start": best[0], "end": best[-1] + rules.STEP,
        "intervals": len(best), "times": best,
        "users_now": sum(series[t][1] for t in best) / len(best),
        "users_yesterday": sum(b[1] for b in before) / len(best),
        "gb_now": sum(series[t][0] for t in best) / 1e9,
        "gb_yesterday": sum(b[0] for b in before) / 1e9,
        "series": [[t, series[t][0], series[t][1]] for t in times],
    }


def run_worker(vendors, inbox, outbox, state_dir):
    try:
        worker = Worker(vendors, keep_rows=state_dir is not None)
        while True:
            message = inbox.get()
            if message is None:
                break
            newest, lines = message
            for line in lines:
                worker.add(line)
            worker.finalise(newest - rules.MAX_LATE)
        worker.finalise(float("inf"))         # end of feed
        if state_dir:
            worker.save(state_dir)
        outbox.put(("ok", worker.result()))
    except Exception as error:                # tell the parent instead of hanging it
        outbox.put(("error", repr(error)))


def send(inbox, process, message):
    while True:
        try:
            inbox.put(message, timeout=1)     # bounded queue: the reader waits for slow workers
            return
        except queue.Full:
            if not process.is_alive():
                raise RuntimeError("a worker stopped early")


def load_reference(data_dir):
    with open(os.path.join(data_dir, "cells.csv"), newline="") as f:
        cells = {r["cell_id"]: r for r in csv.DictReader(f)}
    with open(os.path.join(data_dir, "maintenance.csv"), newline="") as f:
        windows = [{"ticket": r["ticket"], "site": r["site_id"], "activity": r["activity"],
                    "start": rules.parse_ist(r["start_ist"]), "end": rules.parse_ist(r["end_ist"])}
                   for r in csv.DictReader(f)]
    return cells, windows


def run(data_dir, n_workers, state_dir=None):
    if state_dir:
        shutil.rmtree(state_dir, ignore_errors=True)
        os.makedirs(state_dir)
    cells, windows = load_reference(data_dir)
    vendors = {c: r["vendor"] for c, r in cells.items()}
    sites = sorted({r["site_id"] for r in cells.values()})
    site_worker = {site: i % n_workers for i, site in enumerate(sites)}
    route = {c: site_worker[r["site_id"]] for c, r in cells.items()}

    started = time.perf_counter()
    outbox = mp.Queue()
    inboxes = [mp.Queue(maxsize=8) for _ in range(n_workers)]
    workers = [mp.Process(target=run_worker, args=(vendors, q, outbox, state_dir), daemon=True) for q in inboxes]
    for process in workers:
        process.start()

    batches = [[] for _ in range(n_workers)]
    newest, rows = "", 0
    with open(os.path.join(data_dir, "kpi_5min.csv")) as feed:
        next(feed)                                       # header
        for line in feed:                                # one line at a time
            _, ts, cell, _ = line.split(",", 3)
            newest = max(newest, ts)                     # ISO text sorts by time
            rows += 1
            i = route[cell]
            batches[i].append(line)
            if len(batches[i]) >= BATCH_LINES:
                send(inboxes[i], workers[i], (rules.parse_utc(newest), batches[i]))
                batches[i] = []
    for i in range(n_workers):
        send(inboxes[i], workers[i], (rules.parse_utc(newest), batches[i]))
        send(inboxes[i], workers[i], None)

    parts = []
    for _ in workers:                                    # read results before join()
        status, payload = outbox.get()
        if status == "error":
            raise RuntimeError(payload)
        parts.append(payload)
    for process in workers:
        process.join()

    part = merge(parts)
    if state_dir:                                        # lets apply_late.py skip the feed
        with open(os.path.join(state_dir, "totals.pkl"), "wb") as f:
            pickle.dump(part, f)
    results = combine(part, cells, windows)
    seconds = time.perf_counter() - started
    results["summary"].update(rows=rows, workers=n_workers, seconds=round(seconds, 2),
                              rows_per_second=round(rows / seconds))
    return results


def merge(parts):
    """Add the workers' partial results together."""
    merged = {"stats": {k: sum(p["stats"][k] for p in parts) for k in parts[0]["stats"]},
              "down": {}, "grid": {}, "sleepers": [], "timeline": {}}
    for part in parts:
        merged["down"].update(part["down"])
        merged["grid"].update(part["grid"])
        merged["sleepers"] += part["sleepers"]
        for t, values in part["timeline"].items():
            total = merged["timeline"].setdefault(t, [0, 0.0, 0, 0])
            merged["timeline"][t] = [a + b for a, b in zip(total, values)]
    return merged


def combine(part, cells, windows):
    total = part["stats"]
    incidents = rules.merge_by_site([(cell, a, b) for cell, times in part["down"].items()
                                     for a, b in rules.down_runs(times)])
    for incident in incidents:
        incident["ticket"] = rules.planned_ticket(incident, windows)
        incident["planned"] = incident["ticket"] is not None
    incidents.sort(key=lambda i: i["start"])
    sleepers = sorted(part["sleepers"], key=lambda s: s["cell"])

    grid = part["grid"]
    first = min(min(codes) for codes in grid.values())
    last = max(max(codes) for codes in grid.values())
    timeline = range(first, last + 1, rules.STEP)
    series = []                                    # network totals per interval
    for t in timeline:
        carried, prb_sum, prb_count, down = part["timeline"].get(t, (0, 0, 0, 0))
        series.append([t, round(carried / 1e9, 3), round(prb_sum / prb_count, 2) if prb_count else None, down])
    rows = []
    for cell, info in sorted(cells.items()):
        off = info["decommissioned_at"]
        off = rules.parse_utc(off) if off else None
        codes = "".join(grid.get(cell, {}).get(t, "X" if off and t >= off else ".") for t in timeline)
        rows.append({"cell": cell, "vendor": info["vendor"], "codes": codes})

    summary = {
        "clean_readings": total["clean"],
        "duplicates_dropped": total["duplicates"],
        "too_late_rows": total["too_late"],
        "total_gb": round(total["bytes"] / 1e9, 2),
        "mean_prb": round(total["prb_sum"] / total["prb_count"], 2),
        "incidents": len(incidents),
        "unplanned_incidents": sum(not i["planned"] for i in incidents),
        "sleeping_cells": [s["cell"] for s in sleepers],
    }
    return {"summary": summary, "incidents": incidents, "sleeping": sleepers, "timeseries": series,
            "map": {"start": first, "step": rules.STEP, "cells": rows}}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", default="data")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--out", default="out/results.json")
    parser.add_argument("--state", default="out/state")
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be 1 or more")
    results = run(args.data, args.workers, args.state)
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w") as f:
        json.dump(results, f)
    print(json.dumps(results["summary"], indent=2))


if __name__ == "__main__":
    main()
