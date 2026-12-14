"""Applies rows that arrived more than 2 hours late, without reading kpi_5min.csv again.

Uses the state saved by pipeline.py: one file of clean rows per site, plus the totals.
Only the sites named in the late file are recomputed:  totals = saved - old part + new part
The saved state is not changed, so running this twice gives the same result.
"""
import argparse
import json
import os
import pickle
import time

import pipeline


def work_out(vendors, lines):
    """Run the normal rules over some rows. R1 (highest ingest_seq wins) applies as usual."""
    worker = pipeline.Worker(vendors)
    for line in lines:
        worker.add(line)
    worker.finalise(float("inf"))
    return worker.result()


def replace(base, old, new):
    """Swap the affected cells' old contribution for their new one."""
    stats = {k: base["stats"][k] - old["stats"][k] + new["stats"][k] for k in base["stats"]}
    empty = [0, 0.0, 0, 0]
    timeline = {t: [b - o + n for b, o, n in zip(base["timeline"].get(t, empty),
                                                 old["timeline"].get(t, empty),
                                                 new["timeline"].get(t, empty))]
                for t in set(base["timeline"]) | set(new["timeline"])}
    return {"stats": stats, "timeline": timeline,
            "down": {**base["down"], **new["down"]},
            "grid": {**base["grid"], **new["grid"]},
            "sleepers": [s for s in base["sleepers"] if s["cell"] not in new["grid"]] + new["sleepers"]}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", default="data")
    parser.add_argument("--late", default="data/kpi_late.csv")
    parser.add_argument("--state", default="out/state")
    parser.add_argument("--out", default="out/results.json")
    args = parser.parse_args()

    started = time.perf_counter()
    cells, windows = pipeline.load_reference(args.data)
    vendors = {c: r["vendor"] for c, r in cells.items()}
    with open(os.path.join(args.state, "totals.pkl"), "rb") as f:
        base = pickle.load(f)                      # our own file, written by pipeline.py
    with open(args.late) as f:
        next(f)
        late = [line.strip() for line in f if line.strip()]

    saved = []
    for site in sorted({cells[line.split(",")[2]]["site_id"] for line in late}):
        path = os.path.join(args.state, site + ".csv")
        if os.path.exists(path):
            with open(path) as f:
                saved += f.read().splitlines()

    old, new = work_out(vendors, saved), work_out(vendors, saved + late)
    results = pipeline.combine(replace(base, old, new), cells, windows)
    results["summary"].update(late_rows=len(late), saved_rows_read=len(saved),
                              readings_added=new["stats"]["clean"] - old["stats"]["clean"],
                              seconds=round(time.perf_counter() - started, 2))
    with open(args.out, "w") as f:
        json.dump(results, f)
    print(json.dumps(results["summary"], indent=2))


if __name__ == "__main__":
    main()
