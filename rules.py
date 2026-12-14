"""The R1-R7 rules as small functions. No file or process handling here."""
from datetime import datetime, timezone, timedelta

STEP = 300                      # one interval, in seconds
MAX_LATE = 2 * 3600             # R2: a row arrives at most 2 hours late
DOWN_AVAIL_SEC = 0              # R4: down when avail_sec is this or lower
MIN_DOWN_INTERVALS = 2          # R5: this many down intervals in a row make an incident
RATIO_VENDORS = {"CHARLIE"}     # these send PRB as 0-1 (the dictionary wrongly says BRAVO)
IST = timezone(timedelta(hours=5, minutes=30))

# Sleeping-cell settings
MIN_BASELINE_BYTES = 20_000_000   # "normally busy": at least 20 MB at this time yesterday
QUIET_FRACTION = 0.01             # "no traffic": under 1% of yesterday
MIN_SLEEP_INTERVALS = 6           # for at least 30 minutes


def parse_utc(text):
    """'2026-12-07T00:00:00Z' -> seconds since 1970."""
    return int(datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp())


def parse_ist(text):
    """'2026-12-08 01:00' (India time) -> seconds since 1970."""
    return int(datetime.strptime(text, "%Y-%m-%d %H:%M").replace(tzinfo=IST).timestamp())


def volume(previous, current):
    """R3: bytes carried since the cell's previous reading."""
    if previous is None:
        return 0
    if current < previous:      # the cell restarted
        return current
    return current - previous


def prb_percent(vendor, value):
    """R7: PRB on a 0-100 scale, or None if the field is empty."""
    if value == "":
        return None
    return float(value) * (100 if vendor in RATIO_VENDORS else 1)


def is_down(avail_sec):
    """R4"""
    return avail_sec <= DOWN_AVAIL_SEC


def down_runs(times):
    """R4 + R5: from sorted down-interval start times, return (start, end) of long enough runs.
    A missing row leaves a hole in the times, so it breaks the run."""
    runs, i = [], 0
    while i < len(times):
        j = i
        while j + 1 < len(times) and times[j + 1] - times[j] == STEP:
            j += 1
        if j - i + 1 >= MIN_DOWN_INTERVALS:
            runs.append((times[i], times[j] + STEP))
        i = j + 1
    return runs


def merge_by_site(runs):
    """R5: runs on one site that overlap in time are one incident. runs = [(cell, start, end)]."""
    incidents = []
    for cell, start, end in sorted(runs, key=lambda r: (r[0].split("-")[0], r[1])):
        site = cell.split("-")[0]
        last = incidents[-1] if incidents else None
        if last and last["site"] == site and start < last["end"]:
            last["end"] = max(last["end"], end)
            last["cells"].add(cell)
        else:
            incidents.append({"site": site, "start": start, "end": end, "cells": {cell}})
    for incident in incidents:
        incident["cells"] = sorted(incident["cells"])
    return incidents


def planned_ticket(incident, windows):
    """R6: the ticket whose window fully contains the incident, else None."""
    for w in windows:
        if w["site"] == incident["site"] and w["start"] <= incident["start"] and incident["end"] <= w["end"]:
            return w["ticket"]
    return None
