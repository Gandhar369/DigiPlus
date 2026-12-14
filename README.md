Receipt: DGP1.eyJ2IjoxLCJyIjoiMjIzMTA4IiwibiI6IkdhbmRoYXIgV2FpbmdhbmthciIsInMiOjE3OTcyMjcxMTU4MzEsImEiOnsiYTEiOiIyNzI3NTYiLCJhMiI6IjY1NTc0Ljc5IiwiYTMiOiIxNyIsImE0IjoiNDIuMDgiLCJhNSI6Ik1IMTkyNC0yLE1IMjQ4OC0zLE1IMzEzNS0xLE1INjc5Mi0xLE1INzAyOC0xIn0sInQiOnsiYTEiOlsxMjk1Mjg0LDE1NDA5MDldLCJhMiI6WzE1MzU4ODYsMTUzNTg4Nl0sImEzIjpbMTU1MTA5OCwxNTYyNDUzXSwiYTQiOlsxNTcxMDM4LDE1NzEwMzhdLCJhNSI6WzE1NzgxODAsMTU3ODE4MF19LCJjciI6bnVsbCwiZyI6MTYyMTkzMn0.nv63fm

# NOC shift console

Streams 48 hours of 5-minute cell counters, finds incidents and sleeping cells, and shows them on a web page.

## Run it

Needs Python 3.9 or newer. Nothing to install.

1. Put `kpi_5min.csv`, `cells.csv` and `maintenance.csv` in `data/`.
2. `python3 pipeline.py --workers 4` writes `out/results.json`.
3. `python3 server.py`, then open http://localhost:8000
4. Tests: `python3 -m unittest`

API: `/api/summary`, `/api/incidents`, `/api/sleeping`, `/api/map`, `/api/timeseries`. Every JSON response carries `handover_ref`.

## How it works

- `pipeline.py` reads the file one line at a time and sends batches to worker processes through bounded queues, so a slow worker pauses the reader.
- All cells of a site go to the same worker.
- A worker holds each interval until the newest timestamp is more than 2 hours past it (R2). Only then does it pick the highest `ingest_seq` as final and take counter differences, so late rows are handled in time order.
- The parent merges incidents by site and checks them against maintenance windows.
- `rules.py` holds R1 to R7. Maintenance times are converted from IST to UTC.

## Changing a rule

| To change | Edit |
|---|---|
| Lateness, down threshold, incident length, PRB units, sleeping settings | the constants at the top of `rules.py` |
| Counter, merging or planned logic | the matching function in `rules.py` |
| A new input column or file | `Worker.finalise` or `load_reference` in `pipeline.py` |

## What is wrong in the data dictionary

It says ALPHA and CHARLIE send PRB as a percentage and BRAVO as a ratio. In the data **CHARLIE** sends the ratio; ALPHA and BRAVO send percentages.

| Vendor | Mean of raw `prb_util` | Maximum |
|---|---|---|
| ALPHA | 42.11 | 99.5 |
| BRAVO | 42.04 | 99.5 |
| CHARLIE | 0.4206 | 0.995 |

The pipeline multiplies CHARLIE by 100.

## Sleeping cells

A reading is quiet when the cell is fully available (300 s), has no users and no call attempts, was busy 24 hours earlier (at least 20 MB), and now carries under 1% of that. A suspect has at least 6 quiet readings (30 minutes). Missing rows do not end a run.

The same five cells are found with minimum runs of 3, 6 or 12 readings and traffic limits of 1%, 10% or 25%.

Limit: with 48 hours of data, only day 2 can be checked, against a single earlier day.

## Speed

278,272 rows on a 2-core cloud container, median of 5 runs:

| Workers | Rows per second |
|---|---|
| 1 | 195,412 |
| 4 | 435,218 |

Both give identical incidents, suspects and map. Timing runs from starting the workers to the merged result, without writing the JSON file.

## What I cut

- No database. Results are one JSON file, read when the server starts.
- The console shows a finished run; it does not update while the feed is being read.
- Workers keep each cell's full 48 hours in memory. A longer feed would need history older than 24 hours dropped.
- One reader process.
- Change request: not yet received.

## AI use

Built with help from Claude.
