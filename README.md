DGP1.eyJ2IjoxLCJyIjoiMjIzMDI2IiwibiI6IkFheXVyc2hpIEFydmluZCBHYXdhbmRlIiwicyI6MTc5NzIyNzU5NzQ0MCwiYSI6eyJhMSI6IjI3MzI3MCIsImEyIjoiNzAwMTUuNTciLCJhMyI6IjIzIiwiYTQiOiI0Mi4xMyIsImE1IjoiTUg4MDQzLTEsTUg3MDM0LTEsTUg2MzM0LTIsTUg5ODg3LTIsTUg0OTQ4LTEiLCJhNiI6IjcwMDE3Ljc4IiwiYTciOiIyMSJ9LCJ0Ijp7ImExIjpbMTIzMDU1NSwxMjMzNzM3XSwiYTIiOlsxMjM4MjYyLDEyNDI4MjFdLCJhMyI6WzEyNDc5OTUsMTI0ODIzNV0sImE0IjpbMTI1MTgzNywxMjU0NjQyXSwiYTUiOlsxMjYxODg5LDEyNjE4ODldLCJhNiI6WzM5MDE1NzYsMzkzNjQ0NV0sImE3IjpbMzkxMjEwNywzOTEyMzI2XX0sImNyIjozNzMyNzkyLCJnIjo0MTE5MDg3fQ.1hpy3fh

# Night shift handover

## Run (Python 3.8+, no packages)
Put `kpi_5min.csv`, `cells.csv`, `maintenance.csv` in this folder.

    python pipeline.py --workers 4
    python -m http.server 8000

Open http://localhost:8000

## How it works
- The reader streams the CSV row by row and sends each site to one worker.
- Workers buffer 25 slots (rows are at most 2 h late), keep the highest `ingest_seq`, then compute traffic in time order.
- Sleeping cell: on day 2, available for 300 s with 0 users and 0 bytes for at least 1 hour, when the same slots on day 1 averaged 2+ users.

## Wrong line in the data dictionary
It says BRAVO sends PRB as a 0-1 ratio. In the data BRAVO sends a percentage (max 99.5) and **CHARLIE** sends the ratio (max 0.995).

## What I cut
- Final results are kept in memory per cell (fixed 576 slots); no database.
- The console reads a finished report; it does not update live.
- Sleeping-cell thresholds are hand-picked, and partial (non-zero) traffic drops are not detected.

## Speed (rows per second)
| Workers | Rows/s |
|---|---|
| 1 | 133189 |
| 4 | 132878 |

If 1 and 4 workers are similar, the single CSV reader and parser is the bottleneck, not the workers.

## What happened last night
- 21 unplanned and 6 planned incidents after the change request (23 unplanned before).
- Sleeping-cell suspects on day 2: MH8043-1, MH7034-1, MH6334-2, MH9887-2, MH4948-1.
- Check MH8043-1 first: it was the busiest of the five on day 1.

## Change request
    python pipeline.py                        # saves state.pkl
    python pipeline.py --late kpi_late.csv    # applies late rows without re-reading the feed
- Incidents now need 3 down intervals in a row (MIN_DOWN). Unplanned went from 23 to 21 after both changes.
- The first version did not save state, so the full feed was read once more to create it.

## Next improvements
- Parse rows inside the workers to improve speed.
- Detect partial traffic drops, not only zero traffic.
