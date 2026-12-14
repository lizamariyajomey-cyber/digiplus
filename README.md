DGP1.eyJ2IjoxLCJyIjoiMjMyMTg3IiwibiI6ImxpemEgbWFyaXlhIGpvbWV5IiwicyI6MTc5NzIyNzEwMDY0MSwiYSI6eyJhMSI6IjI3Mjk0MiIsImEyIjoiNzU0MDkuNjUiLCJhMyI6IjE5IiwiYTQiOiI0Mi4xNCIsImE1IjoiTUgxMDY2LTMsTUg0NDQ0LTEsTUg1NDI4LTEsTUg1NTk4LTEsTUg4Nzg4LTIiLCJhNiI6Ijc1NDEyLjIwIiwiYTciOiIxNSJ9LCJ0Ijp7ImExIjpbMzk5MzAyNiwzOTk4MjA0XSwiYTIiOls0MDE4Mjc2LDQwMTgyNzZdLCJhMyI6WzQwMzY1ODgsNDAzNzQ2NV0sImE0IjpbNDA0MDQzOSw0MDQyNTUzXSwiYTUiOls0MzExMTk2LDQzMTQyMzZdLCJhNiI6WzU0MTAxNzcsNTQxMDE3N10sImE3IjpbNTQ0MjkwOCw1NDQzNjYwXX0sImNyIjo0NzAzNDQ3LCJnIjo1NDkxNDg1fQ.haa4h7

# NOC Night Shift Handover

## How to Run
1. Place `cells.csv`, `kpi_5min.csv`, `maintenance.csv`, and `kpi_late.csv` inside `data/`.
2. Run initial ingestion & throughput benchmark:
   - `python3 pipeline.py --workers 1`
   - `python3 pipeline.py --workers 4`
3. Apply the change request (incremental `kpi_late.csv` merge without re-reading `kpi_5min.csv`, and `min_down=3` consecutive intervals):
   - `python3 pipeline.py --workers 4 --late data/kpi_late.csv --min-down 3`
4. Start the web console (`http://127.0.0.1:8000`):
   - `python3 server.py`

## Data Dictionary Discrepancy Found
- **Vendor `CHARLIE` `prb_util` scale:** Rule R7 states `prb_util` is a percentage from `0` to `100`. In the dataset, `ALPHA` and `BRAVO` cells report on a `0–100` scale, whereas all 93 `CHARLIE` cells report a decimal fraction from `0.0` to `1.0`. The pipeline multiplies `CHARLIE` `prb_util` values by `100` before averaging (`42.14%` normalized vs. `34.07%` unnormalized).
- **Timezone alignment:** `kpi_5min.csv` timestamps are in UTC (`Z`), while `maintenance.csv` uses IST (`UTC+05:30`). Maintenance windows are converted to UTC (`-5h30m`) before matching incidents (R6).

## Throughput Benchmark (`kpi_5min.csv`, 278,520 rows)
- **1 worker:** 375,073 rows/sec (`0.74s`)
- **4 workers:** 264,251 rows/sec (`1.05s`) — multiprocessing IPC/serialization overhead outweighs parallel CPU gains at ~278k rows, while site-hash partitioning scales horizontally for larger streams.

## What Was Cut
- Persisted deduplicated row state in local `state.json` for incremental late-row merges instead of an embedded database (SQLite/RocksDB).
- Built the console with zero-dependency vanilla HTML/Canvas/JS rather than a bundled frontend framework.