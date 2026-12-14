DGP1.eyJ2IjoxLCJyIjoiMjMzMDgxIiwibiI6IlByaXRpIEJhbGtyaXNobmEgU29sYW5raSIsInMiOjE3OTcyMjczNjgxNzUsImEiOnt9LCJ0Ijp7fSwiY3IiOjM5MDY3ODIsImciOjkzNjY3MzZ9.17uwhjz

# Night Shift Handover — Mobile Network Telemetry Pipeline & Console

A streaming, multi-worker Python pipeline and zero-dependency web console that reconstructs 48 hours of 5-minute telemetry across 480 mobile network cells (`2026-12-07 00:00 UTC` to `2026-12-09 00:00 UTC`), detects planned vs. unplanned outages, identifies Day-2 sleeping cells, and applies late-arriving collector updates incrementally without re-reading the main feed.

---

## 1. How to Run It

### Prerequisites
* Python 3.9+ (uses only the Python standard library—no `pip install` required)
* Place `kpi_5min.csv`, `cells.csv`, `maintenance.csv`, and `kpi_late.csv` in the repository root directory.

### Step-by-Step Commands
1. **Run the streaming pipeline (1 worker & 4 workers benchmark + baseline answers A1–A5):**
   ```bash
   python stream_pipeline.py --workers 1
   python stream_pipeline.py --workers 4