import argparse
import csv
import json
import os
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from multiprocessing import Pool


def load_cells(path):
    cells = {}
    with open(path, "r", newline="") as f:
        for row in csv.DictReader(f):
            cells[row["cell_id"]] = row
    return cells


def load_maintenance(path):
    windows = defaultdict(list)
    with open(path, "r", newline="") as f:
        for row in csv.DictReader(f):
            # Convert IST (UTC+05:30) to UTC
            start_utc = datetime.strptime(row["start_ist"], "%Y-%m-%d %H:%M") - timedelta(hours=5, minutes=30)
            end_utc = datetime.strptime(row["end_ist"], "%Y-%m-%d %H:%M") - timedelta(hours=5, minutes=30)
            windows[row["site_id"]].append({
                "ticket": row["ticket"],
                "activity": row["activity"],
                "start_utc": start_utc.replace(tzinfo=timezone.utc),
                "end_utc": end_utc.replace(tzinfo=timezone.utc),
            })
    return windows


def process_site_partition(args):
    site_rows, cells_meta, maint_windows = args
    total_bytes = 0
    prb_sum = 0.0
    prb_count = 0
    vendor_bytes = defaultdict(int)
    day_bytes = defaultdict(int)

    # Group deduplicated rows by cell_id
    by_cell = defaultdict(list)
    for (cell_id, ts_str), row in site_rows.items():
        by_cell[cell_id].append(row)

    cell_outages = []
    sleeping_suspects = []
    heatmap_cells = {}

    for cell_id, rows in by_cell.items():
        meta = cells_meta[cell_id]
        vendor = meta["vendor"]
        site_id = meta["site_id"]
        decomm_str = meta["decommissioned_at"]
        decomm_dt = datetime.fromisoformat(decomm_str.replace("Z", "+00:00")) if decomm_str else None

        rows.sort(key=lambda r: r["ts"])

        prev_dl = None
        down_streak = []
        day1_busy_bytes = 0
        day2_busy_bytes = 0
        day2_busy_avail = []
        day2_busy_rrc = 0
        cell_timeline = {}

        for r in rows:
            dt = datetime.fromisoformat(r["ts"].replace("Z", "+00:00"))
            dl = int(r["dl_bytes_total"])
            avail = int(r["avail_sec"])
            rrc = int(r["rrc_conn"])
            prb_raw = r["prb_util"]

            # R3: Traffic delta
            if prev_dl is None:
                vol = 0
            elif dl < prev_dl:
                vol = dl
            else:
                vol = dl - prev_dl
            prev_dl = dl

            total_bytes += vol
            vendor_bytes[vendor] += vol
            day_bytes[r["ts"][:10]] += vol

            # R7 + CHARLIE fix (0-1 scale -> 0-100)
            if prb_raw != "":
                prb_val = float(prb_raw) * (100.0 if vendor == "CHARLIE" else 1.0)
                prb_sum += prb_val
                prb_count += 1

            # Timeline status for Console map
            if decomm_dt and dt > decomm_dt:
                status = "decommissioned"
            elif avail == 0:
                status = "down"
            else:
                status = "up"
            cell_timeline[r["ts"]] = status

            # R4 & R5: Track consecutive down intervals (avail_sec == 0)
            if avail == 0:
                if not down_streak or (dt - down_streak[-1]) == timedelta(minutes=5):
                    down_streak.append(dt)
                else:
                    if len(down_streak) >= 2:
                        cell_outages.append((site_id, cell_id, down_streak[0], down_streak[-1] + timedelta(minutes=5)))
                    down_streak = [dt]
            else:
                if len(down_streak) >= 2:
                    cell_outages.append((site_id, cell_id, down_streak[0], down_streak[-1] + timedelta(minutes=5)))
                down_streak = []

            # Sleeping cell check (busy hours 08:00-20:00 UTC)
            if 8 <= dt.hour < 20 and meta["status"] == "active":
                if r["ts"].startswith("2026-12-07"):
                    day1_busy_bytes += vol
                elif r["ts"].startswith("2026-12-08"):
                    day2_busy_bytes += vol
                    day2_busy_avail.append(avail)
                    day2_busy_rrc += rrc

        if len(down_streak) >= 2:
            cell_outages.append((site_id, cell_id, down_streak[0], down_streak[-1] + timedelta(minutes=5)))

        # Flag sleeping cell: healthy avail on Day 2, 0 traffic/RRC during busy hours, normal Day 1 traffic
        if (
            meta["status"] == "active"
            and day1_busy_bytes > 100_000_000
            and day2_busy_bytes == 0
            and day2_busy_rrc == 0
            and len(day2_busy_avail) > 0
            and min(day2_busy_avail) == 300
        ):
            sleeping_suspects.append({
                "cell_id": cell_id,
                "site_id": site_id,
                "vendor": vendor,
                "cluster": meta["cluster"],
                "day1_busy_gb": round(day1_busy_bytes / 1e9, 3),
                "day2_busy_gb": 0.0,
                "day2_avail_sec": 300,
            })

        heatmap_cells[cell_id] = {
            "site_id": site_id,
            "vendor": vendor,
            "status": meta["status"],
            "timeline": cell_timeline,
        }

    # R5 & R6: Merge overlapping outages per site and classify Planned vs Unplanned
    by_site = defaultdict(list)
    for site_id, cell_id, start_dt, end_dt in cell_outages:
        by_site[site_id].append((start_dt, end_dt, cell_id))

    incidents = []
    for site_id, intervals in by_site.items():
        intervals.sort(key=lambda x: x[0])
        merged = []
        for start_dt, end_dt, cell_id in intervals:
            if not merged or start_dt >= merged[-1][1]:
                merged.append([start_dt, end_dt, {cell_id}])
            else:
                merged[-1][1] = max(merged[-1][1], end_dt)
                merged[-1][2].add(cell_id)

        for start_dt, end_dt, affected_cells in merged:
            planned_ticket = None
            for w in maint_windows.get(site_id, []):
                if start_dt >= w["start_utc"] and end_dt <= w["end_utc"]:
                    planned_ticket = w["ticket"]
                    break
            sample_cell = next(iter(affected_cells))
            incidents.append({
                "site_id": site_id,
                "vendor": cells_meta[sample_cell]["vendor"],
                "cluster": cells_meta[sample_cell]["cluster"],
                "cells": sorted(affected_cells),
                "start_utc": start_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "end_utc": end_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "duration_min": int((end_dt - start_dt).total_seconds() // 60),
                "type": "planned" if planned_ticket else "unplanned",
                "ticket": planned_ticket,
            })

    return {
        "total_bytes": total_bytes,
        "prb_sum": prb_sum,
        "prb_count": prb_count,
        "vendor_bytes": dict(vendor_bytes),
        "day_bytes": dict(day_bytes),
        "incidents": incidents,
        "sleeping_suspects": sleeping_suspects,
        "heatmap_cells": heatmap_cells,
    }


def run_pipeline(data_dir, workers):
    t0 = time.perf_counter()
    cells_meta = load_cells(os.path.join(data_dir, "cells.csv"))
    maint_windows = load_maintenance(os.path.join(data_dir, "maintenance.csv"))

    # Stream kpi_5min.csv line-by-line and partition by site_id across workers
    partitions = [{} for _ in range(workers)]
    raw_rows = 0

    with open(os.path.join(data_dir, "kpi_5min.csv"), "r", newline="") as f:
        for row in csv.DictReader(f):
            raw_rows += 1
            cell_id = row["cell_id"]
            site_id = cells_meta[cell_id]["site_id"]
            part_idx = hash(site_id) % workers
            key = (cell_id, row["ts"])
            seq = int(row["ingest_seq"])
            # R1: Keep highest ingest_seq
            if key not in partitions[part_idx] or seq > int(partitions[part_idx][key]["ingest_seq"]):
                partitions[part_idx][key] = row

    tasks = [(partitions[i], cells_meta, maint_windows) for i in range(workers)]
    if workers == 1:
        results = [process_site_partition(tasks[0])]
    else:
        with Pool(processes=workers) as pool:
            results = pool.map(process_site_partition, tasks)

    total_bytes = sum(r["total_bytes"] for r in results)
    prb_sum = sum(r["prb_sum"] for r in results)
    prb_count = sum(r["prb_count"] for r in results)
    incidents = [inc for r in results for inc in r["incidents"]]
    incidents.sort(key=lambda x: x["start_utc"])
    sleeping = [s for r in results for s in r["sleeping_suspects"]]
    sleeping.sort(key=lambda x: x["cell_id"])
    heatmap = {}
    for r in results:
        heatmap.update(r["heatmap_cells"])

    elapsed = time.perf_counter() - t0
    rps = raw_rows / elapsed

    output = {
        "handover_ref": "NOC-8884",
        "metrics": {
            "raw_rows": raw_rows,
            "workers": workers,
            "elapsed_sec": round(elapsed, 3),
            "rows_per_sec": round(rps, 1),
            "total_traffic_gb": round(total_bytes / 1e9, 2),
            "avg_prb_util_pct": round(prb_sum / prb_count, 2),
            "total_incidents": len(incidents),
            "unplanned_incidents": sum(1 for i in incidents if i["type"] == "unplanned"),
            "planned_incidents": sum(1 for i in incidents if i["type"] == "planned"),
            "sleeping_cells_count": len(sleeping),
        },
        "incidents": incidents,
        "sleeping_suspects": sleeping,
        "heatmap": heatmap,
    }

    with open("output.json", "w") as f:
        json.dump(output, f)

    print(f"Workers: {workers} | Rows: {raw_rows} | Time: {elapsed:.2f}s | Speed: {rps:,.0f} rows/sec")
    print(f"Traffic: {output['metrics']['total_traffic_gb']} GB | Avg PRB: {output['metrics']['avg_prb_util_pct']}%")
    print(f"Incidents: {output['metrics']['total_incidents']} (Unplanned: {output['metrics']['unplanned_incidents']}, Planned: {output['metrics']['planned_incidents']})")
    print(f"Sleeping cells found: {output['metrics']['sleeping_cells_count']}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    run_pipeline(args.data_dir, args.workers)