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
            start_utc = datetime.strptime(row["start_ist"], "%Y-%m-%d %H:%M") - timedelta(hours=5, minutes=30)
            end_utc = datetime.strptime(row["end_ist"], "%Y-%m-%d %H:%M") - timedelta(hours=5, minutes=30)
            windows[row["site_id"]].append({
                "ticket": row["ticket"],
                "activity": row["activity"],
                "start_utc": start_utc.replace(tzinfo=timezone.utc),
                "end_utc": end_utc.replace(tzinfo=timezone.utc),
            })
    return windows


def max_sleep_streak(day_rows):
    best_streak = []
    cur = []
    for r, vol in day_rows:
        if int(r["avail_sec"]) > 0 and vol == 0 and int(r["rrc_conn"]) == 0:
            cur.append(r["ts"])
            if len(cur) > len(best_streak):
                best_streak = list(cur)
        else:
            cur = []
    return best_streak


def process_site_partition(args):
    site_rows, cells_meta, maint_windows, min_down = args
    total_bytes = 0
    prb_sum = 0.0
    prb_count = 0

    by_cell = defaultdict(list)
    for row in site_rows.values():
        by_cell[row["cell_id"]].append(row)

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
        day1_rows = []
        day2_rows = []
        day1_bytes = 0
        day2_bytes = 0
        cell_timeline = {}

        for r in rows:
            dt = datetime.fromisoformat(r["ts"].replace("Z", "+00:00"))
            dl = int(r["dl_bytes_total"])
            avail = int(r["avail_sec"])
            prb_raw = r["prb_util"]

            if prev_dl is None:
                vol = 0
            elif dl < prev_dl:
                vol = dl
            else:
                vol = dl - prev_dl
            prev_dl = dl

            total_bytes += vol
            if r["ts"].startswith("2026-12-07"):
                day1_rows.append((r, vol))
                day1_bytes += vol
            else:
                day2_rows.append((r, vol))
                day2_bytes += vol

            if prb_raw != "":
                prb_val = float(prb_raw) * (100.0 if vendor == "CHARLIE" else 1.0)
                prb_sum += prb_val
                prb_count += 1

            if decomm_dt and dt > decomm_dt:
                status = "decommissioned"
            elif avail == 0:
                status = "down"
            else:
                status = "up"
            cell_timeline[r["ts"]] = status

            if avail == 0:
                if not down_streak or (dt - down_streak[-1]) == timedelta(minutes=5):
                    down_streak.append(dt)
                else:
                    if len(down_streak) >= min_down:
                        cell_outages.append((site_id, cell_id, down_streak[0], down_streak[-1] + timedelta(minutes=5)))
                    down_streak = [dt]
            else:
                if len(down_streak) >= min_down:
                    cell_outages.append((site_id, cell_id, down_streak[0], down_streak[-1] + timedelta(minutes=5)))
                down_streak = []

        if len(down_streak) >= min_down:
            cell_outages.append((site_id, cell_id, down_streak[0], down_streak[-1] + timedelta(minutes=5)))

        d1_streak = max_sleep_streak(day1_rows)
        d2_streak = max_sleep_streak(day2_rows)
        if meta["status"] == "active" and len(d2_streak) >= 24 and len(d1_streak) <= 3:
            sleeping_suspects.append({
                "cell_id": cell_id,
                "site_id": site_id,
                "vendor": vendor,
                "cluster": meta["cluster"],
                "day1_busy_gb": round(day1_bytes / 1e9, 2),
                "day2_busy_gb": round(day2_bytes / 1e9, 2),
                "day2_avail_sec": f"300 ({len(d2_streak)} zero-traffic intervals: {d2_streak[0]} to {d2_streak[-1]})",
            })

        heatmap_cells[cell_id] = {
            "site_id": site_id,
            "vendor": vendor,
            "status": meta["status"],
            "timeline": cell_timeline,
        }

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
        "incidents": incidents,
        "sleeping_suspects": sleeping_suspects,
        "heatmap_cells": heatmap_cells,
    }


def run_pipeline(data_dir, workers, late_file=None, min_down=2):
    t0 = time.perf_counter()
    cells_meta = load_cells(os.path.join(data_dir, "cells.csv"))
    maint_windows = load_maintenance(os.path.join(data_dir, "maintenance.csv"))

    partitions = [{} for _ in range(workers)]
    raw_rows = 0

    if late_file and os.path.exists("state.json"):
        # Incremental update: load saved state without re-reading kpi_5min.csv
        with open("state.json", "r") as f:
            saved_rows = json.load(f)
        for row in saved_rows:
            cell_id = row["cell_id"]
            part_idx = hash(cells_meta[cell_id]["site_id"]) % workers
            partitions[part_idx][f"{cell_id}|{row['ts']}"] = row
        feed_path = late_file
    else:
        feed_path = os.path.join(data_dir, "kpi_5min.csv")

    with open(feed_path, "r", newline="") as f:
        for row in csv.DictReader(f):
            raw_rows += 1
            cell_id = row["cell_id"]
            site_id = cells_meta[cell_id]["site_id"]
            part_idx = hash(site_id) % workers
            key = f"{cell_id}|{row['ts']}"
            seq = int(row["ingest_seq"])
            if key not in partitions[part_idx] or seq > int(partitions[part_idx][key]["ingest_seq"]):
                partitions[part_idx][key] = row

    # Persist deduplicated state for future incremental late-row batches
    all_clean_rows = [r for p in partitions for r in p.values()]
    with open("state.json", "w") as f:
        json.dump(all_clean_rows, f)

    tasks = [(partitions[i], cells_meta, maint_windows, min_down) for i in range(workers)]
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
            "clean_rows": len(all_clean_rows),
            "workers": workers,
            "min_down_intervals": min_down,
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

    print(f"Workers: {workers} | Processed rows: {raw_rows} | Clean total: {len(all_clean_rows)} | Time: {elapsed:.2f}s | Speed: {rps:,.0f} rows/sec")
    print(f"Total Traffic (GB): {output['metrics']['total_traffic_gb']:.2f}")
    print(f"Unplanned Incidents (min_down={min_down}): {output['metrics']['unplanned_incidents']} (Planned: {output['metrics']['planned_incidents']})")
    print(f"Sleeping cells ({len(sleeping)}): {[s['cell_id'] for s in sleeping]}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--late", default=None, help="Path to incremental late CSV file")
    parser.add_argument("--min-down", type=int, default=2, help="Minimum consecutive down intervals for an incident")
    args = parser.parse_args()
    run_pipeline(args.data_dir, args.workers, args.late, args.min_down)