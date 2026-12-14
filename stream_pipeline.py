import argparse
import csv
import gzip
import hashlib
import json
import multiprocessing as mp
import pickle
import time
from datetime import datetime, timedelta, timezone

KPI_FILE = 'kpi_5min.csv'
CELLS_FILE = 'cells.csv'
MAINT_FILE = 'maintenance.csv'
STATE_FILE = 'pipeline_state.pkl.gz'

GRID_START = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)
GRID_END = datetime(2026, 12, 8, 23, 55, tzinfo=timezone.utc)
STEP = timedelta(minutes=5)
N_SLOTS = int((GRID_END - GRID_START) / STEP) + 1  # 576


def parse_ts(s):
    return datetime.fromisoformat(s.replace('Z', '+00:00'))


def worker_of(cell_id, n):
    h = hashlib.md5(cell_id.encode()).digest()
    return h[0] % n


def analyze_shard(args):
    wid, my_cells, shard_buffer, min_down = args
    cleaned_records = []
    candidate_incidents = []
    sleeping_evidence = []
    prb_sum = 0.0
    prb_count = 0

    for cid, meta in my_cells.items():
        decomm = meta['decommissioned_at']
        vendor = meta['vendor']
        slots = shard_buffer.get(cid, {})

        grid = []
        t = GRID_START
        while t <= GRID_END:
            if decomm is None or t < decomm:
                grid.append(t)
            t += STEP

        prev_bytes = None
        day1_by_tod = {}
        day2_rows = []
        run_start = None
        run_len = 0

        def close_run(end_ts):
            nonlocal run_start, run_len
            if run_len >= min_down:
                candidate_incidents.append({
                    'cell_id': cid,
                    'site_id': meta['site_id'],
                    'start': run_start.isoformat(),
                    'end': end_ts.isoformat(),
                    'down_intervals': run_len,
                })
            run_start, run_len = None, 0

        for ts in grid:
            entry = slots.get(ts)
            tod = ts.strftime('%H:%M')

            if entry is None:
                close_run(ts - STEP)
                cleaned_records.append({
                    'cell_id': cid,
                    'site_id': meta['site_id'],
                    'ts': ts.isoformat(),
                    'status': 'absent',
                    'avail_sec': None,
                    'delta_bytes': None,
                })
                continue

            _, row = entry
            avail = int(row['avail_sec'])
            raw_bytes = int(row['dl_bytes_total'])

            # R3: Running counter delta in time order
            if prev_bytes is None:
                delta = 0
            elif raw_bytes < prev_bytes:
                delta = raw_bytes
            else:
                delta = raw_bytes - prev_bytes
            prev_bytes = raw_bytes

            # R7 + Data Dictionary fix: CHARLIE sends 0..1 ratio; ALPHA & BRAVO send 0..100%
            raw_prb = row.get('prb_util', '').strip()
            if raw_prb != '':
                prb_val = float(raw_prb)
                if vendor == 'CHARLIE':
                    prb_val *= 100.0
                prb_sum += prb_val
                prb_count += 1

            call_attempts = int(row['call_attempts'])

            if avail == 0:  # R4
                if run_start is None:
                    run_start = ts
                run_len += 1
                status = 'down'
            else:
                close_run(ts - STEP)
                status = 'up'

            cleaned_records.append({
                'cell_id': cid,
                'site_id': meta['site_id'],
                'ts': ts.isoformat(),
                'status': status,
                'avail_sec': avail,
                'delta_bytes': delta,
                'call_attempts': call_attempts,
            })

            if ts.date().isoformat() == '2026-12-07':
                day1_by_tod.setdefault(tod, []).append(delta)
            else:
                day2_rows.append((ts, tod, avail, delta, call_attempts))

        close_run(grid[-1] if grid else GRID_END)

        # Sleeping-cell detection: available (avail_sec==300) on Day 2, near-zero traffic
        # during hours that carried >5 MB on Day 1, for >=3 consecutive intervals
        run = []
        for ts, tod, avail, delta, calls in day2_rows:
            baseline_vals = day1_by_tod.get(tod, [])
            baseline = sum(baseline_vals) / len(baseline_vals) if baseline_vals else None
            is_suspect = (
                avail == 300
                and baseline is not None
                and baseline > 5_000_000
                and delta < 0.02 * baseline
                and calls <= 1
            )
            if is_suspect:
                run.append((ts, delta, baseline, calls))
            else:
                if len(run) >= 3:
                    sleeping_evidence.append({
                        'cell_id': cid,
                        'site_id': meta['site_id'],
                        'start': run[0][0].isoformat(),
                        'end': run[-1][0].isoformat(),
                        'slots': len(run),
                        'day2_avg_bytes': sum(r[1] for r in run) / len(run),
                        'day1_baseline_avg_bytes': sum(r[2] for r in run) / len(run),
                        'day2_calls_total': sum(r[3] for r in run),
                    })
                run = []
        if len(run) >= 3:
            sleeping_evidence.append({
                'cell_id': cid,
                'site_id': meta['site_id'],
                'start': run[0][0].isoformat(),
                'end': run[-1][0].isoformat(),
                'slots': len(run),
                'day2_avg_bytes': sum(r[1] for r in run) / len(run),
                'day1_baseline_avg_bytes': sum(r[2] for r in run) / len(run),
                'day2_calls_total': sum(r[3] for r in run),
            })

    return {
        'wid': wid,
        'cleaned_records': cleaned_records,
        'candidate_incidents': candidate_incidents,
        'sleeping_evidence': sleeping_evidence,
        'prb_sum': prb_sum,
        'prb_count': prb_count,
    }


def stream_worker(wid, in_q, out_q, my_cells):
    buffer = {cid: {} for cid in my_cells}
    n_rows = 0
    n_dupes = 0
    while True:
        item = in_q.get()
        if item is None:
            break
        cell_id, ts, ingest_seq, row = item
        n_rows += 1
        slot = buffer[cell_id]
        prev = slot.get(ts)
        if prev is None or ingest_seq > prev[0]:  # R1
            if prev is not None:
                n_dupes += 1
            slot[ts] = (ingest_seq, row)
    out_q.put((wid, n_rows, n_dupes, buffer))


def load_metadata():
    cells = {}
    with open(CELLS_FILE, newline='') as f:
        for row in csv.DictReader(f):
            d = row['decommissioned_at'].strip()
            cells[row['cell_id']] = {
                'site_id': row['site_id'],
                'cluster': row['cluster'],
                'vendor': row['vendor'],
                'band_mhz': int(row['band_mhz']),
                'status': row['status'],
                'decommissioned_at': parse_ts(d) if d else None,
            }

    maint_by_site = {}
    with open(MAINT_FILE, newline='') as f:
        for row in csv.DictReader(f):
            start = (datetime.fromisoformat(row['start_ist']) - timedelta(hours=5, minutes=30)).replace(tzinfo=timezone.utc)
            end = (datetime.fromisoformat(row['end_ist']) - timedelta(hours=5, minutes=30)).replace(tzinfo=timezone.utc)
            maint_by_site.setdefault(row['site_id'], []).append({
                'ticket': row['ticket'],
                'activity': row['activity'],
                'start': start,
                'end': end,
            })
    return cells, maint_by_site


def finalize_and_write(buffer, cells, maint_by_site, num_workers, min_down, is_change_request=False):
    shards = []
    for wid in range(num_workers):
        my_cells = {cid: m for cid, m in cells.items() if worker_of(cid, num_workers) == wid}
        shard_buf = {cid: buffer[cid] for cid in my_cells}
        shards.append((wid, my_cells, shard_buf, min_down))

    if num_workers == 1:
        results = [analyze_shard(shards[0])]
    else:
        with mp.Pool(processes=num_workers) as pool:
            results = pool.map(analyze_shard, shards)

    all_cleaned = []
    all_candidates = []
    all_sleeping = []
    total_prb_sum = 0.0
    total_prb_count = 0

    for r in results:
        all_cleaned.extend(r['cleaned_records'])
        all_candidates.extend(r['candidate_incidents'])
        all_sleeping.extend(r['sleeping_evidence'])
        total_prb_sum += r['prb_sum']
        total_prb_count += r['prb_count']

    # R5 & R6: Merge overlapping incidents per site & classify planned vs unplanned
    by_site = {}
    for inc in all_candidates:
        by_site.setdefault(inc['site_id'], []).append(inc)

    merged_incidents = []
    for site_id, incs in by_site.items():
        incs = sorted(incs, key=lambda x: datetime.fromisoformat(x['start']))
        clusters = []
        for inc in incs:
            s = datetime.fromisoformat(inc['start'])
            e = datetime.fromisoformat(inc['end'])
            placed = False
            for c in clusters:
                if s <= c['end'] and e >= c['start']:
                    c['start'] = min(c['start'], s)
                    c['end'] = max(c['end'], e)
                    c['cells'].append(inc['cell_id'])
                    placed = True
                    break
            if not placed:
                clusters.append({'start': s, 'end': e, 'cells': [inc['cell_id']]})

        windows = maint_by_site.get(site_id, [])
        for c in clusters:
            matched_ticket = next(
                (w['ticket'] for w in windows if w['start'] <= c['start'] and c['end'] <= w['end']),
                None,
            )
            merged_incidents.append({
                'site_id': site_id,
                'cells': sorted(set(c['cells'])),
                'start': c['start'].isoformat(),
                'end': c['end'].isoformat(),
                'duration_min': int((c['end'] - c['start']).total_seconds() / 60) + 5,
                'planned': matched_ticket is not None,
                'maintenance_ticket': matched_ticket,
            })

    merged_incidents.sort(key=lambda x: x['start'])

    clean_count = sum(len(slots) for slots in buffer.values())
    total_bytes = sum(r['delta_bytes'] for r in all_cleaned if r['delta_bytes'] is not None)
    total_gb = round(total_bytes / 1_000_000_000, 2)
    unplanned_count = sum(1 for i in merged_incidents if not i['planned'])
    mean_prb = round(total_prb_sum / total_prb_count, 2) if total_prb_count else 0.0
    sleeping_cells = sorted({s['cell_id'] for s in all_sleeping})

    summary = {
        'mode': 'change_request' if is_change_request else 'baseline',
        'min_down_intervals': min_down,
        'A1_clean_readings': clean_count,
        'A2_total_traffic_gb': total_gb,
        'A3_unplanned_incidents': unplanned_count,
        'A4_mean_prb_pct': mean_prb,
        'A5_sleeping_cells': ', '.join(sleeping_cells),
        'total_incidents': len(merged_incidents),
        'planned_incidents': len(merged_incidents) - unplanned_count,
    }
    if is_change_request:
        summary['A6_total_traffic_after_change_gb'] = total_gb
        summary['A7_unplanned_incidents_after_change'] = unplanned_count

    with open('incidents.json', 'w') as f:
        json.dump(merged_incidents, f, indent=2)
    with open('sleeping_suspects.json', 'w') as f:
        json.dump(all_sleeping, f, indent=2)
    with open('summary.json', 'w') as f:
        json.dump(summary, f, indent=2)

    # Compact matrix for the 480-cell x 576-slot web console heatmap
    cell_list = sorted(cells.keys())
    cell_idx = {cid: i for i, cid in enumerate(cell_list)}
    sleeping_slots = set()
    for s in all_sleeping:
        cur = datetime.fromisoformat(s['start'])
        end_dt = datetime.fromisoformat(s['end'])
        while cur <= end_dt:
            sleeping_slots.add((s['cell_id'], int((cur - GRID_START) / STEP)))
            cur += STEP

    grid_codes = [[3] * N_SLOTS for _ in range(len(cell_list))]
    for r in all_cleaned:
        ci = cell_idx[r['cell_id']]
        si = int((datetime.fromisoformat(r['ts']) - GRID_START) / STEP)
        if (r['cell_id'], si) in sleeping_slots:
            grid_codes[ci][si] = 4
        elif r['status'] == 'up':
            grid_codes[ci][si] = 0
        elif r['status'] == 'down':
            grid_codes[ci][si] = 1
        else:
            grid_codes[ci][si] = 2

    console_payload = {
        'summary': summary,
        'cells': [
            {
                'cell_id': cid,
                'site_id': cells[cid]['site_id'],
                'cluster': cells[cid]['cluster'],
                'vendor': cells[cid]['vendor'],
                'band_mhz': cells[cid]['band_mhz'],
                'status': cells[cid]['status'],
                'decommissioned_at': cells[cid]['decommissioned_at'].isoformat() if cells[cid]['decommissioned_at'] else None,
            }
            for cid in cell_list
        ],
        'incidents': merged_incidents,
        'sleeping': all_sleeping,
        'grid_start': GRID_START.isoformat(),
        'n_slots': N_SLOTS,
        'grid_codes': grid_codes,
    }
    with open('dashboard_data.js', 'w') as f:
        f.write('window.DASHBOARD_DATA = ')
        json.dump(console_payload, f)
        f.write(';\n')

    return summary


def main():
    parser = argparse.ArgumentParser(description='Streaming multi-worker KPI pipeline')
    parser.add_argument('--workers', type=int, default=4, help='Number of worker processes (e.g., 1 or 4)')
    parser.add_argument('--late', type=str, default=None, help='Incremental late CSV file (e.g., kpi_late.csv)')
    parser.add_argument('--min-down', type=int, default=2, help='Minimum consecutive down intervals for an incident')
    args = parser.parse_args()

    cells, maint_by_site = load_metadata()
    t0 = time.perf_counter()

    if args.late:
        # Incremental mode: load saved state, do NOT re-read kpi_5min.csv
        with gzip.open(STATE_FILE, 'rb') as f:
            buffer = pickle.load(f)

        n_late = 0
        n_inserted = 0
        n_replaced = 0
        n_ignored = 0
        with open(args.late, newline='') as f:
            for row in csv.DictReader(f):
                cid = row['cell_id']
                ts = parse_ts(row['ts'])
                seq = int(row['ingest_seq'])
                n_late += 1
                slot = buffer.setdefault(cid, {})
                prev = slot.get(ts)
                if prev is None:
                    slot[ts] = (seq, row)
                    n_inserted += 1
                elif seq > prev[0]:
                    slot[ts] = (seq, row)
                    n_replaced += 1
                else:
                    n_ignored += 1

        summary = finalize_and_write(buffer, cells, maint_by_site, args.workers, args.min_down, is_change_request=True)
        elapsed = time.perf_counter() - t0
        print(f'[incremental] processed {n_late:,} late rows in {elapsed:.2f}s '
              f'(inserted={n_inserted:,}, replaced={n_replaced:,}, ignored_older={n_ignored:,})')
        print(f"A6 (Total traffic after change, GB): {summary['A6_total_traffic_after_change_gb']:.2f}")
        print(f"A7 (Unplanned incidents after change): {summary['A7_unplanned_incidents_after_change']}")
        return

    if args.workers == 1:
        buffer = {cid: {} for cid in cells}
        n_read = 0
        n_dupes = 0
        with open(KPI_FILE, newline='') as f:
            for row in csv.DictReader(f):
                cid = row['cell_id']
                ts = parse_ts(row['ts'])
                seq = int(row['ingest_seq'])
                n_read += 1
                slot = buffer[cid]
                prev = slot.get(ts)
                if prev is None or seq > prev[0]:
                    if prev is not None:
                        n_dupes += 1
                    slot[ts] = (seq, row)
    else:
        in_queues = [mp.Queue(maxsize=10000) for _ in range(args.workers)]
        out_q = mp.Queue()
        procs = []
        for wid in range(args.workers):
            my_cells = {cid: m for cid, m in cells.items() if worker_of(cid, args.workers) == wid}
            p = mp.Process(target=stream_worker, args=(wid, in_queues[wid], out_q, my_cells))
            p.start()
            procs.append(p)

        n_read = 0
        with open(KPI_FILE, newline='') as f:
            for row in csv.DictReader(f):
                cid = row['cell_id']
                wid = worker_of(cid, args.workers)
                in_queues[wid].put((cid, parse_ts(row['ts']), int(row['ingest_seq']), row))
                n_read += 1

        for q in in_queues:
            q.put(None)

        buffer = {}
        n_dupes = 0
        for _ in range(args.workers):
            wid, _, w_dupes, w_buf = out_q.get()
            n_dupes += w_dupes
            buffer.update(w_buf)
        for p in procs:
            p.join()

    # Save deduplicated checkpoint so change requests run incrementally
    with gzip.open(STATE_FILE, 'wb') as f:
        pickle.dump(buffer, f)

    summary = finalize_and_write(buffer, cells, maint_by_site, args.workers, args.min_down, is_change_request=False)
    elapsed = time.perf_counter() - t0
    rps = n_read / elapsed if elapsed > 0 else 0
    print(f'[benchmark] workers={args.workers} | rows={n_read:,} | time={elapsed:.2f}s | throughput={rps:,.0f} rows/sec')
    print(f'[dedup] duplicates dropped by R1: {n_dupes:,}')
    print(f"A1 (Clean readings):      {summary['A1_clean_readings']}")
    print(f"A2 (Total traffic, GB):   {summary['A2_total_traffic_gb']:.2f}")
    print(f"A3 (Unplanned incidents): {summary['A3_unplanned_incidents']}")
    print(f"A4 (Mean PRB, %):         {summary['A4_mean_prb_pct']:.2f}")
    print(f"A5 (Sleeping cells):      {summary['A5_sleeping_cells']}")


if __name__ == '__main__':
    main()