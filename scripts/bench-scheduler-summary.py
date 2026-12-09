"""Summary table of scripts/bench-scheduler.sh results."""

import json
import os
import re
import sys

base = sys.argv[1]
tick = os.sysconf("SC_CLK_TCK")


def read(path, default=""):
    try:
        with open(path) as f:
            return f.read().strip()
    except OSError:
        return default


def metric(text, name):
    m = re.search(r"^" + re.escape(name) + r" (\S+)$", text, re.M)
    return float(m.group(1)) if m else 0


def cpu(work, start=None, end=None):
    """Average CPU (cores) over [start, end], max RSS in MB."""
    rows = []
    for line in read(os.path.join(work, "proc.tsv")).splitlines():
        parts = line.split()
        if len(parts) == 3:
            rows.append(tuple(int(p) for p in parts))
    if start is not None:
        rows = [r for r in rows if start <= r[0] <= end] or rows
    if len(rows) < 2:
        return 0, 0
    dt = rows[-1][0] - rows[0][0]
    cores = (rows[-1][1] - rows[0][1]) / tick / dt if dt else 0
    return cores, max(r[2] for r in rows) / 1024


out = []
for name in sorted(os.listdir(base)):
    work = os.path.join(base, name)
    if not os.path.isfile(os.path.join(work, "report.json")):
        continue
    store, mode = name.rsplit("-", 1)
    try:
        rep = json.loads(read(os.path.join(work, "report.json")))
    except ValueError:
        rep = {}
    hwm = int(read(os.path.join(work, "hwm_kb"), "0") or 0) / 1024
    store_mb = int(read(os.path.join(work, "store_kb"), "0") or 0) / 1024
    ok = "PASS" if read(os.path.join(work, "status")) == "0" else "FAIL"
    if mode == "rules":
        cores, rss = cpu(work, rep.get("window_start_unix"), rep.get("window_end_unix"))
        out.append(
            f"{store:9} rules    {ok}  {rep.get('schedules', 0):>9,} cron+rrule  ingest {rep.get('ingest_per_second', 0):>7,}/s  "
            f"{rep.get('window_received', 0):,}/{rep.get('window_expected', 0):,} on time ({rep.get('expected_per_second', 0):,.0f}/s)  "
            f"late p50 {rep.get('lateness_p50')} p99 {rep.get('lateness_p99')} max {rep.get('lateness_max')}  "
            f"missing {rep.get('window_missing')} misplaced {rep.get('misplaced')} dup {rep.get('duplicate_ids', 0) + rep.get('duplicate_occurrence', 0)}  "
            f"cpu {cores:.2f} cores  rss {rss:.0f} MB  store {store_mb:.0f} MB"
        )
    elif mode == "sustain":
        cores, rss = cpu(work, rep.get("window_start_unix"), rep.get("window_end_unix"))
        rate = rep.get("received_per_second", {})
        out.append(
            f"{store:9} sustain  {ok}  {rep.get('schedules', 0):>9,} schedules  ingest {rep.get('ingest_per_second', 0):>7,}/s  "
            f"{rate.get('p50', 0):>6,}/s (want {rep.get('expected_per_second', 0):,.0f}, min {rate.get('min', 0):,})  "
            f"late p50 {rep.get('lateness_p50')} p99 {rep.get('lateness_p99')} max {rep.get('lateness_max')}  "
            f"missing {rep.get('window_missing')} dup {rep.get('duplicates')}  "
            f"cpu {cores:.2f} cores  rss max {max(rss, hwm):.0f} MB  store {store_mb:.0f} MB"
        )
    else:
        cores, rss = cpu(work)
        out.append(
            f"{store:9} peak     {ok}  {rep.get('peak', 0):>9,} at once  ingest {rep.get('ingest_per_second', 0):>7,}/s  "
            f"all delivered in {rep.get('peak_delivered_after')}  "
            f"late p50 {rep.get('lateness_p50')} p99 {rep.get('lateness_p99')} max {rep.get('lateness_max')}  "
            f"missing {rep.get('peak_missing')} dup {rep.get('peak_duplicates')}  "
            f"cpu {cores:.2f} cores (run avg)  rss max {max(rss, hwm):.0f} MB  store {store_mb:.0f} MB"
        )
print("\n".join(out))
