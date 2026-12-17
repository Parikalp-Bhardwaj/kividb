#!/usr/bin/env python3
"""Summarizes tierpoc-iso JSON lines: one row per (page cache, cell), with
the median and range over repetitions. Usage: iso-summary.py runs.jsonl..."""
import json
import statistics
import sys
from collections import defaultdict

cells = defaultdict(list)
loads = []
for path in sys.argv[1:]:
    for line in open(path):
        line = line.strip()
        if not line.startswith("{"):
            continue
        d = json.loads(line)
        if d["kind"] == "load":
            loads.append(d)
        else:
            cells[("nocache" if d["nocache"] else "cache", d["spec"])].append(d)


def us(ns):
    return f"{ns / 1000:.1f}"


def med(vals, fmt=str):
    if not vals:
        return "-"
    m = statistics.median(vals)
    if len(vals) == 1:
        return fmt(m)
    return f"{fmt(m)} [{fmt(min(vals))}-{fmt(max(vals))}]"


cols = [
    ("hot kops/s", lambda d: d["hot_get"]["per_sec"] / 1000, lambda v: f"{v:.0f}"),
    ("hot p50 us", lambda d: d["hot_get"]["p50_ns"], us),
    ("hot p99 us", lambda d: d["hot_get"]["p99_ns"], us),
    ("hot p99.9 us", lambda d: d["hot_get"]["p999_ns"], us),
    ("hot max ms", lambda d: d["hot_get"]["max_ns"] / 1e6, lambda v: f"{v:.1f}"),
    ("cold disk/s", lambda d: d["cold_get_disk"]["per_sec"], lambda v: f"{v:.0f}"),
    ("cold p50 us", lambda d: d["cold_get_disk"]["p50_ns"], us),
    ("cold p99 us", lambda d: d["cold_get_disk"]["p99_ns"], us),
    ("busy", lambda d: d["cold_replies"]["busy"], lambda v: f"{v:.0f}"),
    ("parked max", lambda d: d["parked"]["peak"], lambda v: f"{v:.0f}"),
    ("I/O reads/s", lambda d: d["io"]["reads"] / d["secs"], lambda v: f"{v:.0f}"),
]

print(f"loads: {len(loads)}")
for l in loads:
    print(
        f"  nocache={l['nocache']} keys={l['keys']} hot={l['hot_keys']} secs={l['secs']} "
        f"segment_bytes={l['segment_bytes']} ubc_resident={l['ubc_resident_pages']}/{l['segment_pages']} pages"
    )
bad = [d for v in cells.values() for d in v if not d["ok"]]
print(f"cells: {sum(len(v) for v in cells.values())}, not ok: {len(bad)}")
for d in bad:
    print(f"  NOT OK: n={d['n']} {d['spec']} cold_replies={d['cold_replies']} leaks={d['leaks']} idle={d['idle']}")
print()
print("| cache | cell | reps | " + " | ".join(c[0] for c in cols) + " |")
print("|" + "---|" * (len(cols) + 3))
for (cache, spec), runs in sorted(cells.items()):
    row = [med([f(d) for d in runs], fmt) for _, f, fmt in cols]
    print(f"| {cache} | `{spec}` | {len(runs)} | " + " | ".join(row) + " |")
ubc = [(k[0], d["ubc"]["after"]) for k, v in cells.items() for d in v]
for cache in ("cache", "nocache"):
    fr = [a[0] / a[1] for c, a in ubc if c == cache and a[1]]
    if fr:
        print(f"\n{cache}: segment pages resident in the UBC after a cell (mincore): median {statistics.median(fr):.1%}, max {max(fr):.1%}")
