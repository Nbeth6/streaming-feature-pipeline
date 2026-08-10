#!/usr/bin/env python3
"""Collect benchmark logs into a Markdown table (pasted into the README)."""
import pathlib
import re
import sys

results = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else "bench/results")
rows = []
for log in sorted(results.glob("replay_*.log")):
    text = log.read_text()
    m = re.search(r"consumed=(\d+).*?wall_s=([\d.]+) throughput_ev_s=(\d+)", text, re.S)
    if m:
        rows.append((int(m.group(1)), float(m.group(2)), int(m.group(3))))

print("| events | wall time (s) | throughput (ev/s) |")
print("|---|---|---|")
for consumed, wall, thr in sorted(rows):
    print(f"| {consumed:,} | {wall:.2f} | {thr:,} |")
