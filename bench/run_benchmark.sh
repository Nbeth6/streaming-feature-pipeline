#!/usr/bin/env bash
# Throughput/latency benchmark: replay mode (pure processing throughput) at
# increasing event counts, then optional Kafka mode if a broker is up.
set -euo pipefail
cd "$(dirname "$0")/.."
BIN=cpp/build/feature_consumer
[ -x "$BIN" ] || { echo "build first: cmake -S cpp -B cpp/build && cmake --build cpp/build -j"; exit 1; }

mkdir -p bench/results data
for N in 100000 500000 1000000 5000000; do
  f=data/events_${N}.jsonl
  [ -f "$f" ] || python3 producer/produce_events.py --events "$N" --out "$f"
  echo "== replay $N events =="
  "$BIN" --replay "$f" --out /tmp/features_${N}.jsonl --report-every 1000000 \
      2> bench/results/replay_${N}.log
  tail -3 bench/results/replay_${N}.log
done
python3 bench/summarize.py bench/results
