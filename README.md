# Large-Scale Streaming Feature Pipeline

Distributed event-processing pipeline that turns a raw stream of simulated user
interaction events (impressions, clicks, watches, likes) into **ML-ready
per-video features**, end to end:

```
producer (Python) ──► Kafka / Redpanda ──► C++ consumer ──► feature shards (JSONL)
                                             │                    │
                                             │                    ▼
                                   dedup + event-time      PySpark batch job
                                   windowed aggregation    ──► training Parquet
```

Everything runs locally with no manual data download: the producer *generates*
the event stream (seeded, reproducible), including deliberate duplicates
(at-least-once delivery) and malformed records.

## Highlights

- **C++17 consumer** (librdkafka) with:
  - event-time **tumbling windows** + **watermark**-based window closing
  - **allowed lateness**: late events are counted and dropped instead of
    corrupting already-emitted windows
  - **LRU dedup** on `event_id` (at-least-once → effectively-once counters)
  - throughput + end-to-end latency (p50/p95/p99) reporting
- **Replay mode** (`--replay events.jsonl`): the same binary runs without any
  broker, which is also how CI exercises the full path.
- **PySpark batch layer** producing a supervised training dataset
  (trailing-window features → next-window CTR label, no leakage).
- Unit-tested core (window semantics, watermark, lateness, dedup, parsing).

## Quick start (no broker needed)

```bash
# deps: cmake, g++, nlohmann-json3-dev, librdkafka-dev (optional)
cmake -S cpp -B cpp/build -DCMAKE_BUILD_TYPE=Release && cmake --build cpp/build -j

python3 producer/produce_events.py --events 1000000 --out data/events.jsonl
cpp/build/feature_consumer --replay data/events.jsonl --out features.jsonl
```

## Full streaming mode (Kafka API via Redpanda)

```bash
docker compose up -d
pip install confluent-kafka
python3 producer/produce_events.py --events 1000000 \
    --brokers localhost:9092 --topic events --rate 50000 &
cpp/build/feature_consumer --brokers localhost:9092 --topic events \
    --group fc1 --out features.jsonl
```

In broker mode the consumer reports true end-to-end latency
(consume time − produce time) percentiles at shutdown.

## Batch layer (PySpark)

```bash
pip install pyspark
spark-submit spark/build_training_dataset.py \
    --features features.jsonl --out data/training_parquet --trailing 6
```

## Benchmark

```bash
bench/run_benchmark.sh    # replays 100k → 5M events, prints a Markdown table
```

Single-core replay throughput on a modest VM is in the hundreds of thousands
of events/s; run the script on your machine and paste the produced table here.

## Layout

```
cpp/src/event.hpp        JSON event schema + tolerant parsing
cpp/src/dedup.hpp        bounded LRU dedup set
cpp/src/aggregator.hpp   event-time windows, watermark, lateness
cpp/src/main.cpp         Kafka/replay driver, metrics
cpp/tests/               unit tests (ctest)
producer/                seeded event generator (file or Kafka)
spark/                   PySpark training-dataset builder
bench/                   benchmark runner + result summarizer
```

## Design notes

- **Why event time + watermark?** Wall-clock windows shift under backpressure
  and replay; event-time semantics make the features identical whether the
  stream is consumed live or replayed, which is what makes training data
  reproducible.
- **Why dedup before aggregation?** Kafka's delivery guarantee is
  at-least-once; without idempotent counting, CTR-style features are biased
  upward exactly when the system is under stress (retries).
- **Failure recovery:** consumer offsets are committed by the broker
  (consumer groups); the batch layer is idempotent (overwrite-partition
  Parquet writes).
