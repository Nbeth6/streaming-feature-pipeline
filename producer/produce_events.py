#!/usr/bin/env python3
"""Simulated user-interaction event producer.

Generates a realistic-looking stream of watch/click/impression/like events
(Zipf-distributed video popularity, per-user sessions, duplicates and
malformed records injected on purpose) and either:

  * writes it to a JSONL file (replay mode, no broker needed):
      python produce_events.py --events 1000000 --out events.jsonl
  * publishes it to a Kafka topic at a target rate:
      python produce_events.py --events 1000000 --brokers localhost:9092 \
          --topic events --rate 50000

The generator is seeded and fully deterministic for a given argument set, so
benchmark runs are reproducible.
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import time
import uuid


def zipf_video(rng: random.Random, n_videos: int, alpha: float) -> str:
    # Rejection-free approximate Zipf via inverse CDF on a precomputed table
    # is overkill here; random.paretovariate gives the right head/tail shape.
    rank = min(int(rng.paretovariate(alpha)), n_videos)
    return f"v{rank:07d}"


def gen_events(args):
    rng = random.Random(args.seed)
    t = args.start_ts_ms
    for i in range(args.events):
        t += max(0, int(rng.expovariate(1.0 / max(args.mean_gap_ms, 1e-9))))
        user = f"u{rng.randint(1, args.users):06d}"
        video = zipf_video(rng, args.videos, args.zipf_alpha)
        r = rng.random()
        if r < 0.55:
            etype, extra = "impression", {}
        elif r < 0.75:
            etype, extra = "click", {}
        elif r < 0.95:
            etype, extra = "watch", {"watch_ms": int(rng.lognormvariate(9.5, 1.0))}
        else:
            etype, extra = "like", {}
        ev = {
            "event_id": str(uuid.UUID(int=rng.getrandbits(128))),
            "ts_ms": t,
            "user_id": user,
            "video_id": video,
            "event_type": etype,
            **extra,
        }
        yield ev
        # At-least-once semantics: re-deliver ~1% of events (same event_id).
        if rng.random() < args.dup_rate:
            yield ev
        # ~0.1% malformed lines to exercise consumer robustness.
        if rng.random() < args.malformed_rate:
            yield None


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--events", type=int, default=1_000_000)
    p.add_argument("--users", type=int, default=50_000)
    p.add_argument("--videos", type=int, default=200_000)
    p.add_argument("--zipf-alpha", type=float, default=1.1)
    p.add_argument("--mean-gap-ms", type=float, default=0.2,
                   help="mean event-time gap between events (controls event-time density)")
    p.add_argument("--start-ts-ms", type=int, default=1_700_000_000_000)
    p.add_argument("--dup-rate", type=float, default=0.01)
    p.add_argument("--malformed-rate", type=float, default=0.001)
    p.add_argument("--seed", type=int, default=13)
    p.add_argument("--out", type=str, help="write JSONL to this file (replay mode)")
    p.add_argument("--brokers", type=str, help="Kafka bootstrap servers")
    p.add_argument("--topic", type=str, default="events")
    p.add_argument("--rate", type=int, default=0,
                   help="target publish rate in events/s (0 = unthrottled)")
    args = p.parse_args()

    if not args.out and not args.brokers:
        p.error("need --out FILE or --brokers HOST:PORT")

    if args.out:
        n = 0
        with open(args.out, "w") as f:
            for ev in gen_events(args):
                f.write("{not json\n" if ev is None else json.dumps(ev) + "\n")
                n += 1
        print(f"wrote {n} lines to {args.out}", file=sys.stderr)
        return

    from confluent_kafka import Producer  # optional dep, only for broker mode

    prod = Producer({"bootstrap.servers": args.brokers, "linger.ms": 5,
                     "batch.num.messages": 10_000})
    sent, t0, next_report = 0, time.time(), 100_000
    for ev in gen_events(args):
        payload = "{not json" if ev is None else json.dumps(ev)
        # Stamp broker-mode events with the real wall clock so the consumer's
        # end-to-end latency measurement is meaningful.
        if ev is not None:
            ev["ts_ms"] = int(time.time() * 1000)
            payload = json.dumps(ev)
        while True:
            try:
                prod.produce(args.topic, payload.encode())
                break
            except BufferError:
                prod.poll(0.1)
        sent += 1
        if args.rate and sent % 1000 == 0:
            expected = t0 + sent / args.rate
            delay = expected - time.time()
            if delay > 0:
                time.sleep(delay)
        if sent >= next_report:
            rate = sent / max(time.time() - t0, 1e-9)
            print(f"[producer] sent={sent} rate={rate:,.0f} ev/s", file=sys.stderr)
            next_report += 100_000
        prod.poll(0)
    prod.flush()
    print(f"[producer] done: {sent} events in {time.time() - t0:.1f}s", file=sys.stderr)


if __name__ == "__main__":
    main()
