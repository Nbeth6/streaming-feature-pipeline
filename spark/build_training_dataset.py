#!/usr/bin/env python3
"""Batch layer: turn the consumer's per-window feature shards into an
ML-ready training dataset with PySpark.

Reads the JSONL feature rows emitted by `feature_consumer`, then

  1. computes trailing-window features per video (rolling CTR, watch time,
     distinct-user momentum over the previous N windows), and
  2. joins them with the *next* window's engagement to form a supervised
     target (predict next-window CTR from trailing features),

writing the result as partitioned Parquet.

Usage:
    spark-submit spark/build_training_dataset.py \
        --features features.jsonl --out data/training_parquet --trailing 6
"""
import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--features", required=True, help="JSONL from feature_consumer")
    p.add_argument("--out", required=True, help="output Parquet directory")
    p.add_argument("--trailing", type=int, default=6,
                   help="number of trailing windows used as input features")
    args = p.parse_args()

    spark = (SparkSession.builder.appName("build_training_dataset")
             .config("spark.sql.shuffle.partitions", "64").getOrCreate())

    df = spark.read.json(args.features)

    w = Window.partitionBy("video_id").orderBy("window_start_ms")
    trail = w.rowsBetween(-args.trailing, -1)

    feats = (
        df.withColumn("trail_impressions", F.sum("impressions").over(trail))
          .withColumn("trail_clicks", F.sum("clicks").over(trail))
          .withColumn("trail_watch_ms", F.sum("watch_ms_sum").over(trail))
          .withColumn("trail_distinct_users", F.avg("distinct_users").over(trail))
          .withColumn("trail_ctr",
                      F.when(F.col("trail_impressions") > 0,
                             F.col("trail_clicks") / F.col("trail_impressions"))
                       .otherwise(F.lit(0.0)))
          # supervised target: engagement in the *current* window, predicted
          # from trailing-window features only (no leakage).
          .withColumn("label_ctr", F.col("ctr"))
          .withColumn("label_watch_ms", F.col("watch_ms_sum"))
          .where(F.col("trail_impressions").isNotNull())
    )

    cols = ["video_id", "window_start_ms",
            "trail_impressions", "trail_clicks", "trail_ctr",
            "trail_watch_ms", "trail_distinct_users",
            "label_ctr", "label_watch_ms"]

    (feats.select(*cols)
          .repartition(16, "video_id")
          .write.mode("overwrite")
          .partitionBy()
          .parquet(args.out))

    n = spark.read.parquet(args.out).count()
    print(f"wrote {n} training rows to {args.out}")
    spark.stop()


if __name__ == "__main__":
    main()
