"""Prepares the review replay: raw reviews from time.stream_start on, sorted by event time.

The replay producer (t4a.sim.review_replay) streams this Parquet file into Kafka in timestamp
order, so the newest part of the data set arrives as a stream instead of a batch file.
"""
from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from t4a import config, metrics, tables
from t4a.schemas import REVIEW_RAW


def run(spark: SparkSession) -> None:
    start = config.load()["time"]["stream_start"]
    start_ms = int(datetime.fromisoformat(start).replace(tzinfo=timezone.utc).timestamp() * 1000)
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    with metrics.track("replay_prep", stream_start=start) as m:
        df = (tables.read(spark, "bronze.reviews")
              .where(F.col("_corrupt_record").isNull() & F.col("timestamp").between(start_ms, now_ms))
              .select(*[f.name for f in REVIEW_RAW.fields], "category")
              .orderBy("timestamp"))
        df.write.mode("overwrite").parquet(tables.export_path("replay"))
        m["rows_out"] = spark.read.parquet(tables.export_path("replay")).count()


def main(args) -> None:
    from t4a.spark import get_spark

    run(get_spark("t4a-replay-prep"))
