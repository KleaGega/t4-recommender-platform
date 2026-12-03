"""Batch ingestion of the raw Amazon Reviews 2023 files into bronze Delta tables.

Bronze keeps every raw field (unparseable lines included, in `_corrupt_record`) and adds
ingestion metadata. Files already ingested are skipped, so the job is incremental and can be
rerun safely after new files are downloaded.
"""
from __future__ import annotations

import uuid
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from t4a import config, metrics, tables
from t4a.schemas import CORRUPT, ITEM_RAW, REVIEW_RAW, with_corrupt

KINDS = {"reviews": ("bronze.reviews", REVIEW_RAW), "meta": ("bronze.items", ITEM_RAW)}


def _ingested_files(spark: SparkSession, table: str) -> set[str]:
    if not tables.exists(spark, table):
        return set()
    return {r[0] for r in tables.read(spark, table).select("_source_file").distinct().collect()}


def ingest(spark: SparkSession, categories: list[str] | None = None) -> None:
    raw = Path(config.path("raw"))
    categories = categories or config.load()["categories"]
    batch_id = uuid.uuid4().hex[:12]

    for kind, (table, schema) in KINDS.items():
        done = _ingested_files(spark, table)
        for category in categories:
            files = sorted(str(p) for p in (raw / category / kind).glob("*.jsonl.gz"))
            todo = [f for f in files if f not in done]
            if not files:
                print(f"[bronze] no {kind} files for {category} under {raw / category / kind} (run download first)")
                continue
            if not todo:
                print(f"[bronze] {table} {category}: all {len(files)} files already ingested")
                continue
            with metrics.track("bronze_batch", table=table, category=category, files=len(todo)) as m:
                df = (spark.read.schema(with_corrupt(schema))
                      .option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", CORRUPT)
                      .json(todo)
                      .withColumn("category", F.lit(category))
                      .withColumn("_source_file", F.input_file_name())
                      .withColumn("_ingest_ts", F.current_timestamp())
                      .withColumn("_batch_id", F.lit(batch_id)))
                # input_file_name() returns a URI; store the plain path used for the skip logic
                df = df.withColumn("_source_file", F.regexp_replace("_source_file", "^file:(//)?", ""))
                tables.write(df, table, mode="append")
                m["rows_out"] = spark.read.format("delta").load(tables.path(table)) \
                    .filter(F.col("_batch_id") == batch_id).filter(F.col("category") == category).count()


def main(args) -> None:
    from t4a.spark import get_spark

    spark = get_spark("t4a-bronze")
    ingest(spark, args.categories.split(",") if args.categories else None)
