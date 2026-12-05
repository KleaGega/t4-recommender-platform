"""Bronze -> silver: typing, quality rules, quarantine, deduplication and idempotent MERGE.

Every silver flow reads its bronze table as a Delta *stream* with a checkpoint, so it only
processes new bronze data (incremental, exactly-once). In batch mode it runs with
`availableNow` and stops; in continuous mode (inside the streaming app) it keeps running.

  bronze.items          -> silver.items     (key parent_asin)
  bronze.reviews        -> silver.reviews   (key review_id, history before time.stream_start)
  bronze.reviews_stream -> silver.reviews   (key review_id, replayed reviews from Kafka)
  bronze.clicks         -> silver.events    (key event_id, simulated click-stream)
"""
from __future__ import annotations

import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from t4a import config, metrics, tables
from t4a.quality import EVENT_RULES, ITEM_RULES, REVIEW_RULES, QualityRun
from t4a.schemas import CLICK_EVENT, CORRUPT, REVIEW_MESSAGE, with_corrupt

JSON_OPTS = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT}


def upsert(spark: SparkSession, df: DataFrame, table: str, keys: list[str], newer: str = "_ingest_ts") -> None:
    """Insert new keys, update existing keys only with newer data (idempotent on replays)."""
    from delta.tables import DeltaTable

    if not tables.exists(spark, table):
        tables.write(df, table, mode="append")
        return
    parts = config.layout(table).get("partition_by", [])
    cond = " AND ".join(f"t.{k} <=> s.{k}" for k in dict.fromkeys(keys + parts))
    (DeltaTable.forPath(spark, tables.path(table)).alias("t")
     .merge(df.alias("s"), cond)
     .whenMatchedUpdateAll(condition=f"s.{newer} > t.{newer}")
     .whenNotMatchedInsertAll()
     .execute())


def with_catalog_flag(spark: SparkSession, df: DataFrame) -> DataFrame:
    if not tables.exists(spark, "silver.items"):
        return df.withColumn("in_catalog", F.lit(False))
    ids = tables.read(spark, "silver.items").select("parent_asin").distinct().withColumn("in_catalog", F.lit(True))
    return df.join(F.broadcast(ids), "parent_asin", "left").fillna({"in_catalog": False})


# ---------------------------------------------------------------- transformations

def items_typed(df: DataFrame) -> DataFrame:
    return df.select(
        F.trim("parent_asin").alias("parent_asin"),
        F.trim("title").alias("title"),
        "main_category", "store",
        F.col("price").alias("price_raw"),
        F.expr("try_cast(regexp_replace(trim(price), '[$,]', '') AS DOUBLE)").alias("price"),
        "average_rating", "rating_number", "categories",
        F.concat_ws(" ", "features").alias("features_text"),
        F.concat_ws(" ", "description").alias("description_text"),
        "details", "category", "_ingest_ts", CORRUPT,
    )


def reviews_typed(df: DataFrame, source: str) -> DataFrame:
    """Raw review columns -> silver review columns. review_id is a content hash, so the same
    review arriving twice (batch file re-ingested, Kafka redelivery) gets the same key."""
    return df.select(
        F.sha2(F.concat_ws("|", "user_id", "parent_asin", F.col("timestamp").cast("string")), 256).alias("review_id"),
        F.trim("user_id").alias("user_id"),
        F.trim("parent_asin").alias("parent_asin"),
        "asin", "rating", "title", "text",
        F.col("helpful_vote").cast("int").alias("helpful_vote"),
        "verified_purchase",
        F.expr("timestamp_millis(timestamp)").alias("review_ts"),
        "category",
        F.lit(source).alias("source"),
        "_ingest_ts", CORRUPT,
    )


def events_typed(bronze: DataFrame) -> DataFrame:
    p = bronze.select(F.from_json("value", with_corrupt(CLICK_EVENT), JSON_OPTS).alias("p"), "kafka_ts", "_ingest_ts")
    return p.select(
        "p.event_id", "p.session_id", "p.user_id", "p.parent_asin", "p.category", "p.event_type",
        F.expr("timestamp_millis(p.event_ts_ms)").alias("event_ts"),
        F.expr("timestamp_millis(p.produced_at_ms)").alias("produced_at"),
        "p.price", "p.channel", "p.variant", "p.request_id", "p.run_id",
        "kafka_ts", "_ingest_ts",
    )


# ---------------------------------------------------------------- foreachBatch handlers

def _items_handler(spark: SparkSession, run_id: str):
    def handle(batch: DataFrame, batch_id: int) -> None:
        clean = QualityRun(spark, "silver.items", ITEM_RULES, run_id).apply(
            items_typed(batch), batch_id, dedupe_key="parent_asin", newest_first="_ingest_ts")
        upsert(spark, clean.drop(CORRUPT), "silver.items", ["parent_asin"])
        clean.unpersist()
    return handle


def _reviews_handler(spark: SparkSession, run_id: str, source: str):
    stream_start = config.load()["time"]["stream_start"]

    def handle(batch: DataFrame, batch_id: int) -> None:
        if source == "stream":
            raw = batch.select(F.from_json("value", with_corrupt(REVIEW_MESSAGE), JSON_OPTS).alias("p"), "_ingest_ts") \
                       .select("p.*", "_ingest_ts")
        else:
            raw = batch
        typed = reviews_typed(raw, "reviews_" + source)
        if source == "batch" and stream_start:
            # history only; later reviews arrive through the Kafka replay. Timestamps in the
            # future stay here so that rule r05 quarantines them.
            ts = F.col("review_ts")
            typed = typed.filter(ts.isNull() | (ts < F.lit(stream_start).cast("timestamp"))
                                 | (ts > F.expr("current_timestamp() + INTERVAL 1 DAY")))
        typed = with_catalog_flag(spark, typed)
        clean = QualityRun(spark, "silver.reviews", REVIEW_RULES, run_id).apply(
            typed, batch_id, dedupe_key="review_id", newest_first="_ingest_ts")
        upsert(spark, clean.drop(CORRUPT).withColumn("review_date", F.to_date("review_ts")),
               "silver.reviews", ["review_id"])
        clean.unpersist()
    return handle


def _events_handler(spark: SparkSession, run_id: str):
    def handle(batch: DataFrame, batch_id: int) -> None:
        typed = with_catalog_flag(spark, events_typed(batch))
        clean = QualityRun(spark, "silver.events", EVENT_RULES, run_id).apply(
            typed, batch_id, dedupe_key="event_id", newest_first="_ingest_ts")
        upsert(spark, clean.withColumn("event_date", F.to_date("event_ts")), "silver.events", ["event_id"])
        clean.unpersist()
    return handle


# ---------------------------------------------------------------- flows

FLOWS = {
    # name: (bronze source, handler factory, group)
    "silver_items": ("bronze.items", lambda s, r: _items_handler(s, r), "batch"),
    "silver_reviews_batch": ("bronze.reviews", lambda s, r: _reviews_handler(s, r, "batch"), "batch"),
    "silver_reviews_stream": ("bronze.reviews_stream", lambda s, r: _reviews_handler(s, r, "stream"), "stream"),
    "silver_events": ("bronze.clicks", lambda s, r: _events_handler(s, r), "stream"),
}


def start_flow(spark: SparkSession, name: str, continuous: bool = False, run_id: str | None = None):
    source, factory, _ = FLOWS[name]
    run_id = run_id or uuid.uuid4().hex[:12]
    max_files = config.load()["streaming"].get("silver_max_files_per_trigger", 200)
    writer = (spark.readStream.format("delta").option("maxFilesPerTrigger", max_files).load(tables.path(source))
              .writeStream.queryName(name)
              .option("checkpointLocation", tables.checkpoint(name))
              .foreachBatch(factory(spark, run_id)))
    if continuous:
        writer = writer.trigger(processingTime=f"{config.load()['streaming']['silver_trigger_seconds']} seconds")
    else:
        writer = writer.trigger(availableNow=True)
    return writer.start()


def run(spark: SparkSession, groups: list[str]) -> None:
    for name, (source, _, group) in FLOWS.items():   # items first: reviews use the catalog
        if group not in groups:
            continue
        if not tables.exists(spark, source):
            print(f"[silver] skip {name}: {source} does not exist yet")
            continue
        target = "silver.items" if name == "silver_items" else "silver.events" if name == "silver_events" \
            else "silver.reviews"
        before = tables.read(spark, target).count() if tables.exists(spark, target) else 0
        with metrics.track(name, source=source, target=target) as m:
            start_flow(spark, name).awaitTermination()
            m["rows_before"] = before
            m["rows_after"] = tables.read(spark, target).count()


def main(args) -> None:
    from t4a.spark import get_spark

    spark = get_spark("t4a-silver")
    groups = ["batch", "stream"] if args.sources == "all" else [args.sources]
    run(spark, groups)
