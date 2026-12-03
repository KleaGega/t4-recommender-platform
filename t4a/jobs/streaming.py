"""The streaming application (one SparkSession, several queries):

1. Kafka `clicks`  -> bronze.clicks          (raw, exactly-once via idempotent Delta writes)
2. Kafka `reviews` -> bronze.reviews_stream
3. Kafka `clicks`  -> gold.trending_items    (sliding windows on event time, watermark)
                   -> gold.trending_latest   (top-N per category of the latest window)
4. bronze.clicks / bronze.reviews_stream -> silver (t4a.jobs.silver flows, continuous)

Every bronze micro-batch is recorded in bronze._commits with its commit time, so the
end-to-end latency (produced -> committed in Delta) is measured per event.
"""
from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from t4a import config, tables
from t4a.jobs import silver
from t4a.schemas import CLICK_EVENT

COMMITS_SCHEMA = StructType([
    StructField("query", StringType()), StructField("batch_id", LongType()), StructField("rows", LongType()),
    StructField("started_at", TimestampType()), StructField("committed_at", TimestampType()),
])


def _kafka(spark: SparkSession, topic: str) -> DataFrame:
    s = config.load()["streaming"]
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", config.load()["kafka"]["bootstrap"])
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .option("maxOffsetsPerTrigger", s["max_offsets_per_trigger"])
            .load())


def start_bronze(spark: SparkSession, topic: str, table: str):
    query_name = f"bronze_{topic}"

    def write_batch(batch: DataFrame, batch_id: int) -> None:
        started = datetime.now(timezone.utc).replace(tzinfo=None)
        batch = batch.persist()
        rows = batch.count()
        if rows:
            out = batch.withColumn("_ingest_ts", F.lit(started)).withColumn("ingest_date", F.to_date("_ingest_ts")) \
                       .withColumn("_batch_id", F.lit(batch_id).cast("long"))
            # txnAppId/txnVersion make the append idempotent if a batch is retried after a crash
            (out.write.format("delta").mode("append")
             .option("txnAppId", query_name).option("txnVersion", batch_id)
             .partitionBy("ingest_date").save(tables.path(table)))
            committed = datetime.now(timezone.utc).replace(tzinfo=None)
            (spark.createDataFrame([(query_name, batch_id, rows, started, committed)], COMMITS_SCHEMA)
             .write.format("delta").mode("append").save(tables.path("bronze.commits")))
            print(f"[stream] {query_name} batch={batch_id} rows={rows:,} "
                  f"commit={(committed - started).total_seconds():.1f}s", flush=True)
        batch.unpersist()

    raw = _kafka(spark, topic).select(
        F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"),
        "topic", "partition", "offset", F.col("timestamp").alias("kafka_ts"))
    return (raw.writeStream.queryName(query_name)
            .option("checkpointLocation", tables.checkpoint(query_name))
            .trigger(processingTime=f"{config.load()['streaming']['trigger_seconds']} seconds")
            .foreachBatch(write_batch).start())


def start_trending(spark: SparkSession):
    from delta.tables import DeltaTable

    s = config.load()["streaming"]
    events = (_kafka(spark, config.load()["kafka"]["topics"]["clicks"])
              .select(F.from_json(F.col("value").cast("string"), CLICK_EVENT).alias("e"))
              .select("e.*")
              .where(F.col("event_id").isNotNull() & F.col("parent_asin").isNotNull())
              .withColumn("event_ts", F.expr("timestamp_millis(event_ts_ms)")))

    agg = (events.withWatermark("event_ts", s["watermark"])
           .groupBy(F.window("event_ts", s["trending_window"], s["trending_slide"]), "parent_asin", "category")
           .agg(F.sum((F.col("event_type") == "view").cast("long")).alias("views"),
                F.sum((F.col("event_type") == "add_to_cart").cast("long")).alias("carts"),
                F.sum((F.col("event_type") == "purchase").cast("long")).alias("purchases"),
                F.sum((F.col("event_type") == "rec_click").cast("long")).alias("rec_clicks"),
                F.approx_count_distinct("user_id").alias("users"))
           .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                   "parent_asin", "category", "views", "carts", "purchases", "rec_clicks", "users",
                   (F.col("views") + 2 * F.col("rec_clicks") + 3 * F.col("carts") + 5 * F.col("purchases"))
                   .cast("double").alias("score")))

    def upsert(batch: DataFrame, batch_id: int) -> None:
        batch = batch.withColumn("updated_at", F.current_timestamp())
        if not tables.exists(spark, "gold.trending_items"):
            batch.write.format("delta").save(tables.path("gold.trending_items"))
        else:
            (DeltaTable.forPath(spark, tables.path("gold.trending_items")).alias("t")
             .merge(batch.alias("s"), "t.window_start = s.window_start AND t.parent_asin = s.parent_asin")
             .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
        _refresh_latest(spark, s["trending_top_n"])
        if batch_id % 100 == 0:
            DeltaTable.forPath(spark, tables.path("gold.trending_items")).delete(
                F.col("window_end") < F.expr(f"current_timestamp() - INTERVAL {s['trending_retention_days']} DAYS"))

    return (agg.writeStream.queryName("gold_trending").outputMode("update")
            .option("checkpointLocation", tables.checkpoint("gold_trending"))
            .trigger(processingTime=f"{s['trigger_seconds']} seconds")
            .foreachBatch(upsert).start())


def _refresh_latest(spark: SparkSession, top_n: int) -> None:
    """Top-N items per category in the most recent window that has already ended.
    Sliding windows that contain "now" end in the future and are still incomplete."""
    from pyspark.sql import Window

    t = tables.read(spark, "gold.trending_items")
    latest_end = t.where(F.col("window_end") <= F.current_timestamp()).agg(F.max("window_end")).collect()[0][0]
    if latest_end is None:
        return
    w = Window.partitionBy("category").orderBy(F.col("score").desc(), F.col("parent_asin"))
    top = (t.where(F.col("window_end") == F.lit(latest_end))
           .withColumn("rank", F.row_number().over(w)).where(F.col("rank") <= top_n)
           .withColumn("refreshed_at", F.current_timestamp()))
    top.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(tables.path("gold.trending_latest"))


def run(spark: SparkSession, with_silver: bool = True) -> None:
    topics = config.load()["kafka"]["topics"]
    if not tables.exists(spark, "bronze.commits"):
        spark.createDataFrame([], COMMITS_SCHEMA).write.format("delta").save(tables.path("bronze.commits"))
    start_bronze(spark, topics["clicks"], "bronze.clicks")
    start_bronze(spark, topics["reviews"], "bronze.reviews_stream")
    start_trending(spark)
    print("[stream] bronze + trending queries started", flush=True)

    pending = {"silver_events": "bronze.clicks", "silver_reviews_stream": "bronze.reviews_stream"} \
        if with_silver else {}
    while True:
        for flow, source in list(pending.items()):
            if tables.exists(spark, source):   # silver needs its bronze table to exist
                silver.start_flow(spark, flow, continuous=True)
                print(f"[stream] {flow} started", flush=True)
                del pending[flow]
        # raises StreamingQueryException as soon as any query fails, so Docker restarts us
        if spark.streams.awaitAnyTermination(15):
            spark.streams.resetTerminated()
            if not spark.streams.active:
                return


def main(args) -> None:
    from t4a.spark import get_spark

    spark = get_spark("t4a-streaming", conf={"spark.sql.streaming.stateStore.stateSchemaCheck": "true"})
    run(spark, with_silver=not args.no_silver)
