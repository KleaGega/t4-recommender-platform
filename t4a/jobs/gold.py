"""Silver -> gold: stable integer ids, the unified interaction table and the item table.

gold.interactions is the single source for model training (T4-B): reviews (explicit
ratings) and simulated click-stream events (implicit feedback) in one schema, with
integer ids for Spark ALS that never change between runs (append-only id maps).
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from t4a import config, metrics, tables


def update_id_map(spark: SparkSession, table: str, ids: DataFrame, id_col: str, idx_col: str) -> DataFrame:
    """Append-only id map: existing ids keep their index, new ids get max+1, max+2, ..."""
    ids = ids.select(id_col).where(F.col(id_col).isNotNull()).distinct()
    if tables.exists(spark, table):
        existing = tables.read(spark, table)
        offset = existing.agg(F.max(idx_col)).collect()[0][0]
        offset = -1 if offset is None else offset
        new = ids.join(existing.select(id_col), id_col, "left_anti")
    else:
        offset, new = -1, ids
    new = new.withColumn(idx_col, (F.row_number().over(Window.orderBy(id_col)) + F.lit(offset)).cast("int")) \
             .withColumn("first_seen_at", F.current_timestamp())
    n_new = new.count()
    if n_new:
        tables.write(new, table, mode="append")
    print(f"[gold] {table}: {n_new:,} new ids")
    return tables.read(spark, table)


def build_interactions(spark: SparkSession) -> DataFrame:
    weights = config.load()["interactions"]["weights"]
    reviews = tables.read(spark, "silver.reviews").select(
        F.concat(F.lit("r_"), F.substring("review_id", 1, 32)).alias("interaction_id"),
        "user_id", "parent_asin",
        F.lit("review").alias("event_type"),
        F.col("rating"),
        F.col("rating").alias("weight"),
        F.col("review_ts").alias("event_ts"),
        "category", "source",
        F.lit("organic").alias("channel"),
        F.lit(None).cast("string").alias("variant"),
        F.col("_ingest_ts").alias("ingested_at"),
    )
    parts = [reviews]
    if tables.exists(spark, "silver.events"):
        weight = F.coalesce(*[F.when(F.col("event_type") == k, F.lit(float(v))) for k, v in weights.items()],
                            F.lit(1.0))
        parts.append(tables.read(spark, "silver.events").select(
            F.concat(F.lit("e_"), "event_id").alias("interaction_id"),
            "user_id", "parent_asin", "event_type",
            F.lit(None).cast("double").alias("rating"),
            weight.alias("weight"),
            "event_ts", "category",
            F.lit("clickstream").alias("source"),
            F.coalesce("channel", F.lit("organic")).alias("channel"),
            "variant",
            F.col("_ingest_ts").alias("ingested_at"),
        ))
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out.withColumn("event_date", F.to_date("event_ts"))


def build_items(spark: SparkSession, items_map: DataFrame) -> DataFrame:
    """Item catalogue for content-based models. average_rating/rating_number are a crawl-time
    snapshot (2023) and therefore renamed meta_*: they must not be used as point-in-time features."""
    items = tables.read(spark, "silver.items")
    return items.join(items_map.select("parent_asin", "item_idx"), "parent_asin", "left").select(
        "parent_asin", "item_idx", "category", "main_category", "title", "store", "price", "categories",
        "features_text", "description_text",
        F.col("average_rating").alias("meta_average_rating"),
        F.col("rating_number").alias("meta_rating_number"),
        F.col("_ingest_ts").alias("updated_at"),
    )


def run(spark: SparkSession) -> None:
    with metrics.track("gold_interactions") as m:
        inter = build_interactions(spark)
        users = update_id_map(spark, "gold.id_map_users", inter, "user_id", "user_idx")
        item_ids = inter.select("parent_asin").unionByName(tables.read(spark, "silver.items").select("parent_asin"))
        items_map = update_id_map(spark, "gold.id_map_items", item_ids, "parent_asin", "item_idx")
        out = (inter.join(users.select("user_id", "user_idx"), "user_id", "left")
               .join(items_map.select("parent_asin", "item_idx"), "parent_asin", "left")
               .select("interaction_id", "user_id", "parent_asin", "user_idx", "item_idx", "event_type", "rating",
                       "weight", "event_ts", "event_date", "category", "source", "channel", "variant", "ingested_at"))
        tables.write(out, "gold.interactions")
        m["rows_out"] = tables.read(spark, "gold.interactions").count()
        m["users"] = users.count()
        m["items"] = items_map.count()

    with metrics.track("gold_items") as m:
        tables.write(build_items(spark, items_map), "gold.items")
        m["rows_out"] = tables.read(spark, "gold.items").count()


def main(args) -> None:
    from t4a.spark import get_spark

    run(get_spark("t4a-gold"))
