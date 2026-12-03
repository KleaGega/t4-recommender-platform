"""User and item feature snapshots in event time.

gold.user_features has one row per (user_id, feature_date) for every day on which the user
was active. The row holds cumulative aggregates over ALL interactions with
event_date <= feature_date, so it is valid for any label strictly after feature_date.
gold.item_features is the same per parent_asin. Rows exist only on active days, which keeps
the tables at most as large as gold.interactions while allowing an exact as-of lookup.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from t4a import config, metrics, tables


def _is(event_type: str):
    return (F.col("event_type") == event_type).cast("long")


def snapshots(inter: DataFrame, key: str, other: str, categories: list[str] | None = None) -> DataFrame:
    """Cumulative daily snapshots of `key` (user or item); `other` is counted as distinct."""
    categories = categories or []
    daily = inter.groupBy(key, "event_date").agg(
        F.count(F.lit(1)).alias("d_events"),
        F.sum(_is("review")).alias("d_reviews"),
        F.sum(_is("view")).alias("d_views"),
        F.sum(_is("add_to_cart")).alias("d_carts"),
        F.sum(_is("purchase")).alias("d_purchases"),
        F.sum(_is("rec_click")).alias("d_rec_clicks"),
        F.count("rating").alias("d_ratings"),
        F.coalesce(F.sum("rating"), F.lit(0.0)).alias("d_rating_sum"),
        F.sum("weight").alias("d_weight"),
        F.min("event_ts").alias("d_first_ts"),
        F.max("event_ts").alias("d_last_ts"),
        *[F.sum((F.col("category") == c).cast("long")).alias(f"d_cat_{config.category_column(c)}")
          for c in categories],
    )
    # distinct counterparts: count a (key, other) pair only on the day it first appears
    first_pairs = (inter.groupBy(key, other).agg(F.min("event_date").alias("event_date"))
                   .groupBy(key, "event_date").agg(F.count(F.lit(1)).alias("d_new_distinct")))
    daily = daily.join(first_pairs, [key, "event_date"], "left").fillna(0, ["d_new_distinct"])

    w = Window.partitionBy(key).orderBy("event_date").rowsBetween(Window.unboundedPreceding, Window.currentRow)

    def cum(c):
        return F.sum(c).over(w)

    n_events = cum("d_events")
    cols = [
        F.col(key), F.col("event_date").alias("feature_date"),
        n_events.alias("n_events"),
        cum("d_reviews").alias("n_reviews"),
        cum("d_views").alias("n_views"),
        cum("d_carts").alias("n_carts"),
        cum("d_purchases").alias("n_purchases"),
        cum("d_rec_clicks").alias("n_rec_clicks"),
        cum("d_ratings").alias("n_ratings"),
        F.round(cum("d_rating_sum") / cum("d_ratings"), 4).alias("avg_rating"),
        F.round(cum("d_weight"), 2).alias("total_weight"),
        cum("d_new_distinct").alias("n_distinct_users" if key == "parent_asin" else "n_distinct_items"),
        F.min("d_first_ts").over(w).alias("first_event_ts"),
        F.max("d_last_ts").over(w).alias("last_event_ts"),
    ]
    for c in categories:
        cc = config.category_column(c)
        cols.append(F.round(cum(f"d_cat_{cc}") / n_events, 4).alias(f"share_{cc}"))
    return daily.select(*cols)


def run(spark: SparkSession) -> None:
    inter = tables.read(spark, "gold.interactions").where(F.col("event_date").isNotNull())
    categories = config.load()["categories"]
    for table, key, other, cats in (("gold.user_features", "user_id", "parent_asin", categories),
                                    ("gold.item_features", "parent_asin", "user_id", None)):
        with metrics.track("features", table=table) as m:
            tables.write(snapshots(inter, key, other, cats), table)
            m["rows_out"] = tables.read(spark, table).count()


def main(args) -> None:
    from t4a.spark import get_spark

    run(get_spark("t4a-features"))
