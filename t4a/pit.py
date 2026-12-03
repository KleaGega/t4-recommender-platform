"""Point-in-time (as-of) join.

For each left row (a label at `left_date`) attach the latest right row (a feature snapshot)
of the same key whose `right_date` is strictly before `left_date`. Implemented as
union + window + last(ignorenulls) instead of a range join, so the cost is one sort per key
rather than a join that explodes to (labels x snapshots) for active users.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def asof_join(left: DataFrame, right: DataFrame, key: str, left_date: str, right_date: str, prefix: str,
              strict: bool = True) -> DataFrame:
    feat_cols = [c for c in right.columns if c != key]
    left_type = left.select(F.struct(*left.columns)).schema[0].dataType
    right_type = right.select(F.struct(*feat_cols)).schema[0].dataType

    # Ordering on equal dates: with strict=True the label comes first, so a snapshot of the
    # same day is NOT visible to it (the snapshot contains that day's events, possibly the
    # label event itself).
    l_order, r_order = (0, 1) if strict else (1, 0)
    l = left.select(F.col(key).alias("_k"), F.col(left_date).alias("_t"), F.lit(l_order).alias("_o"),
                    F.struct(*left.columns).alias("_l"), F.lit(None).cast(right_type).alias("_r"))
    r = right.where(F.col(key).isNotNull()).select(
        F.col(key).alias("_k"), F.col(right_date).alias("_t"), F.lit(r_order).alias("_o"),
        F.lit(None).cast(left_type).alias("_l"), F.struct(*feat_cols).alias("_r"))

    w = Window.partitionBy("_k").orderBy("_t", "_o").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    joined = (l.unionByName(r)
              .withColumn("_rf", F.last("_r", ignorenulls=True).over(w))
              .where(F.col("_l").isNotNull()))
    return joined.select("_l.*", *[F.col(f"_rf.{c}").alias(prefix + c) for c in feat_cols])


def naive_latest_join(left: DataFrame, right: DataFrame, key: str, right_date: str, prefix: str) -> DataFrame:
    """The WRONG way, kept only to show leakage in the tests: attach the latest snapshot
    overall, regardless of the label time."""
    w = Window.partitionBy(key).orderBy(F.col(right_date).desc())
    latest = right.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
    return left.join(latest.select(key, *[F.col(c).alias(prefix + c) for c in latest.columns if c != key]),
                     key, "left")
