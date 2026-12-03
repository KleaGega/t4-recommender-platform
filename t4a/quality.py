"""Declarative data quality rules.

A rule is a SQL boolean expression that is TRUE when a row passes. Rules with severity
`drop` send failing rows to silver.quarantine; rules with severity `warn` keep the row and
record the rule name in the `dq_warnings` column. Every evaluation is logged per rule in
silver.quality_log (rows checked, rows failed, fail ratio), so the share of rows failing
each rule is always measurable.
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, LongType, StringType, StructField, StructType, TimestampType)

from t4a import tables


@dataclass(frozen=True)
class Rule:
    name: str
    expr: str
    description: str
    severity: str = "drop"  # drop | warn


REVIEW_RULES = [
    Rule("r01_parseable", "_corrupt_record IS NULL", "raw JSON line could be parsed"),
    Rule("r02_user_id_present", "user_id IS NOT NULL AND length(trim(user_id)) > 0", "user_id is present"),
    Rule("r03_item_id_present", "parent_asin IS NOT NULL AND length(trim(parent_asin)) > 0", "parent_asin is present"),
    Rule("r04_rating_in_range", "rating BETWEEN 1 AND 5", "star rating is between 1 and 5"),
    Rule("r05_timestamp_plausible",
         "review_ts >= TIMESTAMP '1997-01-01 00:00:00' AND review_ts <= current_timestamp() + INTERVAL 1 DAY",
         "review time is after Amazon reviews started and not in the future"),
    Rule("r06_content_present", "coalesce(length(trim(text)), 0) + coalesce(length(trim(title)), 0) > 0",
         "review has a title or a text"),
    Rule("r07_helpful_votes_valid", "helpful_vote IS NULL OR helpful_vote >= 0", "helpful votes are not negative"),
    Rule("r08_text_length_reasonable", "coalesce(length(text), 0) <= 20000", "text shorter than 20,000 characters",
         "warn"),
    Rule("r09_item_in_catalog", "in_catalog", "item exists in silver.items (metadata available)", "warn"),
]

EVENT_RULES = [
    Rule("e01_parseable", "event_id IS NOT NULL", "Kafka message is valid JSON with an event_id"),
    Rule("e02_event_type_valid", "event_type IN ('view', 'add_to_cart', 'purchase', 'rec_click')",
         "event type is known"),
    Rule("e03_user_id_present", "user_id IS NOT NULL AND length(user_id) > 0", "user_id is present"),
    Rule("e04_item_id_present", "parent_asin IS NOT NULL AND length(parent_asin) > 0", "parent_asin is present"),
    Rule("e05_event_ts_present", "event_ts IS NOT NULL", "event time is present"),
    Rule("e06_not_from_future", "event_ts <= produced_at + INTERVAL 5 MINUTES",
         "event time is not after the time the event was produced"),
    Rule("e07_session_present", "session_id IS NOT NULL", "session_id is present"),
    Rule("e08_item_in_catalog", "in_catalog", "item exists in silver.items", "warn"),
]

ITEM_RULES = [
    Rule("i01_parseable", "_corrupt_record IS NULL", "raw JSON line could be parsed"),
    Rule("i02_item_id_present", "parent_asin IS NOT NULL AND length(trim(parent_asin)) > 0", "parent_asin present"),
    Rule("i03_price_valid", "price IS NULL OR (price >= 0 AND price < 100000)", "price is empty or plausible"),
    Rule("i04_title_present", "title IS NOT NULL AND length(trim(title)) > 0", "item has a title", "warn"),
    Rule("i05_price_parseable", "price_raw IS NULL OR lower(price_raw) IN ('none', 'null', '') OR price IS NOT NULL",
         "price text could be converted to a number", "warn"),
]

QUALITY_LOG_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("batch_id", LongType()),
    StructField("table_name", StringType()),
    StructField("rule", StringType()),
    StructField("severity", StringType()),
    StructField("description", StringType()),
    StructField("rows_checked", LongType()),
    StructField("rows_failed", LongType()),
    StructField("fail_ratio", DoubleType()),
    StructField("logged_at", TimestampType()),
])


def _failed_names(rules: list[Rule]):
    if not rules:
        return F.array().cast("array<string>")
    checks = [F.when(F.coalesce(F.expr(r.expr), F.lit(False)), F.lit(None)).otherwise(F.lit(r.name)) for r in rules]
    return F.filter(F.array(*checks), lambda x: x.isNotNull())


def evaluate(df: DataFrame, rules: list[Rule]) -> DataFrame:
    """Adds `_dq_failed` (failed drop rules) and `dq_warnings` (failed warn rules)."""
    return (df.withColumn("_dq_failed", _failed_names([r for r in rules if r.severity == "drop"]))
              .withColumn("dq_warnings", _failed_names([r for r in rules if r.severity == "warn"])))


def rule_stats(evaluated: DataFrame, rules: list[Rule]) -> tuple[int, dict[str, int]]:
    aggs = [F.count(F.lit(1)).alias("_n")]
    for r in rules:
        col = "_dq_failed" if r.severity == "drop" else "dq_warnings"
        aggs.append(F.sum(F.array_contains(col, r.name).cast("long")).alias(r.name))
    row = evaluated.agg(*aggs).collect()[0]
    return row["_n"], {r.name: int(row[r.name] or 0) for r in rules}


def deduplicate(df: DataFrame, key: str, newest_first: str) -> DataFrame:
    """Keeps one row per key: the newest by `newest_first` (ties broken deterministically)."""
    w = Window.partitionBy(key).orderBy(F.col(newest_first).desc_nulls_last(), F.xxhash64(*df.columns))
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


class QualityRun:
    """Evaluates the rules on one batch, quarantines failures and logs one row per rule."""

    def __init__(self, spark: SparkSession, table_name: str, rules: list[Rule], run_id: str | None = None):
        self.spark, self.table_name, self.rules = spark, table_name, rules
        self.run_id = run_id or uuid.uuid4().hex[:12]

    def apply(self, df: DataFrame, batch_id: int, dedupe_key: str, newest_first: str) -> DataFrame:
        evaluated = evaluate(df, self.rules).persist()
        n, failed = rule_stats(evaluated, self.rules)

        bad = evaluated.filter(F.size("_dq_failed") > 0)
        good = evaluated.filter(F.size("_dq_failed") == 0).drop("_dq_failed")
        deduped = deduplicate(good, dedupe_key, newest_first).persist()
        n_good = good.count()
        n_dedup = deduped.count()

        stats = [(r, failed[r.name]) for r in self.rules]
        stats.append((Rule(f"z_unique_{dedupe_key}", f"{dedupe_key} unique",
                           f"one row per {dedupe_key} (duplicates removed)"), n_good - n_dedup))
        self._log(batch_id, n, stats)
        if bad.take(1):
            self._quarantine(bad, batch_id)
        evaluated.unpersist()
        return deduped

    def _log(self, batch_id: int, n: int, stats: list[tuple[Rule, int]]) -> None:
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        rows = [(self.run_id, int(batch_id), self.table_name, r.name, r.severity, r.description, int(n), int(k),
                 (k / n) if n else 0.0, now) for r, k in stats]
        (self.spark.createDataFrame(rows, QUALITY_LOG_SCHEMA)
         .write.format("delta").mode("append").save(tables.path("silver.quality_log")))
        for r, k in stats:
            if k:
                print(f"[quality] {self.table_name} batch={batch_id} {r.name} ({r.severity}): {k:,}/{n:,} rows")

    def _quarantine(self, bad: DataFrame, batch_id: int) -> None:
        payload_cols = [c for c in bad.columns if c not in ("_dq_failed", "dq_warnings")]
        (bad.select(F.lit(self.run_id).alias("run_id"), F.lit(int(batch_id)).cast("long").alias("batch_id"),
                    F.lit(self.table_name).alias("table_name"), F.col("_dq_failed").alias("failed_rules"),
                    F.to_json(F.struct(*payload_cols)).alias("payload"),
                    F.current_timestamp().alias("quarantined_at"))
         .write.format("delta").mode("append").save(tables.path("silver.quarantine")))
