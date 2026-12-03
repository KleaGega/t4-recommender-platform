"""Point-in-time correct training set for T4-B.

Two time axes are handled:

* event time  - every label gets the user and item feature snapshots of the latest day
                strictly BEFORE the label day (t4a.pit.asof_join). Nothing that happened on
                or after the label day can leak into its features.
* system time - the source tables are read with Delta time travel at pinned versions
                (or at --as-of-timestamp). Data ingested later (late reviews, corrections)
                cannot change a training set that was already built, and any training set
                can be rebuilt exactly from the versions stored in its manifest.
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from t4a import config, metrics, tables
from t4a.pit import asof_join

SOURCES = ["gold.interactions", "gold.user_features", "gold.item_features", "gold.items"]


def resolve_versions(spark: SparkSession, versions: dict | None = None, as_of_timestamp: str | None = None) -> dict:
    """Pin each source to a Delta version: explicit, as of a timestamp, or the latest."""
    from delta.tables import DeltaTable

    out = {}
    for name in SOURCES:
        if versions and name in versions:
            out[name] = int(versions[name])
            continue
        hist = DeltaTable.forPath(spark, tables.path(name)).history().select("version", "timestamp")
        if as_of_timestamp:
            hist = hist.where(F.col("timestamp") <= F.lit(as_of_timestamp).cast("timestamp"))
        row = hist.orderBy(F.col("version").desc()).first()
        if row is None:
            raise ValueError(f"{name} has no version at or before {as_of_timestamp}")
        out[name] = int(row["version"])
    return out


def build(spark: SparkSession, versions: dict) -> DataFrame:
    t = config.load()["time"]
    label_types = config.load()["interactions"]["label_event_types"]
    src = {name: tables.read(spark, name, version=v) for name, v in versions.items()}

    labels = (src["gold.interactions"]
              .where(F.col("event_type").isin(label_types))
              .where(F.col("event_date").between(F.lit(t["label_start"]).cast("date"), F.lit(t["label_end"]).cast("date")))
              .select(F.col("interaction_id").alias("label_id"), "user_id", "parent_asin", "user_idx", "item_idx",
                      F.col("event_type").alias("label_type"), "rating", "weight",
                      F.col("event_ts").alias("label_ts"), F.col("event_date").alias("label_date"), "category"))

    ds = asof_join(labels, src["gold.user_features"], "user_id", "label_date", "feature_date", "u_")
    ds = asof_join(ds, src["gold.item_features"], "parent_asin", "label_date", "feature_date", "i_")
    items = src["gold.items"].select("parent_asin", F.col("price").alias("i_price"), F.col("store").alias("i_store"),
                                     F.col("main_category").alias("i_main_category"))
    ds = ds.join(items, "parent_asin", "left")

    split = (F.when(F.col("label_date") < F.lit(t["val_start"]).cast("date"), "train")
              .when(F.col("label_date") < F.lit(t["test_start"]).cast("date"), "val")
              .otherwise("test"))
    return (ds
            .withColumn("u_days_since_last", F.datediff("label_date", F.to_date("u_last_event_ts")))
            .withColumn("u_tenure_days", F.datediff("label_date", F.to_date("u_first_event_ts")))
            .withColumn("i_age_days", F.datediff("label_date", F.to_date("i_first_event_ts")))
            .withColumn("is_cold_user", F.col("u_feature_date").isNull())
            .withColumn("is_cold_item", F.col("i_feature_date").isNull())
            .withColumn("label_implicit", F.lit(1))
            .withColumn("split", split))


def run(spark: SparkSession, versions: dict | None = None, as_of_timestamp: str | None = None) -> dict:
    pinned = resolve_versions(spark, versions, as_of_timestamp)
    build_id = uuid.uuid4().hex[:12]
    manifest = {"build_id": build_id, "built_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "source_versions": pinned, "as_of_timestamp": as_of_timestamp, "time": config.load()["time"]}
    with metrics.track("training_set", build_id=build_id, source_versions=pinned) as m:
        ds = build(spark, pinned).withColumn("build_id", F.lit(build_id))
        (ds.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
         .option("userMetadata", json.dumps(manifest))
         .partitionBy(*config.layout("gold.training_set").get("partition_by", []))
         .save(tables.path("gold.training_set")))
        stats = (tables.read(spark, "gold.training_set").groupBy("split")
                 .agg(F.count(F.lit(1)).alias("rows"), F.avg(F.col("is_cold_user").cast("double")).alias("cold_user_share"))
                 .collect())
        manifest["splits"] = {r["split"]: {"rows": r["rows"], "cold_user_share": round(r["cold_user_share"], 4)}
                              for r in stats}
        manifest["training_set_version"] = tables.version(spark, "gold.training_set")
        m["splits"] = manifest["splits"]

    for folder in (Path(config.path("lake")) / "gold" / "_manifests", Path(config.path("results"))):
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "training_set_manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest


def main(args) -> None:
    from t4a.spark import get_spark

    versions = json.loads(args.versions) if args.versions else None
    run(get_spark("t4a-training-set"), versions, args.as_of_timestamp)
