"""Logical table names -> Delta paths, plus small read/write helpers shared by all jobs."""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from t4a import config

TABLES = {
    # bronze: raw, append-only, with ingestion metadata
    "bronze.reviews": "bronze/reviews",
    "bronze.items": "bronze/items",
    "bronze.clicks": "bronze/clicks",
    "bronze.reviews_stream": "bronze/reviews_stream",
    "bronze.commits": "bronze/_commits",
    # silver: typed, validated, deduplicated
    "silver.reviews": "silver/reviews",
    "silver.items": "silver/items",
    "silver.events": "silver/events",
    "silver.quality_log": "silver/quality_log",
    "silver.quarantine": "silver/quarantine",
    # gold: contracts with T4-B and T4-C
    "gold.id_map_users": "gold/id_map_users",
    "gold.id_map_items": "gold/id_map_items",
    "gold.interactions": "gold/interactions",
    "gold.items": "gold/items",
    "gold.user_features": "gold/user_features",
    "gold.item_features": "gold/item_features",
    "gold.training_set": "gold/training_set",
    "gold.simulated_users": "gold/simulated_users",
    "gold.trending_items": "gold/trending_items",
    "gold.trending_latest": "gold/trending_latest",
}


def path(name: str) -> str:
    return str(Path(config.path("lake")) / TABLES[name])


def checkpoint(name: str) -> str:
    return str(Path(config.path("lake")) / "_checkpoints" / name)


def export_path(name: str) -> str:
    """Plain Parquet exports read by the Python simulators (no Spark needed there)."""
    return str(Path(config.path("lake")) / "exports" / name)


def exists(spark: SparkSession, name: str) -> bool:
    from delta.tables import DeltaTable

    return DeltaTable.isDeltaTable(spark, path(name))


def read(spark: SparkSession, name: str, version: int | None = None, timestamp: str | None = None) -> DataFrame:
    reader = spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", version)
    elif timestamp is not None:
        reader = reader.option("timestampAsOf", timestamp)
    return reader.load(path(name))


def version(spark: SparkSession, name: str) -> int:
    from delta.tables import DeltaTable

    return DeltaTable.forPath(spark, path(name)).history(1).collect()[0]["version"]


def write(df: DataFrame, name: str, mode: str = "overwrite", partition_by: list[str] | None = None) -> None:
    """Write with the layout from conf/pipeline.yaml unless partition_by is given explicitly."""
    parts = partition_by if partition_by is not None else config.layout(name).get("partition_by", [])
    writer = df.write.format("delta").mode(mode)
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    if parts:
        writer = writer.partitionBy(*parts)
    writer.save(path(name))


def detail(spark: SparkSession, name: str) -> dict:
    row = spark.sql(f"DESCRIBE DETAIL delta.`{path(name)}`").collect()[0]
    return {"table": name, "num_files": row["numFiles"], "size_bytes": row["sizeInBytes"],
            "partition_columns": list(row["partitionColumns"])}
