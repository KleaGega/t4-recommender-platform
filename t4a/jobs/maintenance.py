"""OPTIMIZE (+ Z-ORDER from conf/pipeline.yaml) and optional VACUUM, with before/after file counts."""
from __future__ import annotations

from pyspark.sql import SparkSession

from t4a import config, metrics, tables


def optimize(spark: SparkSession, names: list[str] | None = None, vacuum_hours: int | None = None) -> None:
    from delta.tables import DeltaTable

    names = names or [n for n in config.load()["layout"] if n in tables.TABLES]
    for name in names:
        if not tables.exists(spark, name):
            continue
        zorder = config.layout(name).get("zorder_by", [])
        with metrics.track("optimize", table=name, zorder_by=zorder) as m:
            before = tables.detail(spark, name)
            dt = DeltaTable.forPath(spark, tables.path(name))
            (dt.optimize().executeZOrderBy(*zorder) if zorder else dt.optimize().executeCompaction())
            if vacuum_hours is not None:
                dt.vacuum(vacuum_hours)
            after = tables.detail(spark, name)
            m.update(files_before=before["num_files"], files_after=after["num_files"],
                     mb_before=round(before["size_bytes"] / 2**20, 1), mb_after=round(after["size_bytes"] / 2**20, 1))


def main(args) -> None:
    from t4a.spark import get_spark

    spark = get_spark("t4a-maintenance")
    optimize(spark, args.tables.split(",") if args.tables else None, args.vacuum_hours)
