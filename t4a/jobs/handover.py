"""Handover package for T4-B and T4-C: gold tables as Delta + Parquet with a manifest.

`--sample-permille 50` keeps 5% of the users (by hash, so every table keeps the same users and
their complete histories). The result is zipped under data/handover/ for sharing.
"""
from __future__ import annotations

import json
import shutil
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from t4a import config, metrics, tables

GOLD = ["gold.interactions", "gold.items", "gold.user_features", "gold.item_features", "gold.training_set",
        "gold.simulated_users", "gold.id_map_users", "gold.id_map_items"]


def _keep(col: str, permille: int):
    return F.pmod(F.xxhash64(col), F.lit(1000)) < F.lit(permille)


def export(spark: SparkSession, permille: int = 1000, tag: str | None = None) -> Path:
    tag = tag or ("full" if permille >= 1000 else f"sample{permille}") + "_" + datetime.now(timezone.utc).strftime("%Y%m%d")
    out = Path(config.path("handover")) / tag
    shutil.rmtree(out, ignore_errors=True)
    manifest = {"tag": tag, "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "sample_permille": permille, "tables": {}}
    with metrics.track("handover", tag=tag) as m:
        for name in GOLD:
            if not tables.exists(spark, name):
                continue
            df = tables.read(spark, name)
            if permille < 1000 and name != "gold.simulated_users":   # T4-C always gets the full population
                if "user_id" in df.columns:
                    df = df.where(_keep("user_id", permille))
                elif name == "gold.item_features":
                    kept = tables.read(spark, "gold.interactions").where(_keep("user_id", permille)) \
                                 .select("parent_asin").distinct()
                    df = df.join(kept, "parent_asin", "inner")
            short = name.split(".", 1)[1]
            df.write.mode("overwrite").parquet(str(out / "parquet" / short))
            manifest["tables"][name] = {"rows": spark.read.parquet(str(out / "parquet" / short)).count(),
                                        "delta_version": tables.version(spark, name),
                                        "schema": json.loads(df.schema.json())}
        (out / "manifest.json").write_text(json.dumps(manifest, indent=2))
        shutil.copytree(Path(config.ROOT) / "contracts", out / "contracts")
        archive = shutil.make_archive(str(out), "zip", out)
        m["archive"] = archive
        m["tables"] = {k: v["rows"] for k, v in manifest["tables"].items()}
    print(f"[handover] {archive}")
    return out


def main(args) -> None:
    from t4a.spark import get_spark

    export(get_spark("t4a-handover"), args.sample_permille, args.tag)
