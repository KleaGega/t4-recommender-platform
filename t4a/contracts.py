"""Validates the gold tables against the data contracts in contracts/*.yaml.

Checks per table: every contracted column exists with the contracted type, non-nullable
columns contain no nulls and the primary key is unique. Exit code 1 on any violation,
so the check can gate a handover or a CI run.
"""
from __future__ import annotations

import sys
from pathlib import Path

import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from t4a import config, tables


def load_contracts() -> list[dict]:
    out = []
    for p in sorted((Path(config.ROOT) / "contracts").glob("*.yaml")):
        c = yaml.safe_load(p.read_text(encoding="utf-8"))
        if c.get("kind", "delta_table") == "delta_table":
            c["_file"] = p.name
            out.append(c)
    return out


def validate(spark: SparkSession, contract: dict, deep: bool = True) -> list[str]:
    name = contract["name"]
    if not tables.exists(spark, name):
        return [f"{name}: table does not exist"]
    df = tables.read(spark, name)
    actual = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    errors = []
    for col in contract["schema"]:
        if col["name"] not in actual:
            errors.append(f"{name}.{col['name']}: missing")
        elif actual[col["name"]] != col["type"]:
            errors.append(f"{name}.{col['name']}: type {actual[col['name']]} != contract {col['type']}")
    if errors or not deep:
        return errors

    required = [c["name"] for c in contract["schema"] if not c.get("nullable", True)]
    pk = contract.get("primary_key", [])
    aggs = [F.count(F.lit(1)).alias("_rows")] + [F.sum(F.col(c).isNull().cast("long")).alias(c) for c in required]
    row = df.agg(*aggs).collect()[0]
    errors += [f"{name}.{c}: {row[c]:,} nulls in a non-nullable column" for c in required if row[c]]
    if pk:
        dups = df.groupBy(*pk).count().where("count > 1").count()
        if dups:
            errors.append(f"{name}: {dups:,} duplicate primary keys {pk}")
    print(f"[contract] {name}: {row['_rows']:,} rows checked")
    return errors


def main(args) -> None:
    from t4a.spark import get_spark

    spark = get_spark("t4a-contracts")
    all_errors = []
    for c in load_contracts():
        errs = validate(spark, c, deep=not args.schema_only)
        status = "OK" if not errs else "FAILED"
        print(f"[contract] {c['_file']:<28} {status}")
        all_errors += errs
    for e in all_errors:
        print(f"  - {e}")
    sys.exit(1 if all_errors else 0)
