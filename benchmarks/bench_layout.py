"""Layout benchmark: the same gold.interactions data in 5 physical layouts, 5 typical queries.

Variants
  v1_unpartitioned_small_files   400 small files, no partitioning (what a naive job writes)
  v2_unpartitioned_optimized     v1 after OPTIMIZE (compaction)
  v3_partition_month             partitioned by event month (over-partitioning example)
  v4_partition_category          partitioned by category (low cardinality)
  v5_partition_category_zorder   v4 after OPTIMIZE ZORDER BY (user_id)

Queries (typical for T4-B / T4-C): user history, item statistics, one month by category,
top items of a category in the last 90 days, full aggregation. Each query runs --repeats
times after one warm-up; the median is reported with the number of files read.

Results: benchmarks/results/layout_<timestamp>.csv / .md
"""
from __future__ import annotations

import shutil
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F

from t4a import config, metrics, tables

VARIANTS = ["v1_unpartitioned_small_files", "v2_unpartitioned_optimized", "v3_partition_month",
            "v4_partition_category", "v5_partition_category_zorder"]


def _write_variants(spark, base: Path) -> dict[str, float]:
    from delta.tables import DeltaTable

    src = tables.read(spark, "gold.interactions").withColumn("event_month", F.date_format("event_date", "yyyy-MM"))
    write_s = {}

    def timed(name, fn):
        t0 = time.perf_counter()
        fn()
        write_s[name] = round(time.perf_counter() - t0, 2)

    p = {v: str(base / v) for v in VARIANTS}
    timed(VARIANTS[0], lambda: src.repartition(400).write.format("delta").save(p[VARIANTS[0]]))
    shutil.copytree(p[VARIANTS[0]], p[VARIANTS[1]])
    timed(VARIANTS[1], lambda: DeltaTable.forPath(spark, p[VARIANTS[1]]).optimize().executeCompaction())
    timed(VARIANTS[2], lambda: src.write.format("delta").partitionBy("event_month").save(p[VARIANTS[2]]))
    timed(VARIANTS[3], lambda: src.repartition("category").write.format("delta").partitionBy("category")
          .save(p[VARIANTS[3]]))
    shutil.copytree(p[VARIANTS[3]], p[VARIANTS[4]])
    timed(VARIANTS[4], lambda: DeltaTable.forPath(spark, p[VARIANTS[4]]).optimize().executeZOrderBy("user_id"))
    return write_s


def _queries(spark) -> dict[str, str]:
    inter = tables.read(spark, "gold.interactions")
    user = inter.groupBy("user_id").count().orderBy(F.desc("count")).first()["user_id"]
    item = inter.groupBy("parent_asin").count().orderBy(F.desc("count")).first()["parent_asin"]
    cat = config.load()["categories"][0]
    last = inter.agg(F.max("event_date")).first()[0]
    month = last.strftime("%Y-%m-01")
    return {
        "q1_user_history": f"SELECT * FROM T WHERE user_id = '{user}' ORDER BY event_ts",
        "q2_item_stats": f"SELECT count(*), avg(rating) FROM T WHERE parent_asin = '{item}'",
        "q3_month_by_category": f"SELECT category, count(*) FROM T WHERE event_date >= DATE'{month}' "
                                f"AND event_date < add_months(DATE'{month}', 1) GROUP BY category",
        "q4_top_items_category": f"SELECT parent_asin, count(*) c FROM T WHERE category = '{cat}' "
                                 f"AND event_date >= date_sub(DATE'{last}', 90) GROUP BY parent_asin "
                                 f"ORDER BY c DESC LIMIT 20",
        "q5_full_aggregation": "SELECT event_type, count(*), avg(weight) FROM T GROUP BY event_type",
    }


def _files_read(df) -> int | None:
    """Number of files the scan actually read (after partition pruning and data skipping)."""
    try:
        plan = df._jdf.queryExecution().executedPlan()
        total = 0
        it = plan.collectLeaves().iterator()
        while it.hasNext():
            leaf = it.next()
            m = leaf.metrics()
            if m.contains("numFiles"):
                total += m.apply("numFiles").value()
        return int(total)
    except Exception:
        return None


def main(args) -> None:
    from t4a.spark import get_spark

    spark = get_spark("t4a-bench-layout")
    base = Path(config.path("lake")) / "_bench_layout"
    shutil.rmtree(base, ignore_errors=True)
    rows = []
    with metrics.track("bench_layout", repeats=args.repeats):
        write_s = _write_variants(spark, base)
        queries = _queries(spark)
        for v in VARIANTS:
            d = spark.sql(f"DESCRIBE DETAIL delta.`{base / v}`").first()
            spark.read.format("delta").load(str(base / v)).createOrReplaceTempView("T")
            for qname, sql in queries.items():
                spark.sql(sql).collect()                     # warm-up
                times, files = [], None
                for _ in range(args.repeats):
                    df = spark.sql(sql)
                    t0 = time.perf_counter()
                    df.collect()
                    times.append(time.perf_counter() - t0)
                    files = _files_read(df)
                rows.append({"variant": v, "query": qname, "median_s": round(statistics.median(times), 3),
                             "min_s": round(min(times), 3), "files_read": files, "table_files": d["numFiles"],
                             "table_mb": round(d["sizeInBytes"] / 2**20, 1), "write_s": write_s[v]})
                print(rows[-1], flush=True)
    shutil.rmtree(base, ignore_errors=True)

    df = pd.DataFrame(rows)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    out = metrics.results_dir() / f"layout_{stamp}"
    df.to_csv(f"{out}.csv", index=False)
    pivot = df.pivot(index="query", columns="variant", values="median_s")[VARIANTS]
    files = df.groupby("variant")[["table_files", "table_mb", "write_s"]].first().loc[VARIANTS]
    with open(f"{out}.md", "w", encoding="utf-8") as fh:
        fh.write(f"# Layout benchmark (gold.interactions, median of {args.repeats} runs, seconds)\n\n")
        fh.write(pivot.to_string() + "\n\n" + files.to_string() + "\n")
    print(pivot.to_string())
    print(files.to_string())
