"""Ingestion benchmark: producer throughput, end-to-end latency and loss at increasing rates.

Requires the streaming app (`docker compose --profile stream up -d streaming`). For every
target rate the producer runs for --duration seconds with a unique run_id; then the bronze
rows of that run are matched with the bronze._commits record of their micro-batch:

    latency = committed_at (Delta commit of the micro-batch) - produced_at (producer clock)

Results: benchmarks/results/ingest_<timestamp>.csv / .md
"""
from __future__ import annotations

import time
import uuid
from datetime import datetime, timezone

import pandas as pd
from pyspark.sql import functions as F

from t4a import config, metrics, tables


def _produce(source: str, rate: float | None, duration: float, run_id: str) -> tuple[int, float]:
    from t4a.sim.kafka_io import Emitter

    out = Emitter()
    topics = config.load()["kafka"]["topics"]
    t0 = time.time()
    if source == "clicks":
        from t4a.sim.model import Catalog, load_population
        from t4a.sim.session_simulator import SessionSimulator

        catalog = Catalog.from_lake()
        sim = SessionSimulator(catalog, load_population(catalog), run_id=run_id, activity=50)
        n = sim.run(lambda ev: out.emit(topics["clicks"], ev["user_id"], ev), time.time() - 60 * 86400,
                    speedup=0, duration_s=duration, rate=rate, stats_every_s=1e9)
    else:
        from t4a.sim.review_replay import iter_reviews, replay

        n = replay(iter_reviews(tables.export_path("replay")),
                   lambda r: out.emit(topics["reviews"], r.get("user_id"), r), speedup=0, rate=rate,
                   duration_s=duration, run_id=run_id)
    out.flush(120)
    return n, time.time() - t0


def _measure(spark, source: str, run_id: str, produced: int, timeout: float = 300) -> dict:
    table = "bronze.clicks" if source == "clicks" else "bronze.reviews_stream"
    query = "bronze_clicks" if source == "clicks" else "bronze_reviews"
    deadline = time.time() + timeout
    while True:
        rows = (tables.read(spark, table).where(F.col("_ingest_ts") > F.expr("current_timestamp() - INTERVAL 2 HOURS"))
                .where(F.get_json_object("value", "$.run_id") == run_id))
        n = rows.count()
        if n >= produced or time.time() > deadline:
            break
        time.sleep(5)
    commits = tables.read(spark, "bronze.commits").where(F.col("query") == query) \
                    .select(F.col("batch_id").alias("_batch_id"), "committed_at")
    lat = (rows.join(commits, "_batch_id")
           .select(F.get_json_object("value", "$.event_id").alias("id"),
                   F.get_json_object("value", "$.produced_at_ms").cast("long").alias("produced_ms"),
                   F.expr("unix_millis(committed_at)").alias("committed_ms"))
           .withColumn("latency_ms", F.col("committed_ms") - F.col("produced_ms")))
    s = lat.agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("id").alias("distinct"),
                F.expr("percentile_approx(latency_ms, 0.5)").alias("p50"),
                F.expr("percentile_approx(latency_ms, 0.95)").alias("p95"),
                F.expr("percentile_approx(latency_ms, 0.99)").alias("p99"),
                F.min("produced_ms").alias("first_ms"), F.max("committed_ms").alias("last_ms")).collect()[0]
    span = max((s["last_ms"] or 0) - (s["first_ms"] or 0), 1) / 1000
    return {"ingested": s["rows"], "duplicates": s["rows"] - s["distinct"], "lost": produced - s["distinct"],
            "latency_p50_s": round(s["p50"] / 1000, 2) if s["p50"] is not None else None,
            "latency_p95_s": round(s["p95"] / 1000, 2) if s["p95"] is not None else None,
            "latency_p99_s": round(s["p99"] / 1000, 2) if s["p99"] is not None else None,
            "end_to_end_events_per_s": round(s["distinct"] / span, 1)}


def main(args) -> None:
    from t4a.sim.kafka_io import wait_for_kafka
    from t4a.spark import get_spark

    wait_for_kafka()
    spark = get_spark("t4a-bench-ingest")
    results = []
    for r in [float(x) for x in args.rates.split(",")]:
        run_id = f"bench-{uuid.uuid4().hex[:6]}"
        with metrics.track("bench_ingest", source=args.source, target_rate=r or "max") as m:
            produced, secs = _produce(args.source, r or None, args.duration, run_id)
            row = {"source": args.source, "target_rate": r or "max", "run_id": run_id, "produced": produced,
                   "producer_events_per_s": round(produced / secs, 1), **_measure(spark, args.source, run_id, produced)}
            m.update(row)
        results.append(row)
        print(row, flush=True)

    df = pd.DataFrame(results)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    out = metrics.results_dir() / f"ingest_{args.source}_{stamp}"
    df.to_csv(f"{out}.csv", index=False)
    with open(f"{out}.md", "w", encoding="utf-8") as fh:
        fh.write(f"# Ingestion benchmark ({args.source}, {args.duration:.0f}s per rate, "
                 f"trigger {config.load()['streaming']['trigger_seconds']}s)\n\n")
        fh.write(df.to_string(index=False) + "\n")
    print(df.to_string(index=False))
