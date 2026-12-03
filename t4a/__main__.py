"""Command line: python -m t4a <command> [options]. Run `python -m t4a -h` for the list."""
from __future__ import annotations

import argparse
import importlib


def _batch(args) -> None:
    """The full batch pipeline in dependency order, in one SparkSession."""
    from t4a import metrics
    from t4a.jobs import bronze, features, gold, maintenance, population, replay_prep, silver, training_set
    from t4a.spark import get_spark

    spark = get_spark("t4a-batch")
    with metrics.track("batch_pipeline"):
        bronze.ingest(spark)
        silver.run(spark, ["batch", "stream"] if args.with_stream_sources else ["batch"])
        gold.run(spark)
        features.run(spark)
        if not args.skip_optimize:
            maintenance.optimize(spark)
        training_set.run(spark)
        population.run(spark)
        replay_prep.run(spark)


COMMANDS = {
    # name: (module:function, help, [(flags, kwargs), ...])
    "download": ("t4a.data.download:main", "download Amazon Reviews 2023 for the configured categories", [
        (("--categories",), {}), (("--chunk-lines",), {"type": int}), (("--max-lines",), {"type": int})]),
    "synthetic": ("t4a.data.synthetic:main", "generate synthetic raw data with the same format", [
        (("--users",), {"type": int, "default": 20000}), (("--items",), {"type": int, "default": 2000}),
        (("--reviews",), {"type": int, "default": 60000}), (("--categories",), {}),
        (("--seed",), {"type": int, "default": 42}), (("--out",), {})]),
    "bronze": ("t4a.jobs.bronze:main", "raw files -> bronze Delta tables (incremental)", [(("--categories",), {})]),
    "silver": ("t4a.jobs.silver:main", "bronze -> silver with quality rules", [
        (("--sources",), {"choices": ["batch", "stream", "all"], "default": "batch"})]),
    "gold": ("t4a.jobs.gold:main", "silver -> gold interactions, items and id maps", []),
    "features": ("t4a.jobs.features:main", "user and item feature snapshots", []),
    "training-set": ("t4a.jobs.training_set:main", "point-in-time correct training set", [
        (("--versions",), {"help": 'JSON, e.g. {"gold.interactions": 3}'}), (("--as-of-timestamp",), {})]),
    "population": ("t4a.jobs.population:main", "simulated users + item popularity exports", []),
    "replay-prep": ("t4a.jobs.replay_prep:main", "sorted reviews for the Kafka replay", []),
    "optimize": ("t4a.jobs.maintenance:main", "OPTIMIZE / Z-ORDER (and VACUUM)", [
        (("--tables",), {}), (("--vacuum-hours",), {"type": int})]),
    "validate": ("t4a.contracts:main", "check gold tables against contracts/*.yaml", [
        (("--schema-only",), {"action": "store_true"})]),
    "handover": ("t4a.jobs.handover:main", "export gold tables for T4-B / T4-C", [
        (("--sample-permille",), {"type": int, "default": 1000}), (("--tag",), {})]),
    "batch": ("t4a.__main__:_batch", "run the whole batch pipeline", [
        (("--with-stream-sources",), {"action": "store_true"}), (("--skip-optimize",), {"action": "store_true"})]),
    "stream": ("t4a.jobs.streaming:main", "streaming app: Kafka -> bronze, trending, silver", [
        (("--no-silver",), {"action": "store_true"})]),
    "simulate": ("t4a.sim.session_simulator:main", "click-stream simulator -> Kafka clicks", [
        (("--speedup",), {"type": float, "default": 60.0}), (("--backfill-hours",), {"type": float, "default": 6.0}),
        (("--activity",), {"type": float, "default": 20.0}), (("--rate",), {"type": float}),
        (("--duration",), {"type": float}), (("--max-events",), {"type": int}),
        (("--seed",), {"type": int, "default": 7}), (("--run-id",), {})]),
    "replay": ("t4a.sim.review_replay:main", "replay reviews -> Kafka reviews", [
        (("--speedup",), {"type": float, "default": 3600.0}), (("--rate",), {"type": float}),
        (("--duration",), {"type": float}), (("--max-events",), {"type": int}), (("--run-id",), {})]),
    "feedback": ("t4a.sim.feedback:main", "simulated reactions to rec_impressions", [(("--run-id",), {})]),
    "feedback-stub": ("t4a.sim.feedback:stub_main", "publish stub impressions (A popular / B personal)", [
        (("--n",), {"type": int, "default": 2000}), (("--k",), {"type": int, "default": 10}),
        (("--rate",), {"type": float, "default": 50.0}), (("--seed",), {"type": int, "default": 3})]),
    "bench-ingest": ("benchmarks.bench_ingest:main", "throughput/latency at increasing rates", [
        (("--rates",), {"default": "500,2000,5000,0"}), (("--duration",), {"type": float, "default": 60.0}),
        (("--source",), {"choices": ["clicks", "reviews"], "default": "clicks"})]),
    "bench-layout": ("benchmarks.bench_layout:main", "query time vs. partitioning / OPTIMIZE / Z-ORDER", [
        (("--repeats",), {"type": int, "default": 5})]),
}


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m t4a", description="T4-A Reviews Lakehouse")
    sub = parser.add_subparsers(dest="command", required=True)
    for name, (_, help_text, options) in COMMANDS.items():
        p = sub.add_parser(name, help=help_text)
        for flags, kwargs in options:
            p.add_argument(*flags, **kwargs)
    args = parser.parse_args()
    module, func = COMMANDS[args.command][0].split(":")
    getattr(importlib.import_module(module), func)(args)


if __name__ == "__main__":
    main()
