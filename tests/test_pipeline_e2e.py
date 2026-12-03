"""End-to-end on synthetic data: raw files -> bronze -> silver -> gold -> features ->
training set -> population -> replay export, then every gold table must satisfy its contract.
Also checks that injected quality problems are caught and that a rerun is idempotent."""
import pytest
from pyspark.sql import functions as F

from t4a import tables


@pytest.fixture(scope="module")
def pipeline(spark):
    from t4a.data import synthetic
    from t4a.jobs import bronze, features, gold, population, replay_prep, silver, training_set

    synthetic.generate(n_users=600, items_per_category=150, reviews_per_category=4000, seed=1)
    bronze.ingest(spark)
    silver.run(spark, ["batch"])
    gold.run(spark)
    features.run(spark)
    training_set.run(spark)
    population.run(spark)
    replay_prep.run(spark)
    return spark


def test_quality_problems_are_caught(pipeline):
    log = tables.read(pipeline, "silver.quality_log").groupBy("rule").agg(F.sum("rows_failed").alias("n"))
    failed = {r.rule: r.n for r in log.collect()}
    for rule in ("r01_parseable", "r02_user_id_present", "r04_rating_in_range", "r05_timestamp_plausible",
                 "r06_content_present", "r09_item_in_catalog", "z_unique_review_id"):
        assert failed.get(rule, 0) > 0, (rule, failed)
    assert tables.read(pipeline, "silver.quarantine").count() > 0


def test_silver_has_no_invalid_rows(pipeline):
    s = tables.read(pipeline, "silver.reviews")
    assert s.where(~F.col("rating").between(1, 5) | F.col("user_id").isNull()).count() == 0
    assert s.groupBy("review_id").count().where("count > 1").count() == 0
    assert s.where(F.col("review_ts") >= F.lit("2023-07-01").cast("timestamp")).count() == 0   # streamed part


def test_rerun_is_idempotent(pipeline):
    from t4a.jobs import bronze, silver

    before = tables.read(pipeline, "silver.reviews").count()
    bronze.ingest(pipeline)            # all files already ingested -> no-op
    silver.run(pipeline, ["batch"])    # no new bronze data -> no-op
    assert tables.read(pipeline, "silver.reviews").count() == before


def test_contracts_hold(pipeline):
    from t4a.contracts import load_contracts, validate

    errors = []
    for c in load_contracts():
        if c["name"] in ("gold.trending_latest", "silver.events"):
            continue                    # produced by the streaming app only
        errors += validate(pipeline, c)
    assert not errors, errors


def test_exports_for_simulators(pipeline):
    import pandas as pd

    users = pd.read_parquet(tables.export_path("simulated_users"))
    items = pd.read_parquet(tables.export_path("item_popularity"))
    replay = pd.read_parquet(tables.export_path("replay"))
    assert len(users) > 0 and len(items) > 0 and len(replay) > 0
    assert replay["timestamp"].is_monotonic_increasing
