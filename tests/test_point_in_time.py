"""The point-in-time guarantees of gold.training_set, tested on a small hand-made lake.

1. as-of join == brute force on random data
2. no label sees a feature snapshot from its own day or later (no leakage)
3. the features of every label equal a recomputation from strictly earlier events only
4. a naive "latest snapshot" join DOES leak (shows that test 2 can fail)
5. Delta time travel: a late-arriving event does not change a training set rebuilt from the
   pinned versions of its manifest, but does change a build on the latest versions
"""
import random
from datetime import date, datetime, timedelta

import pytest
from pyspark.sql import functions as F

from t4a import tables
from t4a.pit import asof_join, naive_latest_join


def test_asof_join_matches_brute_force(spark):
    rnd = random.Random(1)
    d0 = date(2022, 1, 1)
    left = [(f"k{rnd.randint(0, 5)}", d0 + timedelta(days=rnd.randint(0, 60)), i) for i in range(300)]
    right = [(f"k{rnd.randint(0, 5)}", d0 + timedelta(days=rnd.randint(0, 60)), rnd.random()) for _ in range(200)]
    right = list({(k, d): (k, d, v) for k, d, v in right}.values())          # one snapshot per key and day
    L = spark.createDataFrame(left, ["key", "label_date", "label_no"])
    R = spark.createDataFrame(right, ["key", "feature_date", "value"])

    got = {r.label_no: (r.f_feature_date, r.f_value) for r in asof_join(L, R, "key", "label_date", "feature_date", "f_").collect()}
    for k, d, i in left:
        before = [(fd, v) for kk, fd, v in right if kk == k and fd < d]
        expected = max(before) if before else (None, None)
        assert got[i] == expected, (k, d, i)


@pytest.fixture(scope="module")
def mini_lake(spark):
    """Three users, two items, interactions spread over days, some on the same day."""
    rows, n = [], 0
    rnd = random.Random(7)
    for u in ("u1", "u2", "u3"):
        for _ in range(25):
            n += 1
            d = datetime(2021, 1, 1) + timedelta(days=rnd.randint(0, 40), hours=rnd.randint(0, 23))
            etype = rnd.choice(["review", "review", "view", "purchase"])
            rows.append((f"x{n}", u, rnd.choice(["i1", "i2"]), etype, float(rnd.randint(1, 5)) if etype == "review" else None,
                         1.0, d, "Cat_A"))
    inter = (spark.createDataFrame(rows, ["interaction_id", "user_id", "parent_asin", "event_type", "rating", "weight",
                                          "event_ts", "category"])
             .withColumn("event_date", F.to_date("event_ts"))
             .withColumn("user_idx", F.lit(0)).withColumn("item_idx", F.lit(0))
             .withColumn("source", F.lit("test")).withColumn("channel", F.lit("organic"))
             .withColumn("variant", F.lit(None).cast("string")).withColumn("ingested_at", F.current_timestamp()))
    tables.write(inter, "gold.interactions")
    items = spark.createDataFrame([("i1", 10.0, "s", "m"), ("i2", None, "s", "m")],
                                  "parent_asin string, price double, store string, main_category string")
    tables.write(items, "gold.items")

    from t4a.jobs import features
    features.run(spark)
    return inter


@pytest.fixture(scope="module")
def built(spark, mini_lake, monkeypatch_module):
    from t4a import config
    from t4a.jobs import training_set

    t = config.load()["time"]
    monkeypatch_module.setitem(t, "label_start", "2021-01-01")
    monkeypatch_module.setitem(t, "val_start", "2021-01-25")
    monkeypatch_module.setitem(t, "test_start", "2021-02-01")
    monkeypatch_module.setitem(t, "label_end", "2021-12-31")
    manifest = training_set.run(spark)
    return manifest, tables.read(spark, "gold.training_set").cache()


@pytest.fixture(scope="module")
def monkeypatch_module():
    mp = pytest.MonkeyPatch()
    yield mp
    mp.undo()


def test_no_feature_from_label_day_or_later(built):
    _, ts = built
    assert ts.count() > 0
    assert ts.where(F.col("u_feature_date") >= F.col("label_date")).count() == 0
    assert ts.where(F.col("i_feature_date") >= F.col("label_date")).count() == 0
    assert ts.where(F.col("u_last_event_ts") >= F.col("label_ts")).count() == 0


def test_features_equal_recomputation_from_the_past(spark, built, mini_lake):
    _, ts = built
    past = (ts.alias("l").join(mini_lake.alias("i"), (F.col("l.user_id") == F.col("i.user_id"))
                               & (F.col("i.event_date") < F.col("l.label_date")), "left")
            .groupBy("l.label_id").agg(F.count("i.interaction_id").alias("n_past"),
                                       F.first("l.u_n_events").alias("u_n_events")))
    bad = past.where(F.coalesce("u_n_events", F.lit(0)) != F.col("n_past")).collect()
    assert not bad, bad[:5]


def test_naive_join_leaks(spark, built):
    _, ts = built
    labels = ts.select("label_id", "user_id", "label_date")
    naive = naive_latest_join(labels, tables.read(spark, "gold.user_features"), "user_id", "feature_date", "u_")
    assert naive.where(F.col("u_feature_date") >= F.col("label_date")).count() > 0


def test_time_travel_rebuild_is_reproducible(spark, built):
    from t4a.jobs import features, training_set

    manifest, ts = built
    before = sorted(map(tuple, ts.select("label_id", "u_n_events", "i_n_events").collect()))

    # a late event: happened in January 2021, ingested only now
    late = (tables.read(spark, "gold.interactions").limit(1)
            .withColumn("interaction_id", F.lit("late-1"))
            .withColumn("event_ts", F.lit("2021-01-03 10:00:00").cast("timestamp"))
            .withColumn("event_date", F.to_date("event_ts")))
    tables.write(late, "gold.interactions", mode="append")
    features.run(spark)

    training_set.run(spark, versions=manifest["source_versions"])
    pinned = sorted(map(tuple, tables.read(spark, "gold.training_set")
                        .select("label_id", "u_n_events", "i_n_events").collect()))
    assert pinned == before

    training_set.run(spark)
    latest = sorted(map(tuple, tables.read(spark, "gold.training_set")
                        .select("label_id", "u_n_events", "i_n_events").collect()))
    assert latest != before
