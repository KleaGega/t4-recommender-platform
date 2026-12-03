from datetime import datetime

from pyspark.sql import functions as F

from t4a.quality import REVIEW_RULES, deduplicate, evaluate, rule_stats


def _reviews(spark, rows):
    cols = ["user_id", "parent_asin", "rating", "review_ts", "title", "text", "helpful_vote", "in_catalog",
            "_corrupt_record", "_ingest_ts"]
    return spark.createDataFrame(rows, cols)


def test_every_review_rule_detects_its_problem(spark):
    ts, now = datetime(2021, 5, 1), datetime(2024, 1, 1)
    good = ("u1", "i1", 5.0, ts, "t", "text", 0, True, None, now)
    rows = [
        good,
        ("u2", "i1", 4.0, ts, "t", "x", 0, True, "{broken", now),      # r01
        (None, "i1", 4.0, ts, "t", "x", 0, True, None, now),           # r02
        ("u3", " ", 4.0, ts, "t", "x", 0, True, None, now),            # r03
        ("u4", "i1", 0.0, ts, "t", "x", 0, True, None, now),           # r04
        ("u5", "i1", 4.0, datetime(2099, 1, 1), "t", "x", 0, True, None, now),  # r05
        ("u6", "i1", 4.0, ts, "", "  ", 0, True, None, now),           # r06
        ("u7", "i1", 4.0, ts, "t", "x", -1, True, None, now),          # r07
        ("u8", "i1", 4.0, ts, "t", "x" * 20001, 0, True, None, now),   # r08 (warn)
        ("u9", "i9", 4.0, ts, "t", "x", 0, False, None, now),          # r09 (warn)
    ]
    ev = evaluate(_reviews(spark, rows), REVIEW_RULES).cache()
    n, failed = rule_stats(ev, REVIEW_RULES)
    assert n == len(rows)
    assert all(failed[r.name] == 1 for r in REVIEW_RULES), failed

    kept = ev.where(F.size("_dq_failed") == 0)
    assert sorted(r.user_id for r in kept.collect()) == ["u1", "u8", "u9"]   # warn rules keep the row
    warned = {r.user_id: r.dq_warnings for r in kept.collect()}
    assert warned["u8"] == ["r08_text_length_reasonable"] and warned["u9"] == ["r09_item_in_catalog"]


def test_deduplicate_keeps_newest(spark):
    df = spark.createDataFrame([("k1", 1, "old"), ("k1", 3, "new"), ("k2", 1, "only")], ["key", "_ingest_ts", "v"])
    out = {r.key: r.v for r in deduplicate(df, "key", "_ingest_ts").collect()}
    assert out == {"k1": "new", "k2": "only"}
