"""Simulated user population and item popularity for the simulators (and for T4-C A/B tests).

Simulated users are sampled from REAL users with history, so the recommenders of T4-B can
score them, and their category affinity comes from their real history. All randomness is
derived from hashes of (user_id, seed): the same config always gives the same population.
"""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from t4a import config, metrics, tables


def _uniform(col: str, seed: int, salt: str):
    """Deterministic U[0,1) from a hash of the column, the seed and a salt."""
    h = F.conv(F.substring(F.sha2(F.concat_ws("|", F.col(col), F.lit(str(seed)), F.lit(salt)), 256), 1, 8), 16, 10)
    return h.cast("double") / F.lit(float(16 ** 8))


def run(spark: SparkSession) -> None:
    cfg = config.load()
    pc = cfg["population"]
    categories = cfg["categories"]
    stream_start = cfg["time"]["stream_start"]
    inter = tables.read(spark, "gold.interactions").where(F.col("source") != "clickstream")
    if stream_start:
        inter = inter.where(F.col("event_ts") < F.lit(stream_start).cast("timestamp"))

    with metrics.track("population", size=pc["size"]) as m:
        stats = inter.groupBy("user_id", "user_idx").agg(
            F.count(F.lit(1)).alias("history_interactions"),
            F.avg("rating").alias("history_avg_rating"),
            *[F.sum((F.col("category") == c).cast("long")).alias(f"c_{i}") for i, c in enumerate(categories)])
        eligible = stats.where(F.col("history_interactions") >= pc["min_interactions"])
        sample = (eligible.withColumn("_order", F.sha2(F.concat_ws("|", "user_id", F.lit(str(pc["seed"]))), 256))
                  .orderBy("_order").limit(pc["size"]).drop("_order"))

        a = float(pc["affinity_smoothing"])
        denom = F.col("history_interactions") + F.lit(a * len(categories))
        affinity = F.create_map(*[x for i, c in enumerate(categories)
                                  for x in (F.lit(c), F.round((F.col(f"c_{i}") + a) / denom, 4))])

        personas = list(pc["personas"].items())
        u = _uniform("user_id", pc["seed"], "persona")
        persona, acc = None, 0.0
        for name, p in personas:
            acc += p["share"]
            persona = F.when(u < acc, F.lit(name)) if persona is None else persona.when(u < acc, F.lit(name))
        persona = persona.otherwise(F.lit(personas[-1][0]))

        users = sample.select(
            F.col("user_id").alias("sim_user_id"), "user_id", "user_idx",
            persona.alias("persona"),
            affinity.alias("category_affinity"),
            # sessions per day grow with the real activity of the user, 0.3 .. ~4
            F.round(F.lit(0.3) + _uniform("user_id", pc["seed"], "rate") * F.log1p("history_interactions"), 3)
             .alias("sessions_per_day"),
            F.round(_uniform("user_id", pc["seed"], "price"), 3).alias("price_sensitivity"),
            "history_interactions",
            F.round("history_avg_rating", 3).alias("history_avg_rating"),
            F.lit(int(pc["seed"])).alias("population_seed"),
            F.current_timestamp().alias("created_at"),
        )
        tables.write(users, "gold.simulated_users")
        users = tables.read(spark, "gold.simulated_users")
        m["rows_out"] = users.count()

        (users.select("sim_user_id", "persona", F.to_json("category_affinity").alias("category_affinity"),
                      "sessions_per_day", "price_sensitivity")
         .coalesce(1).write.mode("overwrite").parquet(tables.export_path("simulated_users")))

        items = tables.read(spark, "gold.items").select("parent_asin", "category", "price")
        popularity = (inter.groupBy("parent_asin").agg(F.count(F.lit(1)).alias("popularity"))
                      .join(items, "parent_asin", "inner"))
        popularity.coalesce(1).write.mode("overwrite").parquet(tables.export_path("item_popularity"))
        m["items_exported"] = popularity.count()


def main(args) -> None:
    from t4a.spark import get_spark

    run(get_spark("t4a-population"))
