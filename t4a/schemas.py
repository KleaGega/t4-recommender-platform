"""Explicit schemas: raw Amazon Reviews 2023 JSON and the Kafka message formats.

Nested fields we do not model (images, details, ...) are declared as strings: Spark then keeps
the raw JSON text, so bronze loses nothing and never fails on schema drift.
"""
from pyspark.sql.types import (ArrayType, BooleanType, DoubleType, LongType, StringType, StructField,
                               StructType)

CORRUPT = "_corrupt_record"

REVIEW_RAW = StructType([
    StructField("rating", DoubleType()),
    StructField("title", StringType()),
    StructField("text", StringType()),
    StructField("images", StringType()),
    StructField("asin", StringType()),
    StructField("parent_asin", StringType()),
    StructField("user_id", StringType()),
    StructField("timestamp", LongType()),          # epoch milliseconds
    StructField("helpful_vote", LongType()),
    StructField("verified_purchase", BooleanType()),
])

ITEM_RAW = StructType([
    StructField("main_category", StringType()),
    StructField("title", StringType()),
    StructField("average_rating", DoubleType()),
    StructField("rating_number", LongType()),
    StructField("features", ArrayType(StringType())),
    StructField("description", ArrayType(StringType())),
    StructField("price", StringType()),             # mixed: number, null or text such as "None"
    StructField("images", StringType()),
    StructField("videos", StringType()),
    StructField("store", StringType()),
    StructField("categories", ArrayType(StringType())),
    StructField("details", StringType()),
    StructField("parent_asin", StringType()),
    StructField("bought_together", StringType()),
])


def with_corrupt(schema: StructType) -> StructType:
    return StructType(schema.fields + [StructField(CORRUPT, StringType())])


# Message on Kafka topic `reviews` (review replay): raw review + routing metadata.
REVIEW_MESSAGE = StructType(REVIEW_RAW.fields + [
    StructField("category", StringType()),
    StructField("produced_at_ms", LongType()),
    StructField("run_id", StringType()),
])

# Message on Kafka topic `clicks` (session simulator and recommendation feedback).
CLICK_EVENT = StructType([
    StructField("schema_version", LongType()),
    StructField("event_id", StringType()),
    StructField("session_id", StringType()),
    StructField("user_id", StringType()),
    StructField("parent_asin", StringType()),
    StructField("category", StringType()),
    StructField("event_type", StringType()),        # view | add_to_cart | purchase | rec_click
    StructField("event_ts_ms", LongType()),
    StructField("produced_at_ms", LongType()),
    StructField("price", DoubleType()),
    StructField("channel", StringType()),           # organic | rec
    StructField("variant", StringType()),           # A/B variant of T4-C, null for organic
    StructField("request_id", StringType()),        # recommendation request of T4-C
    StructField("run_id", StringType()),
])

EVENT_TYPES = ("view", "add_to_cart", "purchase", "rec_click")
