"""Turns Kafka messages into typed columns and decides which ones can be trusted."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType, IntegerType, LongType, StringType, StructField, StructType, TimestampType,
)

EVENT_TYPES = [
    "PENDING_PAYMENT", "PAYMENT_FAILED", "CONFIRMED", "PACKING", "OUT_FOR_DELIVERY",
    "DELIVERED", "CANCELLED", "EXPIRED", "REFUND_DUE", "REFUNDED",
]
UUID = "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"

ITEM = StructType([
    StructField("product_id", IntegerType()),
    StructField("quantity", IntegerType()),
    StructField("price_paise", LongType()),
])
EVENT = StructType([
    StructField("event_id", LongType()),
    StructField("order_id", StringType()),
    StructField("event_type", StringType()),
    StructField("occurred_at", TimestampType()),
    StructField("user_id", StringType()),
    StructField("store_id", IntegerType()),
    StructField("total_paise", LongType()),
    StructField("items", ArrayType(ITEM)),
])
REQUIRED = [field.name for field in EVENT.fields if field.name != "items"]


def check_events(messages: DataFrame) -> DataFrame:
    """Adds the event's columns and `reason`, which is null when the event is valid.

    Expects Kafka's columns: value, partition, offset and timestamp.
    """
    text = F.col("value").cast("string")
    parsed = (
        messages
        .withColumn("message", text)
        .withColumn("is_object", F.coalesce(F.get_json_object(text, "$").startswith("{"), F.lit(False)))
        .withColumn("event", F.from_json(text, EVENT))
        .select("message", "is_object", "partition", "offset", "timestamp", "event.*")
    )

    placed = F.col("event_type") == "PENDING_PAYMENT"
    missing = F.lit(False)
    for name in REQUIRED:
        missing = missing | F.col(name).isNull()
    # A missing number would make a comparison null rather than false, so it
    # counts as bad.
    good_items = F.coalesce(
        F.size("items") > 0, F.lit(False)
    ) & F.coalesce(
        F.forall("items", lambda i: i.product_id.isNotNull() & (i.quantity > 0) & (i.price_paise >= 0)), F.lit(False)
    )
    items_total = F.aggregate(
        "items", F.lit(0).cast("long"), lambda sum_, i: sum_ + i.quantity * i.price_paise
    )
    reason = (
        F.when(~F.col("is_object"), "not_json")
        .when(missing, "missing_field")
        .when(~F.col("event_type").isin(EVENT_TYPES), "unknown_event_type")
        .when(~F.col("order_id").rlike(UUID) | ~F.col("user_id").rlike(UUID), "bad_id")
        .when(F.col("occurred_at") > F.col("timestamp") + F.expr("INTERVAL 1 HOUR"), "future_time")
        .when(placed & ~good_items, "bad_items")
        .when(placed & (items_total != F.col("total_paise")), "total_mismatch")
    )
    return parsed.withColumn("reason", reason).drop("is_object", "timestamp")
