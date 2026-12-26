import json
from datetime import datetime, timezone

import pytest
from pyspark.sql import SparkSession

from checks import check_events
from send_bad_events import bad_messages

GOOD = {
    "event_id": 1,
    "order_id": "8a4f0d0e-2f0e-4a51-9d1c-5b2f6a3c1d10",
    "event_type": "PENDING_PAYMENT",
    "occurred_at": "2026-01-01T10:00:00.123456+00:00",
    "user_id": "1b9d6bcd-bbfd-4b2d-9b5d-ab8dfbbd4bed",
    "store_id": 1,
    "total_paise": 11000,
    "items": [{"product_id": 1, "quantity": 2, "price_paise": 4500},
              {"product_id": 9, "quantity": 1, "price_paise": 2000}],
}


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[1]").config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", 1).config("spark.ui.enabled", False).getOrCreate())
    yield session
    session.stop()


def reasons(spark, messages):
    sent_at = datetime(2026, 1, 1, 10, 0, 5, tzinfo=timezone.utc)
    rows = [(message.encode(), 0, offset, sent_at) for offset, message in enumerate(messages)]
    frame = spark.createDataFrame(rows, "value binary, partition int, offset long, timestamp timestamp")
    return [row["reason"] for row in check_events(frame).orderBy("offset").collect()]


def test_valid_events_pass(spark):
    confirmed = {**GOOD, "event_id": 2, "event_type": "CONFIRMED", "items": None}
    assert reasons(spark, [json.dumps(GOOD), json.dumps(confirmed)]) == [None, None]


def test_bad_events_get_the_right_reason(spark):
    expected, messages = zip(*bad_messages(GOOD))
    assert reasons(spark, messages) == list(expected)


@pytest.mark.parametrize("item", [
    {"product_id": 1, "quantity": 0, "price_paise": 4500},
    {"product_id": 1, "quantity": 1, "price_paise": -1},
    {"product_id": None, "quantity": 1, "price_paise": 11000},
    {"product_id": 1, "price_paise": 11000},
])
def test_items_that_make_no_sense_are_rejected(spark, item):
    assert reasons(spark, [json.dumps({**GOOD, "items": [item]})]) == ["bad_items"]


@pytest.mark.parametrize("message", ["", "null", "[]", "42", '"text"'])
def test_messages_that_are_not_objects_are_rejected(spark, message):
    assert reasons(spark, [message]) == ["not_json"]
