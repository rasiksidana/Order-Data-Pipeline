"""Sends messages with known problems to Kafka, to show what the pipeline does with them."""
import json
import os

import psycopg
from confluent_kafka import Producer

from relay import START, TOPIC, fetch_new_events, to_message


def bad_messages(good):
    """Returns (expected reason, message). `good` is a valid order-placed event."""
    def changed(**fields):
        return json.dumps({**good, **fields})

    without_order = {key: value for key, value in good.items() if key != "order_id"}
    return [
        ("not_json", "{this is not json"),
        ("missing_field", json.dumps(without_order)),
        ("unknown_event_type", changed(event_type="TELEPORTED")),
        ("bad_id", changed(order_id="12345")),
        ("bad_items", changed(items=[])),
        ("total_mismatch", changed(total_paise=good["total_paise"] + 1)),
        ("future_time", changed(occurred_at="2099-01-01T00:00:00+00:00")),
    ]


def main():
    with psycopg.connect(os.environ["SHOP_URL"], autocommit=True) as shop:
        events = [to_message(row) for row in fetch_new_events(shop, START, 500)]
    good = next(event for event in events if event["event_type"] == "PENDING_PAYMENT")
    producer = Producer({"bootstrap.servers": os.environ["KAFKA_SERVERS"]})
    bad = bad_messages(good)
    for _, message in bad:
        producer.produce(TOPIC, key="bad", value=message)
    for event in events:
        producer.produce(TOPIC, key=event["order_id"], value=json.dumps(event))
    if producer.flush(30):
        raise RuntimeError("Kafka did not confirm every message")
    print(f"Sent {len(bad)} bad messages and {len(events)} copies of events that were already sent")


if __name__ == "__main__":
    main()
