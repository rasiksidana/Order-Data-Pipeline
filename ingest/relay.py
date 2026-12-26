"""Copies new rows of the shop's order_events table to Kafka.

The shop writes an event in the same transaction as the change it describes, so
the table never disagrees with the orders. The relay sends each event at least
once: it saves its place only after Kafka confirms the messages. If it stops in
between, it sends some events again, and the warehouse ignores the copies.
"""
import json
import os
import signal
import time
from datetime import datetime, timezone

import psycopg
from confluent_kafka import Producer

TOPIC = os.environ.get("TOPIC", "order-events")
BATCH_SIZE = int(os.environ.get("RELAY_BATCH_SIZE", "5000"))
IDLE_SECONDS = 0.5
CURSOR = "order-events"
START = (datetime(1970, 1, 1, tzinfo=timezone.utc), 0)

# Event ids are handed out before a transaction commits, so event 10 can become
# visible before event 9. Reading "id > last id" would then skip 9 for ever.
#
# created_at is the time its transaction began. So every event older than the
# oldest transaction still open has already been committed, and it is safe to
# read up to there. The 100 ms covers a transaction that has only just begun and
# isn't listed yet.
SAFE_UNTIL = """
SELECT least(clock_timestamp(), min(xact_start)) - interval '100 milliseconds'
FROM pg_stat_activity
WHERE datname = current_database() AND backend_type = 'client backend'
  AND pid <> pg_backend_pid()
"""

# The items and total of an order never change after it is placed, so it is safe
# to read them now even if the event is older.
NEW_EVENTS = """
WITH batch AS (
  SELECT id, order_id, type, created_at FROM order_events
  WHERE (created_at, id) > (%s, %s) AND created_at < %s
  ORDER BY created_at, id LIMIT %s
)
SELECT b.id, b.order_id, b.type, b.created_at, o.user_id, o.store_id, o.total_paise,
       CASE WHEN b.type = 'PENDING_PAYMENT' THEN
         (SELECT json_agg(json_build_object('product_id', i.product_id, 'quantity', i.quantity,
                                            'price_paise', i.price_paise) ORDER BY i.product_id)
          FROM order_items i WHERE i.order_id = b.order_id)
       END
FROM batch b JOIN orders o ON o.id = b.order_id
ORDER BY b.created_at, b.id
"""


def fetch_new_events(shop, cursor, limit=BATCH_SIZE):
    """Returns the next events after `cursor`, a (created_at, id) pair, oldest first."""
    # Two statements on an autocommit connection, so the second one sees
    # everything that was committed before the limit was worked out.
    safe_until = shop.execute(SAFE_UNTIL).fetchone()[0]
    return shop.execute(NEW_EVENTS, (*cursor, safe_until, limit)).fetchall()


def to_message(row):
    event_id, order_id, event_type, created_at, user_id, store_id, total_paise, items = row
    return {
        "event_id": event_id,
        "order_id": str(order_id),
        "event_type": event_type,
        "occurred_at": created_at.astimezone(timezone.utc).isoformat(),
        "user_id": str(user_id),
        "store_id": store_id,
        "total_paise": total_paise,
        "items": items,
    }


def load_cursor(shop):
    row = shop.execute(
        "SELECT last_event_at, last_event_id FROM pipeline.relay_cursor WHERE name = %s", (CURSOR,)
    ).fetchone()
    return row or START


def save_cursor(shop, cursor):
    shop.execute(
        """INSERT INTO pipeline.relay_cursor (name, last_event_at, last_event_id) VALUES (%s, %s, %s)
           ON CONFLICT (name) DO UPDATE SET last_event_at = excluded.last_event_at,
             last_event_id = excluded.last_event_id, updated_at = now()""",
        (CURSOR, *cursor),
    )


def send(producer, rows):
    """Sends the events and waits until Kafka has confirmed every one."""
    failures = []

    def confirmed(error, _message):
        if error:
            failures.append(error)

    for row in rows:
        message = to_message(row)
        # The order id is the key, so one order's events stay in order.
        producer.produce(TOPIC, key=message["order_id"], value=json.dumps(message), on_delivery=confirmed)
        producer.poll(0)
    unsent = producer.flush(60)
    if failures or unsent:
        raise RuntimeError(f"Kafka did not confirm {len(failures) + unsent} events: {failures[:1]}")


def main():
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    producer = Producer({
        "bootstrap.servers": os.environ["KAFKA_SERVERS"],
        "enable.idempotence": True,
        "compression.type": "lz4",
        "linger.ms": 20,
        "queue.buffering.max.messages": BATCH_SIZE * 2,
    })
    with psycopg.connect(os.environ["SHOP_URL"], autocommit=True) as shop:
        cursor = load_cursor(shop)
        print(f"Relay started after event {cursor[1]}")
        while running:
            rows = fetch_new_events(shop, cursor)
            if rows:
                send(producer, rows)
                cursor = (rows[-1][3], rows[-1][0])
                save_cursor(shop, cursor)
                print(f"Sent {len(rows)} events, up to {cursor[0]:%Y-%m-%d %H:%M:%S}")
            if len(rows) < BATCH_SIZE:
                time.sleep(IDLE_SECONDS)


if __name__ == "__main__":
    main()
