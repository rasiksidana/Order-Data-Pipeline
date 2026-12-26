import random
import time
from datetime import datetime, timezone

import psycopg

import simulate
from relay import START, fetch_new_events, to_message


def place_order(shop):
    """Places an order on an open transaction, without committing it."""
    rng = random.Random()
    products = simulate.load_products(shop)
    order = simulate.new_order(rng, products, simulate.make_customers(rng, 1), datetime.now(timezone.utc))
    simulate.place(shop, order)
    simulate.add_event(shop, order["id"], "PENDING_PAYMENT")
    return order


def fetch_soon(shop, cursor, limit=100):
    time.sleep(0.15)  # the relay leaves out the last 100 ms
    return fetch_new_events(shop, cursor, limit)


def cursor_after(rows):
    return rows[-1][3], rows[-1][0]


def test_event_committed_late_is_not_skipped(shop_url):
    with (psycopg.connect(shop_url) as slow, psycopg.connect(shop_url) as fast,
          psycopg.connect(shop_url, autocommit=True) as relay):
        slow_order = place_order(slow)  # takes the lower event id, and stays open
        fast_order = place_order(fast)
        fast.commit()

        # The fast order is visible. Sending it now would move past the slow one.
        assert relay.execute("SELECT count(*) FROM order_events").fetchone()[0] == 1
        assert fetch_soon(relay, START) == []

        slow.commit()
        assert [row[1] for row in fetch_soon(relay, START)] == [slow_order["id"], fast_order["id"]]


def test_reading_in_small_batches_returns_every_event_once(shop_url):
    with psycopg.connect(shop_url, autocommit=True) as shop:
        simulate.backfill(shop, orders=200, days=3, seed=1)
        expected = shop.execute("SELECT count(*) FROM order_events").fetchone()[0]
        cursor, seen = START, []
        while rows := fetch_new_events(shop, cursor, 37):
            seen += [row[0] for row in rows]
            cursor = cursor_after(rows)
    assert len(seen) == expected
    assert len(set(seen)) == expected


def test_only_the_first_event_carries_the_items(shop_url):
    with psycopg.connect(shop_url, autocommit=True) as shop:
        order = place_order(shop)
        simulate.add_event(shop, order["id"], "CONFIRMED")
        placed, confirmed = [to_message(row) for row in fetch_soon(shop, START)]
    assert sum(item["quantity"] * item["price_paise"] for item in placed["items"]) == placed["total_paise"]
    assert confirmed["items"] is None
    assert confirmed["order_id"] == placed["order_id"]
