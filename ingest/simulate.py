"""Creates made-up orders in the shop's database.

  python simulate.py backfill --orders 20000 --days 30   past orders, all finished
  python simulate.py live --rate 1                       new orders per second, until stopped

It writes the same rows that quick-commerce-orders writes, but it does not touch
stock. Run the backfill before the relay starts, because it writes old dates.
"""
import argparse
import heapq
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

import psycopg

IST = timezone(timedelta(hours=5, minutes=30))
# How busy each hour is, from midnight. Breakfast and evening peaks.
HOUR_WEIGHTS = [2, 1, 1, 1, 1, 2, 5, 9, 10, 8, 7, 7, 8, 7, 5, 5, 6, 9, 13, 15, 14, 10, 6, 4]
STORE_WEIGHTS = {1: 60, 2: 40}
PRODUCT_WEIGHTS = [9, 10, 6, 5, 16, 7, 8, 8, 9, 4, 6, 3, 8, 3, 4, 2]
MESSAGES = {
    "PENDING_PAYMENT": "Items held for you. Waiting for payment.",
    "PAYMENT_FAILED": "The payment failed. You can try again.",
    "CONFIRMED": "Payment received. Your order is confirmed.",
    "PACKING": "The store is packing your order.",
    "OUT_FOR_DELIVERY": "Your rider is on the way.",
    "DELIVERED": "Delivered.",
    "CANCELLED": "Order cancelled.",
    "EXPIRED": "Payment did not arrive in time, so the items went back on the shelf.",
    "REFUNDED": "Your money has been refunded.",
}
NOT_A_STATUS = {"PAYMENT_FAILED", "REFUNDED"}


def journey(rng, store_id, hour):
    """Makes up what happens to one order: (event type, seconds after it was placed)."""
    steps = [("PENDING_PAYMENT", 0.0)]
    at = rng.uniform(8, 50)
    if rng.random() < 0.06:
        steps.append(("PAYMENT_FAILED", at))
        at += rng.uniform(10, 40)
    outcome = rng.random()
    if outcome < 0.05:
        return steps + [("EXPIRED", 120 + rng.uniform(0, 2))]
    if outcome < 0.07:
        return steps + [("CANCELLED", at)]
    steps.append(("CONFIRMED", at))
    if outcome < 0.09:
        at += rng.uniform(5, 60)
        return steps + [("CANCELLED", at), ("REFUNDED", at + rng.uniform(1, 5))]
    # The evening rush slows both stores, and the second one more.
    busy = 1.0 if hour not in range(18, 22) else (1.45 if store_id == 2 else 1.15)
    for step, median in (("PACKING", 45), ("OUT_FOR_DELIVERY", 170), ("DELIVERED", 520)):
        at += median * busy * rng.lognormvariate(0, 0.35)
        steps.append((step, at))
    return steps


def new_order(rng, products, customers, placed_at):
    store_id = rng.choices(list(STORE_WEIGHTS), STORE_WEIGHTS.values())[0]
    weights = [PRODUCT_WEIGHTS[i % len(PRODUCT_WEIGHTS)] for i in range(len(products))]
    chosen = set(rng.choices(products, weights, k=rng.choice([1, 2, 2, 3, 3, 4, 5])))
    return {
        "id": uuid.UUID(int=rng.getrandbits(128), version=4),
        "user_id": rng.choice(customers),
        "store_id": store_id,
        "items": [(product, rng.choice([1, 1, 1, 2, 2, 3]), price) for product, price in sorted(chosen)],
        "journey": journey(rng, store_id, placed_at.astimezone(IST).hour),
    }


def total(order):
    return sum(quantity * price for _, quantity, price in order["items"])


def load_products(shop):
    return shop.execute("SELECT id, price_paise FROM products WHERE NOT is_demo ORDER BY id").fetchall()


def make_customers(rng, count):
    return [uuid.UUID(int=rng.getrandbits(128), version=4) for _ in range(count)]


def random_past_time(rng, days, until):
    """A random moment, busier at peak hours and at weekends."""
    while True:
        day = (until - timedelta(days=rng.randrange(days))).astimezone(IST)
        if day.weekday() < 5 and rng.random() < 0.25:
            continue
        hour = rng.choices(range(24), HOUR_WEIGHTS)[0]
        moment = day.replace(hour=hour, minute=rng.randrange(60), second=rng.randrange(60),
                             microsecond=rng.randrange(1_000_000))
        if moment < until:
            return moment


def backfill(shop, orders, days, seed):
    rng = random.Random(seed)
    products = load_products(shop)
    customers = make_customers(rng, max(orders // 8, 1))
    # Two hours is longer than any order takes, so none is left half finished.
    until = datetime.now(timezone.utc) - timedelta(hours=2)
    placed = [(at, new_order(rng, products, customers, at))
              for at in (random_past_time(rng, days, until) for _ in range(orders))]
    events = sorted((at + timedelta(seconds=after), order["id"], step)
                    for at, order in placed for step, after in order["journey"])

    with shop.transaction(), shop.cursor() as cursor:
        with cursor.copy(
            """COPY orders (id, user_id, store_id, status, total_paise, idempotency_key, request_hash,
                            expires_at, created_at, updated_at) FROM STDIN"""
        ) as copy:
            for at, order in placed:
                status = [step for step, _ in order["journey"] if step not in NOT_A_STATUS][-1]
                finished = at + timedelta(seconds=order["journey"][-1][1])
                copy.write_row((order["id"], order["user_id"], order["store_id"], status, total(order),
                                str(order["id"]), "simulated", at + timedelta(minutes=2), at, finished))
        with cursor.copy("COPY order_items (order_id, product_id, quantity, price_paise) FROM STDIN") as copy:
            for _, order in placed:
                for item in order["items"]:
                    copy.write_row((order["id"], *item))
        with cursor.copy(
            "COPY order_events (order_id, type, message, created_at, published_at) FROM STDIN"
        ) as copy:
            for at, order_id, step in events:
                copy.write_row((order_id, step, MESSAGES[step], at, at))
    print(f"Added {orders} orders and {len(events)} events over {days} days")


def place(shop, order):
    shop.execute(
        """INSERT INTO orders (id, user_id, store_id, status, total_paise, idempotency_key, request_hash, expires_at)
           VALUES (%s, %s, %s, 'PENDING_PAYMENT', %s, %s, 'simulated', now() + interval '2 minutes')""",
        (order["id"], order["user_id"], order["store_id"], total(order), str(order["id"])),
    )
    with shop.cursor() as cursor:
        cursor.executemany(
            "INSERT INTO order_items (order_id, product_id, quantity, price_paise) VALUES (%s, %s, %s, %s)",
            [(order["id"], *item) for item in order["items"]],
        )


def add_event(shop, order_id, step):
    if step != "PENDING_PAYMENT" and step not in NOT_A_STATUS:
        shop.execute("UPDATE orders SET status = %s, updated_at = now() WHERE id = %s", (step, order_id))
    shop.execute(
        "INSERT INTO order_events (order_id, type, message, published_at) VALUES (%s, %s, %s, now())",
        (order_id, step, MESSAGES[step]),
    )


def unfinished_orders(shop, rng, now):
    """Picks up simulated orders that were on their way when the simulator last stopped."""
    rows = shop.execute(
        """SELECT id, store_id, status FROM orders WHERE request_hash = 'simulated'
           AND status IN ('PENDING_PAYMENT', 'CONFIRMED', 'PACKING', 'OUT_FOR_DELIVERY')"""
    ).fetchall()
    remaining = ["CONFIRMED", "PACKING", "OUT_FOR_DELIVERY", "DELIVERED"]
    for order_id, _store_id, status in rows:
        steps = remaining[remaining.index(status) + 1:] if status in remaining else ["EXPIRED"]
        at = now
        for step in steps:
            at += rng.uniform(20, 200)
            yield at, order_id, step


def live(shop, rate, seconds):
    rng = random.Random()
    products = load_products(shop)
    customers = make_customers(rng, 2000)
    started = time.monotonic()
    waiting = [(at, str(order_id), step) for at, order_id, step in unfinished_orders(shop, rng, started)]
    heapq.heapify(waiting)
    next_order = started
    placed = 0
    while seconds is None or time.monotonic() - started < seconds:
        now = time.monotonic()
        while next_order <= now:
            order = new_order(rng, products, customers, datetime.now(timezone.utc))
            with shop.transaction():
                place(shop, order)
                add_event(shop, order["id"], "PENDING_PAYMENT")
            for step, after in order["journey"][1:]:
                heapq.heappush(waiting, (now + after, str(order["id"]), step))
            placed += 1
            next_order += rng.expovariate(rate)
        while waiting and waiting[0][0] <= now:
            _, order_id, step = heapq.heappop(waiting)
            with shop.transaction():
                add_event(shop, order_id, step)
        time.sleep(0.02)
    print(f"Placed {placed} orders in {seconds} seconds")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    modes = parser.add_subparsers(dest="mode", required=True)
    past = modes.add_parser("backfill")
    past.add_argument("--orders", type=int, default=20000)
    past.add_argument("--days", type=int, default=30)
    past.add_argument("--seed", type=int, default=7)
    past.add_argument("--if-empty", action="store_true", help="do nothing if the shop already has orders")
    now = modes.add_parser("live")
    now.add_argument("--rate", type=float, default=1, help="average orders per second")
    now.add_argument("--seconds", type=float, help="stop after this long")
    args = parser.parse_args()

    with psycopg.connect(os.environ["SHOP_ADMIN_URL"], autocommit=True) as shop:
        if args.mode == "live":
            live(shop, args.rate, args.seconds)
        elif args.if_empty and shop.execute("SELECT EXISTS (SELECT FROM orders)").fetchone()[0]:
            print("The shop already has orders, so nothing was added")
        else:
            backfill(shop, args.orders, args.days, args.seed)


if __name__ == "__main__":
    main()
