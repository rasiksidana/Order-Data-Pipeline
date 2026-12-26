from datetime import datetime, timezone

import psycopg
import simulate
from reconcile import compare


def test_a_missing_order_is_reported(shop_url, new_database):
    warehouse_url = new_database("warehouse/init.sql")
    with (psycopg.connect(shop_url, autocommit=True) as shop,
          psycopg.connect(warehouse_url, autocommit=True) as warehouse):
        simulate.backfill(shop, orders=20, days=2, seed=3)
        warehouse.execute("CREATE SCHEMA marts")
        warehouse.execute("CREATE TABLE marts.fct_orders (order_id uuid, placed_at timestamptz, total_inr numeric)")
        with warehouse.cursor() as cursor:
            cursor.executemany(
                "INSERT INTO marts.fct_orders VALUES (%s, %s, %s)",
                shop.execute("SELECT id, created_at, total_paise / 100.0 FROM orders").fetchall())
            cursor.executemany(
                """INSERT INTO raw.order_events (event_id, order_id, event_type, occurred_at, user_id, store_id,
                                                 total_paise, kafka_partition, kafka_offset)
                   VALUES (%s, %s, %s, %s, %s, 1, 1, 0, 0)""",
                shop.execute("""SELECT e.id, order_id, type, e.created_at, user_id
                                FROM order_events e JOIN orders o ON o.id = order_id""").fetchall())
        now = datetime.now(timezone.utc)
        assert compare(shop, warehouse, now) == []

        warehouse.execute("DELETE FROM marts.fct_orders WHERE order_id = (SELECT order_id FROM marts.fct_orders LIMIT 1)")
        assert [difference.split(":")[0] for difference in compare(shop, warehouse, now)] == [
            "orders", "order value in paise"]
