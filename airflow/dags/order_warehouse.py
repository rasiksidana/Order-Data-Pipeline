"""Every 5 minutes: refresh the reports from the events Spark has loaded, and check them."""
import os
from datetime import datetime, timedelta, timezone

import psycopg
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task

DBT = "cd /opt/airflow/dbt && /home/airflow/dbt-venv/bin/dbt"
REFERENCE_TABLES = {
    "stores": ["id", "name"],
    "products": ["id", "name", "unit", "category", "price_paise"],
}


def connect(name):
    return psycopg.connect(os.environ[name], autocommit=True)


@dag(
    schedule="*/5 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
    tags=["orders"],
)
def order_warehouse():
    @task
    def copy_stores_and_products():
        with connect("SHOP_URL") as shop, connect("WAREHOUSE_URL") as warehouse, warehouse.transaction():
            for table, columns in REFERENCE_TABLES.items():
                rows = shop.execute(f"SELECT {', '.join(columns)} FROM {table}").fetchall()
                updates = ", ".join(f"{column} = excluded.{column}" for column in columns[1:])
                with warehouse.cursor() as cursor:
                    cursor.executemany(
                        f"""INSERT INTO raw.{table} ({', '.join(columns)})
                            VALUES ({', '.join(['%s'] * len(columns))})
                            ON CONFLICT (id) DO UPDATE SET {updates}, copied_at = now()""",
                        rows,
                    )
                print(f"Copied {len(rows)} {table}")

    @task
    def pick_cutoff():
        # Newer events may still be on their way, so only compare older ones.
        return (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()

    @task.sensor(poke_interval=15, timeout=900, mode="reschedule")
    def wait_for_events(up_to):
        """Waits until the shop's last event before the cutoff is in the warehouse.

        Failing here means the relay, Kafka or Spark has stopped or is far behind.
        """
        with connect("SHOP_URL") as shop, connect("WAREHOUSE_URL") as warehouse:
            newest = shop.execute(
                "SELECT id FROM order_events WHERE created_at < %s ORDER BY created_at DESC, id DESC LIMIT 1",
                (datetime.fromisoformat(up_to),),
            ).fetchone()
            # The reports leave out the last minute of loads, so wait for that too.
            return newest is None or warehouse.execute(
                """SELECT EXISTS (SELECT FROM raw.order_events
                                  WHERE event_id = %s AND loaded_at < now() - interval '1 minute')""",
                newest,
            ).fetchone()[0]

    # Builds every model and runs its tests. A failed test stops whatever depends on it.
    build_and_test = BashOperator(task_id="build_and_test", bash_command=f"{DBT} build")

    @task
    def compare_with_shop(up_to):
        from reconcile import compare

        with connect("SHOP_URL") as shop, connect("WAREHOUSE_URL") as warehouse:
            differences = compare(shop, warehouse, datetime.fromisoformat(up_to))
        if differences:
            raise ValueError("; ".join(differences))

    cutoff = pick_cutoff()
    [copy_stores_and_products(), wait_for_events(cutoff)] >> build_and_test >> compare_with_shop(cutoff)


order_warehouse()
