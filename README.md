# Order data pipeline

Every change to an order in a grocery app becomes an event. This pipeline streams those events through Kafka and Spark into a warehouse, where dbt turns them into sales reports and Airflow checks every few minutes that nothing went missing.

It reads the database of my other project, [quick-commerce-orders](https://github.com/rasiksidana/quick-commerce-orders). This is a portfolio project: the shop, its customers and its orders are made up by a simulator.

**Built with:** Python, SQL, Kafka, Spark Structured Streaming, Airflow, dbt, PostgreSQL, Streamlit and Docker.

![Dashboard with revenue per day, delivery time by hour, best-selling products and pipeline health](docs/dashboard.png)

## Results

| Test | Result |
| --- | --- |
| Loading a backlog of 965,811 events (200,000 orders) | 62 seconds from a cold start, about 19,600 events per second once running |
| Delay from the shop to the warehouse, at 50 new orders per second | 2.5 seconds median, 3.6 seconds p95 |
| Killing the relay and Spark twice while loading 20,000 orders | Events, orders and order value matched the shop exactly |
| Sending 7 bad messages and 500 repeated events | All 7 set aside with the right reason, all 500 repeats ignored |

The first two rows are the median of 3 runs.

These ran on one 4-core cloud machine with 15 GB of memory that also ran the databases and Kafka, so treat the numbers as a guide for that setup. To repeat them, run `tests/benchmark.sh`. It deletes this project's Docker volumes first.

## Run it

You need Docker with about 6 GB of memory.

```sh
docker compose up --build
```

This fills the shop with 30 days of past orders, then adds about one new order per second.

| Open | To see |
| --- | --- |
| http://localhost:8501 | The dashboard. The reports take a few minutes to appear the first time |
| http://localhost:8080 | Airflow and its runs |

`docker compose down -v` stops everything and deletes the data.

## How it works

```mermaid
flowchart LR
  shop[(Shop database)] -->|new events| relay[Relay]
  relay --> kafka[Kafka]
  kafka --> spark[Spark: check and load]
  spark -->|valid| raw[(Warehouse: raw)]
  spark -->|bad| rejected[(Rejected, with the reason)]
  raw --> dbt[dbt: build and test]
  dbt --> marts[(Warehouse: marts)]
  marts --> dashboard[Dashboard]
  airflow[Airflow] -.->|every 5 minutes| dbt
  airflow -.->|compares| shop
  airflow -.->|compares| marts
```

### Reading the shop without missing an event

The shop saves an event in the same transaction as the change it describes, in a table called `order_events`. The relay copies new rows to Kafka.

Asking for "ids higher than the last one I read" loses events. Ids are handed out before a transaction commits, so event 10 can appear before event 9, and the relay would move past 9 for ever. Instead, [`relay.py`](ingest/relay.py) finds when the oldest open transaction began and reads only events older than that, because no more of those can appear. The cost is that one transaction left open holds up the relay until it ends.

### Counting every event once

The relay and Spark both save their place only after their work is done. If either stops halfway, it repeats some events when it starts again. That is safe because the warehouse uses the event id as its primary key and ignores one it already has:

```sql
INSERT INTO raw.order_events (...) SELECT ... FROM raw.incoming_events
ON CONFLICT (event_id) DO NOTHING
```

So events can be delivered more than once, but are counted once.

### Keeping bad data out

Spark checks each message before loading it ([`checks.py`](streaming/checks.py)). It rejects messages that aren't JSON, lack a field, have an unknown type or a badly formed id, come from the future, or have items that don't add up to the total. Rejected messages are kept with the reason, so they can be looked into and one bad message can't stop the rest.

To see it happen, run `docker compose exec relay python send_bad_events.py`.

### Building the reports

| Table | One row for each |
| --- | --- |
| `marts.fct_orders` | Order, with its status, the time of each step and its revenue |
| `marts.fct_order_items` | Product in an order, at the price charged |
| `marts.dim_products`, `marts.dim_stores` | Product, store |
| `marts.daily_store_sales` | Store and day, in Indian time |

The two `fct` tables are incremental: dbt works out again only the orders that got a new event, however late it came. Each run also uses one cutoff time for every table, so the tables agree with each other while Spark keeps loading.

### The Airflow run

1. Copy the stores and products from the shop.
2. Wait until the shop's events are in the warehouse. If they don't arrive in 15 minutes, the run fails, which means the relay, Kafka or Spark is stuck.
3. Build the tables and run 19 data tests and 1 unit test.
4. Compare events, orders and order value in the shop and the warehouse. Any difference fails the run.

## Test it

```sh
pip install -r tests/requirements.txt   # Python 3.12 and Java 17 or 21
docker compose up -d --wait shop-db     # any PostgreSQL will do
TEST_DATABASE_SERVER=postgresql://postgres:postgres@localhost:5433 pytest
```

The 15 tests include an event committed out of order and every kind of bad message.

`tests/end_to_end.sh` runs the whole pipeline, kills the relay and Spark twice while they work, sends bad messages and repeats, then checks that the warehouse matches the shop. Start it with an empty pipeline (`docker compose down -v`). GitHub Actions runs both on every push.

## Use it with the real app

The shop database here has the same tables as quick-commerce-orders, so the app can use it directly. With the pipeline running, start the app's API, worker and gateway with:

```sh
export DATABASE_URL=postgres://postgres:postgres@localhost:5433/quickcommerce
```

Orders you place in the app then appear in the warehouse. Stop the simulator first with `docker compose stop live-orders`, because the app's worker moves every open order along, including simulated ones.

## Where things are

| Folder | What it holds |
| --- | --- |
| `source` | The shop's tables, and the read-only login the pipeline uses |
| `ingest` | The relay, the order simulator and the bad message sender |
| `streaming` | The Spark job and its checks |
| `warehouse` | The raw tables |
| `dbt` | The report tables and their tests |
| `airflow` | The scheduled run and the comparison |
| `dashboard` | The Streamlit dashboard |

## What a real company would change

- **Reading the database:** a tool such as Debezium reads PostgreSQL's own change log, so it needs no polling and an open transaction doesn't hold up everyone else's events.
- **The warehouse:** PostgreSQL is fine at this size. Billions of rows need a column store such as BigQuery, Snowflake or Redshift.
- **More than one machine:** Kafka has one broker and Spark runs on one machine here, so losing that machine stops the pipeline.
- **Alerts:** a failed run shows in Airflow, but nobody gets a message about it.
- **Passwords:** they are written in `docker-compose.yml`, which is only acceptable on your own computer.
