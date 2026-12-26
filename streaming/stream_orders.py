"""Reads order events from Kafka and loads them into the warehouse in small batches.

If the job stops after writing a batch but before noting that it finished, Spark
runs that batch again. The merge below adds only events the warehouse doesn't
have, so the result is the same as if it had run once.
"""
import os

import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from checks import check_events

WAREHOUSE = {
    "host": os.environ.get("WAREHOUSE_HOST", "warehouse"),
    "port": os.environ.get("WAREHOUSE_PORT", "5432"),
    "dbname": os.environ.get("WAREHOUSE_DB", "warehouse"),
    "user": os.environ.get("WAREHOUSE_USER", "warehouse"),
    "password": os.environ.get("WAREHOUSE_PASSWORD", "warehouse"),
}
JDBC_URL = f"jdbc:postgresql://{WAREHOUSE['host']}:{WAREHOUSE['port']}/{WAREHOUSE['dbname']}"

EVENT_COLUMNS = [
    "event_id", "order_id", "event_type", "occurred_at", "user_id", "store_id", "total_paise",
    "items", "kafka_partition", "kafka_offset",
]

ADD_EVENTS = f"""
INSERT INTO raw.order_events ({', '.join(EVENT_COLUMNS)})
SELECT DISTINCT ON (event_id) event_id, order_id::uuid, event_type, occurred_at, user_id::uuid,
       store_id, total_paise, items::jsonb, kafka_partition, kafka_offset
FROM raw.incoming_events
ORDER BY event_id, kafka_partition, kafka_offset
ON CONFLICT (event_id) DO NOTHING
"""
ADD_REJECTS = """
INSERT INTO raw.rejected_events (kafka_partition, kafka_offset, reason, message)
SELECT kafka_partition, kafka_offset, reason, message FROM raw.incoming_rejects
ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING
"""


def write_incoming(rows: DataFrame, table: str):
    (rows.write.format("jdbc").mode("append")
     .option("url", JDBC_URL).option("dbtable", table)
     .option("user", WAREHOUSE["user"]).option("password", WAREHOUSE["password"])
     .option("driver", "org.postgresql.Driver")
     .option("stringtype", "unspecified")
     .option("batchsize", 5000)
     .option("reWriteBatchedInserts", "true")
     .save())


def load_batch(messages: DataFrame, batch_id: int):
    checked = check_events(messages).persist()
    try:
        with psycopg.connect(**WAREHOUSE) as warehouse:
            warehouse.execute("TRUNCATE raw.incoming_events, raw.incoming_rejects")
        events = (
            checked.where("reason IS NULL")
            .withColumn("items", F.to_json("items"))
            .withColumnsRenamed({"partition": "kafka_partition", "offset": "kafka_offset"})
            .select(EVENT_COLUMNS)
        )
        rejects = checked.where("reason IS NOT NULL").select(
            F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"), "reason",
            # PostgreSQL can't store a zero character in text.
            F.translate("message", "\0", "").alias("message"),
        )
        write_incoming(events, "raw.incoming_events")
        write_incoming(rejects, "raw.incoming_rejects")

        with psycopg.connect(**WAREHOUSE) as warehouse:
            valid = warehouse.execute("SELECT count(*) FROM raw.incoming_events").fetchone()[0]
            added = warehouse.execute(ADD_EVENTS).rowcount
            rejected = warehouse.execute("SELECT count(*) FROM raw.incoming_rejects").fetchone()[0]
            warehouse.execute(ADD_REJECTS)
            warehouse.execute(
                "INSERT INTO raw.load_batches (received, added, duplicates, rejected) VALUES (%s, %s, %s, %s)",
                (valid + rejected, added, valid - added, rejected),
            )
        print(f"Batch {batch_id}: {added} added, {valid - added} already there, {rejected} rejected")
    finally:
        checked.unpersist()


def main():
    spark = (
        SparkSession.builder.appName("order-events")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ["KAFKA_SERVERS"])
        .option("subscribe", os.environ.get("TOPIC", "order-events"))
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", os.environ.get("MAX_EVENTS_PER_BATCH", "50000"))
        .load()
    )
    (messages.writeStream
     .foreachBatch(load_batch)
     .option("checkpointLocation", os.environ.get("CHECKPOINT_DIR", "/checkpoints/order-events"))
     .trigger(processingTime="2 seconds")
     .start()
     .awaitTermination())


if __name__ == "__main__":
    main()
