"""Resume committed historical Parquet into PostgreSQL using a separate checkpoint."""

import argparse
import json
import signal

import psycopg
from pyspark.sql import SparkSession

from metrobike_intelligence.storage.streaming import persist_events


def write_batch(batch, batch_id):
    # libpq PG* environment keeps passwords out of Spark plans and command arguments.
    with psycopg.connect(connect_timeout=10) as connection:
        count = persist_events(connection, (row.asDict() for row in batch.toLocalIterator()))
    print(
        json.dumps({"stage": "postgres", "batch_id": batch_id, "new_receipts": count}), flush=True
    )


def start_persistence(spark, root, available_now=False, writer=write_batch):
    archive = root + "/accepted"
    # A committed archive must exist first; do not guess a schema or silently skip it.
    schema = spark.read.parquet(archive).schema
    source = spark.readStream.schema(schema).option("maxFilesPerTrigger", 20).parquet(archive)
    output = (
        source.writeStream.foreachBatch(writer)
        .option("checkpointLocation", root + "/checkpoints/postgres-v1")
        .queryName("metrobike_postgres")
    )
    output = (
        output.trigger(availableNow=True)
        if available_now
        else output.trigger(processingTime="30 seconds")
    )
    return output.start()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default="/state")
    parser.add_argument("--available-now", action="store_true")
    args = parser.parse_args()
    spark = (
        SparkSession.builder.appName("metrobike-persistence")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    query = None
    try:
        query = start_persistence(spark, args.output, args.available_now)
        signal.signal(signal.SIGTERM, lambda *_: query.stop())
        signal.signal(signal.SIGINT, lambda *_: query.stop())
        query.awaitTermination()
        print(json.dumps(query.lastProgress))
    finally:
        if query is not None:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
