"""Spark 3.5.3 / Scala 2.12 Kafka processor with durable Parquet sinks."""

import argparse
import json
import signal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

COUNTS = ("bikes_available", "bikes_disabled", "docks_available", "docks_disabled")
FLAGS = ("is_installed", "is_renting", "is_returning")
TIMES = ("source_reported_at", "source_status_updated_at", "ingested_at")
SCHEMA = T.StructType(
    [
        T.StructField(n, T.StringType())
        for n in ("schema_version", "event_type", "event_id", "station_id", *TIMES)
    ]
    + [T.StructField(n, T.LongType()) for n in COUNTS]
    + [T.StructField(n, T.BooleanType()) for n in FLAGS]
    + [T.StructField("_corrupt_record", T.StringType())]
)


def normalize(source):
    """Retain Kafka provenance and raw JSON; tag invalid v1 events before stateful work."""
    frame = source.withColumn("raw_json", F.col("value").cast("string"))
    frame = frame.withColumn("event", F.from_json("raw_json", SCHEMA)).select(
        "raw_json", "topic", "partition", "offset", "event.*"
    )
    frame = frame.withColumn("station_id", F.trim("station_id"))
    for name in TIMES:
        frame = frame.withColumn(name, F.to_timestamp(name))
    checks = [
        (F.col("_corrupt_record").isNotNull(), "malformed_json"),
        (F.col("schema_version") != "1.0", "unsupported_schema"),
        (F.col("event_type") != "station_observation", "unsupported_event_type"),
        (F.length("station_id") == 0, "empty_station_id"),
        (
            ~F.col("event_id").rlike(
                "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
            ),
            "invalid_event_id",
        ),
        (F.col("source_reported_at") > F.col("source_status_updated_at"), "source_time_order"),
    ]
    for name in ("schema_version", "event_type", "event_id", "station_id", *TIMES, *COUNTS, *FLAGS):
        checks.append((F.col(name).isNull(), "missing_or_invalid_" + name))
    for name in COUNTS:
        checks.append((F.col(name) < 0, "negative_" + name))
    frame = frame.withColumn(
        "errors",
        F.filter(
            F.array(*[F.when(condition, F.lit(code)) for condition, code in checks]),
            lambda item: item.isNotNull(),
        ),
    )
    return frame.withColumn("event_time", F.col("source_reported_at")).drop("_corrupt_record")


def accepted(frame):
    # Bounded deduplication: retries within the lateness horizon share event_id.
    return (
        frame.filter(F.size("errors") == 0)
        .withWatermark("event_time", "10 minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
    )


def start_queries(frame, root, available_now=False):
    queries = []
    try:
        for name, output in (
            ("accepted", accepted(frame)),
            ("quarantine", frame.filter(F.size("errors") > 0)),
        ):
            writer = (
                output.writeStream.format("parquet")
                .outputMode("append")
                .option("path", root + "/" + name)
                .option("checkpointLocation", root + "/checkpoints/" + name)
                .queryName("metrobike_" + name)
            )
            writer = (
                writer.trigger(availableNow=True)
                if available_now
                else writer.trigger(processingTime="30 seconds")
            )
            queries.append(writer.start())
        return queries
    except Exception:
        for query in queries:
            query.stop()
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="kafka:29092")
    parser.add_argument("--output", default="/state")
    parser.add_argument("--available-now", action="store_true")
    args = parser.parse_args()
    spark = (
        SparkSession.builder.appName("metrobike-stream")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    queries = []
    try:
        source = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap)
            .option("subscribe", "metrobike.station-observations")
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "true")
            .option("maxOffsetsPerTrigger", "1000")
            .load()
        )
        queries = start_queries(normalize(source), args.output, args.available_now)

        def stop(*_):
            for query in queries:
                query.stop()

        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        if args.available_now:
            for query in queries:
                query.awaitTermination()
                print(json.dumps(query.lastProgress))
            print(
                json.dumps(
                    {
                        name + "_rows": spark.read.parquet(args.output + "/" + name).count()
                        for name in ("accepted", "quarantine")
                    }
                )
            )
        else:
            spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
