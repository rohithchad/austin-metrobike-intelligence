"""Real Spark tests; synthetic fixtures stay in a temporary directory, never Kafka."""

import json
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession

from metrobike_intelligence.streaming.spark_job import normalize, start_queries

spark = (
    SparkSession.builder.master("local[2]")
    .appName("spark-checks")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
event = dict(
    schema_version="1.0",
    event_type="station_observation",
    event_id="00000000-0000-5000-8000-000000000001",
    station_id=" 1 ",
    source_reported_at="2026-09-29T09:00:00Z",
    source_status_updated_at="2026-09-29T09:00:01Z",
    ingested_at="2026-09-29T09:00:02Z",
    bikes_available=3,
    bikes_disabled=1,
    docks_available=11,
    docks_disabled=0,
    is_installed=True,
    is_renting=True,
    is_returning=True,
)
try:
    with tempfile.TemporaryDirectory() as tmp:
        inputs = Path(tmp) / "inputs"
        inputs.mkdir()

        def write(name, payloads):
            rows = [
                dict(value=json.dumps(p), topic="fixture", partition=0, offset=i)
                for i, p in enumerate(payloads)
            ]
            (inputs / name).write_text("\n".join(json.dumps(row) for row in rows))

        write(
            "first.json",
            [
                event,
                event,
                dict(event, bikes_available=-1),
                {},
                dict(event, source_reported_at="bad timestamp"),
                dict(event, is_renting="yes"),
            ],
        )
        schema = "value string, topic string, partition int, offset long"
        source = spark.readStream.schema(schema).json(str(inputs))

        def run():
            for query in start_queries(normalize(source), tmp + "/output", True):
                query.awaitTermination()

        run()
        good = spark.read.parquet(tmp + "/output/accepted")
        assert good.count() == 1
        assert good.first().station_id == "1"
        assert spark.read.parquet(tmp + "/output/quarantine").count() == 4
        write("second.json", [event, dict(event, event_id="00000000-0000-5000-8000-000000000002")])
        run()
        assert spark.read.parquet(tmp + "/output/accepted").count() == 2
        write(
            "third.json",
            [
                dict(
                    event,
                    event_id="00000000-0000-5000-8000-000000000003",
                    source_reported_at="2026-09-29T10:00:00Z",
                    source_status_updated_at="2026-09-29T10:00:01Z",
                )
            ],
        )
        run()
        write("late.json", [dict(event, event_id="00000000-0000-5000-8000-000000000004")])
        run()
        assert spark.read.parquet(tmp + "/output/accepted").count() == 3
        run()
        assert spark.read.parquet(tmp + "/output/accepted").count() == 3
        print("PASS: parsing, missing/invalid records, normalization, deduplication, restart")
finally:
    spark.stop()
