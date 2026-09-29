"""Real Spark/Postgres crash-window test; isolated schema and temporary Parquet only."""

import json
import tempfile
from datetime import datetime
from uuid import uuid4

import psycopg
from psycopg import sql
from pyspark.sql import SparkSession

from metrobike_intelligence.storage.postgres import run_migrations
from metrobike_intelligence.storage.streaming import persist_events
from metrobike_intelligence.streaming.persistence_job import start_persistence

spark = (
    SparkSession.builder.master("local[2]")
    .appName("persistence-checks")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
schema = "test_spark_" + uuid4().hex


def connection():
    conn = psycopg.connect(connect_timeout=10, autocommit=True)
    conn.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
    return conn


def writer(batch, batch_id):
    with connection() as conn:
        persist_events(conn, (row.asDict() for row in batch.toLocalIterator()))


def crash_after_commit(batch, batch_id):
    writer(batch, batch_id)
    raise RuntimeError("intentional test failure after DB commit before Spark checkpoint")


with psycopg.connect(autocommit=True) as admin:
    admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    try:
        with connection() as conn:
            run_migrations(conn)
        with tempfile.TemporaryDirectory() as root:
            row = dict(
                station_id="isolated-fixture",
                event_id=str(uuid4()),
                source_reported_at=datetime(2026, 9, 29),
                source_status_updated_at=datetime(2026, 9, 29),
                ingested_at=datetime(2026, 9, 29),
                bikes_available=1,
                bikes_disabled=0,
                docks_available=9,
                docks_disabled=0,
                is_installed=True,
                is_renting=True,
                is_returning=True,
                topic="fixture-only",
                partition=0,
                offset=0,
                raw_json=json.dumps({"fixture": True}),
            )
            spark.createDataFrame([row, row]).write.parquet(root + "/accepted")
            query = start_persistence(spark, root, True, crash_after_commit)
            try:
                query.awaitTermination()
                raise AssertionError("Expected injected failure")
            except Exception as error:
                assert "intentional test failure" in str(error)
            with connection() as conn:
                assert conn.execute("SELECT count(*) FROM station_availability").fetchone()[0] == 1
            # Same checkpoint replays the committed-but-uncheckpointed batch.
            start_persistence(spark, root, True, writer).awaitTermination()
            start_persistence(spark, root, True, writer).awaitTermination()
            with connection() as conn:
                assert conn.execute("SELECT count(*) FROM station_availability").fetchone()[0] == 1
                assert (
                    conn.execute("SELECT count(*) FROM streaming_event_receipts").fetchone()[0] == 1
                )
            assert spark.read.parquet(root + "/accepted").count() == 2
            print("PASS: commit/checkpoint failure, replay, restart, durable logical uniqueness")
    finally:
        admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
        spark.stop()
