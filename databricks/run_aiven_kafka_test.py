# Databricks notebook source
# ruff: noqa: E402, F821
dbutils.widgets.text("wheel_path", "")
wheel_path = dbutils.widgets.get("wheel_path")
if not wheel_path.startswith("/Volumes/") or not wheel_path.endswith(".whl"):
    raise ValueError("Set wheel_path to a wheel in a Unity Catalog volume")

# COMMAND ----------

# MAGIC %pip install $wheel_path

# COMMAND ----------

import json
from uuid import uuid4, uuid5
from factorypulse.pipeline import event_stream, gold_batch
from pyspark.sql import functions as F

from factorypulse.events import generate_events, serialize
from factorypulse.pipeline import bronze_stream, identifiers, monitor
from factorypulse.security import kafka_options

dbutils.widgets.dropdown("protocol", "SASL_SSL", ["SASL_SSL", "PLAINTEXT"])
dbutils.widgets.dropdown("mechanism", "SCRAM-SHA-512", ["SCRAM-SHA-512", "SCRAM-SHA-256", "PLAIN"])
dbutils.widgets.text("secret_scope", "")
dbutils.widgets.dropdown("private_ca", "true", ["true", "false"])
dbutils.widgets.dropdown("available_now", "true", ["true", "false"])
dbutils.widgets.text("fixture_count", "20")
for name in (
    "catalog",
    "schema",
    "bootstrap",
    "topic",
    "topic_pattern",
    "checkpoint",
):
    dbutils.widgets.text(name, "")

namespace = identifiers(dbutils.widgets.get("catalog"), dbutils.widgets.get("schema"))
bootstrap = dbutils.widgets.get("bootstrap")
topic = dbutils.widgets.get("topic")
fixture_count = int(dbutils.widgets.get("fixture_count"))
if fixture_count < 1:
    raise ValueError("fixture_count must be positive")
security = kafka_options(
    dbutils.widgets.get("protocol"),
    dbutils.widgets.get("mechanism"),
    dbutils.widgets.get("secret_scope"),
    dbutils.secrets.get,
    private_ca=dbutils.widgets.get("private_ca") == "true",
)

run = uuid4()
if fixture_count != 20:
    raise ValueError("Integration requires the 20-event reference cycle")
namespace = identifiers(
    dbutils.widgets.get("catalog"), dbutils.widgets.get("schema") + "_" + run.hex[:12]
)
checkpoint = dbutils.widgets.get("checkpoint").rstrip("/") + "/" + run.hex
payloads = [
    serialize(dict(e, event_id=str(uuid5(run, e["event_id"]))))
    for e in generate_events(fixture_count)
]
fixture = spark.createDataFrame([(run.hex, p) for p in payloads], "key STRING,value STRING")
(
    fixture.write.format("kafka")
    .option("kafka.bootstrap.servers", bootstrap)
    .option("topic", topic)
    .options(**security)
    .save()
)
print(f"Published {fixture_count} synthetic events to {topic}")

# Consume those events through FactoryPulse's Kafka-to-Delta Bronze stream.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}")
query = bronze_stream(
    spark,
    bootstrap,
    dbutils.widgets.get("topic_pattern"),
    checkpoint + "/bronze",
    namespace,
    security=security,
    available_now=dbutils.widgets.get("available_now") == "true",
)
monitor(query)

bronze = spark.table(f"{namespace}.bronze_kafka")


def verify():
    rows = (
        bronze.filter((F.col("topic") == topic) & (F.col("raw_key") == run.hex))
        .select("raw_value")
        .limit(21)
        .collect()
    )
    if sorted(r.raw_value for r in rows) != sorted(payloads):
        raise AssertionError("Missing or repeated records for this run")


verify()
for attempt in range(2):
    if attempt:
        monitor(
            bronze_stream(
                spark,
                bootstrap,
                dbutils.widgets.get("topic_pattern"),
                checkpoint + "/bronze",
                namespace,
                security=security,
                available_now=True,
            )
        )
        verify()
    monitor(
        event_stream(spark, namespace, checkpoint + "/silver", available_now=True, run_key=run.hex)
    )
    assert {r.event_id for r in spark.table(f"{namespace}.silver_stream_events").collect()} == {
        json.loads(p)["event_id"] for p in payloads
    }
    assert spark.table(f"{namespace}.silver_stream_events").count() == 20
    gold_batch(spark, namespace, streaming=True)
    daily = spark.table(f"{namespace}.gold_daily_stream").collect()
    assert len(daily) == 1 and (
        daily[0].units_completed,
        daily[0].quality_checks,
        daily[0].quality_failures,
        daily[0].quality_failure_rate,
    ) == (44, 4, 1, 0.25)
dbutils.notebook.exit(
    json.dumps(dict(run=run.hex, schema=namespace, matched=20, units=44, restart=True))
)
