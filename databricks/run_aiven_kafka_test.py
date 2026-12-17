# Databricks notebook source
# ruff: noqa: E402, F821
dbutils.widgets.text("wheel_path", "")
wheel_path = dbutils.widgets.get("wheel_path")
if not wheel_path.startswith("/Volumes/") or not wheel_path.endswith(".whl"):
    raise ValueError("Set wheel_path to a wheel in a Unity Catalog volume")

# COMMAND ----------

# MAGIC %pip install $wheel_path

# COMMAND ----------

from pyspark.sql import functions as F

from factorypulse.events import generate_events, serialize
from factorypulse.pipeline import bronze_stream, identifiers, monitor
from factorypulse.security import kafka_options

dbutils.widgets.dropdown("protocol", "SASL_SSL", ["SASL_SSL", "PLAINTEXT"])
dbutils.widgets.dropdown("mechanism", "SCRAM-SHA-512", ["SCRAM-SHA-512", "SCRAM-SHA-256", "PLAIN"])
dbutils.widgets.text("secret_scope", "")
dbutils.widgets.dropdown("private_ca", "true", ["true", "false"])
dbutils.widgets.dropdown("available_now", "true", ["true", "false"])
dbutils.widgets.text("fixture_count", "5")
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

# Produce deterministic synthetic events to the single ACL-scoped test topic.
payloads = [serialize(event) for event in generate_events(fixture_count, seed=42)]
fixture = spark.createDataFrame([(payload,) for payload in payloads], "value STRING")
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
    dbutils.widgets.get("checkpoint"),
    namespace,
    security=security,
    available_now=dbutils.widgets.get("available_now") == "true",
)
monitor(query)

bronze = spark.table(f"{namespace}.bronze_kafka")
actual = bronze.filter(F.col("topic") == topic).count()
if actual < fixture_count:
    raise AssertionError(f"Expected at least {fixture_count} Bronze rows, found {actual}")
print(f"Kafka-to-Bronze integration check passed with {actual} rows")
