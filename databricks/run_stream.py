# Databricks notebook source
# ruff: noqa: E402, F821
dbutils.widgets.text("wheel_path", "")
wheel_path = dbutils.widgets.get("wheel_path")
if not wheel_path.startswith("/Volumes/") or not wheel_path.endswith(".whl"):
    raise ValueError("Set wheel_path to a wheel in a Unity Catalog volume")

# COMMAND ----------

# MAGIC %pip install $wheel_path

# COMMAND ----------

from factorypulse.pipeline import bronze_stream, identifiers, monitor
from factorypulse.security import kafka_options

dbutils.widgets.dropdown("protocol", "SASL_SSL", ["SASL_SSL", "PLAINTEXT"])
dbutils.widgets.dropdown("mechanism", "SCRAM-SHA-512", ["SCRAM-SHA-512", "SCRAM-SHA-256", "PLAIN"])
dbutils.widgets.text("secret_scope", "")
dbutils.widgets.dropdown("private_ca", "false", ["true", "false"])
dbutils.widgets.dropdown("available_now", "true", ["true", "false"])
dbutils.widgets.text("expected_rows", "0")
for name in ("catalog", "schema", "bootstrap", "topic_pattern", "checkpoint"):
    dbutils.widgets.text(name, "")
namespace = identifiers(dbutils.widgets.get("catalog"), dbutils.widgets.get("schema"))
expected_rows = int(dbutils.widgets.get("expected_rows"))
if expected_rows < 0:
    raise ValueError("expected_rows must be nonnegative")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}")
query = bronze_stream(
    spark,
    dbutils.widgets.get("bootstrap"),
    dbutils.widgets.get("topic_pattern"),
    dbutils.widgets.get("checkpoint"),
    namespace,
    security=kafka_options(
        dbutils.widgets.get("protocol"),
        dbutils.widgets.get("mechanism"),
        dbutils.widgets.get("secret_scope"),
        dbutils.secrets.get,
        private_ca=dbutils.widgets.get("private_ca") == "true",
    ),
    available_now=dbutils.widgets.get("available_now") == "true",
)
monitor(query)
if expected_rows:
    count = spark.table(f"{namespace}.bronze_kafka").count()
    if count < expected_rows:
        raise AssertionError(f"Expected at least {expected_rows} Bronze rows, found {count}")
    print(f"Kafka-to-Bronze integration check passed with {count} rows")
