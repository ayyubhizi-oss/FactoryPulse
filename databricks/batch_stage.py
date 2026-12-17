# Databricks notebook source
dbutils.widgets.text("wheel_path", "")
wheel_path = dbutils.widgets.get("wheel_path")
if not wheel_path.startswith("/Volumes/") or not wheel_path.endswith(".whl"):
    raise ValueError("Set wheel_path to a wheel in a Unity Catalog volume")

# COMMAND ----------

# MAGIC %pip install $wheel_path

# COMMAND ----------

import logging

from factorypulse.pipeline import (
    bronze_batch,
    gold_batch,
    identifiers,
    silver_batch,
    validate_bronze,
    validate_silver,
)

for name in ("catalog", "schema", "input_path", "stage"):
    dbutils.widgets.text(name, "")
namespace = identifiers(dbutils.widgets.get("catalog"), dbutils.widgets.get("schema"))
stage = dbutils.widgets.get("stage")
logging.basicConfig(level=logging.INFO)
logging.info("Running FactoryPulse stage %s", stage)
if stage == "bronze":
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}")
    bronze_batch(spark, dbutils.widgets.get("input_path"), namespace)
elif stage == "bronze_validation":
    validate_bronze(spark, namespace)
elif stage == "silver":
    silver_batch(spark, namespace)
elif stage == "silver_quality":
    validate_silver(spark, namespace)
elif stage == "gold":
    gold_batch(spark, namespace)
elif stage == "report":
    display(spark.table(f"{namespace}.gold_daily"))
else:
    raise ValueError(f"Unknown stage: {stage}")
