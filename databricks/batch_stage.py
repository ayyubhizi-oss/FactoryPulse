# Databricks notebook source
dbutils.widgets.text("wheel_path", "")
wheel_path = dbutils.widgets.get("wheel_path")
if not wheel_path.startswith("/Volumes/") or not wheel_path.endswith(".whl"):
    raise ValueError("Set wheel_path to a wheel in a Unity Catalog volume")

# COMMAND ----------

# MAGIC %pip install $wheel_path

# COMMAND ----------

import logging
import time
import json
from uuid import uuid4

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
dbutils.widgets.text("execution_id", "")
execution_id = dbutils.widgets.get("execution_id") or uuid4().hex
started = time.monotonic()
status = "failed"
rows = rejected = None
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}")
try:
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
    table = {
        "bronze": "bronze_raw",
        "bronze_validation": "bronze_raw",
        "silver": "silver_events",
        "silver_quality": "silver_events",
        "gold": "gold_daily",
        "report": "gold_daily",
    }[stage]
    rows = spark.table(f"{namespace}.{table}").count()
    if stage.startswith("silver"):
        rejected = spark.table(f"{namespace}.silver_quarantine").count()
    status = "success"
finally:
    metrics = dict(
        execution_id=execution_id,
        stage=stage,
        status=status,
        seconds=round(time.monotonic() - started, 3),
        rows=rows,
        rejected=rejected,
    )
    logging.info(json.dumps(metrics))
    try:
        spark.createDataFrame(
            [tuple(metrics.values())],
            "execution_id STRING,stage STRING,status STRING,seconds DOUBLE,rows LONG,rejected LONG",
        ).selectExpr("*", "current_timestamp() as recorded_at").write.format("delta").mode(
            "append"
        ).saveAsTable(f"{namespace}.pipeline_runs")
    except Exception:
        if status == "success":
            raise
        logging.error("Unable to persist failure metrics")
