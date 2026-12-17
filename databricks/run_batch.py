# Databricks notebook source
# Install the project wheel first, then attach this notebook to supported compute.
from factorypulse.pipeline import (
    bronze_batch,
    gold_batch,
    identifiers,
    silver_batch,
    validate_bronze,
    validate_silver,
)

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "factorypulse")
dbutils.widgets.text("input_path", "")
namespace = identifiers(dbutils.widgets.get("catalog"), dbutils.widgets.get("schema"))
input_path = dbutils.widgets.get("input_path")
if not input_path:
    raise ValueError("Set input_path to the uploaded sample_data/events.jsonl")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}")
bronze_batch(spark, input_path, namespace)
validate_bronze(spark, namespace)
silver_batch(spark, namespace)
validate_silver(spark, namespace)
gold_batch(spark, namespace)
display(spark.table(f"{namespace}.gold_daily"))
