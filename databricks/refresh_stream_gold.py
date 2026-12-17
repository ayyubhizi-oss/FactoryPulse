# Databricks notebook source
"""Run periodically after the event Silver stream has created its table."""

from factorypulse.pipeline import gold_batch, identifiers

for name in ("catalog", "schema"):
    dbutils.widgets.text(name, "")
namespace = identifiers(dbutils.widgets.get("catalog"), dbutils.widgets.get("schema"))
gold_batch(spark, namespace, streaming=True)
display(spark.table(f"{namespace}.gold_daily_stream"))
