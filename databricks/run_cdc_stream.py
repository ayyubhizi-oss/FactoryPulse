# Databricks notebook source
from factorypulse.pipeline import monitor, cdc_stream, identifiers

for name in ("catalog", "schema", "checkpoint"):
    dbutils.widgets.text(name, "")
namespace = identifiers(dbutils.widgets.get("catalog"), dbutils.widgets.get("schema"))
dbutils.widgets.dropdown("available_now", "true", ["true", "false"])
query = cdc_stream(
    spark,
    namespace,
    dbutils.widgets.get("checkpoint"),
    available_now=dbutils.widgets.get("available_now") == "true",
)
monitor(query)
