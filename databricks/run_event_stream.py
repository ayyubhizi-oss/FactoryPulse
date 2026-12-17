# Databricks notebook source
from factorypulse.pipeline import monitor, event_stream, identifiers

for name in ("catalog", "schema", "checkpoint"):
    dbutils.widgets.text(name, "")
namespace = identifiers(dbutils.widgets.get("catalog"), dbutils.widgets.get("schema"))
dbutils.widgets.dropdown("refresh_gold", "false", ["false", "true"])
dbutils.widgets.dropdown("available_now", "true", ["true", "false"])
monitor(
    event_stream(
        spark,
        namespace,
        dbutils.widgets.get("checkpoint"),
        refresh_gold=dbutils.widgets.get("refresh_gold") == "true",
        available_now=dbutils.widgets.get("available_now") == "true",
    )
)
