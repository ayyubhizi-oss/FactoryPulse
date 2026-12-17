# Databricks notebook source
"""Verify the deterministic fixture after the six-task batch workflow."""

import json
import re

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "factorypulse_free_test")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
if not all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", part) for part in (catalog, schema)):
    raise ValueError("Invalid catalog or schema name")
namespace = f"`{catalog}`.`{schema}`"
daily = spark.table(f"{namespace}.gold_daily").first().asDict()
result = {
    "bronze": spark.table(f"{namespace}.bronze_raw").count(),
    "silver": spark.table(f"{namespace}.silver_events").count(),
    "quarantine": spark.table(f"{namespace}.silver_quarantine").count(),
    "units": daily["units_completed"],
    "quality_checks": daily["quality_checks"],
    "quality_failures": daily["quality_failures"],
    "failure_rate": daily["quality_failure_rate"],
}
assert result == {
    "bronze": 20,
    "silver": 20,
    "quarantine": 0,
    "units": 44,
    "quality_checks": 4,
    "quality_failures": 1,
    "failure_rate": 0.25,
}, result
dbutils.notebook.exit(json.dumps(result))
