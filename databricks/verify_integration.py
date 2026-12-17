# Databricks notebook source
"""Run in an isolated schema; leaves test tables for inspection."""

import json
from uuid import uuid4

from factorypulse.pipeline import (
    bronze_batch,
    gold_batch,
    identifiers,
    merge_cdc_batch,
    merge_event_batch,
    silver_batch,
)

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("input_path", "")
catalog = dbutils.widgets.get("catalog")
namespace = identifiers(catalog, "factorypulse_test_" + uuid4().hex[:12])
input_path = dbutils.widgets.get("input_path")
if not input_path:
    raise ValueError("Set input_path to sample_data/events.jsonl in a volume")
spark.sql(f"CREATE SCHEMA {namespace}")
print(f"Test tables will remain in {namespace}")

for _ in range(2):
    bronze_batch(spark, input_path, namespace)
    silver_batch(spark, namespace)
    gold_batch(spark, namespace)
    assert spark.table(f"{namespace}.silver_events").count() == 20
    assert spark.table(f"{namespace}.silver_quarantine").count() == 0
    result = spark.table(f"{namespace}.gold_daily").first()
    assert (result.units_completed, result.quality_checks, result.quality_failures) == (44, 4, 1)
    assert spark.table(f"{namespace}.gold_shift_daily").first().units_completed == 44
    counts = {
        row.status: row["count"] for row in spark.table(f"{namespace}.gold_order_counts").collect()
    }
    assert counts == {"completed": 1, "cancelled": 1}

raw = (
    spark.read.text(input_path)
    .filter("get_json_object(value, '$.event_type') = 'order_created'")
    .first()
    .value
)
different = json.loads(raw)
different["payload"]["target_quantity"] += 1
bad_records = [("1", raw), ("2", json.dumps(different)), ("3", "{broken")]
spark.createDataFrame(bad_records, "record_id STRING, raw_value STRING").write.format("delta").mode(
    "overwrite"
).option("overwriteSchema", "true").saveAsTable(f"{namespace}.bronze_raw")
silver_batch(spark, namespace)
assert spark.table(f"{namespace}.silver_quarantine").count() == 3
assert spark.table(f"{namespace}.silver_events").count() == 0


def change(op, position, status="planned"):
    image = {"OrderID": 9, "Status": status}
    source = {
        "commit_lsn": f"00000000:00000000:{position:04x}",
        "change_lsn": "00000000:00000000:0001",
        "event_serial_no": 1,
    }
    return json.dumps(
        {
            "payload": {
                "op": op,
                "source": source,
                "after": None if op == "d" else image,
                "before": image if op == "d" else None,
            }
        }
    )


def cdc_batch(*records):
    return spark.createDataFrame([(r,) for r in records], "raw_value STRING")


merge_cdc_batch(cdc_batch(change("r", 0), change("u", 2)), 1, namespace)
merge_cdc_batch(cdc_batch(change("d", 3), change("u", 2)), 2, namespace)
merge_cdc_batch(cdc_batch(change("u", 2), change("d", 3), None), 3, namespace)
state = spark.table(f"{namespace}.silver_orders_cdc").first()
assert state.deleted is True and state.order_id == 9
try:
    merge_cdc_batch(cdc_batch(change("d", 3, "conflict")), 4, namespace)
    raise AssertionError("Expected conflicting version to fail")
except ValueError:
    pass
try:
    merge_cdc_batch(cdc_batch('{"op":"u","after":{"OrderID":9}}'), 5, namespace)
    raise AssertionError("Expected missing source metadata to fail")
except ValueError:
    pass

assert spark.table(f"{namespace}.silver_order_history").count() == 3
try:
    merge_cdc_batch(cdc_batch(change("u", 2, "changed"), change("c", 4)), 6, namespace)
    raise AssertionError("Expected historical conflict to reject entire batch")
except ValueError as exc:
    assert "conflicts with source history" in str(exc)
assert spark.table(f"{namespace}.silver_order_history").count() == 3
merge_cdc_batch(cdc_batch(change("c", 4)), 7, namespace)
assert not spark.table(f"{namespace}.silver_orders_cdc").first().deleted

line = spark.read.text(input_path).first().value
event_batch = spark.createDataFrame([(line,), (line,)], "raw_value STRING")
merge_event_batch(event_batch, 1, namespace)
merge_event_batch(event_batch, 2, namespace)
assert spark.table(f"{namespace}.silver_stream_events").count() == 1
print("FactoryPulse integration assertions passed")
