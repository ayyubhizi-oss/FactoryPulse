# Databricks notebook source
dbutils.widgets.text("wheel_path", "")
wheel_path = dbutils.widgets.get("wheel_path")
if not wheel_path.startswith("/Volumes/") or not wheel_path.endswith(".whl"):
    raise ValueError("Provide the wheel path")

# COMMAND ----------

# MAGIC %pip install $wheel_path

# COMMAND ----------

import json
from uuid import uuid4

from factorypulse.pipeline import (
    cdc_stream,
    monitor,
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


# A replay with a lost checkpoint after a committed MERGE must not duplicate history.
def kafka_change(op, n):
    payload = json.loads(change(op, n))["payload"]
    payload["source"].update(
        name="factorypulse",
        db="FactoryPulse",
        schema="dbo",
        table="ProductionOrders",
        snapshot="true" if op == "r" else "false",
    )
    return ('{"OrderID":9}', json.dumps(payload), "factorypulse.FactoryPulse.dbo.ProductionOrders")


rows = [kafka_change("r", 0), kafka_change("u", 2), kafka_change("d", 3), kafka_change("c", 4)]


def append_changes(records):
    spark.createDataFrame(records, "raw_key STRING,raw_value STRING,topic STRING").write.format(
        "delta"
    ).mode("append").saveAsTable(f"{namespace}.bronze_kafka")


checkpoint = wheel_path.rsplit("/", 1)[0] + "/checkpoints/verify-" + uuid4().hex
append_changes(rows)
for suffix in ("/initial", "/rebuilt"):
    monitor(cdc_stream(spark, namespace, checkpoint + suffix, available_now=True))
    assert spark.table(f"{namespace}.silver_order_history").count() == 4
append_changes([kafka_change("d", 5), kafka_change("u", 2)])
monitor(cdc_stream(spark, namespace, checkpoint + "/rebuilt", available_now=True))
assert spark.table(f"{namespace}.silver_orders_cdc").first().deleted
assert spark.table(f"{namespace}.silver_order_history").count() == 5
dbutils.notebook.exit(json.dumps(dict(cdc_versions=5, deleted=True, checkpoint_rebuilt=True)))
