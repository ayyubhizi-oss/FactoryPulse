# Databricks notebook source
# ruff: noqa: F821
import json
import re
from datetime import datetime, timezone

for key, default in [
    ("schema", "factorypulse_free_test"),
    ("stream", "false"),
    ("volume", "/Volumes/workspace/fp_integration_setup/assets"),
]:
    dbutils.widgets.text(key, default)
schema = dbutils.widgets.get("schema")
volume = dbutils.widgets.get("volume")
if not re.fullmatch(r"[a-zA-Z_]\w*", schema) or not re.fullmatch(
    r"/Volumes/workspace/\w+/\w+", volume
):
    raise ValueError("Use simple schema and volume names")
ns = "workspace." + schema + "."
stream = dbutils.widgets.get("stream") == "true"
spark.conf.set("spark.sql.session.timeZone", "UTC")


def read(name, columns, optional=False):
    if optional and not spark.catalog.tableExists(ns + name):
        return []
    rows = spark.table(ns + name).selectExpr(*columns).limit(10001).collect()
    if len(rows) > 10000:
        raise ValueError("Snapshot exceeds demo size")
    return [r.asDict() for r in rows]


events = read(
    "silver_stream_events" if stream else "silver_events",
    [
        "event_id",
        "event_type",
        "date_format(event_timestamp, 'yyyy-MM-dd HH:mm:ss.SSSSSS') as event_timestamp",
        "payload",
    ],
)
for e in events:
    e.update(
        event_timestamp=e["event_timestamp"] + "+00:00",
        event_version=1,
        payload=json.loads(e["payload"]),
    )
gold = read("gold_daily_stream" if stream else "gold_daily", ["*"])
runs = read("pipeline_runs", ["*"], True)
cdc = read(
    "silver_order_history",
    ["order_id", "version", "deleted", "op", "get_json_object(image,'$.Status') as status"],
    True,
)
rejects = [] if stream else read("silver_quarantine", ["record_id", "error"])
duplicates = None if stream else spark.table(ns + "bronze_raw").count() - len(events) - len(rejects)
snapshot = dict(
    version=1,
    events=events,
    gold=gold,
    runs=runs,
    cdc=cdc,
    rejects=rejects,
    duplicates=duplicates,
    exported_at=datetime.now(timezone.utc).isoformat(),
)
target = volume + "/factorypulse-" + schema + ".json"
dbutils.fs.put(target, json.dumps(snapshot, default=str, allow_nan=False), True)
dbutils.notebook.exit(target)
