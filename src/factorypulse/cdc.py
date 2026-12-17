"""Debezium SQL Server ordering and state reconciliation helpers.

Snapshots are accepted only as a baseline for a new key. This supports one initial
snapshot per source lifecycle, not incremental snapshots or connector resets.
"""

from __future__ import annotations

import json
import re

LSN = re.compile(r"^[0-9a-fA-F]{8}:[0-9a-fA-F]{8}:[0-9a-fA-F]{4}$")


def normalize_lsn(value: str) -> str:
    if not isinstance(value, str) or not LSN.fullmatch(value):
        raise ValueError("missing or malformed SQL Server LSN")
    return value.replace(":", "").lower()


def parse_change(envelope: dict) -> dict:
    """Return a comparable version and retained delete marker; reject ambiguity."""
    if not isinstance(envelope, dict):
        raise ValueError("CDC envelope must be an object")
    payload = envelope.get("payload", envelope)
    if not isinstance(payload, dict):
        raise ValueError("tombstone has no change envelope")
    op = payload.get("op")
    if op not in ("r", "c", "u", "d"):
        raise ValueError("unsupported CDC operation")
    source = payload.get("source", {})
    if not isinstance(source, dict):
        raise ValueError("source metadata must be an object")
    expected = {
        "db": "FactoryPulse",
        "schema": "dbo",
        "table": "ProductionOrders",
        "name": "factorypulse",
    }
    if any(source.get(k, v) != v for k, v in expected.items()):
        raise ValueError("unexpected CDC source")
    if op == "r" and source.get("snapshot", "true") not in ("true", "first", "last", True):
        raise ValueError("only initial snapshots are supported")
    image = payload.get("before") if op == "d" else payload.get("after")
    if not isinstance(image, dict) or image.get("OrderID") is None:
        raise ValueError("missing order image or OrderID")
    order_id = image["OrderID"]
    if type(order_id) is not int or not 0 < order_id <= 2147483647:
        raise ValueError("OrderID must be a positive integer")
    if op == "d" and payload.get("after") is not None:
        raise ValueError("delete must have no after image")
    if op == "r":
        version = (0, "", "", 0)
    else:
        serial = source.get("event_serial_no")
        if not re.fullmatch(r"[0-9]{1,20}", str(serial)):
            raise ValueError("missing event_serial_no")
        version = (
            1,
            normalize_lsn(source.get("commit_lsn")),
            normalize_lsn(source.get("change_lsn")),
            int(serial),
        )
    return {
        "order_id": order_id,
        "version": version,
        "deleted": op == "d",
        "image": image,
        "op": op,
    }


def reconcile(current: dict | None, incoming: dict) -> dict:
    """Reject conflicting equal versions; older and identical changes are no-ops."""
    if current and current["order_id"] != incoming["order_id"]:
        raise ValueError("different order keys")
    if current is None or incoming["version"] > current["version"]:
        return incoming
    if incoming["version"] == current["version"] and incoming != current:
        raise ValueError("conflicting changes share a source version")
    return current


def ledger_row(raw: str, raw_key: str | None = None, *, kafka=False):
    """Normalize one source change. Kafka records must identify the configured source and key."""
    envelope = json.loads(raw)
    change = parse_change(envelope)
    payload = envelope.get("payload", envelope)
    if kafka:
        source = payload.get("source", {})
        if not {"db", "schema", "table", "name"}.issubset(source):
            raise ValueError("incomplete source identity")
        if change["op"] == "r" and "snapshot" not in source:
            raise ValueError("missing snapshot flag")
        key = json.loads(raw_key) if raw_key else None
        if isinstance(key, dict):
            key = key.get("payload", key)
        if (
            not isinstance(key, dict)
            or type(key.get("OrderID")) is not int
            or key["OrderID"] != change["order_id"]
        ):
            raise ValueError("missing or mismatched Kafka key")
    phase, commit, position, serial = change["version"]
    version = f"{phase}{commit:0<20}{position:0<20}{serial:020d}"

    def canonical(value):
        return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)

    return (
        change["order_id"],
        version,
        change["deleted"],
        canonical(change["image"]),
        change["op"],
        canonical(payload.get("before")),
    )


def ledger_sql(history: str, incoming: str):
    """SQL for validated internal identifiers. A single writer owns this ledger."""
    conflicts = f"""
        SELECT order_id, version FROM {incoming}
        GROUP BY order_id, version HAVING COUNT(*) > 1
        UNION ALL
        SELECT s.order_id, s.version FROM {incoming} s
        JOIN {history} t ON t.order_id=s.order_id AND t.version=s.version
        WHERE s.image <> t.image OR s.op <> t.op OR s.before_image <> t.before_image
        LIMIT 1"""
    insert = f"""
        MERGE INTO {history} AS t USING {incoming} AS s
        ON t.order_id=s.order_id AND t.version=s.version
        WHEN NOT MATCHED THEN INSERT (order_id,version,deleted,image,op,before_image)
        VALUES (s.order_id,s.version,s.deleted,s.image,s.op,s.before_image)"""
    current = f"""
        SELECT order_id,version,deleted,image FROM (
            SELECT *,ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY version DESC) AS rn
            FROM {history}
        ) ranked WHERE rn=1"""
    return conflicts, insert, current
