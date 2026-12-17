"""Versioned factory event contract and deterministic simulator."""

from __future__ import annotations

import itertools
import json
import random
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid5

EVENT_FIELDS = {
    "order_created": ("order_id", "product_id", "target_quantity"),
    "order_updated": ("order_id", "target_quantity"),
    "order_cancelled": ("order_id",),
    "production_started": ("order_id", "machine_id"),
    "production_completed": ("order_id", "machine_id", "shift_id", "quantity"),
    "machine_started": ("machine_id",),
    "machine_stopped": ("machine_id",),
    "machine_failure": ("machine_id",),
    "quality_recorded": ("order_id", "machine_id", "passed"),
}
NAMESPACE = UUID("5ac7421b-83b8-4cf1-b163-c092e2bb4531")


def validate_event(event: dict) -> list[str]:
    if not isinstance(event, dict):
        return ["event must be an object"]
    errors = []
    if set(event) - {"event_type", "event_id", "event_timestamp", "event_version", "payload"}:
        errors.append("unexpected event fields")
    if not isinstance(event.get("event_id"), str):
        errors.append("event_id must be a string")
    kind = event.get("event_type")
    if not isinstance(kind, str) or kind not in EVENT_FIELDS:
        errors.append("unknown event_type")
        kind = ""
    try:
        UUID(str(event.get("event_id")))
    except (ValueError, TypeError, AttributeError):
        errors.append("invalid event_id")
    try:
        timestamp = datetime.fromisoformat(str(event.get("event_timestamp")).replace("Z", "+00:00"))
        if timestamp.utcoffset() is None:
            errors.append("timestamp must include timezone")
        else:
            timestamp.astimezone(timezone.utc)
    except (ValueError, OverflowError):
        errors.append("invalid event_timestamp")
    if type(event.get("event_version")) is not int or event.get("event_version") != 1:
        errors.append("unsupported event_version")
    payload = event.get("payload")
    if not isinstance(payload, dict):
        return errors + ["payload must be an object"]
    for field in EVENT_FIELDS.get(kind, ()):
        if payload.get(field) is None:
            errors.append(f"missing {field}")
    for field in ("order_id", "machine_id", "shift_id", "product_id", "target_quantity"):
        if field in payload and (
            type(payload[field]) is not int or not 0 < payload[field] <= 2**63 - 1
        ):
            errors.append(f"{field} must be a positive integer")
    unexpected = set(payload) - set(EVENT_FIELDS.get(kind, ()))
    if unexpected:
        errors.append("unexpected payload fields: " + ", ".join(sorted(unexpected)))
    if "quantity" in payload and (
        type(payload["quantity"]) is not int or not 0 <= payload["quantity"] <= 2**63 - 1
    ):
        errors.append("quantity must be a nonnegative integer")
    if "passed" in payload and type(payload["passed"]) is not bool:
        errors.append("passed must be boolean")
    return errors


def generate_events(count: int | None, seed: int = 42):
    """Produce repeatable, ordered illustrative factory operation cycles."""
    if count is not None and count < 0:
        raise ValueError("count must be nonnegative")
    rng = random.Random(seed)
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    for i in range(count) if count is not None else itertools.count():
        cycle, step = divmod(i, 10)
        kinds = (
            "order_created",
            "order_updated",
            "machine_started",
            "production_started",
            "quality_recorded",
            "machine_failure" if cycle % 2 == 0 else "machine_stopped",
            "machine_started",
            "quality_recorded",
            "production_completed" if cycle % 2 == 0 else "order_cancelled",
            "machine_stopped",
        )
        kind = kinds[step]
        values = {
            "order_id": cycle + 1,
            "machine_id": 1 + cycle % 2,
            "shift_id": 1,
            "product_id": 1,
            "target_quantity": 100 if kind == "order_created" else 120,
            "quantity": rng.randint(10, 50),
            "passed": rng.random() >= 0.1,
        }
        event = {
            "event_id": str(uuid5(NAMESPACE, f"{seed}:{i}")),
            "event_type": kind,
            "event_timestamp": (start + timedelta(minutes=i)).isoformat(),
            "event_version": 1,
            "payload": {k: values[k] for k in EVENT_FIELDS[kind]},
        }
        yield event


def normalize_event(event: dict) -> dict:
    errors = validate_event(event)
    if errors:
        raise ValueError(", ".join(errors))
    return dict(
        event,
        event_id=str(UUID(event["event_id"])),
        event_timestamp=datetime.fromisoformat(event["event_timestamp"].replace("Z", "+00:00"))
        .astimezone(timezone.utc)
        .isoformat(),
    )


def serialize(event: dict) -> str:
    return json.dumps(
        normalize_event(event), sort_keys=True, separators=(",", ":"), allow_nan=False
    )
