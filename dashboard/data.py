"""Offline data and versioned, read-only snapshot input."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

from factorypulse.events import generate_events, normalize_event


def demo():
    events = []
    for i, e in enumerate(generate_events(3600)):
        day, cycle = divmod(i // 10, 12)
        p = e["payload"]
        if "machine_id" in p:
            p["machine_id"] = (cycle + day) % 4 + 1
        if "shift_id" in p:
            p["shift_id"] = cycle // 4 + 1
        e["event_timestamp"] = (
            datetime(2024, 1, 1, tzinfo=timezone.utc)
            + timedelta(days=day, hours=cycle * 2, minutes=i % 10)
        ).isoformat()
        events.append(e)
    return dict(
        version=1,
        events=events,
        exported_at="Synthetic · January 2024",
        runs=[],
        cdc=[],
        rejects=[],
        duplicates=0,
    )


def load(path):
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if data["version"] != 1 or not isinstance(data["events"], list):
        raise ValueError("Invalid snapshot")
    if not isinstance(data.get("exported_at"), str):
        raise ValueError("Missing export timestamp")
    for section, fields in {
        "runs": {"stage", "seconds", "rows", "status"},
        "rejects": {"error"},
        "cdc": {"order_id", "version", "deleted"},
    }.items():
        if not isinstance(data.get(section), list) or any(
            not isinstance(item, dict) or not fields.issubset(item) for item in data[section]
        ):
            raise ValueError("Invalid snapshot section")
    return data


def frame(data):
    unique = {}
    for raw in data["events"]:
        e = normalize_event(raw)
        if unique.setdefault(e["event_id"], e) != e:
            raise ValueError("Conflicting snapshot IDs")
    rows = [
        dict(time=e["event_timestamp"], kind=e["event_type"], **e["payload"])
        for e in unique.values()
    ]
    df = pd.DataFrame(rows).reindex(
        columns=["time", "kind", "order_id", "machine_id", "shift_id", "quantity", "passed"]
    )
    df["time"] = pd.to_datetime(df.time, utc=True, format="ISO8601")
    df["day"] = df.time.dt.date
    return df.sort_values("time")


def metrics(df):
    checks = df[df.kind == "quality_recorded"]
    failed = int(checks.passed.eq(False).sum())
    return (
        int(df.quantity.sum()),
        len(checks),
        failed,
        failed / len(checks) if len(checks) else None,
    )


def downtime(df):
    status = df[df.kind.isin(["machine_stopped", "machine_failure", "machine_started"])].copy()
    ambiguous = status.duplicated(["machine_id", "time"], keep=False)
    status = status[~status.machine_id.isin(status[ambiguous].machine_id)]
    nxt = status.groupby("machine_id")[["kind", "time"]].shift(-1)
    status["minutes"] = (nxt.time - status.time).dt.total_seconds() / 60
    return status[(status.kind != "machine_started") & (nxt.kind == "machine_started")][
        ["machine_id", "time", "minutes"]
    ]
