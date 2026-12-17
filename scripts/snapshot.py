"""Run a Free Edition export and replace the verified local dashboard snapshot."""

import json
import os
import re
import subprocess
import sys
from pathlib import Path

from factorypulse.events import normalize_event


def verify(data):
    ids = set()
    totals = {}
    for raw in data["events"]:
        e = normalize_event(raw)
        if e["event_id"] in ids:
            raise ValueError("Repeated Silver ID")
        ids.add(e["event_id"])
        row = totals.setdefault(e["event_timestamp"][:10], [0, 0, 0])
        if e["event_type"] == "production_completed":
            row[0] += e["payload"]["quantity"]
        if e["event_type"] == "quality_recorded":
            row[1] += 1
            row[2] += int(not e["payload"]["passed"])
    if len(totals) != len(data["gold"]):
        raise ValueError("Day count mismatch")
    for g in data["gold"]:
        u, c, f = totals.pop(g["event_date"])
        if [u, c, f, f / c if c else None] != [
            g[k]
            for k in (
                "units_completed",
                "quality_checks",
                "quality_failures",
                "quality_failure_rate",
            )
        ]:
            raise ValueError("Gold reconciliation failed")
    return len(ids)


def main():
    schema = sys.argv[1] if len(sys.argv) > 1 else "factorypulse_free_test"
    if not re.fullmatch(r"[a-zA-Z_]\w*", schema):
        raise ValueError("Invalid schema")

    def cli(*args):
        return subprocess.check_output(
            [
                os.getenv("DATABRICKS_CLI", "databricks"),
                *args,
                "-p",
                os.getenv("DATABRICKS_PROFILE", "FACTORYPULSE"),
                "-o",
                "json",
            ],
            text=True,
        )

    user = json.loads(cli("current-user", "me"))["userName"]
    path = f"/Workspace/Users/{user}/factorypulse_export_v1"
    cli(
        "workspace",
        "import",
        path,
        "--file",
        "databricks/export_snapshot.py",
        "--format",
        "SOURCE",
        "--language",
        "PYTHON",
        "--overwrite",
    )
    volume = os.getenv("FACTORYPULSE_VOLUME", "/Volumes/workspace/fp_integration_setup/assets")
    params = dict(
        schema=schema, volume=volume, stream="true" if "--stream" in sys.argv else "false"
    )
    job = dict(
        run_name="FactoryPulse snapshot",
        tasks=[
            dict(task_key="export", notebook_task=dict(notebook_path=path, base_parameters=params))
        ],
    )
    run = json.loads(cli("jobs", "submit", "--json", json.dumps(job)))
    if run["state"]["result_state"] != "SUCCESS":
        raise RuntimeError("Export failed")
    target = Path("snapshots/current.json")
    target.parent.mkdir(exist_ok=True)
    tmp = target.with_suffix(".tmp")
    cli("fs", "cp", f"dbfs:{volume}/factorypulse-{schema}.json", str(tmp), "--overwrite")
    print("Reconciled events", verify(json.loads(tmp.read_text(encoding="utf-8"))))
    tmp.replace(target)


if __name__ == "__main__":
    main()
