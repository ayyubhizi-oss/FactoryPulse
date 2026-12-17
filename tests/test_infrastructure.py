"""Opt-in end-to-end CDC check for an initialized local Compose environment."""

import json
import os
import secrets
import subprocess
import time
from urllib.request import urlopen

import pytest

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.getenv("FACTORYPULSE_INTEGRATION") != "1", reason="opt-in infrastructure"
    ),
]


def test_sqlserver_cdc_to_kafka():
    kafka = pytest.importorskip("kafka")
    password = os.environ["SA_PASSWORD"]
    with urlopen("http://localhost:8083/connectors/factorypulse-sqlserver/status", timeout=10) as r:
        status = json.load(r)
    assert status["connector"]["state"] == "RUNNING"
    assert status["tasks"] and all(task["state"] == "RUNNING" for task in status["tasks"])

    consumer = kafka.KafkaConsumer(
        "factorypulse.FactoryPulse.dbo.ProductionOrders",
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=1000,
    )
    try:
        order_id = 1_000_000 + secrets.randbelow(1_000_000_000)
        query = (
            "USE FactoryPulse; "
            f"INSERT dbo.ProductionOrders VALUES ({order_id},1,1,50,'planned',SYSUTCDATETIME()); "
            f"UPDATE dbo.ProductionOrders SET Status='running' WHERE OrderID={order_id}; "
            f"DELETE dbo.ProductionOrders WHERE OrderID={order_id};"
        )
        env = dict(os.environ, SQLCMDPASSWORD=password)
        subprocess.run(
            ["sqlcmd", "-S", "tcp:127.0.0.1,1433", "-U", "sa", "-C", "-b", "-Q", query],
            check=True,
            env=env,
            capture_output=True,
            text=True,
        )
        found = set()
        deadline = time.monotonic() + 90
        expected = {"r", "c", "u", "d", "tombstone"}
        while time.monotonic() < deadline and not expected.issubset(found):
            for record in consumer:
                if record.value is None:
                    key = json.loads(record.key or b"{}")
                    if key.get("payload", key).get("OrderID") == order_id:
                        found.add("tombstone")
                    continue
                payload = json.loads(record.value).get("payload", {})
                image = payload.get("after") or payload.get("before") or {}
                if (payload.get("op") == "r" and image.get("OrderID") == 1) or (
                    payload.get("op") != "r" and image.get("OrderID") == order_id
                ):
                    found.add(payload.get("op"))
        assert expected.issubset(found), found
    finally:
        consumer.close()


def test_sqlserver_foreign_key_enforced():
    order_id = 1_000_000 + secrets.randbelow(1_000_000_000)
    query = (
        "USE FactoryPulse; "
        f"INSERT dbo.ProductionOrders VALUES ({order_id},-1,1,50,'planned',SYSUTCDATETIME());"
    )
    result = subprocess.run(
        ["sqlcmd", "-S", "tcp:127.0.0.1,1433", "-U", "sa", "-C", "-b", "-Q", query],
        env=dict(os.environ, SQLCMDPASSWORD=os.environ["SA_PASSWORD"]),
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert "FOREIGN KEY" in (result.stdout + result.stderr).upper()
