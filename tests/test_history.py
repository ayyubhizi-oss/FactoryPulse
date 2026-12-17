"""Execute the production conflict, MERGE and current-state SQL against local DuckDB."""

import json

import duckdb
import pytest

from factorypulse.cdc import ledger_row, ledger_sql
from factorypulse.security import kafka_options


def change(n, op="u", status="running", serial=1):
    image = {"OrderID": 7, "Status": status}
    source = {
        "name": "factorypulse",
        "db": "FactoryPulse",
        "schema": "dbo",
        "table": "ProductionOrders",
        "commit_lsn": f"00000000:00000000:{n:04x}",
        "change_lsn": "00000000:00000000:0001",
        "event_serial_no": serial,
    }
    return json.dumps(
        {
            "payload": {
                "op": op,
                "source": source,
                "before": image if op == "d" else None,
                "after": None if op == "d" else image,
            }
        }
    )


def test_persistent_history_recovery(tmp_path):
    path = str(tmp_path / "orders.db")
    conflict, merge, current = ledger_sql("history", "changes")
    db = duckdb.connect(path)
    db.execute(
        "CREATE TABLE history(order_id BIGINT, version VARCHAR, deleted BOOLEAN, image VARCHAR, op VARCHAR, before_image VARCHAR)"
    )
    db.execute("CREATE VIEW latest AS " + current)

    def commit(*records):
        db.execute("CREATE OR REPLACE TEMP TABLE staged AS SELECT * FROM history LIMIT 0")
        db.executemany("INSERT INTO staged VALUES (?,?,?,?,?,?)", [ledger_row(r) for r in records])
        db.execute("CREATE OR REPLACE TEMP VIEW changes AS SELECT DISTINCT * FROM staged")
        if db.execute(conflict).fetchone():
            raise ValueError("conflict")
        db.execute(merge)

    commit(change(3, "d"), change(2), change(2), change(0, "r"))
    db.close()
    db = duckdb.connect(path)
    commit(change(2), change(3, "d"), change(1, "c"))
    assert db.execute("SELECT deleted FROM latest").fetchall() == [(True,)]
    for bad in [change(2, status="changed"), change(2, "c"), change(0, "r", "changed")]:
        with pytest.raises(ValueError, match="conflict"):
            commit(change(4, "c"), bad)
    with pytest.raises(ValueError, match="conflict"):
        commit(change(5), change(5, status="changed"))
    assert db.execute("SELECT count(*) FROM history").fetchone() == (4,)
    commit(change(4, "c"), change(3, "d"))
    assert db.execute("SELECT deleted FROM latest").fetchall() == [(False,)]
    db.close()


def test_order_and_identity():
    assert ledger_row(change(1, serial=10))[1] > ledger_row(change(1, serial=9))[1]
    assert ledger_row(change(10))[1] > ledger_row(change(9))[1]
    key = json.dumps({"payload": {"OrderID": 7}})
    assert ledger_row(change(1), key, kafka=True)[0] == 7
    for bad in [None, "{}", json.dumps({"OrderID": 9})]:
        with pytest.raises(ValueError):
            ledger_row(change(1), bad, kafka=True)
    for field, value in [("db", "other"), ("snapshot", "incremental"), ("table", "other")]:
        data = json.loads(change(1, "r"))
        data["payload"]["source"][field] = value
        with pytest.raises(ValueError):
            ledger_row(json.dumps(data), key, kafka=True)


def test_security_requires_explicit_settings():
    with pytest.raises(ValueError):
        kafka_options()
    with pytest.raises(ValueError):
        kafka_options("PLAINTEXT", scope="prod")
    with pytest.raises(ValueError):
        kafka_options("PLAINTEXT", private_ca=True)
    with pytest.raises(ValueError):
        kafka_options("SASL_PLAINTEXT")
    assert kafka_options("PLAINTEXT") == {"kafka.security.protocol": "PLAINTEXT"}
    for mechanism in ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"]:
        settings = kafka_options(
            mechanism=mechanism, scope="test", get_secret=lambda scope, key: 'a"b'
        )
        assert settings["kafka.security.protocol"] == "SASL_SSL"
        assert settings["kafka.ssl.endpoint.identification.algorithm"] == "https"
        assert "a" + chr(92) + '"b' in settings["kafka.sasl.jaas.config"]


def test_private_ca_keeps_hostname_verification():
    certificate = "-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----"
    secrets = {"kafka-username": "reader", "kafka-password": "secret", "kafka-ca": certificate}
    settings = kafka_options(
        scope="scope", get_secret=lambda scope, key: secrets[key], private_ca=True
    )
    assert settings["kafka.ssl.truststore.type"] == "PEM"
    assert settings["kafka.ssl.truststore.certificates"] == certificate
    assert settings["kafka.ssl.endpoint.identification.algorithm"] == "https"
    secrets["kafka-ca"] = "bad"
    with pytest.raises(ValueError):
        kafka_options(scope="scope", get_secret=lambda scope, key: secrets[key], private_ca=True)


def test_gold_retry_after_silver_committed(monkeypatch):
    from unittest.mock import Mock

    from factorypulse import pipeline

    batch = Mock()
    batch.isEmpty.return_value = False
    merge = Mock()
    refresh = Mock(side_effect=[RuntimeError("failed write"), None])
    monkeypatch.setattr(pipeline, "merge_event_batch", merge)
    monkeypatch.setattr(pipeline, "gold_batch", refresh)
    with pytest.raises(RuntimeError):
        pipeline.process_event_batch(batch, 7, "demo", True)
    pipeline.process_event_batch(batch, 7, "demo", True)
    assert merge.call_count == refresh.call_count == 2
    refresh.assert_called_with(batch.sparkSession, "demo", streaming=True)
