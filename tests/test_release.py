import json

import pytest

from factorypulse.cdc import ledger_row
from factorypulse.events import generate_events, serialize


def test_replay():
    e = list(generate_events(9))[-1]
    other = dict(reversed(list(e.items())))
    other["event_id"] = e["event_id"].upper()
    other["event_timestamp"] = e["event_timestamp"].replace("+00:00", "Z")
    assert serialize(other) == serialize(e)
    assert sum(json.loads(x)["payload"]["quantity"] for x in {serialize(e), serialize(other)}) == 44


@pytest.mark.parametrize("field", ["quantity", "machine_id", "order_id", "shift_id"])
def test_overflow(field):
    e = list(generate_events(9))[-1]
    e["payload"][field] = 2**63
    with pytest.raises(ValueError):
        serialize(e)


def test_delete_with_after():
    with pytest.raises(ValueError, match="delete"):
        ledger_row(json.dumps(dict(op="d", before={"OrderID": 1}, after={"OrderID": 1})))


@pytest.mark.parametrize("value", ["2024-01-01", "0001-01-01T00:00:00+12:00", None, False])
def test_bad_dates(value):
    with pytest.raises(ValueError):
        serialize(dict(next(generate_events(1)), event_timestamp=value))


def test_cdc_snapshot_identity_required():
    row = {
        "op": "r",
        "after": {"OrderID": 8},
        "source": {
            "db": "FactoryPulse",
            "schema": "dbo",
            "table": "ProductionOrders",
            "name": "factorypulse",
        },
    }
    with pytest.raises(ValueError, match="snapshot"):
        ledger_row(json.dumps(row), '{"OrderID":8}', kafka=True)
