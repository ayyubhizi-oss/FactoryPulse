import json

import pytest

from factorypulse.cdc import normalize_lsn, parse_change, reconcile
from factorypulse.events import generate_events, validate_event
from factorypulse.pipeline import identifiers


def test_identifiers_reject_sql_injection():
    assert identifiers("main", "factorypulse") == "`main`.`factorypulse`"
    with pytest.raises(ValueError):
        identifiers("main; DROP TABLE x", "factorypulse")


def test_invalid_payloads_and_version():
    event = next(e for e in generate_events(9) if e["event_type"] == "production_completed")
    event["payload"]["shift_id"] = None
    event["payload"]["quantity"] = -1
    event["payload"]["unexpected"] = 1
    event["event_version"] = True
    errors = validate_event(event)
    assert any("shift_id" in error for error in errors)
    assert any("quantity" in error for error in errors)
    assert any("unexpected" in error for error in errors)
    assert any("version" in error for error in errors)


def test_lsn_and_cdc_serial_order():
    assert normalize_lsn("0000000A:00000000:0001") == "0000000a000000000001"
    source = {
        "commit_lsn": "00000000:00000000:0001",
        "change_lsn": "00000000:00000000:0002",
        "event_serial_no": 1,
    }
    first = parse_change({"payload": {"op": "c", "source": source, "after": {"OrderID": 5}}})
    second = parse_change(
        {
            "op": "u",
            "source": dict(source, event_serial_no=2),
            "after": {"OrderID": 5, "Status": "running"},
        }
    )
    assert reconcile(first, second) == second
    assert reconcile(second, first) == second


@pytest.mark.parametrize("value", [None, [], {}, {"op": "u", "source": "bad"}])
def test_malformed_cdc_rejected(value):
    with pytest.raises(ValueError):
        parse_change(value)


def test_fixture_is_deterministic():
    from pathlib import Path

    from factorypulse.events import serialize

    path = Path(__file__).parents[1] / "sample_data/events.jsonl"
    assert path.read_text().splitlines() == [serialize(event) for event in generate_events(20)]
    events = [json.loads(line) for line in path.read_text().splitlines()]
    assert sum(e["payload"].get("quantity", 0) for e in events) == 44


def test_available_now_trigger_selection():
    from unittest.mock import Mock

    from factorypulse.pipeline import configure_stream_trigger

    writer = Mock()
    assert configure_stream_trigger(writer, False) is writer
    writer.trigger.assert_not_called()
    assert configure_stream_trigger(writer, True) is writer.trigger.return_value
    writer.trigger.assert_called_once_with(availableNow=True)
