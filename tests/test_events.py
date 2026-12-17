import json

import pytest

from factorypulse.events import generate_events, serialize, validate_event


def test_deterministic_and_valid():
    first = list(generate_events(30, 7))
    assert first == list(generate_events(30, 7))
    assert all(not validate_event(event) for event in first)
    assert json.loads(serialize(first[0])) == first[0]
    assert len({event["event_id"] for event in first}) == 30


def test_invalid_event_rejected():
    event = next(generate_events(1))
    event["payload"] = {}
    assert validate_event(event)
    with pytest.raises(ValueError):
        serialize(event)


def test_bad_timestamp_and_boolean_quantity_are_rejected():
    event = next(e for e in generate_events(9) if e["event_type"] == "production_completed")
    event["event_timestamp"] = "2024-01-01T10:00:00"
    event["payload"]["quantity"] = True
    errors = validate_event(event)
    assert any("timezone" in e for e in errors)
    assert any("quantity" in e for e in errors)


def test_negative_count_and_infinite_prefix():
    with pytest.raises(ValueError):
        list(generate_events(-1))
    from itertools import islice

    assert list(islice(generate_events(None), 5)) == list(generate_events(5))


def test_each_cycle_has_one_terminal_order_event():
    events = list(generate_events(20))
    for cycle in (events[:10], events[10:]):
        order_events = [e for e in cycle if "order_id" in e["payload"]]
        assert {e["payload"]["order_id"] for e in order_events} == {cycle[0]["payload"]["order_id"]}
        types = [e["event_type"] for e in cycle]
        assert types[0:2] == ["order_created", "order_updated"]
        assert sum(t in ("production_completed", "order_cancelled") for t in types) == 1
        assert types.index("production_started") < next(
            i for i, t in enumerate(types) if t in ("production_completed", "order_cancelled")
        )
