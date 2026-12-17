import pytest

from factorypulse.cdc import parse_change, reconcile


def change(op, number=1, **extra):
    source = {
        "commit_lsn": f"00000000:00000000:{number:04x}",
        "change_lsn": "00000000:00000000:0001",
        "event_serial_no": 1,
    }
    image = {"OrderID": 1, "Status": extra.get("status", "open")}
    return parse_change(
        {
            "op": op,
            "source": source,
            "before": image if op == "d" else None,
            "after": None if op == "d" else image,
        }
    )


def test_snapshot_duplicate_out_of_order_and_delete():
    snapshot = change("r")
    update = change("u", 2)
    deleted = change("d", 3)
    state = reconcile(snapshot, update)
    assert reconcile(state, update) == state
    assert reconcile(state, snapshot) == state
    state = reconcile(state, deleted)
    assert state["deleted"]
    assert reconcile(state, update) == state


def test_conflicting_versions_and_missing_metadata():
    with pytest.raises(ValueError):
        reconcile(change("u", 2), change("u", 2, status="closed"))
    with pytest.raises(ValueError):
        parse_change({"op": "u", "source": {}, "after": {"OrderID": 1}})
    with pytest.raises(ValueError):
        parse_change({"payload": None})


def test_recreate_after_delete_and_old_delete_is_ignored():
    initial = change("c", 1)
    deleted = change("d", 2)
    recreated = change("c", 3, status="planned")
    state = reconcile(reconcile(initial, deleted), recreated)
    assert not state["deleted"]
    assert reconcile(state, deleted) == recreated


def test_distinct_snapshot_contents_conflict():
    with pytest.raises(ValueError):
        reconcile(change("r", status="planned"), change("r", status="running"))
