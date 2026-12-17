import json
import sys
from pathlib import Path

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest

root = Path(__file__).parents[1]
sys.path.insert(0, str(root / "dashboard"))
sys.path.insert(0, str(root / "scripts"))
from data import demo, frame, metrics  # noqa: E402
from snapshot import verify  # noqa: E402


def test_snapshot(tmp_path, monkeypatch):
    data = demo()
    data["events"] = [
        json.loads(line) for line in (root / "sample_data/events.jsonl").read_text().splitlines()
    ]
    data["gold"] = [
        dict(
            event_date="2024-01-01",
            units_completed=44,
            quality_checks=4,
            quality_failures=1,
            quality_failure_rate=0.25,
        )
    ]
    assert verify(data) == 20
    assert metrics(frame(data)) == (44, 4, 1, 0.25)
    path = tmp_path / "current.json"
    monkeypatch.setenv("FACTORYPULSE_SNAPSHOT", str(path))
    app = AppTest.from_file(str(root / "dashboard/app.py"), default_timeout=30).run()
    app.radio[1].set_value("Databricks snapshot").run()
    assert app.error
    path.write_text(json.dumps(data))
    app.run()
    assert not app.exception and app.metric[0].value == "44"
    data["gold"][0]["units_completed"] = 88
    with pytest.raises(ValueError):
        verify(data)


def test_pages():
    app = AppTest.from_file(str(root / "dashboard/app.py"), default_timeout=30).run()
    assert not app.exception
    for page in app.radio[0].options:
        app.radio[0].set_value(page).run()
        assert not app.exception and not app.error
        if app.multiselect:
            app.multiselect[0].select("completed" if page == "Order tracking" else 1).run()
            assert not app.exception


def test_empty_and_ambiguous():
    from data import downtime

    df = frame({"events": []})
    assert metrics(df) == (0, 0, 0, None)
    data = demo()
    events = frame(data)
    assert events.day.nunique() == 30
    assert events[events.kind == "production_completed"].machine_id.nunique() == 4
    repeat = dict(data["events"][5], event_id="00000000-0000-0000-0000-000000000001")
    data["events"].append(repeat)
    assert 1 not in set(downtime(frame(data)).machine_id)
