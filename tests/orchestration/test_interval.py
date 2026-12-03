import json
from datetime import date

import pytest

from orchestration.interval import resolve, seal, validate


def test_sealed_delivery_pins_input_across_retries(tmp_path):
    events = tmp_path / "changes"
    controls = tmp_path / "controls"
    events.write_text("{}\n")
    controls.write_text(json.dumps({"as_of": "2025-03-31T23:59:59.999999Z"}))
    day = date(2025, 3, 31)
    first = seal(events, controls, tmp_path, day)
    assert resolve(tmp_path, day, "") == first
    assert seal(events, controls, tmp_path, day) == first
    events.write_text("corrected\n")
    second = seal(events, controls, tmp_path, day)
    assert first != second
    with pytest.raises(ValueError, match="Select a delivery"):
        resolve(tmp_path, day, "")
    path = validate(tmp_path, day, first)
    assert (path / "events.jsonl").read_text() == "{}\n"
    (path / "oracle.json").write_text('{"modified": true}')
    with pytest.raises(ValueError, match="digest"):
        validate(tmp_path, day, first)
    with pytest.raises(ValueError, match="Invalid"):
        validate(tmp_path, day, "../current")
