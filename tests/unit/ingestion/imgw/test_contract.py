import json
import logging
from datetime import UTC, datetime
from pathlib import Path

import pytest

from energy_lakehouse.errors import SourceIncompleteError, SourceSchemaError
from energy_lakehouse.ingestion.contract import decode_json
from energy_lakehouse.ingestion.imgw.contract import check_consistency, validate_synop

IMGW_FIXTURES = Path(__file__).parents[3] / "fixtures" / "imgw"
LOGGER = "energy_lakehouse.ingestion.contract"


def read_fixture(name: str) -> bytes:
    return (IMGW_FIXTURES / name).read_bytes()


def load_payload() -> list[dict[str, object]]:
    payload = decode_json(read_fixture("synop_2026-11-03.json"), "IMGW")
    assert isinstance(payload, list)
    return payload


def test_real_fixture_meets_contract(caplog) -> None:
    body = read_fixture("synop_2026-11-03.json")

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        rows = validate_synop(decode_json(body, "IMGW"))
    measured_at = check_consistency(rows)

    assert len(rows) == len(json.loads(body)) == 62
    assert measured_at == datetime(2026, 11, 3, 17, tzinfo=UTC)
    assert caplog.records == []


def test_unknown_field_logs_one_warning(caplog) -> None:
    payload = load_payload()
    for row in payload[3:5]:
        row["new_field"] = row["stacja"]

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        rows = validate_synop(payload)

    assert len(rows) == 62
    assert len(caplog.records) == 1
    assert "IMGW" in caplog.records[0].getMessage()
    assert "new_field" in caplog.records[0].getMessage()


def test_single_station_object_raises() -> None:
    # The per-station endpoint returns one object, not an array of one.
    payload = decode_json(read_fixture("synop-station-12295_2026-11-03.json"), "IMGW")

    with pytest.raises(SourceSchemaError, match="JSON array"):
        validate_synop(payload)


def test_row_that_is_not_an_object_raises() -> None:
    payload: list[object] = list(load_payload())
    payload[2] = "12235"

    with pytest.raises(SourceSchemaError, match="row 2"):
        validate_synop(payload)


def test_truncated_body_raises() -> None:
    with pytest.raises(SourceSchemaError, match="IMGW response is not valid JSON"):
        decode_json(read_fixture("synop_2026-11-03.json")[:-1], "IMGW")


def test_body_that_is_not_utf8_raises() -> None:
    body = read_fixture("synop_2026-11-03.json").replace(b'"7.2"', b'"7.\xff"', 1)

    with pytest.raises(SourceSchemaError, match="IMGW response is not valid UTF-8"):
        decode_json(body, "IMGW")


def test_empty_array_fails_consistency() -> None:
    with pytest.raises(SourceIncompleteError, match="no rows"):
        check_consistency(validate_synop([]))


@pytest.mark.parametrize(
    ("field", "value"),
    [("godzina_pomiaru", "16"), ("data_pomiaru", "2026-11-02")],
    ids=["other-hour", "other-date"],
)
def test_row_from_another_hour_fails_consistency(field: str, value: str) -> None:
    payload = load_payload()
    payload[40][field] = value
    rows = validate_synop(payload)

    with pytest.raises(SourceIncompleteError, match="more than one measurement hour"):
        check_consistency(rows)


def test_duplicate_station_fails_consistency() -> None:
    payload = load_payload()
    payload[7]["id_stacji"] = payload[0]["id_stacji"]
    rows = validate_synop(payload)

    with pytest.raises(SourceIncompleteError, match="duplicate id_stacji values: 12295"):
        check_consistency(rows)


def test_dropped_station_still_passes_consistency() -> None:
    # The station count is not fixed, so a missing station is not a consistency error.
    rows = validate_synop(load_payload()[1:])

    assert check_consistency(rows) == datetime(2026, 11, 3, 17, tzinfo=UTC)
