import json
import logging
from datetime import date, timedelta
from pathlib import Path

import pytest

from energy_lakehouse.errors import SourceIncompleteError, SourceSchemaError
from energy_lakehouse.ingestion.contract import decode_json
from energy_lakehouse.ingestion.pse.contract import check_completeness, validate_rows
from energy_lakehouse.ingestion.pse.models import HisWlkCalRow, PseRow, RcePlnRow

PSE_FIXTURES = Path(__file__).parents[3] / "fixtures" / "pse"
LOGGER = "energy_lakehouse.ingestion.contract"
DAYS = ("2026-03-29", "2026-04-05", "2026-10-15", "2026-10-25")
FIXTURES: list[tuple[str, type[PseRow], date]] = [
    (f"{report}_{day}.json", row_model, date.fromisoformat(day))
    for report, row_model in (("rce-pln", RcePlnRow), ("his-wlk-cal", HisWlkCalRow))
    for day in DAYS
]


def read_fixture(name: str) -> bytes:
    return (PSE_FIXTURES / name).read_bytes()


def load_payload(name: str) -> dict[str, list[dict[str, object]]]:
    payload = decode_json(read_fixture(name), "PSE")
    assert isinstance(payload, dict)
    return payload


def load_rows(name: str, row_model: type[PseRow]) -> list[PseRow]:
    return list(validate_rows(load_payload(name), row_model))


@pytest.mark.parametrize(("name", "row_model", "business_date"), FIXTURES)
def test_real_fixture_meets_contract(name, row_model, business_date, caplog) -> None:
    text = read_fixture(name)

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        rows = validate_rows(decode_json(text, "PSE"), row_model)
    check_completeness(rows, business_date)

    assert len(rows) == len(json.loads(text)["value"])
    assert caplog.records == []


def test_unknown_field_logs_one_warning(caplog) -> None:
    payload = load_payload("rce-pln_2026-10-15.json")
    for index in (3, 7):
        row = payload["value"][index]
        row["new_field"] = row["dtime"]

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        rows = validate_rows(payload, RcePlnRow)

    assert len(rows) == 96
    assert len(caplog.records) == 1
    assert caplog.records[0].levelno == logging.WARNING
    assert "new_field" in caplog.records[0].getMessage()


def test_missing_value_key_raises() -> None:
    payload = load_payload("rce-pln_2026-10-15.json")
    del payload["value"]

    with pytest.raises(SourceSchemaError, match="'value'"):
        validate_rows(payload, RcePlnRow)


def test_value_that_is_not_a_list_raises() -> None:
    payload = load_payload("rce-pln_2026-10-15.json")
    broken: dict[str, object] = {**payload, "value": payload["value"][0]}

    with pytest.raises(SourceSchemaError, match="'value'"):
        validate_rows(broken, RcePlnRow)


def test_top_level_array_raises() -> None:
    payload = load_payload("rce-pln_2026-10-15.json")

    with pytest.raises(SourceSchemaError, match="'value'"):
        validate_rows(payload["value"], RcePlnRow)


def test_truncated_body_raises() -> None:
    with pytest.raises(SourceSchemaError, match="not valid JSON"):
        decode_json(read_fixture("rce-pln_2026-10-15.json")[:-1], "PSE")


def test_body_that_is_not_utf8_raises() -> None:
    body = read_fixture("rce-pln_2026-10-15.json").replace(b"00:15:00", b"00:15:0\xff", 1)

    with pytest.raises(SourceSchemaError, match="UTF-8"):
        decode_json(body, "PSE")


@pytest.mark.parametrize(
    ("name", "row_model", "business_date", "count"),
    [
        ("rce-pln_2026-10-15.json", RcePlnRow, date(2026, 10, 15), "95"),
        ("his-wlk-cal_2026-10-25.json", HisWlkCalRow, date(2026, 10, 25), "99"),
        ("rce-pln_2026-03-29.json", RcePlnRow, date(2026, 3, 29), "91"),
    ],
)
def test_dropped_row_fails_completeness(name, row_model, business_date, count) -> None:
    rows = load_rows(name, row_model)
    del rows[40]

    with pytest.raises(SourceIncompleteError, match=count):
        check_completeness(rows, business_date)


def test_empty_rows_fail_completeness() -> None:
    with pytest.raises(SourceIncompleteError, match="got 0"):
        check_completeness([], date(2026, 10, 15))


def test_rows_of_another_day_with_same_count_fail_completeness() -> None:
    rows = load_rows("rce-pln_2026-10-15.json", RcePlnRow)

    with pytest.raises(SourceIncompleteError, match="business_date"):
        check_completeness(rows, date(2026, 4, 5))


def test_dropped_and_duplicated_row_fails_completeness() -> None:
    rows = load_rows("rce-pln_2026-10-15.json", RcePlnRow)
    rows[50] = rows[49]

    with pytest.raises(SourceIncompleteError, match="duplicate dtime_utc"):
        check_completeness(rows, date(2026, 10, 15))


# 2026-03-29 has 92 periods and 2026-10-25 has 100, so a fixed day length would miss their ends.
@pytest.mark.parametrize("day", DAYS)
@pytest.mark.parametrize(
    ("index", "shift"),
    [(40, timedelta(minutes=1)), (0, -timedelta(minutes=15)), (-1, timedelta(minutes=15))],
    ids=["off-grid", "before-the-day", "after-the-day"],
)
def test_period_outside_the_grid_of_the_day_is_incomplete(day, index, shift) -> None:
    rows = load_rows(f"rce-pln_{day}.json", RcePlnRow)
    moved = rows[index].dtime_utc + shift
    rows[index] = rows[index].model_copy(update={"dtime_utc": moved})

    with pytest.raises(SourceIncompleteError, match=moved.isoformat().split("+")[0]):
        check_completeness(rows, date.fromisoformat(day))
