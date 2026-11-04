import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from energy_lakehouse.errors import SourceSchemaError
from energy_lakehouse.ingestion.contract import decode_json
from energy_lakehouse.ingestion.pse.contract import validate_rows
from energy_lakehouse.ingestion.pse.models import HisWlkCalRow, PseRow, RcePlnRow

PSE_FIXTURES = Path(__file__).parents[3] / "fixtures" / "pse"


def read_fixture(name: str) -> bytes:
    return (PSE_FIXTURES / name).read_bytes()


def load_payload(name: str) -> dict[str, list[dict[str, object]]]:
    payload = decode_json(read_fixture(name), "PSE")
    assert isinstance(payload, dict)
    return payload


def test_rce_pln_row_keeps_exact_decimal_and_parses_times() -> None:
    row = validate_rows(load_payload("rce-pln_2026-10-15.json"), RcePlnRow)[0]

    assert row.rce_pln == Decimal("816.59000")
    assert str(row.rce_pln) == "816.59000"
    assert row.dtime_utc == datetime(2026, 10, 14, 22, 15, tzinfo=UTC)
    assert row.business_date == date(2026, 10, 15)


def test_rce_pln_negative_prices_on_easter_sunday() -> None:
    rows = validate_rows(load_payload("rce-pln_2026-04-05.json"), RcePlnRow)

    assert min(row.rce_pln for row in rows) == Decimal("-761.26")
    assert sum(row.rce_pln < 0 for row in rows) == 43


def test_his_wlk_cal_row_keeps_exact_decimals() -> None:
    row = validate_rows(load_payload("his-wlk-cal_2026-10-15.json"), HisWlkCalRow)[0]

    assert row.pv == Decimal("0.00000")
    assert row.wi == Decimal("4084.20300")
    assert row.demand == Decimal("16715.15200")


def test_float_payload_is_rejected() -> None:
    payload = json.loads(read_fixture("rce-pln_2026-10-15.json"))

    with pytest.raises(SourceSchemaError, match="rce_pln"):
        validate_rows(payload, RcePlnRow)


def test_integer_literal_is_decoded_as_decimal() -> None:
    text = read_fixture("rce-pln_2026-10-15.json")
    original = b'"rce_pln":816.59000,'
    assert original in text
    text = text.replace(original, b'"rce_pln":816,', 1)

    row = validate_rows(decode_json(text, "PSE"), RcePlnRow)[0]

    assert row.rce_pln == Decimal(816)
    assert isinstance(row.rce_pln, Decimal)


USED_FIELDS: list[tuple[str, type[PseRow], str]] = [
    *(("rce-pln_2026-10-15.json", RcePlnRow, f) for f in ("rce_pln", "dtime_utc", "business_date")),
    *(
        ("his-wlk-cal_2026-10-15.json", HisWlkCalRow, f)
        for f in ("pv", "wi", "demand", "dtime_utc", "business_date")
    ),
]


@pytest.mark.parametrize(("name", "row_model", "field"), USED_FIELDS)
def test_missing_used_field_raises(name: str, row_model: type[PseRow], field: str) -> None:
    payload = load_payload(name)
    del payload["value"][5][field]

    with pytest.raises(SourceSchemaError) as excinfo:
        validate_rows(payload, row_model)

    assert "row 5" in str(excinfo.value)
    assert field in str(excinfo.value)


@pytest.mark.parametrize(
    ("name", "row_model", "field", "replacement_from"),
    [
        ("rce-pln_2026-10-15.json", RcePlnRow, "rce_pln", lambda row: str(row["rce_pln"])),
        ("his-wlk-cal_2026-10-15.json", HisWlkCalRow, "pv", lambda row: None),
        ("his-wlk-cal_2026-10-15.json", HisWlkCalRow, "demand", lambda row: True),
        ("rce-pln_2026-10-15.json", RcePlnRow, "dtime_utc", lambda row: row["rce_pln"]),
        ("rce-pln_2026-10-15.json", RcePlnRow, "business_date", lambda row: row["dtime"]),
        (
            "rce-pln_2026-10-15.json",
            RcePlnRow,
            "business_date",
            lambda row: str(row["business_date"]).replace("-", ""),
        ),
    ],
    ids=[
        "rce_pln-str",
        "pv-null",
        "demand-bool",
        "dtime_utc-number",
        "business_date-datetime",
        "business_date-basic-format",
    ],
)
def test_wrong_type_raises(name, row_model, field, replacement_from) -> None:
    payload = load_payload(name)
    row = payload["value"][0]
    row[field] = replacement_from(row)

    with pytest.raises(SourceSchemaError, match=field):
        validate_rows(payload, row_model)


def test_dst_suffixed_dtime_as_dtime_utc_raises() -> None:
    payload = load_payload("rce-pln_2026-10-25.json")
    row = next(r for r in payload["value"] if "a" in str(r["dtime"]))
    row["dtime_utc"] = row["dtime"]

    with pytest.raises(SourceSchemaError, match="invalid PSE dtime_utc"):
        validate_rows(payload, RcePlnRow)
