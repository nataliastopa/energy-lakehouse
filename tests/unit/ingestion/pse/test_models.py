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


def with_first_rce_pln(literal: str) -> bytes:
    text = read_fixture("rce-pln_2026-10-15.json")
    original = b'"rce_pln":816.59000,'
    assert original in text
    return text.replace(original, f'"rce_pln":{literal},'.encode(), 1)


@pytest.mark.parametrize(
    "name",
    [
        "rce-pln_2024-09-15.json",
        "rce-pln_2026-03-29.json",
        "rce-pln_2026-04-05.json",
        "rce-pln_2026-10-14_2026-10-15_page1.json",
        "rce-pln_2026-10-14_2026-10-15_page2.json",
        "rce-pln_2026-10-15.json",
        "rce-pln_2026-10-25.json",
    ],
)
def test_real_rce_pln_fixture_fits_silver_decimal(name: str) -> None:
    rows = validate_rows(load_payload(name), RcePlnRow)

    assert len(rows) == len(json.loads(read_fixture(name))["value"])


# Trailing zeros beyond scale 5 still fit decimal(12,5) exactly, so silver does not round them.
@pytest.mark.parametrize(
    "literal",
    [
        "-761.26000",
        "1641.45000",
        "0.00000",
        "9999999.99999",
        "-9999999.99999",
        "1.1234500",
    ],
)
def test_rce_pln_within_silver_decimal_passes(literal: str) -> None:
    row = validate_rows(decode_json(with_first_rce_pln(literal), "PSE"), RcePlnRow)[0]

    assert str(row.rce_pln) == literal


@pytest.mark.parametrize(
    ("literal", "reason"),
    [
        ("1.123456", "no more than 5 decimal places"),
        ("10000000.00000", "no more than 7 digits before the decimal point"),
        ("-10000000.00000", "no more than 7 digits before the decimal point"),
    ],
)
def test_rce_pln_outside_silver_decimal_raises(literal: str, reason: str) -> None:
    payload = decode_json(with_first_rce_pln(literal), "PSE")

    with pytest.raises(SourceSchemaError, match="rce_pln") as excinfo:
        validate_rows(payload, RcePlnRow)

    assert "row 0" in str(excinfo.value)
    assert reason in str(excinfo.value)


HIS_WLK_CAL_FIRST_ROW = {"pv": "0.00000", "wi": "4084.20300", "demand": "16715.15200"}


def with_first_his_wlk_cal(field: str, literal: str) -> bytes:
    text = read_fixture("his-wlk-cal_2026-10-15.json")
    original = f'"{field}":{HIS_WLK_CAL_FIRST_ROW[field]},'.encode()
    assert original in text
    return text.replace(original, f'"{field}":{literal},'.encode(), 1)


@pytest.mark.parametrize(
    "name",
    [
        "his-wlk-cal_2026-03-29.json",
        "his-wlk-cal_2026-04-05.json",
        "his-wlk-cal_2026-10-15.json",
        "his-wlk-cal_2026-10-25.json",
    ],
)
def test_real_his_wlk_cal_fixture_fits_silver_decimal(name: str) -> None:
    rows = validate_rows(load_payload(name), HisWlkCalRow)

    assert len(rows) == len(json.loads(read_fixture(name))["value"])


@pytest.mark.parametrize("field", ["pv", "wi", "demand"])
@pytest.mark.parametrize("literal", ["9999999.99999", "-9999999.99999", "1.1234500"])
def test_his_wlk_cal_within_silver_decimal_passes(field: str, literal: str) -> None:
    row = validate_rows(decode_json(with_first_his_wlk_cal(field, literal), "PSE"), HisWlkCalRow)[0]

    assert str(getattr(row, field)) == literal


@pytest.mark.parametrize("field", ["pv", "wi", "demand"])
@pytest.mark.parametrize(
    ("literal", "reason"),
    [
        ("1.123456", "no more than 5 decimal places"),
        ("10000000.00000", "no more than 7 digits before the decimal point"),
    ],
)
def test_his_wlk_cal_outside_silver_decimal_raises(field: str, literal: str, reason: str) -> None:
    payload = decode_json(with_first_his_wlk_cal(field, literal), "PSE")

    with pytest.raises(SourceSchemaError, match=field) as excinfo:
        validate_rows(payload, HisWlkCalRow)

    assert "row 0" in str(excinfo.value)
    assert reason in str(excinfo.value)


USED_FIELDS: list[tuple[str, type[PseRow], str]] = [
    *(
        ("rce-pln_2026-10-15.json", RcePlnRow, f)
        for f in ("rce_pln", "dtime_utc", "business_date", "publication_ts_utc")
    ),
    *(
        ("his-wlk-cal_2026-10-15.json", HisWlkCalRow, f)
        for f in ("pv", "wi", "demand", "dtime_utc", "business_date", "publication_ts_utc")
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


def test_six_digit_publication_of_older_days_passes() -> None:
    # PSE sent 6 fraction digits up to business date 2024-10-23 (ADR 0014).
    row = validate_rows(load_payload("rce-pln_2024-09-15.json"), RcePlnRow)[0]

    assert row.publication_ts_utc == datetime(2024, 9, 14, 12, 3, 15, 483000, tzinfo=UTC)


REPORT_FIXTURES: list[tuple[str, type[PseRow]]] = [
    ("rce-pln_2026-10-15.json", RcePlnRow),
    ("his-wlk-cal_2026-10-15.json", HisWlkCalRow),
]


@pytest.mark.parametrize(("name", "row_model"), REPORT_FIXTURES)
@pytest.mark.parametrize(
    ("value", "microsecond"),
    [
        ("2026-10-14 11:43:14.1", 100000),
        ("2026-10-14 11:43:14.140", 140000),
        ("2026-10-14 11:43:14.123456", 123456),
    ],
)
def test_publication_with_1_to_6_fraction_digits_passes(
    name: str, row_model: type[PseRow], value: str, microsecond: int
) -> None:
    payload = load_payload(name)
    payload["value"][5]["publication_ts_utc"] = value

    row = validate_rows(payload, row_model)[5]

    assert row.publication_ts_utc == datetime(2026, 10, 14, 11, 43, 14, microsecond, tzinfo=UTC)


@pytest.mark.parametrize(("name", "row_model"), REPORT_FIXTURES)
@pytest.mark.parametrize(
    "value",
    [
        None,
        "",
        "2026-10-14 11:43:14",
        "2026-10-14 11:43:14.",
        "2026-10-14 11:43:14.1234567",
        "2026-10-14 1:43:14.140",
        "2026-10-4 11:43:14.140",
        "2026-02-30 11:43:14.140",
        "2026-10-14 24:43:14.140",
        "2026-10-14T11:43:14.140",
        "2026-10-14 11:43:14.140Z",
    ],
)
def test_invalid_publication_raises(name: str, row_model: type[PseRow], value: str | None) -> None:
    payload = load_payload(name)
    payload["value"][5]["publication_ts_utc"] = value

    with pytest.raises(SourceSchemaError, match="publication_ts_utc") as excinfo:
        validate_rows(payload, row_model)

    assert "row 5" in str(excinfo.value)
    assert repr(value) in str(excinfo.value)
