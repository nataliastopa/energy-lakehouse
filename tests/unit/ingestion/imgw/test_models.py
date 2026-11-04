from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from energy_lakehouse.errors import SourceSchemaError
from energy_lakehouse.ingestion.contract import decode_json
from energy_lakehouse.ingestion.imgw.contract import validate_synop

IMGW_FIXTURES = Path(__file__).parents[3] / "fixtures" / "imgw"
USED_FIELDS = ("id_stacji", "data_pomiaru", "godzina_pomiaru", "temperatura", "predkosc_wiatru")


def load_payload() -> list[dict[str, object]]:
    payload = decode_json((IMGW_FIXTURES / "synop_2026-11-03.json").read_bytes(), "IMGW")
    assert isinstance(payload, list)
    return payload


def station(payload: list[dict[str, object]], id_stacji: str) -> dict[str, object]:
    return next(row for row in payload if row["id_stacji"] == id_stacji)


def test_bialystok_row_parses_strings_to_typed_values() -> None:
    row = validate_synop(load_payload())[0]

    assert row.id_stacji == "12295"
    assert row.data_pomiaru == date(2026, 11, 3)
    assert row.godzina_pomiaru == 17
    assert row.temperatura == Decimal("7.2")
    assert row.predkosc_wiatru == Decimal("1")
    assert row.measured_at_utc == datetime(2026, 11, 3, 17, tzinfo=UTC)


def test_negative_temperature_keeps_exact_decimal() -> None:
    rows = validate_synop(load_payload())
    kasprowy = next(row for row in rows if row.id_stacji == "12650")

    assert kasprowy.temperatura == Decimal("-5.5")
    assert str(kasprowy.temperatura) == "-5.5"


def test_null_pressure_at_mountain_stations_is_accepted() -> None:
    payload = load_payload()
    assert [row["id_stacji"] for row in payload if row["cisnienie"] is None] == [
        "12650",
        "12510",
        "12625",
    ]

    assert len(validate_synop(payload)) == 62


@pytest.mark.parametrize("field", ["temperatura", "predkosc_wiatru"])
def test_null_measurement_is_missing_not_zero(field: str) -> None:
    payload = load_payload()
    station(payload, "12295")[field] = None

    row = validate_synop(payload)[0]

    assert getattr(row, field) is None


@pytest.mark.parametrize(("value", "hour"), [("7", 7), ("07", 7), ("0", 0), ("23", 23)])
def test_hour_with_one_or_two_digits_is_accepted(value: str, hour: int) -> None:
    payload = load_payload()
    payload[0]["godzina_pomiaru"] = value

    row = validate_synop(payload)[0]

    assert row.godzina_pomiaru == hour
    assert row.measured_at_utc == datetime(2026, 11, 3, hour, tzinfo=UTC)


@pytest.mark.parametrize("field", USED_FIELDS)
def test_missing_used_field_raises(field: str) -> None:
    payload = load_payload()
    del payload[5][field]

    with pytest.raises(SourceSchemaError) as excinfo:
        validate_synop(payload)

    assert "row 5" in str(excinfo.value)
    assert field in str(excinfo.value)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        # decode_json turns a JSON number into a Decimal; IMGW sends numbers as strings.
        ("temperatura", Decimal("7.2")),
        ("temperatura", ""),
        ("temperatura", "NaN"),
        ("temperatura", "1e3"),
        ("temperatura", "7,2"),
        ("temperatura", " 7.2"),
        ("temperatura", "7."),
        ("predkosc_wiatru", "+1"),
        ("id_stacji", Decimal(12295)),
        ("id_stacji", None),
        ("id_stacji", ""),
        ("data_pomiaru", "20261103"),
        ("data_pomiaru", "2026-11-03T17"),
        ("data_pomiaru", None),
        ("godzina_pomiaru", "24"),
        ("godzina_pomiaru", "-1"),
        ("godzina_pomiaru", "017"),
        ("godzina_pomiaru", "17:00"),
        ("godzina_pomiaru", ""),
        ("godzina_pomiaru", Decimal(17)),
        ("godzina_pomiaru", None),
    ],
    ids=[
        "temperatura-number",
        "temperatura-empty",
        "temperatura-nan",
        "temperatura-exponent",
        "temperatura-comma",
        "temperatura-space",
        "temperatura-trailing-dot",
        "predkosc_wiatru-plus",
        "id_stacji-number",
        "id_stacji-null",
        "id_stacji-empty",
        "data_pomiaru-basic-format",
        "data_pomiaru-with-hour",
        "data_pomiaru-null",
        "godzina_pomiaru-24",
        "godzina_pomiaru-negative",
        "godzina_pomiaru-three-digits",
        "godzina_pomiaru-time",
        "godzina_pomiaru-empty",
        "godzina_pomiaru-number",
        "godzina_pomiaru-null",
    ],
)
def test_wrong_type_raises(field: str, value: object) -> None:
    payload = load_payload()
    payload[0][field] = value

    with pytest.raises(SourceSchemaError, match=field) as excinfo:
        validate_synop(payload)

    assert "row 0" in str(excinfo.value)
