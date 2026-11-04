import itertools
import json
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import pytest

from energy_lakehouse.timeutils import (
    WARSAW,
    compute_period_start_utc,
    count_expected_periods,
    parse_dtime_utc,
    parse_iso_date,
)

PSE_FIXTURES = Path(__file__).parents[1] / "fixtures" / "pse"

FIXTURE_NAMES = [
    f"{report}_{day}.json"
    for report in ("rce-pln", "his-wlk-cal")
    for day in ("2026-03-29", "2026-10-15", "2026-10-25")
]


def load_rows(name: str) -> list[dict[str, object]]:
    with (PSE_FIXTURES / name).open(encoding="utf-8") as f:
        rows: list[dict[str, object]] = json.load(f)["value"]
    return rows


def single_business_date(rows: list[dict[str, object]]) -> date:
    business_dates = {row["business_date"] for row in rows}
    assert len(business_dates) == 1
    return date.fromisoformat(str(business_dates.pop()))


def local_midnight_utc(day: date) -> datetime:
    return datetime.combine(day, time(0), tzinfo=WARSAW).astimezone(UTC)


@pytest.mark.parametrize("name", FIXTURE_NAMES)
def test_row_count_equals_expected_periods(name: str) -> None:
    rows = load_rows(name)

    assert len(rows) == count_expected_periods(single_business_date(rows))


@pytest.mark.parametrize("name", FIXTURE_NAMES)
def test_period_start_utc_steps_by_15_minutes(name: str) -> None:
    ends = [parse_dtime_utc(str(row["dtime_utc"])) for row in load_rows(name)]
    starts = [compute_period_start_utc(end) for end in ends]

    steps = {later - earlier for earlier, later in itertools.pairwise(starts)}
    assert steps == {timedelta(minutes=15)}


@pytest.mark.parametrize("name", FIXTURE_NAMES)
def test_periods_cover_the_local_day(name: str) -> None:
    rows = load_rows(name)
    business_date = single_business_date(rows)
    first_end = parse_dtime_utc(str(rows[0]["dtime_utc"]))
    last_end = parse_dtime_utc(str(rows[-1]["dtime_utc"]))

    assert compute_period_start_utc(first_end) == local_midnight_utc(business_date)
    assert last_end == local_midnight_utc(business_date + timedelta(days=1))


@pytest.mark.parametrize(
    ("business_date", "expected"),
    [
        (date(2026, 3, 29), 92),
        (date(2026, 10, 15), 96),
        (date(2026, 10, 25), 100),
        (date(2026, 1, 15), 96),
    ],
)
def test_count_expected_periods_known_days(business_date: date, expected: int) -> None:
    assert count_expected_periods(business_date) == expected


def test_parse_dtime_utc_returns_aware_utc() -> None:
    assert parse_dtime_utc("2026-10-25 01:15:00") == datetime(2026, 10, 25, 1, 15, tzinfo=UTC)


def first_dst_suffixed_dtime() -> str:
    return next(
        str(r["dtime"]) for r in load_rows("rce-pln_2026-10-25.json") if "a" in str(r["dtime"])
    )


@pytest.mark.parametrize(
    "value",
    [
        first_dst_suffixed_dtime(),
        "2026-10-25T01:15:00",
        "2026-10-25 01:15:00+02:00",
        "2026-10-25 1:15:00",
        "",
    ],
)
def test_parse_dtime_utc_rejects_invalid(value: str) -> None:
    with pytest.raises(ValueError, match="invalid PSE dtime_utc"):
        parse_dtime_utc(value)


@pytest.mark.parametrize(
    "dtime_utc",
    [
        datetime(2026, 10, 25, 1, 15),  # noqa: DTZ001
        datetime(2026, 10, 25, 1, 15, tzinfo=WARSAW),
    ],
    ids=["naive", "warsaw"],
)
def test_compute_period_start_utc_rejects_non_utc(dtime_utc: datetime) -> None:
    with pytest.raises(ValueError, match="must be timezone-aware UTC"):
        compute_period_start_utc(dtime_utc)


def test_parse_iso_date() -> None:
    assert parse_iso_date("2026-11-03") == date(2026, 11, 3)


# date.fromisoformat also accepts the basic format and week dates; neither is an extended date.
@pytest.mark.parametrize(
    "value", ["20261103", "2026-W45-2", "2026-02-30", "2026-11-03T17", "2026-11-3", ""]
)
def test_parse_iso_date_rejects_invalid(value: str) -> None:
    with pytest.raises(ValueError, match="expected 'YYYY-MM-DD'"):
        parse_iso_date(value)
