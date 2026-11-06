from datetime import UTC, datetime, timedelta, timezone

import pytest

from energy_lakehouse.ingestion.imgw.archive.catalog import MonthlyFile
from energy_lakehouse.ingestion.imgw.archive.schedule import list_scheduled_months


def months(run_time: datetime) -> list[MonthlyFile]:
    return [scheduled.file for scheduled in list_scheduled_months(run_time)]


def tolerated(run_time: datetime) -> list[MonthlyFile]:
    return [s.file for s in list_scheduled_months(run_time) if s.is_missing_tolerated]


def test_mid_year_requests_january_to_previous_month() -> None:
    run_time = datetime(2026, 11, 6, 15, tzinfo=UTC)

    assert months(run_time) == [MonthlyFile(2026, m) for m in range(1, 11)]
    assert tolerated(run_time) == [MonthlyFile(2026, 10)]


def test_january_requests_whole_previous_year_all_tolerated() -> None:
    run_time = datetime(2027, 1, 6, 15, tzinfo=UTC)
    scheduled = list_scheduled_months(run_time)

    assert [s.file for s in scheduled] == [MonthlyFile(2026, m) for m in range(1, 13)]
    assert all(s.is_closed_year and s.is_missing_tolerated for s in scheduled)
    assert [s.file for s in scheduled if s.is_newest_expected] == [MonthlyFile(2026, 12)]


def test_february_requests_only_january_tolerated_as_newest() -> None:
    scheduled = list_scheduled_months(datetime(2027, 2, 3, 15, tzinfo=UTC))

    assert [s.file for s in scheduled] == [MonthlyFile(2027, 1)]
    assert scheduled[0].is_newest_expected
    assert not scheduled[0].is_closed_year
    assert scheduled[0].is_missing_tolerated


def test_march_tolerates_february_but_not_january() -> None:
    run_time = datetime(2027, 3, 5, 15, tzinfo=UTC)

    assert months(run_time) == [MonthlyFile(2027, 1), MonthlyFile(2027, 2)]
    assert tolerated(run_time) == [MonthlyFile(2027, 2)]


def test_uses_utc_month_not_warsaw_month() -> None:
    # 00:30 on 1 December in Warsaw, still November in UTC.
    run_time = datetime(2026, 11, 30, 23, 30, tzinfo=UTC)

    assert months(run_time)[-1] == MonthlyFile(2026, 10)


def test_converts_aware_non_utc_run_time_to_utc_first() -> None:
    run_time = datetime(2026, 12, 1, 0, 30, tzinfo=timezone(timedelta(hours=1)))

    assert months(run_time)[-1] == MonthlyFile(2026, 10)


def test_first_second_of_utc_month_moves_newest_month() -> None:
    assert months(datetime(2026, 12, 1, tzinfo=UTC))[-1] == MonthlyFile(2026, 11)


def test_rejects_naive_run_time() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        list_scheduled_months(datetime(2026, 11, 6, 15))  # noqa: DTZ001
