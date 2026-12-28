from datetime import UTC, datetime
from uuid import UUID

import pytest

from energy_lakehouse.errors import RawNotReadyError
from energy_lakehouse.ingestion.pse.readiness import check_scheduled_days
from energy_lakehouse.ingestion.storage import RawRun

RUN = RawRun("dev", UUID("6f1c2b9e-3d4a-4f5b-8c7d-0e1f2a3b4c5d"))
# 16:30 Europe/Warsaw, the transform schedule.
RUN_TIME = datetime(2026, 12, 28, 15, 30, tzinfo=UTC)


def partition_dir(report: str, business_date: str, environment: str = "dev") -> str:
    return (
        f"/Volumes/workspace/{environment}_raw/landing/pse/{report}/business_date={business_date}"
    )


RCE_PLN = partition_dir("rce-pln", "2026-12-29")
HIS_WLK_CAL = partition_dir("his-wlk-cal", "2026-12-27")


@pytest.mark.parametrize(
    ("run_time", "rce_pln", "his_wlk_cal"),
    [
        (RUN_TIME, "2026-12-29", "2026-12-27"),
        (datetime(2026, 12, 31, 15, 30, tzinfo=UTC), "2027-01-01", "2026-12-30"),
        (datetime(2027, 1, 1, 15, 30, tzinfo=UTC), "2027-01-02", "2026-12-31"),
        (datetime(2026, 10, 25, 15, 30, tzinfo=UTC), "2026-10-26", "2026-10-24"),
        (datetime(2026, 3, 29, 14, 30, tzinfo=UTC), "2026-03-30", "2026-03-28"),
        # 00:30 on 2026-12-01 in Warsaw, still November in UTC.
        (datetime(2026, 11, 30, 23, 30, tzinfo=UTC), "2026-12-02", "2026-11-30"),
    ],
    ids=["ordinary-day", "year-end", "new-year", "fall-back", "spring-forward", "warsaw-midnight"],
)
def test_checks_the_dates_of_the_warsaw_run_date(files, run_time, rce_pln, his_wlk_cal) -> None:
    expected = {partition_dir("rce-pln", rce_pln), partition_dir("his-wlk-cal", his_wlk_cal)}
    files.files = {f"{path}/run_id=a/_SUCCESS": b"" for path in expected}

    check_scheduled_days(files, RUN, run_time)

    assert set(files.listed) == expected
    assert files.calls == []


def test_one_complete_run_among_several_is_enough(files) -> None:
    files.files = {
        f"{RCE_PLN}/run_id=a/page-1.json": b"",
        f"{RCE_PLN}/run_id=b/_SUCCESS": b"",
        f"{RCE_PLN}/run_id=c/_SUCCESS": b"",
        f"{HIS_WLK_CAL}/run_id=a/_SUCCESS": b"",
    }

    check_scheduled_days(files, RUN, RUN_TIME)


def test_passes_on_a_retry_after_the_ingest_finished(files) -> None:
    files.files = {
        f"{RCE_PLN}/run_id=a/page-1.json": b"",
        f"{HIS_WLK_CAL}/run_id=a/_SUCCESS": b"",
    }
    with pytest.raises(RawNotReadyError) as excinfo:
        check_scheduled_days(files, RUN, RUN_TIME)
    assert excinfo.value.missing == ("rce-pln 2026-12-29",)

    files.files[f"{RCE_PLN}/run_id=a/_SUCCESS"] = b""

    check_scheduled_days(files, RUN, RUN_TIME)


@pytest.mark.parametrize(
    "stored",
    [
        # What the ingest run of the previous day stored.
        [partition_dir("rce-pln", "2026-12-28"), partition_dir("his-wlk-cal", "2026-12-26")],
        [
            partition_dir("rce-pln", "2026-12-29", "prod"),
            partition_dir("his-wlk-cal", "2026-12-27", "prod"),
        ],
    ],
    ids=["previous-day", "other-environment"],
)
def test_other_partitions_do_not_count(files, stored) -> None:
    files.files = {f"{path}/run_id=a/_SUCCESS": b"" for path in stored}

    with pytest.raises(RawNotReadyError) as excinfo:
        check_scheduled_days(files, RUN, RUN_TIME)

    assert set(excinfo.value.missing) == {"rce-pln 2026-12-29", "his-wlk-cal 2026-12-27"}


def test_rejects_naive_run_time(files) -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        check_scheduled_days(files, RUN, datetime(2026, 12, 28, 15, 30))  # noqa: DTZ001
