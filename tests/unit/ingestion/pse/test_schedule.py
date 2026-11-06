from datetime import UTC, date, datetime

import pytest

from energy_lakehouse.ingestion.pse.ingest import REPORTS
from energy_lakehouse.ingestion.pse.schedule import BUSINESS_DATE_OFFSETS, compute_business_date


@pytest.mark.parametrize(
    ("run_time", "rce_pln", "his_wlk_cal"),
    [
        # The four examples in ADR 0007, decision 5.
        (datetime(2026, 3, 28, 15, tzinfo=UTC), date(2026, 3, 29), date(2026, 3, 27)),
        (datetime(2026, 3, 30, 14, tzinfo=UTC), date(2026, 3, 31), date(2026, 3, 29)),
        (datetime(2026, 10, 24, 14, tzinfo=UTC), date(2026, 10, 25), date(2026, 10, 23)),
        (datetime(2026, 10, 26, 15, tzinfo=UTC), date(2026, 10, 27), date(2026, 10, 25)),
        # 16:00 local on the DST days themselves: CEST on 2026-03-29, CET on 2026-10-25.
        (datetime(2026, 3, 29, 14, tzinfo=UTC), date(2026, 3, 30), date(2026, 3, 28)),
        (datetime(2026, 10, 25, 15, tzinfo=UTC), date(2026, 10, 26), date(2026, 10, 24)),
        # Already the next day in Warsaw but not in UTC: the Warsaw date counts.
        (datetime(2026, 10, 24, 22, 30, tzinfo=UTC), date(2026, 10, 26), date(2026, 10, 24)),
        (datetime(2026, 1, 15, 23, 30, tzinfo=UTC), date(2026, 1, 17), date(2026, 1, 15)),
        # One second before Warsaw midnight in winter.
        (datetime(2026, 1, 15, 22, 59, 59, tzinfo=UTC), date(2026, 1, 16), date(2026, 1, 14)),
    ],
    ids=[
        "adr-before-spring-dst",
        "adr-after-spring-dst",
        "adr-before-autumn-dst",
        "adr-after-autumn-dst",
        "spring-dst-day",
        "autumn-dst-day",
        "summer-utc-evening",
        "winter-utc-evening",
        "winter-before-midnight",
    ],
)
def test_business_date_from_warsaw_date_of_run_time(run_time, rce_pln, his_wlk_cal) -> None:
    assert compute_business_date("rce-pln", run_time) == rce_pln
    assert compute_business_date("his-wlk-cal", run_time) == his_wlk_cal


def test_rejects_naive_run_time() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        compute_business_date("rce-pln", datetime(2026, 3, 28, 15))  # noqa: DTZ001


def test_every_report_has_an_offset() -> None:
    assert BUSINESS_DATE_OFFSETS.keys() == REPORTS.keys()
