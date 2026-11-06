from dataclasses import dataclass
from datetime import UTC, datetime

from energy_lakehouse.ingestion.imgw.archive.catalog import MonthlyFile


@dataclass(frozen=True)
class ScheduledMonth:
    file: MonthlyFile
    # May not be published yet: around the 5th working day after the month (ADR 0007, decision 5).
    is_newest_expected: bool
    # May have switched to station-year files, on a date IMGW does not announce (ADR 0006, I3).
    is_closed_year: bool

    @property
    def is_missing_tolerated(self) -> bool:
        return self.is_newest_expected or self.is_closed_year


def list_scheduled_months(run_time: datetime) -> tuple[ScheduledMonth, ...]:
    if run_time.tzinfo is None:
        msg = f"expected a timezone-aware run time, got {run_time!r}"
        raise ValueError(msg)
    # IMGW hours are UTC (ADR 0005), so months are UTC months.
    run_time_utc = run_time.astimezone(UTC)
    if run_time_utc.month == 1:
        newest_year, newest_month = run_time_utc.year - 1, 12
    else:
        newest_year, newest_month = run_time_utc.year, run_time_utc.month - 1
    is_closed_year = newest_year < run_time_utc.year
    return tuple(
        ScheduledMonth(MonthlyFile(newest_year, month), month == newest_month, is_closed_year)
        for month in range(1, newest_month + 1)
    )
