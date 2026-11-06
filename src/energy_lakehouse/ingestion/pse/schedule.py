from datetime import date, datetime, timedelta

from energy_lakehouse.timeutils import to_warsaw_date

# One daily run at 16:00 Europe/Warsaw fetches tomorrow's day-ahead prices and yesterday's
# settled generation, both already published by then (ADR 0007, decision 5).
BUSINESS_DATE_OFFSETS: dict[str, timedelta] = {
    "rce-pln": timedelta(days=1),
    "his-wlk-cal": timedelta(days=-1),
}


def compute_business_date(report: str, run_time: datetime) -> date:
    # The Warsaw date, not the UTC one: PSE business dates are Warsaw calendar days.
    return to_warsaw_date(run_time) + BUSINESS_DATE_OFFSETS[report]
