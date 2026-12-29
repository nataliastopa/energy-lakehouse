from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from energy_lakehouse.ingestion.imgw.archive.schedule import list_scheduled_months
from energy_lakehouse.ingestion.pse.schedule import compute_business_date
from energy_lakehouse.timeutils import to_warsaw_date

# Bronze synop only (ADR 0012, amendment "lookback"): up to 24 partitions a day make a longer range
# slow to list, and the monthly archive covers older hours. Both ends are included: 8 dates.
LOOKBACK = timedelta(days=7)
PSE = "pse"
IMGW = "imgw"
SYNOP = "synop"
# The pairs bronze_job.TABLES accepts. spark/ is not imported: pyspark is not in the Airflow venv.
DATED_REPORTS = frozenset({(PSE, "rce-pln"), (PSE, "his-wlk-cal"), (IMGW, SYNOP)})
# Archive versions are listed whole (ADR 0012).
UNDATED_REPORTS = frozenset({(IMGW, "synop_archive")})
BRONZE = "bronze"
SILVER = "silver"
GOLD = "gold"
LAYERS = (BRONZE, SILVER, GOLD)
# silver-{env} loads energy_price from rce-pln (ADR 0014) or grid_generation from his-wlk-cal
# (ADR 0018) over the dates the bronze run of the same report covers, and weather_hourly from
# synop (ADR 0021) over a wider range. gold-{env} takes no report; it is triggered once, under
# rce-pln (ADR 0013, amendments).
LAYER_REPORTS = {
    SILVER: frozenset({(PSE, "rce-pln"), (PSE, "his-wlk-cal"), (IMGW, SYNOP)}),
    GOLD: frozenset({(PSE, "rce-pln")}),
}


@dataclass(frozen=True)
class JobRequest:
    source: str
    report: str
    # Business dates for PSE, UTC days for IMGW synop; both ends included.
    from_date: date | None
    to_date: date | None


def build_scheduled_request(
    source: str, report: str, run_time: datetime, layer: str = BRONZE
) -> JobRequest:
    _check_known(source, report)
    if (source, report) in UNDATED_REPORTS:
        return JobRequest(source, report, None, None)
    if source == PSE:
        # The partition the ingest run at 16:00 the same Warsaw day stored (ADR 0007).
        end = compute_business_date(report, run_time)
        # Loads what a catchup stored after weeks offline (ADR 0013, amendment 2026-12-28). From the
        # run date, not from end: on the last day of a month rce-pln ends in the next month, and
        # the range would lose a whole month.
        start = _first_day_of_previous_month(to_warsaw_date(run_time))
        return JobRequest(source, report, start, end)
    # IMGW measured_at hours are UTC (ADR 0005).
    if run_time.tzinfo is None:
        msg = f"expected a timezone-aware datetime, got {run_time!r}"
        raise ValueError(msg)
    end = run_time.astimezone(UTC).date()
    if layer == SILVER:
        # IMGW replaces files of older months too, so silver covers every month the archive ingest
        # requests: a version missed one day is loaded the next (ADR 0025).
        first = list_scheduled_months(run_time)[0].file
        return JobRequest(source, report, date(first.year, first.month, 1), end)
    return JobRequest(source, report, end - LOOKBACK, end)


def _first_day_of_previous_month(day: date) -> date:
    return (day.replace(day=1) - timedelta(days=1)).replace(day=1)


def build_manual_request(
    source: str, report: str, from_date: date | None, to_date: date | None
) -> JobRequest:
    _check_known(source, report)
    if (source, report) in UNDATED_REPORTS:
        if from_date is not None or to_date is not None:
            msg = f"{source}/{report} takes no --from-date or --to-date"
            raise ValueError(msg)
    elif from_date is None or to_date is None:
        msg = f"{source}/{report} requires --from-date and --to-date"
        raise ValueError(msg)
    elif from_date > to_date:
        msg = f"--from-date {from_date} is after --to-date {to_date}"
        raise ValueError(msg)
    return JobRequest(source, report, from_date, to_date)


def _check_known(source: str, report: str) -> None:
    if (source, report) not in DATED_REPORTS | UNDATED_REPORTS:
        valid = ", ".join(f"{s}/{r}" for s, r in sorted(DATED_REPORTS | UNDATED_REPORTS))
        msg = f"unknown source/report {source}/{report}, expected one of {valid}"
        raise ValueError(msg)


def check_layer(layer: str, source: str, report: str) -> None:
    reports = LAYER_REPORTS.get(layer)
    if reports is not None and (source, report) not in reports:
        valid = ", ".join(f"{s}/{r}" for s, r in sorted(reports))
        msg = f"layer {layer} has no job for {source}/{report}, expected one of {valid}"
        raise ValueError(msg)
