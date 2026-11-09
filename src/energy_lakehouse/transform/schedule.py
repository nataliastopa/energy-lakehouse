from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from energy_lakehouse.ingestion.pse.schedule import compute_business_date

# ADR 0012, amendment "lookback": a catchup after a week offline writes partitions at most a week
# back. Both ends are included, so a range holds 8 dates.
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
LAYERS = (BRONZE, SILVER)
# silver-{env} reads only bronze rce-pln (ADR 0014), over the dates its bronze run covers.
SILVER_REPORTS = frozenset({(PSE, "rce-pln")})


@dataclass(frozen=True)
class BronzeRequest:
    source: str
    report: str
    # Business dates for PSE, UTC days for IMGW synop; both ends included.
    from_date: date | None
    to_date: date | None


def build_scheduled_request(source: str, report: str, run_time: datetime) -> BronzeRequest:
    _check_known(source, report)
    if (source, report) in UNDATED_REPORTS:
        return BronzeRequest(source, report, None, None)
    if source == PSE:
        # The partition the ingest run at 16:00 the same Warsaw day stored (ADR 0007).
        end = compute_business_date(report, run_time)
    else:
        # IMGW measured_at hours are UTC (ADR 0005).
        if run_time.tzinfo is None:
            msg = f"expected a timezone-aware datetime, got {run_time!r}"
            raise ValueError(msg)
        end = run_time.astimezone(UTC).date()
    return BronzeRequest(source, report, end - LOOKBACK, end)


def build_manual_request(
    source: str, report: str, from_date: date | None, to_date: date | None
) -> BronzeRequest:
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
    return BronzeRequest(source, report, from_date, to_date)


def _check_known(source: str, report: str) -> None:
    if (source, report) not in DATED_REPORTS | UNDATED_REPORTS:
        valid = ", ".join(f"{s}/{r}" for s, r in sorted(DATED_REPORTS | UNDATED_REPORTS))
        msg = f"unknown source/report {source}/{report}, expected one of {valid}"
        raise ValueError(msg)


def check_layer(layer: str, source: str, report: str) -> None:
    if layer == SILVER and (source, report) not in SILVER_REPORTS:
        valid = ", ".join(f"{s}/{r}" for s, r in sorted(SILVER_REPORTS))
        msg = f"layer silver has no job for {source}/{report}, expected one of {valid}"
        raise ValueError(msg)
