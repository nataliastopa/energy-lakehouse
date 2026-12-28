import argparse
import logging
import re
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime
from uuid import uuid4

import requests

from energy_lakehouse.errors import EnergyLakehouseError
from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.imgw.archive.catalog import (
    ArchiveFile,
    MonthlyFile,
    StationYearFile,
)
from energy_lakehouse.ingestion.imgw.archive.ingest import (
    ingest_archive_file,
    ingest_scheduled_months,
)
from energy_lakehouse.ingestion.imgw.ingest import ingest_current_hour
from energy_lakehouse.ingestion.pse.ingest import REPORTS, ingest_business_date
from energy_lakehouse.ingestion.pse.readiness import check_scheduled_days
from energy_lakehouse.ingestion.pse.schedule import compute_business_date
from energy_lakehouse.ingestion.storage import FilesClient, RawRun, create_files_client
from energy_lakehouse.settings import load_settings
from energy_lakehouse.timeutils import parse_iso_utc_datetime

logger = logging.getLogger(__name__)

IMGW_COMMAND = "imgw"
IMGW_ARCHIVE_COMMAND = "imgw-archive"
SCHEDULED_COMMAND = "scheduled"
CHECK_PSE_COMMAND = "check-pse"
MONTH_LAYOUT = "month"
STATION_YEAR_LAYOUT = "station-year"
# [0-9], not \d, which matches non-ASCII digits too.
_MONTH = re.compile(r"(?P<year>[0-9]{4})-(?P<month>[0-9]{2})")
_YEAR = re.compile(r"[0-9]{4}")
_STATION = re.compile(r"[0-9]{3}")


@dataclass(frozen=True)
class PseArgs:
    report: str
    business_date: date


@dataclass(frozen=True)
class ImgwArgs:
    pass


@dataclass(frozen=True)
class ImgwArchiveArgs:
    file: ArchiveFile


@dataclass(frozen=True)
class ScheduledPseArgs:
    report: str
    run_time: datetime


@dataclass(frozen=True)
class ScheduledArchiveArgs:
    run_time: datetime


@dataclass(frozen=True)
class CheckPseArgs:
    run_time: datetime


type IngestArgs = PseArgs | ImgwArgs | ImgwArchiveArgs | ScheduledPseArgs | ScheduledArchiveArgs
type CliArgs = IngestArgs | CheckPseArgs


def parse_business_date(value: str) -> date:
    msg = f"invalid business date {value!r}: expected YYYY-MM-DD"
    try:
        parsed = date.fromisoformat(value)
    except ValueError as err:
        raise argparse.ArgumentTypeError(msg) from err
    # fromisoformat also accepts the basic format "20261015".
    if parsed.isoformat() != value:
        raise argparse.ArgumentTypeError(msg)
    return parsed


def parse_month(value: str) -> MonthlyFile:
    match = _MONTH.fullmatch(value)
    if match is None:
        msg = f"invalid month {value!r}: expected YYYY-MM"
        raise argparse.ArgumentTypeError(msg)
    try:
        return MonthlyFile(int(match["year"]), int(match["month"]))
    except ValueError as err:
        raise argparse.ArgumentTypeError(str(err)) from err


def parse_year(value: str) -> int:
    if not _YEAR.fullmatch(value):
        msg = f"invalid year {value!r}: expected YYYY"
        raise argparse.ArgumentTypeError(msg)
    return int(value)


def parse_station(value: str) -> str:
    if not _STATION.fullmatch(value):
        msg = f"invalid station {value!r}: expected the three-digit IMGW file number"
        raise argparse.ArgumentTypeError(msg)
    return value


def parse_run_time(value: str) -> datetime:
    try:
        return parse_iso_utc_datetime(value)
    except ValueError as err:
        raise argparse.ArgumentTypeError(str(err)) from err


def parse_args(argv: Sequence[str] | None) -> CliArgs:
    parser = argparse.ArgumentParser(
        prog="python -m energy_lakehouse.ingestion",
        description="Fetch one source report, validate it and store the raw response.",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    for report in sorted(REPORTS):
        pse = commands.add_parser(report, help=f"PSE {report} for one business date")
        pse.add_argument("business_date", type=parse_business_date, help="YYYY-MM-DD")
    # No date: the IMGW API serves only the newest hour.
    commands.add_parser(IMGW_COMMAND, help="IMGW synop measurements for the current hour")
    # The run names the file and its layout; nothing is inferred from the calendar (ADR 0006).
    archive = commands.add_parser(IMGW_ARCHIVE_COMMAND, help="one IMGW synop archive file")
    layouts = archive.add_subparsers(dest="layout", required=True)
    month = layouts.add_parser(MONTH_LAYOUT, help="all stations for one month (current year)")
    month.add_argument("month", type=parse_month, help="YYYY-MM")
    station_year = layouts.add_parser(
        STATION_YEAR_LAYOUT, help="one station for one year (closed years)"
    )
    station_year.add_argument("year", type=parse_year, help="YYYY")
    station_year.add_argument("station", type=parse_station, help="file number, e.g. 295")
    # Airflow passes data_interval_end and nothing else; every scheduling rule is applied here
    # (ADR 0007, decision 5). The current hour needs no run time, so imgw has no entry.
    scheduled = commands.add_parser(
        SCHEDULED_COMMAND, help="derive what to fetch from the run time of a scheduled run"
    )
    reports = scheduled.add_subparsers(dest="scheduled_command", required=True)
    run_time_help = "data_interval_end, e.g. 2026-11-06T15:00:00Z"
    for report in sorted(REPORTS):
        scheduled_pse = reports.add_parser(
            report, help=f"PSE {report} for the business date of the run"
        )
        scheduled_pse.add_argument("run_time", type=parse_run_time, help=run_time_help)
    scheduled_archive = reports.add_parser(
        IMGW_ARCHIVE_COMMAND, help="IMGW monthly archive files expected at the run time"
    )
    scheduled_archive.add_argument("run_time", type=parse_run_time, help=run_time_help)
    # The transform DAG runs it first, so that no Databricks job starts before the ingest is done
    # (ADR 0013).
    check_pse = commands.add_parser(
        CHECK_PSE_COMMAND, help="fail unless raw holds both PSE reports of a scheduled run"
    )
    check_pse.add_argument("run_time", type=parse_run_time, help=run_time_help)
    namespace = parser.parse_args(argv)
    if namespace.command == IMGW_COMMAND:
        return ImgwArgs()
    if namespace.command == CHECK_PSE_COMMAND:
        return CheckPseArgs(namespace.run_time)
    if namespace.command == SCHEDULED_COMMAND:
        if namespace.scheduled_command == IMGW_ARCHIVE_COMMAND:
            return ScheduledArchiveArgs(namespace.run_time)
        return ScheduledPseArgs(namespace.scheduled_command, namespace.run_time)
    if namespace.command == IMGW_ARCHIVE_COMMAND:
        return ImgwArchiveArgs(
            namespace.month
            if namespace.layout == MONTH_LAYOUT
            else StationYearFile(namespace.year, namespace.station)
        )
    return PseArgs(namespace.command, namespace.business_date)


def ingest(args: IngestArgs, http: HttpClient, files: FilesClient, run: RawRun) -> tuple[str, ...]:
    if isinstance(args, ImgwArgs):
        return ingest_current_hour(http, files, run)
    if isinstance(args, ImgwArchiveArgs):
        return ingest_archive_file(http, files, run, args.file)
    if isinstance(args, ScheduledArchiveArgs):
        return ingest_scheduled_months(http, files, run, args.run_time).stored_paths
    if isinstance(args, ScheduledPseArgs):
        business_date = compute_business_date(args.report, args.run_time)
        logger.info(
            "run time %s is business_date=%s for %s",
            args.run_time.isoformat(),
            business_date.isoformat(),
            args.report,
        )
        return ingest_business_date(http, files, run, args.report, business_date)
    return ingest_business_date(http, files, run, args.report, args.business_date)


def main(
    argv: Sequence[str] | None = None,
    *,
    files: FilesClient | None = None,
    http: HttpClient | None = None,
) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    try:
        settings = load_settings()
        if files is None:
            files = create_files_client(settings.databricks_profile)
        run = RawRun(settings.environment, uuid4())
        if isinstance(args, CheckPseArgs):
            check_scheduled_days(files, run, args.run_time)
            logger.info("raw holds both PSE reports of run time %s", args.run_time.isoformat())
            return 0
        if http is None:
            http = HttpClient(requests.Session())
        paths = ingest(args, http, files, run)
    except EnergyLakehouseError as err:
        # Pydantic messages span several lines; a caller reading stderr gets exactly one.
        sys.stderr.write(f"error: {' '.join(str(err).split())}\n")
        return 1
    logger.info("stored %d files for run_id=%s", len(paths), run.run_id)
    return 0


if __name__ == "__main__":
    sys.exit(main())
