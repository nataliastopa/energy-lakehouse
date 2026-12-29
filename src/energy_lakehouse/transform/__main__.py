import argparse
import logging
import sys
from collections.abc import Sequence
from datetime import date

from energy_lakehouse.errors import EnergyLakehouseError
from energy_lakehouse.settings import load_settings
from energy_lakehouse.timeutils import parse_iso_date, parse_iso_utc_datetime
from energy_lakehouse.transform.schedule import (
    BRONZE,
    GOLD,
    LAYERS,
    SILVER,
    JobRequest,
    build_manual_request,
    build_scheduled_request,
    check_layer,
)
from energy_lakehouse.transform.trigger import (
    JobsClient,
    create_jobs_client,
    run_bronze,
    run_gold,
    run_silver,
)

SCHEDULED_COMMAND = "scheduled"
MANUAL_COMMAND = "manual"
RUNNERS = {BRONZE: run_bronze, SILVER: run_silver, GOLD: run_gold}


def _parse_date(value: str) -> date:
    try:
        return parse_iso_date(value)
    except ValueError as err:
        raise argparse.ArgumentTypeError(str(err)) from err


def _parse_run_time(value: str) -> str:
    try:
        parse_iso_utc_datetime(value)
    except ValueError as err:
        raise argparse.ArgumentTypeError(str(err)) from err
    return value


def parse_args(argv: Sequence[str] | None) -> tuple[str, JobRequest]:
    parser = argparse.ArgumentParser(
        prog="python -m energy_lakehouse.transform",
        description="Run the bronze, silver or gold Databricks job for one source report and wait.",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    # Airflow passes data_interval_end and nothing else; the range is derived here (ADR 0013).
    scheduled = commands.add_parser(
        SCHEDULED_COMMAND, help="derive the date range from the run time of a scheduled run"
    )
    scheduled.add_argument("source")
    scheduled.add_argument("report")
    scheduled.add_argument(
        "run_time", type=_parse_run_time, help="data_interval_end, e.g. 2026-11-06T15:30:00Z"
    )
    manual = commands.add_parser(MANUAL_COMMAND, help="explicit report and dates, for testing")
    manual.add_argument("source")
    manual.add_argument("report")
    manual.add_argument("--from-date", type=_parse_date, help="YYYY-MM-DD, included")
    manual.add_argument("--to-date", type=_parse_date, help="YYYY-MM-DD, included")
    for command in (scheduled, manual):
        # Silver takes the dates the bronze run of the same PSE report covers, or every
        # month the archive ingest requests for synop (ADR 0025); gold takes none (ADR 0013).
        command.add_argument(
            "--layer", choices=LAYERS, default=BRONZE, help="job to run, default bronze"
        )
    namespace = parser.parse_args(argv)
    try:
        check_layer(namespace.layer, namespace.source, namespace.report)
        if namespace.command == SCHEDULED_COMMAND:
            request = build_scheduled_request(
                namespace.source,
                namespace.report,
                parse_iso_utc_datetime(namespace.run_time),
                namespace.layer,
            )
        else:
            request = build_manual_request(
                namespace.source, namespace.report, namespace.from_date, namespace.to_date
            )
    except ValueError as err:
        parser.error(str(err))
    return namespace.layer, request


def main(argv: Sequence[str] | None = None, *, jobs: JobsClient | None = None) -> int:
    layer, request = parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    try:
        settings = load_settings()
        if jobs is None:
            jobs = create_jobs_client(settings.databricks_profile)
        RUNNERS[layer](jobs, settings.environment, request)
    except EnergyLakehouseError as err:
        # A caller reading stderr gets exactly one line.
        sys.stderr.write(f"error: {' '.join(str(err).split())}\n")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
