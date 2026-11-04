import argparse
import logging
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from uuid import uuid4

import requests

from energy_lakehouse.errors import EnergyLakehouseError
from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.imgw.ingest import ingest_current_hour
from energy_lakehouse.ingestion.pse.ingest import REPORTS, ingest_business_date
from energy_lakehouse.ingestion.storage import FilesClient, RawRun, create_files_client
from energy_lakehouse.settings import load_settings

logger = logging.getLogger(__name__)

IMGW_COMMAND = "imgw"


@dataclass(frozen=True)
class PseArgs:
    report: str
    business_date: date


@dataclass(frozen=True)
class ImgwArgs:
    pass


type CliArgs = PseArgs | ImgwArgs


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
    namespace = parser.parse_args(argv)
    if namespace.command == IMGW_COMMAND:
        return ImgwArgs()
    return PseArgs(namespace.command, namespace.business_date)


def ingest(args: CliArgs, http: HttpClient, files: FilesClient, run: RawRun) -> tuple[str, ...]:
    if isinstance(args, ImgwArgs):
        return ingest_current_hour(http, files, run)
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
        if http is None:
            http = HttpClient(requests.Session())
        run = RawRun(settings.environment, uuid4())
        paths = ingest(args, http, files, run)
    except EnergyLakehouseError as err:
        # Pydantic messages span several lines; a caller reading stderr gets exactly one.
        sys.stderr.write(f"error: {' '.join(str(err).split())}\n")
        return 1
    logger.info("stored %d files for run_id=%s", len(paths), run.run_id)
    return 0


if __name__ == "__main__":
    sys.exit(main())
