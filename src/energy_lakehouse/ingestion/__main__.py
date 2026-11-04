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
from energy_lakehouse.ingestion.pse.ingest import REPORTS, SOURCE, ingest_business_date
from energy_lakehouse.ingestion.storage import FilesClient, RawLocation, create_files_client
from energy_lakehouse.settings import load_settings

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CliArgs:
    report: str
    business_date: date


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
        description="Fetch one PSE report for one business date and store the raw pages.",
    )
    parser.add_argument("report", choices=sorted(REPORTS))
    parser.add_argument("business_date", type=parse_business_date, help="YYYY-MM-DD")
    namespace = parser.parse_args(argv)
    return CliArgs(namespace.report, namespace.business_date)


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
        location = RawLocation(
            settings.environment, SOURCE, args.report, args.business_date, uuid4()
        )
        paths = ingest_business_date(http, files, location)
    except EnergyLakehouseError as err:
        # Pydantic messages span several lines; a caller reading stderr gets exactly one.
        sys.stderr.write(f"error: {' '.join(str(err).split())}\n")
        return 1
    logger.info("stored %d files for run_id=%s", len(paths), location.run_id)
    return 0


if __name__ == "__main__":
    sys.exit(main())
