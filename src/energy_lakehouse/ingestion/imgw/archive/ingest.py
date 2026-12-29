import logging
from dataclasses import dataclass
from datetime import datetime
from http import HTTPStatus

from energy_lakehouse.errors import (
    EnergyLakehouseError,
    ScheduledFilesFailedError,
    SourceIncompleteError,
    SourceRequestError,
    SourceSchemaError,
)
from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.imgw.archive.catalog import ArchiveFile, MonthlyFile
from energy_lakehouse.ingestion.imgw.archive.client import fetch_archive_file
from energy_lakehouse.ingestion.imgw.archive.schedule import ScheduledMonth, list_scheduled_months
from energy_lakehouse.ingestion.storage import (
    FilesClient,
    RawLocation,
    RawRun,
    archive_version_partition,
    build_partition_dir,
    has_complete_run,
    upload_files,
)

logger = logging.getLogger(__name__)

SOURCE = "imgw"
REPORT = "synop_archive"


@dataclass(frozen=True)
class ScheduledArchiveResult:
    stored_paths: tuple[str, ...]
    tolerated_missing: tuple[MonthlyFile, ...]


def _describe_next_step(run: RawRun, file: ArchiveFile) -> str:
    if isinstance(file, MonthlyFile):
        # list_scheduled_months covers the year of the previous month, so January is the last
        # month that retries it.
        # Only dev has a schedule (ADR 0023).
        retrier = (
            "'make prod-ingest' with a current RUN_TIME"
            if run.environment == "prod"
            else "the scheduled imgw-archive run"
        )
        retry = (
            f"{retrier} retries this file until {file.year + 1}-01-31, later only 'python -m "
            f"energy_lakehouse.ingestion imgw-archive month {file.year}-{file.month:02d}' does"
        )
    else:
        retry = "then run the same command again"
    return (
        f"Nothing was stored. Next step: wait for IMGW to correct the file; {retry}. Until then "
        "silver keeps the previous version, if there was one. If the error does not go "
        "away, IMGW may have changed the format: check ingestion/imgw/archive/contract.py."
    )


def ingest_archive_file(
    http: HttpClient, files: FilesClient, run: RawRun, file: ArchiveFile
) -> tuple[str, ...]:
    # fetch_archive_file validates before it returns, so a failure leaves the volume untouched.
    try:
        result = fetch_archive_file(http, file)
    except (SourceSchemaError, SourceIncompleteError) as err:
        msg = f"IMGW archive {file.stem}.zip: {err}. {_describe_next_step(run, file)}"
        raise type(err)(msg) from err
    partition = archive_version_partition(file.stem, result.last_modified_utc, result.sha256)
    location = RawLocation(run.environment, SOURCE, REPORT, partition, run.run_id)
    # A version stored once is not stored again, so a re-run without an IMGW change writes
    # nothing (ADR 0006, point 3).
    if has_complete_run(files, build_partition_dir(location)):
        logger.info(
            "version already stored, nothing uploaded (run_id=%s source=%s partition=%s)",
            run.run_id,
            SOURCE,
            partition,
        )
        return ()
    return upload_files(files, location, [(f"{file.stem}.zip", result.body)])


def ingest_scheduled_months(
    http: HttpClient, files: FilesClient, run: RawRun, run_time: datetime
) -> ScheduledArchiveResult:
    scheduled = list_scheduled_months(run_time)
    stored: list[str] = []
    tolerated: list[MonthlyFile] = []
    failures: list[tuple[str, EnergyLakehouseError]] = []
    # Every month is tried even after a failure, so one broken file does not hold back the others.
    for month in scheduled:
        try:
            stored.extend(ingest_archive_file(http, files, run, month.file))
        except SourceRequestError as err:
            if err.status_code == HTTPStatus.NOT_FOUND and month.is_missing_tolerated:
                _log_tolerated_missing(run, month)
                tolerated.append(month.file)
            else:
                failures.append((month.file.stem, err))
        except EnergyLakehouseError as err:
            failures.append((month.file.stem, err))
    logger.info(
        "scheduled archive run: %d files stored, %d missing and tolerated, %d failed "
        "(run_id=%s source=%s)",
        len(stored),
        len(tolerated),
        len(failures),
        run.run_id,
        SOURCE,
    )
    if failures:
        raise ScheduledFilesFailedError(len(scheduled), tuple(failures))
    return ScheduledArchiveResult(tuple(stored), tuple(tolerated))


def _log_tolerated_missing(run: RawRun, month: ScheduledMonth) -> None:
    # A missing newest month is normal in the first days of every month. A missing month of a
    # closed year means IMGW switched to station-year files; they are fetched by hand, and only
    # when December has no monthly file (ADR 0025).
    level = logging.WARNING if month.is_closed_year else logging.INFO
    reasons = [
        reason
        for reason, applies in (
            ("closed year", month.is_closed_year),
            ("newest expected month", month.is_newest_expected),
        )
        if applies
    ]
    logger.log(
        level,
        "monthly file not found, tolerated: %s (run_id=%s source=%s file=%s)",
        ", ".join(reasons),
        run.run_id,
        SOURCE,
        month.file.stem,
    )
