from collections.abc import Callable
from datetime import UTC, datetime

from energy_lakehouse.errors import SourceFutureTimeError
from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.imgw.client import fetch_current_hour
from energy_lakehouse.ingestion.storage import (
    FilesClient,
    RawLocation,
    RawRun,
    measured_at_partition,
    upload_pages,
)

SOURCE = "imgw"
REPORT = "synop"


def _utc_now() -> datetime:
    return datetime.now(UTC)


def ingest_current_hour(
    http: HttpClient, files: FilesClient, run: RawRun, *, clock: Callable[[], datetime] = _utc_now
) -> tuple[str, ...]:
    # The partition comes from the validated response, not the clock: the API decides which hour
    # it serves, and a late run must not file it under the next one.
    result = fetch_current_hour(http)
    # Read after the fetch: the served hour is compared with the moment the response was in hand.
    # A later hour can only mean the data is not UTC (ADR 0005); there is no margin because the
    # measured hour starts at HH:00.
    now_utc = clock()
    if result.measured_at_utc > now_utc:
        raise SourceFutureTimeError(result.measured_at_utc, now_utc)
    partition = measured_at_partition(result.measured_at_utc)
    location = RawLocation(run.environment, SOURCE, REPORT, partition, run.run_id)
    return upload_pages(files, location, [result.body])
