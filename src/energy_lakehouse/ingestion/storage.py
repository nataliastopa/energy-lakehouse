import io
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import BinaryIO, Protocol
from uuid import UUID

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import ResourceConflict

from energy_lakehouse.errors import RawFileExistsError
from energy_lakehouse.settings import Environment

logger = logging.getLogger(__name__)

# infra/databricks/locals.tf and main.tf
CATALOG = "workspace"
VOLUME = "landing"
# Written after all pages; bronze reads only runs that have it.
SUCCESS_MARKER = "_SUCCESS"


class FilesClient(Protocol):
    def upload(self, file_path: str, contents: BinaryIO, *, overwrite: bool) -> object: ...


@dataclass(frozen=True)
class RawRun:
    environment: Environment
    run_id: UUID


@dataclass(frozen=True)
class RawLocation:
    environment: Environment
    source: str
    report: str
    # One path segment, built by business_date_partition or measured_at_partition.
    partition: str
    run_id: UUID


def business_date_partition(business_date: date) -> str:
    return f"business_date={business_date.isoformat()}"


def measured_at_partition(measured_at_utc: datetime) -> str:
    # A local or partial hour would put the same measurement under a second directory name.
    is_utc = measured_at_utc.utcoffset() == timedelta(0)
    is_whole_hour = measured_at_utc == measured_at_utc.replace(minute=0, second=0, microsecond=0)
    if not (is_utc and is_whole_hour):
        msg = f"measured_at must be a whole hour in UTC, got {measured_at_utc!r}"
        raise ValueError(msg)
    return f"measured_at={measured_at_utc:%Y-%m-%dT%H}"


def build_page_path(location: RawLocation, page_number: int) -> str:
    return f"{_build_run_dir(location)}/page-{page_number}.json"


def build_marker_path(location: RawLocation) -> str:
    return f"{_build_run_dir(location)}/{SUCCESS_MARKER}"


def upload_pages(
    files: FilesClient, location: RawLocation, bodies: Sequence[bytes]
) -> tuple[str, ...]:
    # A marker without pages would mark an empty run as complete.
    if not bodies:
        msg = f"no pages to upload for {location}"
        raise ValueError(msg)
    uploads = [(build_page_path(location, n), body) for n, body in enumerate(bodies, start=1)]
    # Last, so a run that fails halfway never gets a marker.
    uploads.append((build_marker_path(location), b""))
    for path, body in uploads:
        _upload_new_file(files, path, body)
        logger.info(
            "uploaded %s (run_id=%s source=%s partition=%s)",
            path,
            location.run_id,
            location.source,
            location.partition,
        )
    return tuple(path for path, _ in uploads)


def create_files_client(profile: str) -> FilesClient:
    return WorkspaceClient(profile=profile).files


def _build_run_dir(location: RawLocation) -> str:
    return (
        f"/Volumes/{CATALOG}/{location.environment}_raw/{VOLUME}/{location.source}/"
        f"{location.report}/{location.partition}/run_id={location.run_id}"
    )


def _upload_new_file(files: FilesClient, path: str, body: bytes) -> None:
    try:
        # The SDK overwrites when overwrite is omitted, so it must be False explicitly.
        files.upload(path, io.BytesIO(body), overwrite=False)
    except ResourceConflict as err:
        # Covers AlreadyExists (HTTP 412 or ALREADY_EXISTS) and a plain HTTP 409.
        raise RawFileExistsError(path) from err
