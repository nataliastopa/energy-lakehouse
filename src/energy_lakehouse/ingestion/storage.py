import io
import logging
import re
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import BinaryIO, Protocol
from uuid import UUID

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound, ResourceConflict
from databricks.sdk.service.files import DirectoryEntry

from energy_lakehouse.errors import RawFileExistsError
from energy_lakehouse.raw_layout import (
    ARCHIVE_FILE_PREFIX,
    BUSINESS_DATE_PREFIX,
    LAST_MODIFIED_PREFIX,
    MEASURED_AT_PREFIX,
    RUN_ID_PREFIX,
    SHA256_PREFIX,
    SUCCESS_MARKER,
    Environment,
    build_landing_dir,
)

logger = logging.getLogger(__name__)

_SHA256 = re.compile(r"[0-9a-f]{64}")


class FilesClient(Protocol):
    def upload(self, file_path: str, contents: BinaryIO, *, overwrite: bool) -> object: ...
    def list_directory_contents(self, directory_path: str) -> Iterator[DirectoryEntry]: ...
    def get_metadata(self, file_path: str) -> object: ...


@dataclass(frozen=True)
class RawRun:
    environment: Environment
    run_id: UUID


@dataclass(frozen=True)
class RawLocation:
    environment: Environment
    source: str
    report: str
    # Built by business_date_partition, measured_at_partition (one path segment) or
    # archive_version_partition (three segments).
    partition: str
    run_id: UUID


def business_date_partition(business_date: date) -> str:
    return f"{BUSINESS_DATE_PREFIX}{business_date.isoformat()}"


def measured_at_partition(measured_at_utc: datetime) -> str:
    # A local or partial hour would put the same measurement under a second directory name.
    is_utc = measured_at_utc.utcoffset() == timedelta(0)
    is_whole_hour = measured_at_utc == measured_at_utc.replace(minute=0, second=0, microsecond=0)
    if not (is_utc and is_whole_hour):
        msg = f"measured_at must be a whole hour in UTC, got {measured_at_utc!r}"
        raise ValueError(msg)
    return f"{MEASURED_AT_PREFIX}{measured_at_utc:%Y-%m-%dT%H}"


def archive_version_partition(stem: str, last_modified_utc: datetime, sha256: str) -> str:
    # Another spelling of the same version would give it a second directory (ADR 0006).
    is_utc = last_modified_utc.utcoffset() == timedelta(0)
    if not is_utc or last_modified_utc.microsecond:
        msg = f"last_modified must be UTC in whole seconds, got {last_modified_utc!r}"
        raise ValueError(msg)
    if not _SHA256.fullmatch(sha256):
        msg = f"sha256 must be 64 lowercase hex digits, got {sha256!r}"
        raise ValueError(msg)
    # ISO 8601 basic format, without colons: the value is only digits and the letters T and Z.
    return (
        f"{ARCHIVE_FILE_PREFIX}{stem}/"
        f"{LAST_MODIFIED_PREFIX}{last_modified_utc:%Y%m%dT%H%M%SZ}/"
        f"{SHA256_PREFIX}{sha256}"
    )


def build_page_path(location: RawLocation, page_number: int) -> str:
    return f"{_build_run_dir(location)}/page-{page_number}.json"


def build_marker_path(location: RawLocation) -> str:
    return f"{_build_run_dir(location)}/{SUCCESS_MARKER}"


def build_partition_dir(location: RawLocation) -> str:
    return (
        f"{build_landing_dir(location.environment)}/{location.source}/"
        f"{location.report}/{location.partition}"
    )


def has_complete_run(files: FilesClient, partition_dir: str) -> bool:
    try:
        # The SDK lists lazily, so NotFound for a missing directory comes from the iteration.
        run_names = [
            entry.name
            for entry in files.list_directory_contents(partition_dir)
            if entry.is_directory and entry.name and entry.name.startswith(RUN_ID_PREFIX)
        ]
    except NotFound:
        return False
    return any(_exists(files, f"{partition_dir}/{name}/{SUCCESS_MARKER}") for name in run_names)


def upload_pages(
    files: FilesClient, location: RawLocation, bodies: Sequence[bytes]
) -> tuple[str, ...]:
    if not bodies:
        msg = f"no pages to upload for {location}"
        raise ValueError(msg)
    named = [(f"page-{n}.json", body) for n, body in enumerate(bodies, start=1)]
    return upload_files(files, location, named)


def upload_files(
    files: FilesClient, location: RawLocation, named: Sequence[tuple[str, bytes]]
) -> tuple[str, ...]:
    # A marker without files would mark an empty run as complete.
    if not named:
        msg = f"no files to upload for {location}"
        raise ValueError(msg)
    for name, _ in named:
        if name in {"", ".", "..", SUCCESS_MARKER} or "/" in name:
            msg = f"invalid raw file name {name!r}: expected one plain file name"
            raise ValueError(msg)
    run_dir = _build_run_dir(location)
    uploads = [(f"{run_dir}/{name}", body) for name, body in named]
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
    return f"{build_partition_dir(location)}/{RUN_ID_PREFIX}{location.run_id}"


def _exists(files: FilesClient, path: str) -> bool:
    try:
        files.get_metadata(path)
    except NotFound:
        return False
    return True


def _upload_new_file(files: FilesClient, path: str, body: bytes) -> None:
    try:
        # The SDK overwrites when overwrite is omitted, so it must be False explicitly.
        files.upload(path, io.BytesIO(body), overwrite=False)
    except ResourceConflict as err:
        # Covers AlreadyExists (HTTP 412 or ALREADY_EXISTS) and a plain HTTP 409.
        raise RawFileExistsError(path) from err
