import io
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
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
class RawLocation:
    environment: Environment
    source: str
    report: str
    business_date: date
    run_id: UUID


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
            "uploaded %s (run_id=%s source=%s business_date=%s)",
            path,
            location.run_id,
            location.source,
            location.business_date,
        )
    return tuple(path for path, _ in uploads)


def create_files_client(profile: str) -> FilesClient:
    return WorkspaceClient(profile=profile).files


def _build_run_dir(location: RawLocation) -> str:
    return (
        f"/Volumes/{CATALOG}/{location.environment}_raw/{VOLUME}/{location.source}/"
        f"{location.report}/business_date={location.business_date.isoformat()}/"
        f"run_id={location.run_id}"
    )


def _upload_new_file(files: FilesClient, path: str, body: bytes) -> None:
    try:
        # The SDK overwrites when overwrite is omitted, so it must be False explicitly.
        files.upload(path, io.BytesIO(body), overwrite=False)
    except ResourceConflict as err:
        # Covers AlreadyExists (HTTP 412 or ALREADY_EXISTS) and a plain HTTP 409.
        raise RawFileExistsError(path) from err
