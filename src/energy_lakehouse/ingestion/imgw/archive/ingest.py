import logging

from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.imgw.archive.catalog import ArchiveFile
from energy_lakehouse.ingestion.imgw.archive.client import fetch_archive_file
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


def ingest_archive_file(
    http: HttpClient, files: FilesClient, run: RawRun, file: ArchiveFile
) -> tuple[str, ...]:
    # fetch_archive_file validates before it returns, so a failure leaves the volume untouched.
    result = fetch_archive_file(http, file)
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
