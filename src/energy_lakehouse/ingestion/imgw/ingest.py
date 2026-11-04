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


def ingest_current_hour(http: HttpClient, files: FilesClient, run: RawRun) -> tuple[str, ...]:
    # The partition comes from the validated response, not the clock: the API decides which hour
    # it serves, and a late run must not file it under the next one.
    result = fetch_current_hour(http)
    partition = measured_at_partition(result.measured_at_utc)
    location = RawLocation(run.environment, SOURCE, REPORT, partition, run.run_id)
    return upload_pages(files, location, [result.body])
