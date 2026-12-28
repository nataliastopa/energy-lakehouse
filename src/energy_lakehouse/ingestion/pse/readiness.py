from datetime import datetime

from energy_lakehouse.errors import RawNotReadyError
from energy_lakehouse.ingestion.pse.ingest import REPORTS, SOURCE
from energy_lakehouse.ingestion.pse.schedule import compute_business_date
from energy_lakehouse.ingestion.storage import (
    FilesClient,
    RawLocation,
    RawRun,
    build_partition_dir,
    business_date_partition,
    has_complete_run,
)


def check_scheduled_days(files: FilesClient, run: RawRun, run_time: datetime) -> None:
    """Fail unless raw holds each PSE date the ingest run of the same Warsaw day stores."""
    missing: list[str] = []
    for report in sorted(REPORTS):
        business_date = compute_business_date(report, run_time)
        partition = business_date_partition(business_date)
        location = RawLocation(run.environment, SOURCE, report, partition, run.run_id)
        if not has_complete_run(files, build_partition_dir(location)):
            missing.append(f"{report} {business_date.isoformat()}")
    if missing:
        raise RawNotReadyError(tuple(missing))
