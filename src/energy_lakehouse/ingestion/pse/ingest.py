from datetime import date

from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.pse.client import ENDPOINTS, fetch_business_date
from energy_lakehouse.ingestion.pse.models import PseRow
from energy_lakehouse.ingestion.storage import (
    FilesClient,
    RawLocation,
    RawRun,
    business_date_partition,
    upload_pages,
)

SOURCE = "pse"
REPORTS: dict[str, type[PseRow]] = {endpoint: model for model, endpoint in ENDPOINTS.items()}


def ingest_business_date(
    http: HttpClient, files: FilesClient, run: RawRun, report: str, business_date: date
) -> tuple[str, ...]:
    # fetch_business_date validates every page and checks completeness before it returns, so a
    # failure leaves the volume untouched.
    result = fetch_business_date(http, REPORTS[report], business_date)
    partition = business_date_partition(business_date)
    location = RawLocation(run.environment, SOURCE, report, partition, run.run_id)
    return upload_pages(files, location, [page.body for page in result.pages])
