from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.pse.client import ENDPOINTS, fetch_business_date
from energy_lakehouse.ingestion.pse.models import PseRow
from energy_lakehouse.ingestion.storage import FilesClient, RawLocation, upload_pages

SOURCE = "pse"
REPORTS: dict[str, type[PseRow]] = {endpoint: model for model, endpoint in ENDPOINTS.items()}


def ingest_business_date(
    http: HttpClient, files: FilesClient, location: RawLocation
) -> tuple[str, ...]:
    # The row model comes from the location, so the stored path always names the report fetched.
    if location.source != SOURCE:
        msg = f"PSE ingestion cannot store under source {location.source!r}"
        raise ValueError(msg)
    # fetch_business_date validates every page and checks completeness before it returns, so a
    # failure leaves the volume untouched.
    result = fetch_business_date(http, REPORTS[location.report], location.business_date)
    return upload_pages(files, location, [page.body for page in result.pages])
