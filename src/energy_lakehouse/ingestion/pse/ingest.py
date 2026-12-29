from datetime import date

from energy_lakehouse.errors import SourceIncompleteError, SourceSchemaError
from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.pse.client import ENDPOINTS, fetch_business_date
from energy_lakehouse.ingestion.pse.models import PseRow
from energy_lakehouse.ingestion.pse.schedule import BUSINESS_DATE_OFFSETS
from energy_lakehouse.ingestion.storage import (
    FilesClient,
    RawLocation,
    RawRun,
    business_date_partition,
    upload_pages,
)

SOURCE = "pse"
REPORTS: dict[str, type[PseRow]] = {endpoint: model for model, endpoint in ENDPOINTS.items()}


def _describe_next_step(run: RawRun, report: str, business_date: date) -> str:
    # Any run time on the right Warsaw date will do; 15:00 UTC is on that date all year.
    run_date = business_date - BUSINESS_DATE_OFFSETS[report]
    target = "prod-ingest" if run.environment == "prod" else "airflow-ingest-pse"
    return (
        "Nothing was stored. Next step: once PSE has published correct data, run "
        f"'make {target} RUN_TIME={run_date.isoformat()}T15:00:00Z'. If the error does not go "
        "away, PSE may have changed the format: check ingestion/pse/models.py."
    )


def ingest_business_date(
    http: HttpClient, files: FilesClient, run: RawRun, report: str, business_date: date
) -> tuple[str, ...]:
    # fetch_business_date validates every page and checks completeness before it returns, so a
    # failure leaves the volume untouched.
    try:
        result = fetch_business_date(http, REPORTS[report], business_date)
    except (SourceSchemaError, SourceIncompleteError) as err:
        next_step = _describe_next_step(run, report, business_date)
        msg = f"PSE {report} for {business_date.isoformat()}: {err}. {next_step}"
        raise type(err)(msg) from err
    partition = business_date_partition(business_date)
    location = RawLocation(run.environment, SOURCE, report, partition, run.run_id)
    return upload_pages(files, location, [page.body for page in result.pages])
