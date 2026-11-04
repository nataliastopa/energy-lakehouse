from dataclasses import dataclass
from datetime import datetime

from energy_lakehouse.ingestion.contract import decode_json
from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.imgw.contract import check_consistency, validate_synop
from energy_lakehouse.ingestion.imgw.models import ImgwSynopRow

# The URL recorded in tests/fixtures/README.md. It has no date or hour parameter: it always serves
# the newest hour.
SYNOP_URL = "https://danepubliczne.imgw.pl/api/data/synop"


@dataclass(frozen=True)
class ImgwFetchResult:
    body: bytes
    rows: tuple[ImgwSynopRow, ...]
    measured_at_utc: datetime


def fetch_current_hour(http: HttpClient) -> ImgwFetchResult:
    body = http.get(SYNOP_URL)
    rows = validate_synop(decode_json(body, "IMGW"))
    return ImgwFetchResult(body, tuple(rows), check_consistency(rows))
