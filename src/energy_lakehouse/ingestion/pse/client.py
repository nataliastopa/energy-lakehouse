from dataclasses import dataclass
from datetime import date
from urllib.parse import urlsplit

from energy_lakehouse.errors import SourceIncompleteError, SourceSchemaError
from energy_lakehouse.ingestion.contract import decode_json
from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.pse.contract import (
    check_completeness,
    read_next_link,
    validate_rows,
)
from energy_lakehouse.ingestion.pse.models import HisWlkCalRow, PseRow, RcePlnRow

BASE_URL = "https://api.raporty.pse.pl/api"
ENDPOINTS: dict[type[PseRow], str] = {RcePlnRow: "rce-pln", HisWlkCalRow: "his-wlk-cal"}


@dataclass(frozen=True)
class RawPage:
    url: str
    body: bytes


@dataclass(frozen=True)
class PseFetchResult[RowT: PseRow]:
    pages: tuple[RawPage, ...]
    rows: tuple[RowT, ...]


def build_report_url(row_model: type[PseRow], business_date: date) -> str:
    # Written out rather than built with params= so it stays the exact form recorded in
    # tests/fixtures/README.md.
    endpoint = ENDPOINTS[row_model]
    return f"{BASE_URL}/{endpoint}?$filter=business_date%20eq%20'{business_date.isoformat()}'"


def fetch_pages[RowT: PseRow](
    http: HttpClient, url: str, row_model: type[RowT]
) -> PseFetchResult[RowT]:
    pages: list[RawPage] = []
    rows: list[RowT] = []
    next_url: str | None = url
    while next_url is not None:
        body = http.get(next_url)
        pages.append(RawPage(next_url, body))
        payload = decode_json(body, "PSE")
        page_rows = validate_rows(payload, row_model)
        # Silver rejects a page without rows, even when the other pages make a complete day.
        if not page_rows:
            msg = f"PSE page {len(pages)} has no rows"
            raise SourceIncompleteError(msg)
        rows.extend(page_rows)
        next_url = read_next_link(payload)
        if next_url is not None:
            _check_next_link(next_url, url, pages)
    return PseFetchResult(tuple(pages), tuple(rows))


def fetch_business_date[RowT: PseRow](
    http: HttpClient, row_model: type[RowT], business_date: date
) -> PseFetchResult[RowT]:
    result = fetch_pages(http, build_report_url(row_model, business_date), row_model)
    check_completeness(result.rows, business_date)
    return result


def _check_next_link(next_link: str, url: str, fetched: list[RawPage]) -> None:
    # The response decides the next request, so it may change only the query (the cursor), never
    # the server or the report.
    target, origin = urlsplit(next_link), urlsplit(url)
    if (target.scheme, target.netloc, target.path) != (origin.scheme, origin.netloc, origin.path):
        msg = f"PSE nextLink points to another resource than {url}: {next_link}"
        raise SourceSchemaError(msg)
    # Catches a cursor that never advances without picking an arbitrary page limit.
    if any(page.url == next_link for page in fetched):
        msg = f"PSE nextLink points to a page already fetched: {next_link}"
        raise SourceSchemaError(msg)
