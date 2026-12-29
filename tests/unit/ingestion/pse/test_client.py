import json
from datetime import date
from pathlib import Path

import pytest

from energy_lakehouse.errors import SourceIncompleteError, SourceRequestError, SourceSchemaError
from energy_lakehouse.ingestion.http import MIN_REQUEST_INTERVAL_SECONDS, HttpClient
from energy_lakehouse.ingestion.pse.client import (
    RawPage,
    build_report_url,
    fetch_business_date,
    fetch_pages,
)
from energy_lakehouse.ingestion.pse.contract import check_completeness
from energy_lakehouse.ingestion.pse.models import HisWlkCalRow, PseRow, RcePlnRow
from energy_lakehouse.timeutils import count_expected_periods

PSE_FIXTURES = Path(__file__).parents[3] / "fixtures" / "pse"
DAYS = ("2026-03-29", "2026-04-05", "2026-10-15", "2026-10-25")
FIXTURES: list[tuple[str, type[PseRow], date]] = [
    (f"{report}_{day}.json", row_model, date.fromisoformat(day))
    for report, row_model in (("rce-pln", RcePlnRow), ("his-wlk-cal", HisWlkCalRow))
    for day in DAYS
]

# The exact URL page 1 was fetched with (tests/fixtures/README.md).
RANGE_URL = (
    "https://api.raporty.pse.pl/api/rce-pln?$filter=business_date%20ge%20'2026-10-14'"
    "%20and%20business_date%20le%20'2026-10-15'"
)
PAGE_1 = (PSE_FIXTURES / "rce-pln_2026-10-14_2026-10-15_page1.json").read_bytes()
PAGE_2 = (PSE_FIXTURES / "rce-pln_2026-10-14_2026-10-15_page2.json").read_bytes()
NEXT_LINK = json.loads(PAGE_1)["nextLink"]


def read_fixture(name: str) -> bytes:
    return (PSE_FIXTURES / name).read_bytes()


def with_next_link(body: bytes, next_link: object) -> bytes:
    payload = json.loads(body)
    payload["nextLink"] = next_link
    return json.dumps(payload).encode()


@pytest.fixture
def http(session, sleep) -> HttpClient:
    return HttpClient(session, sleep=sleep)


@pytest.mark.parametrize(
    ("row_model", "expected"),
    [
        (
            RcePlnRow,
            "https://api.raporty.pse.pl/api/rce-pln?$filter=business_date%20eq%20'2026-10-15'",
        ),
        (
            HisWlkCalRow,
            "https://api.raporty.pse.pl/api/his-wlk-cal?$filter=business_date%20eq%20'2026-10-15'",
        ),
    ],
)
def test_report_url_matches_fetched_fixture_url(row_model, expected) -> None:
    assert build_report_url(row_model, date(2026, 10, 15)) == expected


def test_follows_next_link_and_keeps_raw_pages(http, session, sleep) -> None:
    session.add(RANGE_URL, PAGE_1)
    session.add(NEXT_LINK, PAGE_2)

    result = fetch_pages(http, RANGE_URL, RcePlnRow)

    assert session.urls == [RANGE_URL, NEXT_LINK]
    assert result.pages == (RawPage(RANGE_URL, PAGE_1), RawPage(NEXT_LINK, PAGE_2))
    assert sleep.calls == [MIN_REQUEST_INTERVAL_SECONDS]
    assert len(result.rows) == 192
    for day in (date(2026, 10, 14), date(2026, 10, 15)):
        check_completeness([row for row in result.rows if row.business_date == day], day)


@pytest.mark.parametrize(("name", "row_model", "business_date"), FIXTURES)
def test_fetches_single_page_day(http, session, name, row_model, business_date) -> None:
    url = build_report_url(row_model, business_date)
    body = read_fixture(name)
    session.add(url, body)

    result = fetch_business_date(http, row_model, business_date)

    assert result.pages == (RawPage(url, body),)
    assert len(result.rows) == count_expected_periods(business_date)
    assert all(isinstance(row, row_model) for row in result.rows)


def test_contract_runs_on_every_page(http, session) -> None:
    payload = json.loads(PAGE_2)
    payload["value"][10]["rce_pln"] = "816.59"
    session.add(RANGE_URL, PAGE_1)
    session.add(NEXT_LINK, json.dumps(payload).encode())

    with pytest.raises(SourceSchemaError, match="row 10"):
        fetch_pages(http, RANGE_URL, RcePlnRow)


def test_incomplete_day_raises(http, session) -> None:
    business_date = date(2026, 10, 15)
    payload = json.loads(read_fixture("rce-pln_2026-10-15.json"))
    del payload["value"][40]
    session.add(build_report_url(RcePlnRow, business_date), json.dumps(payload).encode())

    with pytest.raises(SourceIncompleteError, match="got 95"):
        fetch_business_date(http, RcePlnRow, business_date)


@pytest.mark.parametrize("next_link", [None, 5, ["https://api.raporty.pse.pl/api/rce-pln"]])
def test_next_link_that_is_not_a_string_raises(http, session, next_link) -> None:
    session.add(RANGE_URL, with_next_link(PAGE_1, next_link))

    with pytest.raises(SourceSchemaError, match="nextLink"):
        fetch_pages(http, RANGE_URL, RcePlnRow)


@pytest.mark.parametrize(
    "next_link",
    [
        NEXT_LINK.replace("https://api.raporty.pse.pl", "https://example.com"),
        NEXT_LINK.replace("https://", "http://"),
        NEXT_LINK.replace("/api/rce-pln?", "/api/his-wlk-cal?"),
    ],
    ids=["other-host", "plain-http", "other-endpoint"],
)
def test_next_link_to_another_resource_is_never_requested(http, session, next_link) -> None:
    session.add(RANGE_URL, with_next_link(PAGE_1, next_link))

    with pytest.raises(SourceSchemaError, match="nextLink"):
        fetch_pages(http, RANGE_URL, RcePlnRow)

    assert session.urls == [RANGE_URL]


def test_next_link_cycle_raises(http, session) -> None:
    session.add(RANGE_URL, PAGE_1)
    session.add(NEXT_LINK, with_next_link(PAGE_2, RANGE_URL))

    with pytest.raises(SourceSchemaError, match="already fetched"):
        fetch_pages(http, RANGE_URL, RcePlnRow)

    assert session.urls == [RANGE_URL, NEXT_LINK]


def test_body_that_is_not_utf8_raises(http, session) -> None:
    business_date = date(2026, 10, 15)
    body = read_fixture("rce-pln_2026-10-15.json").replace(b"00:15:00", b"00:15:0\xff", 1)
    session.add(build_report_url(RcePlnRow, business_date), body)

    with pytest.raises(SourceSchemaError, match="UTF-8"):
        fetch_business_date(http, RcePlnRow, business_date)


def test_client_error_on_later_page_raises(http, session) -> None:
    session.add(RANGE_URL, PAGE_1)
    session.add(NEXT_LINK, 404)

    with pytest.raises(SourceRequestError, match="404"):
        fetch_pages(http, RANGE_URL, RcePlnRow)


@pytest.mark.parametrize("empty_page", [1, 2])
def test_empty_page_raises_even_when_the_day_is_complete(http, session, empty_page) -> None:
    business_date = date(2026, 10, 15)
    full, empty = read_fixture("rce-pln_2026-10-15.json"), b'{"value":[]}'
    first, second = (empty, full) if empty_page == 1 else (full, empty)
    session.add(build_report_url(RcePlnRow, business_date), with_next_link(first, NEXT_LINK))
    session.add(NEXT_LINK, second)

    with pytest.raises(SourceIncompleteError, match=rf"page {empty_page}\b"):
        fetch_business_date(http, RcePlnRow, business_date)
