from datetime import UTC, datetime
from pathlib import Path

import pytest

from energy_lakehouse.errors import SourceIncompleteError, SourceRequestError, SourceSchemaError
from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.imgw.archive.catalog import (
    MonthlyFile,
    StationYearFile,
    build_archive_url,
)
from energy_lakehouse.ingestion.imgw.archive.client import fetch_archive_file

FIXTURES = Path(__file__).parents[4] / "fixtures" / "imgw"
YEARLY = (FIXTURES / "terminowe-synop-2025-295_2026-11-03.zip").read_bytes()
MONTHLY = (FIXTURES / "terminowe-synop-2026-02_2026-11-04.zip").read_bytes()
YEARLY_FILE = StationYearFile(2025, "295")
MONTHLY_FILE = MonthlyFile(2026, 2)
# The headers recorded for the fixtures in tests/fixtures/README.md.
YEARLY_HEADERS = {"last-modified": "Tue, 17 Feb 2026 07:52:42 GMT", "content-length": "338453"}
MONTHLY_HEADERS = {"last-modified": "Tue, 31 Mar 2026 06:41:59 GMT", "content-length": "1407644"}


@pytest.fixture
def http(session, sleep) -> HttpClient:
    return HttpClient(session, sleep=sleep)


def test_fetches_yearly_file_once_and_keeps_raw_body(http, session) -> None:
    url = build_archive_url(YEARLY_FILE)
    session.add_response(url, YEARLY, YEARLY_HEADERS)

    result = fetch_archive_file(http, YEARLY_FILE)

    assert session.urls == [url]
    assert result.file == YEARLY_FILE
    assert result.body == YEARLY
    assert result.last_modified_utc == datetime(2026, 2, 17, 7, 52, 42, tzinfo=UTC)
    # shasum -a 256 of the fixture, recorded in tests/fixtures/README.md.
    assert result.sha256 == "6a0826dc55b4b9d6388a90e82e1f29e62803080689ca06d93bb8b7d4355ca558"


def test_fetches_monthly_file(http, session) -> None:
    session.add_response(build_archive_url(MONTHLY_FILE), MONTHLY, MONTHLY_HEADERS)

    result = fetch_archive_file(http, MONTHLY_FILE)

    assert result.last_modified_utc == datetime(2026, 3, 31, 6, 41, 59, tzinfo=UTC)
    assert result.sha256 == "2260f4a13dbd800b337cd13e3a7834dd0f2c2b9fe3e22bc8893eb197a17ae319"


def test_missing_file_raises_request_error(http, session) -> None:
    # Not published yet, or replaced by the other layout (ADR 0006, point 5).
    session.add(build_archive_url(MonthlyFile(2026, 10)), 404)

    with pytest.raises(SourceRequestError, match="404"):
        fetch_archive_file(http, MonthlyFile(2026, 10))


def test_missing_last_modified_raises(http, session) -> None:
    session.add_response(build_archive_url(YEARLY_FILE), YEARLY, {"content-length": "338453"})

    with pytest.raises(SourceSchemaError, match="last-modified"):
        fetch_archive_file(http, YEARLY_FILE)


def test_truncated_body_raises_incomplete_before_opening_the_zip(http, session) -> None:
    session.add_response(build_archive_url(YEARLY_FILE), YEARLY[:-100], YEARLY_HEADERS)

    with pytest.raises(SourceIncompleteError, match="content-length"):
        fetch_archive_file(http, YEARLY_FILE)


def test_body_of_another_file_raises(http, session) -> None:
    other = StationYearFile(2025, "100")
    session.add_response(build_archive_url(other), YEARLY, YEARLY_HEADERS)

    with pytest.raises(SourceSchemaError, match=r"s_t_100_2025\.csv"):
        fetch_archive_file(http, other)
