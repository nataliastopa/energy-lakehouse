import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from energy_lakehouse.errors import SourceIncompleteError, SourceRequestError, SourceSchemaError
from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.imgw.client import SYNOP_URL, fetch_current_hour

BODY = (Path(__file__).parents[3] / "fixtures" / "imgw" / "synop_2026-11-03.json").read_bytes()


@pytest.fixture
def http(session, sleep) -> HttpClient:
    return HttpClient(session, sleep=sleep)


def modified_body(index: int, field: str, value: object) -> bytes:
    payload = json.loads(BODY)
    payload[index][field] = value
    return json.dumps(payload).encode()


def test_url_matches_fetched_fixture_url() -> None:
    assert SYNOP_URL == "https://danepubliczne.imgw.pl/api/data/synop"


def test_fetches_once_and_keeps_raw_body(http, session) -> None:
    session.add(SYNOP_URL, BODY)

    result = fetch_current_hour(http)

    assert session.urls == [SYNOP_URL]
    assert result.body == BODY
    assert len(result.rows) == 62
    assert result.rows[0].id_stacji == "12295"
    assert result.measured_at_utc == datetime(2026, 11, 3, 17, tzinfo=UTC)


def test_contract_break_raises(http, session) -> None:
    session.add(SYNOP_URL, modified_body(3, "temperatura", 7.6))

    with pytest.raises(SourceSchemaError, match="row 3"):
        fetch_current_hour(http)


def test_mixed_hours_raise(http, session) -> None:
    session.add(SYNOP_URL, modified_body(3, "godzina_pomiaru", "18"))

    with pytest.raises(SourceIncompleteError):
        fetch_current_hour(http)


def test_client_error_raises(http, session) -> None:
    session.add(SYNOP_URL, 404)

    with pytest.raises(SourceRequestError, match="404"):
        fetch_current_hour(http)
