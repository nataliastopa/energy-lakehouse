import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

import pytest

from energy_lakehouse.errors import (
    SourceFutureTimeError,
    SourceIncompleteError,
    SourceSchemaError,
)
from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.imgw.client import SYNOP_URL
from energy_lakehouse.ingestion.imgw.ingest import ingest_current_hour
from energy_lakehouse.ingestion.storage import RawRun

BODY = (Path(__file__).parents[3] / "fixtures" / "imgw" / "synop_2026-11-03.json").read_bytes()
RUN_ID = UUID("6f1c2b9e-3d4a-4f5b-8c7d-0e1f2a3b4c5d")
OTHER_RUN_ID = UUID("0b8a7c6d-5e4f-4a3b-9c2d-1e0f9a8b7c6d")
FIXTURE_HOUR = datetime(2026, 11, 3, 17, tzinfo=UTC)


@pytest.fixture
def http(session, sleep) -> HttpClient:
    return HttpClient(session, sleep=sleep)


def run_dir(run_id: UUID) -> str:
    return (
        f"/Volumes/workspace/dev_raw/landing/imgw/synop/measured_at=2026-11-03T17/run_id={run_id}"
    )


def modified_body(index: int, field: str, value: object) -> bytes:
    payload = json.loads(BODY)
    payload[index][field] = value
    return json.dumps(payload).encode()


def test_stores_body_unchanged_under_measured_at_from_response(http, session, files) -> None:
    # The fixture hour is in the past, so a path built from the clock could not match.
    session.add(SYNOP_URL, BODY)

    paths = ingest_current_hour(http, files, RawRun("dev", RUN_ID))

    expected_dir = run_dir(RUN_ID)
    assert paths == (f"{expected_dir}/page-1.json", f"{expected_dir}/_SUCCESS")
    assert files.files[f"{expected_dir}/page-1.json"] == BODY
    # The fixture ends with "]" and no newline; any re-serialisation would change that.
    assert files.files[f"{expected_dir}/page-1.json"][-1:] == b"]"
    assert files.files[f"{expected_dir}/_SUCCESS"] == b""


def test_contract_break_stores_nothing(http, session, files) -> None:
    session.add(SYNOP_URL, modified_body(0, "temperatura", 7.2))

    with pytest.raises(SourceSchemaError):
        ingest_current_hour(http, files, RawRun("dev", RUN_ID))

    assert files.calls == []
    # The stored check needs the validated hour, so it must not run before validation.
    assert files.listed == []


def test_inconsistent_response_stores_nothing(http, session, files) -> None:
    payload = json.loads(BODY)
    payload[9]["id_stacji"] = payload[8]["id_stacji"]
    session.add(SYNOP_URL, json.dumps(payload).encode())

    with pytest.raises(SourceIncompleteError):
        ingest_current_hour(http, files, RawRun("dev", RUN_ID))

    assert files.calls == []


def test_hour_already_stored_stores_nothing(http, session, files, caplog) -> None:
    session.add(SYNOP_URL, BODY, BODY)
    ingest_current_hour(http, files, RawRun("dev", RUN_ID))
    stored = dict(files.files)
    calls = list(files.calls)

    with caplog.at_level(logging.INFO):
        paths = ingest_current_hour(http, files, RawRun("dev", OTHER_RUN_ID))

    assert paths == ()
    assert files.files == stored
    assert files.calls == calls
    assert "already stored" in caplog.text


def test_hour_with_only_an_incomplete_run_is_stored_again(http, session, files) -> None:
    # A run that failed after the page but before the marker; the page cannot be deleted.
    files.files[f"{run_dir(OTHER_RUN_ID)}/page-1.json"] = BODY
    session.add(SYNOP_URL, BODY)

    paths = ingest_current_hour(http, files, RawRun("dev", RUN_ID))

    expected_dir = run_dir(RUN_ID)
    assert paths == (f"{expected_dir}/page-1.json", f"{expected_dir}/_SUCCESS")


def test_complete_run_of_another_hour_does_not_skip_this_hour(http, session, files) -> None:
    previous_dir = (
        f"/Volumes/workspace/dev_raw/landing/imgw/synop/measured_at=2026-11-03T16/"
        f"run_id={OTHER_RUN_ID}"
    )
    files.files[f"{previous_dir}/page-1.json"] = BODY
    files.files[f"{previous_dir}/_SUCCESS"] = b""
    session.add(SYNOP_URL, BODY)

    paths = ingest_current_hour(http, files, RawRun("dev", RUN_ID))

    expected_dir = run_dir(RUN_ID)
    assert paths == (f"{expected_dir}/page-1.json", f"{expected_dir}/_SUCCESS")


def test_measured_at_after_run_time_stores_nothing(http, session, files) -> None:
    # One microsecond is enough: there is no tolerance margin (ADR 0005).
    now = datetime(2026, 11, 3, 16, 59, 59, 999999, tzinfo=UTC)
    session.add(SYNOP_URL, BODY)

    with pytest.raises(SourceFutureTimeError) as excinfo:
        ingest_current_hour(http, files, RawRun("dev", RUN_ID), clock=lambda: now)

    assert excinfo.value.measured_at_utc == FIXTURE_HOUR
    assert excinfo.value.now_utc == now
    assert files.calls == []
    assert files.listed == []


def test_measured_at_equal_to_run_time_is_stored(http, session, files) -> None:
    session.add(SYNOP_URL, BODY)

    paths = ingest_current_hour(http, files, RawRun("dev", RUN_ID), clock=lambda: FIXTURE_HOUR)

    expected_dir = run_dir(RUN_ID)
    assert paths == (f"{expected_dir}/page-1.json", f"{expected_dir}/_SUCCESS")


def test_partition_comes_from_response_not_clock(http, session, files) -> None:
    now = datetime(2026, 11, 3, 18, tzinfo=UTC)
    session.add(SYNOP_URL, BODY)

    paths = ingest_current_hour(http, files, RawRun("dev", RUN_ID), clock=lambda: now)

    expected_dir = run_dir(RUN_ID)
    assert paths == (f"{expected_dir}/page-1.json", f"{expected_dir}/_SUCCESS")
