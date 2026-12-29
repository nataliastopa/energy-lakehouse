import io
import logging
import re
import zipfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

import pytest

from energy_lakehouse.errors import (
    ScheduledFilesFailedError,
    SourceIncompleteError,
    SourceRequestError,
    SourceSchemaError,
    SourceUnavailableError,
)
from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.imgw.archive.catalog import (
    MonthlyFile,
    StationYearFile,
    build_archive_url,
)
from energy_lakehouse.ingestion.imgw.archive.ingest import (
    ingest_archive_file,
    ingest_scheduled_months,
)
from energy_lakehouse.ingestion.imgw.archive.schedule import list_scheduled_months
from energy_lakehouse.ingestion.storage import RawRun

FIXTURES = Path(__file__).parents[4] / "fixtures" / "imgw"
YEARLY = (FIXTURES / "terminowe-synop-2025-295_2026-11-03.zip").read_bytes()
MONTHLY = (FIXTURES / "terminowe-synop-2026-02_2026-11-04.zip").read_bytes()
YEARLY_FILE = StationYearFile(2025, "295")
MONTHLY_FILE = MonthlyFile(2026, 2)
YEARLY_URL = build_archive_url(YEARLY_FILE)
# The headers recorded for the fixtures in tests/fixtures/README.md.
YEARLY_HEADERS = {"last-modified": "Tue, 17 Feb 2026 07:52:42 GMT", "content-length": "338453"}
MONTHLY_HEADERS = {"last-modified": "Tue, 31 Mar 2026 06:41:59 GMT", "content-length": "1407644"}
YEARLY_SHA256 = "6a0826dc55b4b9d6388a90e82e1f29e62803080689ca06d93bb8b7d4355ca558"
MONTHLY_SHA256 = "2260f4a13dbd800b337cd13e3a7834dd0f2c2b9fe3e22bc8893eb197a17ae319"
RUN_ID = UUID("6f1c2b9e-3d4a-4f5b-8c7d-0e1f2a3b4c5d")
OTHER_RUN_ID = UUID("0b8a7c6d-5e4f-4a3b-9c2d-1e0f9a8b7c6d")
ROOT = "/Volumes/workspace/dev_raw/landing/imgw/synop_archive"
YEARLY_VERSION_DIR = f"{ROOT}/file=2025_295_s/last_modified=20260217T075242Z/sha256={YEARLY_SHA256}"


@pytest.fixture
def http(session, sleep) -> HttpClient:
    return HttpClient(session, sleep=sleep)


def test_stores_yearly_zip_unchanged_under_its_version(http, session, files) -> None:
    session.add_response(YEARLY_URL, YEARLY, YEARLY_HEADERS)

    paths = ingest_archive_file(http, files, RawRun("dev", RUN_ID), YEARLY_FILE)

    run_dir = f"{YEARLY_VERSION_DIR}/run_id={RUN_ID}"
    assert paths == (f"{run_dir}/2025_295_s.zip", f"{run_dir}/_SUCCESS")
    assert files.files[f"{run_dir}/2025_295_s.zip"] == YEARLY
    assert files.files[f"{run_dir}/_SUCCESS"] == b""
    assert [overwrite for _, overwrite in files.calls] == [False, False]


def test_stores_monthly_zip_under_its_own_file_directory(http, session, files) -> None:
    session.add_response(build_archive_url(MONTHLY_FILE), MONTHLY, MONTHLY_HEADERS)

    paths = ingest_archive_file(http, files, RawRun("prod", RUN_ID), MONTHLY_FILE)

    assert paths[0] == (
        "/Volumes/workspace/prod_raw/landing/imgw/synop_archive/file=2026_02_s/"
        f"last_modified=20260331T064159Z/sha256={MONTHLY_SHA256}/run_id={RUN_ID}/2026_02_s.zip"
    )
    assert files.files[paths[0]] == MONTHLY


def test_same_version_again_stores_nothing(http, session, files, caplog) -> None:
    session.add_response(YEARLY_URL, YEARLY, YEARLY_HEADERS)
    session.add_response(YEARLY_URL, YEARLY, YEARLY_HEADERS)
    ingest_archive_file(http, files, RawRun("dev", RUN_ID), YEARLY_FILE)
    stored = dict(files.files)
    calls = list(files.calls)

    with caplog.at_level(logging.INFO):
        paths = ingest_archive_file(http, files, RawRun("dev", OTHER_RUN_ID), YEARLY_FILE)

    assert paths == ()
    assert files.files == stored
    assert files.calls == calls
    assert "already stored" in caplog.text


def test_version_with_only_an_incomplete_run_is_stored_again(http, session, files) -> None:
    # A run that failed after the zip but before the marker; the zip cannot be deleted.
    files.files[f"{YEARLY_VERSION_DIR}/run_id={OTHER_RUN_ID}/2025_295_s.zip"] = YEARLY
    session.add_response(YEARLY_URL, YEARLY, YEARLY_HEADERS)

    paths = ingest_archive_file(http, files, RawRun("dev", RUN_ID), YEARLY_FILE)

    assert paths == (
        f"{YEARLY_VERSION_DIR}/run_id={RUN_ID}/2025_295_s.zip",
        f"{YEARLY_VERSION_DIR}/run_id={RUN_ID}/_SUCCESS",
    )


def test_new_last_modified_with_same_content_is_a_new_version(http, session, files) -> None:
    session.add_response(YEARLY_URL, YEARLY, YEARLY_HEADERS)
    session.add_response(
        YEARLY_URL, YEARLY, {**YEARLY_HEADERS, "last-modified": "Wed, 18 Feb 2026 07:52:42 GMT"}
    )

    first = ingest_archive_file(http, files, RawRun("dev", RUN_ID), YEARLY_FILE)
    second = ingest_archive_file(http, files, RawRun("dev", OTHER_RUN_ID), YEARLY_FILE)

    assert "last_modified=20260217T075242Z" in first[0]
    assert "last_modified=20260218T075242Z" in second[0]
    assert len(files.files) == 4


def test_contract_break_stores_nothing(http, session, files) -> None:
    session.add_response(YEARLY_URL, YEARLY, {"content-length": "338453"})

    with pytest.raises(SourceSchemaError):
        ingest_archive_file(http, files, RawRun("dev", RUN_ID), YEARLY_FILE)

    assert files.calls == []
    assert files.listed == []


def test_mislabelled_content_stores_nothing(http, session, files) -> None:
    # The 2025 Białystok file served for 2024: the path would not describe the content.
    other = StationYearFile(2024, "295")
    session.add_response(build_archive_url(other), YEARLY, YEARLY_HEADERS)

    with pytest.raises(SourceSchemaError, match=r"s_t_295_2024\.csv"):
        ingest_archive_file(http, files, RawRun("dev", RUN_ID), other)

    assert files.calls == []


JANUARY_2027 = datetime(2027, 1, 6, 15, tzinfo=UTC)


def serve_2026_with_only_february(session, december_headers=None) -> None:
    for month in range(1, 13):
        url = build_archive_url(MonthlyFile(2026, month))
        if month == 2:
            session.add_response(url, MONTHLY, MONTHLY_HEADERS)
        elif month == 12 and december_headers is not None:
            session.add_response(url, MONTHLY, december_headers)
        else:
            session.add(url, 404)


def tolerated_records(caplog) -> list[logging.LogRecord]:
    return [r for r in caplog.records if "not found, tolerated" in r.getMessage()]


def test_scheduled_tolerates_404_for_newest_month_at_info(http, session, files, caplog) -> None:
    session.add(build_archive_url(MonthlyFile(2026, 1)), 404)

    with caplog.at_level(logging.INFO):
        result = ingest_scheduled_months(
            http, files, RawRun("dev", RUN_ID), datetime(2026, 2, 5, 15, tzinfo=UTC)
        )

    assert result.stored_paths == ()
    assert result.tolerated_missing == (MonthlyFile(2026, 1),)
    assert files.calls == []
    [record] = tolerated_records(caplog)
    # The normal state in the first days of every month, so not a warning.
    assert record.levelno == logging.INFO
    assert "newest expected month" in record.getMessage()
    assert "closed year" not in record.getMessage()
    assert f"run_id={RUN_ID}" in record.getMessage()
    assert "file=2026_01_s" in record.getMessage()


def test_scheduled_january_stores_what_exists_and_tolerates_closed_year(
    http, session, files, caplog
) -> None:
    serve_2026_with_only_february(session)

    with caplog.at_level(logging.INFO):
        result = ingest_scheduled_months(http, files, RawRun("dev", RUN_ID), JANUARY_2027)

    assert session.urls == [build_archive_url(MonthlyFile(2026, m)) for m in range(1, 13)]
    assert len(result.stored_paths) == 2
    assert files.files[result.stored_paths[0]] == MONTHLY
    assert result.tolerated_missing == tuple(MonthlyFile(2026, m) for m in range(1, 13) if m != 2)
    records = tolerated_records(caplog)
    assert len(records) == 11
    # A closed year means IMGW switched to station-year files, which may need fetching by hand
    # (ADR 0025), so every one is a warning, December included although it is also the newest
    # expected month.
    assert all(r.levelno == logging.WARNING for r in records)
    assert all("closed year" in r.getMessage() for r in records)
    [december] = [r for r in records if "file=2026_12_s" in r.getMessage()]
    assert "newest expected month" in december.getMessage()


def test_scheduled_failure_does_not_stop_later_months(http, session, files) -> None:
    # May: January and March are neither newest nor in a closed year, April is newest.
    session.add(build_archive_url(MonthlyFile(2026, 1)), 404)
    session.add_response(build_archive_url(MONTHLY_FILE), MONTHLY, MONTHLY_HEADERS)
    session.add(build_archive_url(MonthlyFile(2026, 3)), 404)
    session.add(build_archive_url(MonthlyFile(2026, 4)), 404)

    with pytest.raises(ScheduledFilesFailedError) as excinfo:
        ingest_scheduled_months(
            http, files, RawRun("dev", RUN_ID), datetime(2026, 5, 6, 15, tzinfo=UTC)
        )

    assert session.urls == [build_archive_url(MonthlyFile(2026, m)) for m in range(1, 5)]
    assert [path for path in files.files if path.endswith(".zip")] == [
        f"{ROOT}/file=2026_02_s/last_modified=20260331T064159Z/sha256={MONTHLY_SHA256}/"
        f"run_id={RUN_ID}/2026_02_s.zip"
    ]
    failures = excinfo.value.failures
    assert [stem for stem, _ in failures] == ["2026_01_s", "2026_03_s"]
    assert all(isinstance(err, SourceRequestError) for _, err in failures)
    message = str(excinfo.value)
    assert "2026_01_s" in message
    assert "2026_03_s" in message
    assert "404" in message
    assert "2026_04_s" not in message


@pytest.mark.parametrize(
    ("outcomes", "error_type"),
    [((403,), SourceRequestError), ((500, 500, 500, 500), SourceUnavailableError)],
    ids=["403", "5xx"],
)
def test_scheduled_other_errors_on_tolerated_month_fail(
    http, session, files, outcomes, error_type
) -> None:
    session.add(build_archive_url(MonthlyFile(2026, 1)), *outcomes)

    with pytest.raises(ScheduledFilesFailedError) as excinfo:
        ingest_scheduled_months(
            http, files, RawRun("dev", RUN_ID), datetime(2026, 2, 5, 15, tzinfo=UTC)
        )

    [(stem, err)] = excinfo.value.failures
    assert stem == "2026_01_s"
    assert isinstance(err, error_type)


def test_scheduled_contract_break_on_tolerated_month_fails(http, session, files) -> None:
    # December answers 200 without last-modified, so its version cannot be named.
    serve_2026_with_only_february(session, december_headers={"content-length": "1407644"})

    with pytest.raises(ScheduledFilesFailedError) as excinfo:
        ingest_scheduled_months(http, files, RawRun("dev", RUN_ID), JANUARY_2027)

    [(stem, err)] = excinfo.value.failures
    assert stem == "2026_12_s"
    assert isinstance(err, SourceSchemaError)
    assert any(path.endswith("2026_02_s.zip") for path in files.files)


def test_scheduled_rerun_stores_nothing_new(http, session, files) -> None:
    serve_2026_with_only_february(session)
    serve_2026_with_only_february(session)
    ingest_scheduled_months(http, files, RawRun("dev", RUN_ID), JANUARY_2027)
    stored = dict(files.files)

    result = ingest_scheduled_months(http, files, RawRun("dev", OTHER_RUN_ID), JANUARY_2027)

    assert result.stored_paths == ()
    assert files.files == stored


def test_scheduled_unexpected_error_propagates_at_once(http, session, files) -> None:
    session.add(build_archive_url(MonthlyFile(2026, 1)), RuntimeError("boom"))

    with pytest.raises(RuntimeError, match="boom"):
        ingest_scheduled_months(http, files, RawRun("dev", RUN_ID), JANUARY_2027)

    assert len(session.urls) == 1


def first_lines(body: bytes, count: int) -> list[bytes]:
    with zipfile.ZipFile(io.BytesIO(body)) as archive:
        return archive.read(archive.namelist()[0]).splitlines(keepends=True)[:count]


def serve_lines(session, file, lines: list[bytes], last_modified: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(file.member_name, b"".join(lines))
    body = buffer.getvalue()
    headers = {"last-modified": last_modified, "content-length": str(len(body))}
    session.add_response(build_archive_url(file), body, headers)
    return body


def with_bad_station(lines: list[bytes], index: int) -> list[bytes]:
    # One digit short, so the row has no station number.
    code = lines[index][:11]
    return [*lines[:index], lines[index].replace(code, code[:9] + b'"', 1), *lines[index + 1 :]]


FIXED_LAST_MODIFIED = "Wed, 18 Feb 2026 07:52:42 GMT"


def test_bad_record_names_itself_and_a_rerun_after_the_fix_stores_the_file(
    http, session, files
) -> None:
    lines = first_lines(YEARLY, 3)
    serve_lines(session, YEARLY_FILE, with_bad_station(lines, 1), YEARLY_HEADERS["last-modified"])
    fixed = serve_lines(session, YEARLY_FILE, lines, FIXED_LAST_MODIFIED)

    with pytest.raises(SourceSchemaError) as excinfo:
        ingest_archive_file(http, files, RawRun("dev", RUN_ID), YEARLY_FILE)

    message = str(excinfo.value)
    for part in ("2025_295_s.zip", "row 1 ", "NSP", "'35323029'", "run the same command again"):
        assert part in message
    # No scheduled run fetches station-year files.
    assert "scheduled" not in message
    assert files.files == {}

    paths = ingest_archive_file(http, files, RawRun("dev", OTHER_RUN_ID), YEARLY_FILE)

    assert files.files == {paths[0]: fixed, paths[1]: b""}


def test_repeated_hour_stores_nothing(http, session, files) -> None:
    lines = first_lines(YEARLY, 3)
    serve_lines(session, YEARLY_FILE, [*lines, lines[0]], YEARLY_HEADERS["last-modified"])

    with pytest.raises(SourceIncompleteError, match="row 3 repeats station 295"):
        ingest_archive_file(http, files, RawRun("dev", RUN_ID), YEARLY_FILE)

    assert files.files == {}


def test_monthly_next_step_names_the_last_scheduled_retry(http, session, files) -> None:
    lines = with_bad_station(first_lines(MONTHLY, 3), 1)
    serve_lines(session, MONTHLY_FILE, lines, MONTHLY_HEADERS["last-modified"])

    with pytest.raises(SourceSchemaError) as excinfo:
        ingest_archive_file(http, files, RawRun("dev", RUN_ID), MONTHLY_FILE)

    until = re.search(r"scheduled .* until (\d{4}-\d{2}-\d{2})", str(excinfo.value))
    assert until is not None
    assert until[1] == "2027-01-31"
    last_run = datetime.fromisoformat(f"{until[1]}T15:00:00+00:00")
    assert MONTHLY_FILE in [month.file for month in list_scheduled_months(last_run)]
    next_run = last_run + timedelta(days=1)
    assert MONTHLY_FILE not in [month.file for month in list_scheduled_months(next_run)]
    assert files.files == {}


def test_monthly_next_step_on_prod_names_the_manual_command(http, session, files) -> None:
    lines = with_bad_station(first_lines(MONTHLY, 3), 1)
    serve_lines(session, MONTHLY_FILE, lines, MONTHLY_HEADERS["last-modified"])

    with pytest.raises(SourceSchemaError, match="'make prod-ingest'") as excinfo:
        ingest_archive_file(http, files, RawRun("prod", RUN_ID), MONTHLY_FILE)

    # Prod has no schedule (ADR 0023).
    assert "scheduled" not in str(excinfo.value)


def test_scheduled_bad_month_is_stored_by_the_rerun_after_the_fix(http, session, files) -> None:
    march = datetime(2026, 3, 5, 15, tzinfo=UTC)
    january = MonthlyFile(2026, 1)
    # Real February rows relabelled, because there is no January sample.
    lines = [line.replace(b'"2026","02"', b'"2026","01"', 1) for line in first_lines(MONTHLY, 3)]
    serve_lines(session, january, with_bad_station(lines, 1), YEARLY_HEADERS["last-modified"])
    session.add_response(build_archive_url(MONTHLY_FILE), MONTHLY, MONTHLY_HEADERS)

    with pytest.raises(ScheduledFilesFailedError) as excinfo:
        ingest_scheduled_months(http, files, RawRun("dev", RUN_ID), march)

    [(stem, err)] = excinfo.value.failures
    assert stem == "2026_01_s"
    assert isinstance(err, SourceSchemaError)
    assert [path.rsplit("/", 1)[1] for path in files.files] == ["2026_02_s.zip", "_SUCCESS"]

    fixed = serve_lines(session, january, lines, FIXED_LAST_MODIFIED)
    session.add_response(build_archive_url(MONTHLY_FILE), MONTHLY, MONTHLY_HEADERS)
    result = ingest_scheduled_months(http, files, RawRun("dev", OTHER_RUN_ID), march)

    assert [path.rsplit("/", 1)[1] for path in result.stored_paths] == ["2026_01_s.zip", "_SUCCESS"]
    assert files.files[result.stored_paths[0]] == fixed
