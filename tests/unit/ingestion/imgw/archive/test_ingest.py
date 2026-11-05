import logging
from pathlib import Path
from uuid import UUID

import pytest

from energy_lakehouse.errors import SourceSchemaError
from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.imgw.archive.catalog import (
    MonthlyFile,
    StationYearFile,
    build_archive_url,
)
from energy_lakehouse.ingestion.imgw.archive.ingest import ingest_archive_file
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
