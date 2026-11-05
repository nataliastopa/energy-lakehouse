from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from uuid import UUID

import pytest
from databricks.sdk.errors import PermissionDenied, ResourceConflict

from energy_lakehouse.errors import RawFileExistsError
from energy_lakehouse.ingestion.storage import (
    RawLocation,
    archive_version_partition,
    build_marker_path,
    build_page_path,
    build_partition_dir,
    business_date_partition,
    has_complete_run,
    measured_at_partition,
    upload_files,
    upload_pages,
)
from energy_lakehouse.timeutils import WARSAW

PSE_FIXTURES = Path(__file__).parents[2] / "fixtures" / "pse"
PAGE_1 = (PSE_FIXTURES / "rce-pln_2026-10-14_2026-10-15_page1.json").read_bytes()
PAGE_2 = (PSE_FIXTURES / "rce-pln_2026-10-14_2026-10-15_page2.json").read_bytes()
RUN_ID = UUID("6f1c2b9e-3d4a-4f5b-8c7d-0e1f2a3b4c5d")
LOCATION = RawLocation(
    environment="dev",
    source="pse",
    report="rce-pln",
    partition=business_date_partition(date(2026, 10, 15)),
    run_id=RUN_ID,
)
RUN_DIR = (
    "/Volumes/workspace/dev_raw/landing/pse/rce-pln/business_date=2026-10-15/"
    "run_id=6f1c2b9e-3d4a-4f5b-8c7d-0e1f2a3b4c5d"
)


def test_page_path() -> None:
    assert build_page_path(LOCATION, 1) == f"{RUN_DIR}/page-1.json"


def test_page_path_for_prod() -> None:
    location = RawLocation(
        "prod", "pse", "his-wlk-cal", business_date_partition(date(2026, 3, 29)), RUN_ID
    )

    assert build_page_path(location, 2) == (
        "/Volumes/workspace/prod_raw/landing/pse/his-wlk-cal/business_date=2026-03-29/"
        "run_id=6f1c2b9e-3d4a-4f5b-8c7d-0e1f2a3b4c5d/page-2.json"
    )


def test_page_path_for_imgw_measured_at() -> None:
    location = RawLocation(
        "dev", "imgw", "synop", measured_at_partition(datetime(2026, 11, 3, 17, tzinfo=UTC)), RUN_ID
    )

    assert build_page_path(location, 1) == (
        "/Volumes/workspace/dev_raw/landing/imgw/synop/measured_at=2026-11-03T17/"
        "run_id=6f1c2b9e-3d4a-4f5b-8c7d-0e1f2a3b4c5d/page-1.json"
    )


def test_business_date_partition() -> None:
    assert business_date_partition(date(2026, 3, 29)) == "business_date=2026-03-29"


@pytest.mark.parametrize(
    ("measured_at", "expected"),
    [
        (datetime(2026, 11, 3, 17, tzinfo=UTC), "measured_at=2026-11-03T17"),
        (datetime(2026, 11, 3, 5, tzinfo=UTC), "measured_at=2026-11-03T05"),
        (datetime(2026, 11, 3, 0, tzinfo=timezone(timedelta(0))), "measured_at=2026-11-03T00"),
    ],
    ids=["afternoon", "zero-padded-hour", "other-utc-tzinfo"],
)
def test_measured_at_partition(measured_at, expected) -> None:
    assert measured_at_partition(measured_at) == expected


@pytest.mark.parametrize(
    "measured_at",
    [
        datetime(2026, 11, 3, 17),  # noqa: DTZ001
        datetime(2026, 11, 3, 18, tzinfo=WARSAW),
        datetime(2026, 11, 3, 17, 30, tzinfo=UTC),
        datetime(2026, 11, 3, 17, 0, 1, tzinfo=UTC),
        datetime(2026, 11, 3, 17, 0, 0, 1, tzinfo=UTC),
    ],
    ids=["naive", "warsaw", "minutes", "seconds", "microseconds"],
)
def test_measured_at_partition_rejects_non_utc_or_partial_hour(measured_at) -> None:
    with pytest.raises(ValueError, match="measured_at"):
        measured_at_partition(measured_at)


def test_marker_path() -> None:
    assert build_marker_path(LOCATION) == f"{RUN_DIR}/_SUCCESS"


def test_uploads_pages_unchanged_then_marker(files) -> None:
    paths = upload_pages(files, LOCATION, [PAGE_1, PAGE_2])

    expected = (f"{RUN_DIR}/page-1.json", f"{RUN_DIR}/page-2.json", f"{RUN_DIR}/_SUCCESS")
    assert paths == expected
    assert [path for path, _ in files.calls] == list(expected)
    assert files.files[f"{RUN_DIR}/page-1.json"] == PAGE_1
    assert files.files[f"{RUN_DIR}/page-2.json"] == PAGE_2
    # Fixtures end with "}" and no newline; any re-serialisation would change that.
    assert files.files[f"{RUN_DIR}/page-2.json"][-1:] == b"}"
    assert files.files[f"{RUN_DIR}/_SUCCESS"] == b""


def test_never_asks_to_overwrite(files) -> None:
    upload_pages(files, LOCATION, [PAGE_1, PAGE_2])

    assert [overwrite for _, overwrite in files.calls] == [False, False, False]


def test_existing_page_raises_and_is_kept(files) -> None:
    files.files[f"{RUN_DIR}/page-1.json"] = PAGE_2

    with pytest.raises(RawFileExistsError, match=f"{RUN_DIR}/page-1.json"):
        upload_pages(files, LOCATION, [PAGE_1])

    assert files.files[f"{RUN_DIR}/page-1.json"] == PAGE_2
    assert f"{RUN_DIR}/_SUCCESS" not in files.files


def test_existing_marker_raises(files) -> None:
    files.files[f"{RUN_DIR}/_SUCCESS"] = b""

    with pytest.raises(RawFileExistsError, match="_SUCCESS"):
        upload_pages(files, LOCATION, [PAGE_1])


def test_generic_conflict_is_a_raw_file_exists_error(files) -> None:
    files.fail_when("page-1.json", ResourceConflict("conflict"))

    with pytest.raises(RawFileExistsError):
        upload_pages(files, LOCATION, [PAGE_1])


def test_failed_second_page_leaves_no_marker(files) -> None:
    files.fail_when("page-2.json", PermissionDenied("denied"))

    with pytest.raises(PermissionDenied):
        upload_pages(files, LOCATION, [PAGE_1, PAGE_2])

    assert list(files.files) == [f"{RUN_DIR}/page-1.json"]
    assert all(not path.endswith("_SUCCESS") for path, _ in files.calls)


def test_no_pages_uploads_nothing(files) -> None:
    with pytest.raises(ValueError, match="no pages"):
        upload_pages(files, LOCATION, [])

    assert files.calls == []


IMGW_FIXTURES = Path(__file__).parents[2] / "fixtures" / "imgw"
ZIP_BODY = (IMGW_FIXTURES / "terminowe-synop-2025-295_2026-11-03.zip").read_bytes()
SHA256 = "6a0826dc55b4b9d6388a90e82e1f29e62803080689ca06d93bb8b7d4355ca558"
LAST_MODIFIED = datetime(2026, 2, 17, 7, 52, 42, tzinfo=UTC)
ARCHIVE_PARTITION = f"file=2025_295_s/last_modified=20260217T075242Z/sha256={SHA256}"
ARCHIVE_LOCATION = RawLocation("dev", "imgw", "synop_archive", ARCHIVE_PARTITION, RUN_ID)
ARCHIVE_PARTITION_DIR = f"/Volumes/workspace/dev_raw/landing/imgw/synop_archive/{ARCHIVE_PARTITION}"
ARCHIVE_RUN_DIR = f"{ARCHIVE_PARTITION_DIR}/run_id={RUN_ID}"
OTHER_RUN_DIR = f"{ARCHIVE_PARTITION_DIR}/run_id=0b8a7c6d-5e4f-4a3b-9c2d-1e0f9a8b7c6d"


def test_archive_version_partition() -> None:
    assert archive_version_partition("2025_295_s", LAST_MODIFIED, SHA256) == ARCHIVE_PARTITION


@pytest.mark.parametrize(
    ("last_modified", "sha256"),
    [
        (datetime(2026, 2, 17, 7, 52, 42), SHA256),  # noqa: DTZ001
        (datetime(2026, 2, 17, 8, 52, 42, tzinfo=WARSAW), SHA256),
        (datetime(2026, 2, 17, 7, 52, 42, 1, tzinfo=UTC), SHA256),
        (LAST_MODIFIED, SHA256[:-1]),
        (LAST_MODIFIED, SHA256.upper()),
    ],
    ids=["naive", "warsaw", "microseconds", "short-hash", "uppercase-hash"],
)
def test_archive_version_partition_rejects_ambiguous_version(last_modified, sha256) -> None:
    # Another spelling of the same version would be a second directory for it.
    with pytest.raises(ValueError, match=r"last_modified|sha256"):
        archive_version_partition("2025_295_s", last_modified, sha256)


def test_partition_dir_is_run_dir_without_run_id() -> None:
    assert build_partition_dir(LOCATION) == RUN_DIR.rsplit("/", 1)[0]
    assert build_partition_dir(ARCHIVE_LOCATION) == ARCHIVE_PARTITION_DIR


def test_upload_files_keeps_names_then_marker(files) -> None:
    paths = upload_files(files, ARCHIVE_LOCATION, [("2025_295_s.zip", ZIP_BODY)])

    expected = (f"{ARCHIVE_RUN_DIR}/2025_295_s.zip", f"{ARCHIVE_RUN_DIR}/_SUCCESS")
    assert paths == expected
    assert [path for path, _ in files.calls] == list(expected)
    assert [overwrite for _, overwrite in files.calls] == [False, False]
    assert files.files[expected[0]] == ZIP_BODY
    assert files.files[expected[1]] == b""


@pytest.mark.parametrize("name", ["_SUCCESS", "a/b.zip", "", "."])
def test_upload_files_rejects_names_that_are_not_one_plain_file(files, name) -> None:
    with pytest.raises(ValueError, match="file name"):
        upload_files(files, ARCHIVE_LOCATION, [(name, ZIP_BODY)])

    assert files.calls == []


def test_upload_files_with_nothing_uploads_nothing(files) -> None:
    with pytest.raises(ValueError, match="no files"):
        upload_files(files, ARCHIVE_LOCATION, [])

    assert files.calls == []


def test_missing_partition_has_no_complete_run(files) -> None:
    assert has_complete_run(files, ARCHIVE_PARTITION_DIR) is False
    assert files.listed == [ARCHIVE_PARTITION_DIR]


def test_run_without_marker_is_not_complete(files) -> None:
    files.files[f"{ARCHIVE_RUN_DIR}/2025_295_s.zip"] = ZIP_BODY

    assert has_complete_run(files, ARCHIVE_PARTITION_DIR) is False


def test_run_with_marker_is_complete(files) -> None:
    files.files[f"{OTHER_RUN_DIR}/2025_295_s.zip"] = ZIP_BODY
    files.files[f"{ARCHIVE_RUN_DIR}/2025_295_s.zip"] = ZIP_BODY
    files.files[f"{ARCHIVE_RUN_DIR}/_SUCCESS"] = b""

    assert has_complete_run(files, ARCHIVE_PARTITION_DIR) is True


def test_marker_outside_a_run_directory_does_not_count(files) -> None:
    files.files[f"{ARCHIVE_PARTITION_DIR}/_SUCCESS"] = b""
    files.files[f"{ARCHIVE_PARTITION_DIR}/notes/_SUCCESS"] = b""

    assert has_complete_run(files, ARCHIVE_PARTITION_DIR) is False


def test_other_listing_errors_propagate(files) -> None:
    files.files[f"{ARCHIVE_RUN_DIR}/_SUCCESS"] = b""

    def denied(directory_path: str) -> None:
        raise PermissionDenied("denied")

    files.list_directory_contents = denied

    with pytest.raises(PermissionDenied):
        has_complete_run(files, ARCHIVE_PARTITION_DIR)
