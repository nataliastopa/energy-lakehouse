from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from uuid import UUID

import pytest
from databricks.sdk.errors import PermissionDenied, ResourceConflict

from energy_lakehouse.errors import RawFileExistsError
from energy_lakehouse.ingestion.storage import (
    RawLocation,
    build_marker_path,
    build_page_path,
    business_date_partition,
    measured_at_partition,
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
