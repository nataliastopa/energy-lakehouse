from datetime import date
from pathlib import Path

import pytest

from energy_lakehouse.spark.jobs.raw_runs import (
    list_complete_archive_runs,
    list_complete_run_files,
    list_complete_synop_run_files,
)

RUN_A = "run_id=0f8b2c4e-5d6a-4b7c-8d9e-0a1b2c3d4e5f"
RUN_B = "run_id=1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d"


def _write_run(report_dir: Path, partition: str, run: str, pages: int, *, complete: bool) -> Path:
    run_dir = report_dir / partition / run
    run_dir.mkdir(parents=True)
    for number in range(1, pages + 1):
        (run_dir / f"page-{number}.json").touch()
    if complete:
        (run_dir / "_SUCCESS").touch()
    return run_dir


def test_lists_pages_of_complete_runs_in_the_inclusive_range(tmp_path: Path) -> None:
    first = _write_run(tmp_path, "business_date=2026-11-01", RUN_A, 2, complete=True)
    last = _write_run(tmp_path, "business_date=2026-11-03", RUN_A, 1, complete=True)

    actual = list_complete_run_files(str(tmp_path), date(2026, 11, 1), date(2026, 11, 3))

    assert actual == (
        str(first / "page-1.json"),
        str(first / "page-2.json"),
        str(last / "page-1.json"),
    )


def test_skips_partitions_outside_the_range(tmp_path: Path) -> None:
    _write_run(tmp_path, "business_date=2026-10-31", RUN_A, 1, complete=True)
    inside = _write_run(tmp_path, "business_date=2026-11-01", RUN_A, 1, complete=True)
    _write_run(tmp_path, "business_date=2026-11-02", RUN_A, 1, complete=True)

    actual = list_complete_run_files(str(tmp_path), date(2026, 11, 1), date(2026, 11, 1))

    assert actual == (str(inside / "page-1.json"),)


def test_skips_runs_without_success_marker(tmp_path: Path) -> None:
    _write_run(tmp_path, "business_date=2026-11-01", RUN_A, 2, complete=False)
    complete = _write_run(tmp_path, "business_date=2026-11-01", RUN_B, 1, complete=True)

    actual = list_complete_run_files(str(tmp_path), date(2026, 11, 1), date(2026, 11, 1))

    assert actual == (str(complete / "page-1.json"),)


def test_keeps_every_complete_run_of_a_partition(tmp_path: Path) -> None:
    # Silver chooses among duplicate runs (ADR 0012), so bronze keeps them all.
    first = _write_run(tmp_path, "business_date=2026-11-01", RUN_A, 1, complete=True)
    second = _write_run(tmp_path, "business_date=2026-11-01", RUN_B, 1, complete=True)

    actual = list_complete_run_files(str(tmp_path), date(2026, 11, 1), date(2026, 11, 1))

    assert actual == (str(first / "page-1.json"), str(second / "page-1.json"))


def test_ignores_entries_outside_the_layout(tmp_path: Path) -> None:
    run_dir = _write_run(tmp_path, "business_date=2026-11-01", RUN_A, 1, complete=True)
    (run_dir / "nested").mkdir()
    (tmp_path / "business_date=2026-11-01" / "stray.json").touch()
    (tmp_path / "business_date=2026-11-01" / "tmp").mkdir()
    (tmp_path / "notes").mkdir()
    (tmp_path / "business_date=2026-11-02").touch()

    actual = list_complete_run_files(str(tmp_path), date(2026, 11, 1), date(2026, 11, 2))

    assert actual == (str(run_dir / "page-1.json"),)


def test_missing_report_directory_lists_nothing(tmp_path: Path) -> None:
    actual = list_complete_run_files(str(tmp_path / "absent"), date(2026, 11, 1), date(2026, 11, 5))

    assert actual == ()


def test_partition_with_an_invalid_date_fails(tmp_path: Path) -> None:
    _write_run(tmp_path, "business_date=2026-11-31", RUN_A, 1, complete=True)

    with pytest.raises(ValueError, match="business_date=2026-11-31"):
        list_complete_run_files(str(tmp_path), date(2026, 11, 1), date(2026, 11, 5))


def test_reversed_range_fails(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="from_date 2026-11-05 is after to_date 2026-11-01"):
        list_complete_run_files(str(tmp_path), date(2026, 11, 5), date(2026, 11, 1))


def test_synop_lists_every_hour_of_the_inclusive_utc_days(tmp_path: Path) -> None:
    _write_run(tmp_path, "measured_at=2026-11-05T23", RUN_A, 1, complete=True)
    first = _write_run(tmp_path, "measured_at=2026-11-06T00", RUN_A, 1, complete=True)
    last = _write_run(tmp_path, "measured_at=2026-11-07T23", RUN_A, 1, complete=True)
    _write_run(tmp_path, "measured_at=2026-11-08T00", RUN_A, 1, complete=True)

    actual = list_complete_synop_run_files(str(tmp_path), date(2026, 11, 6), date(2026, 11, 7))

    assert actual == (str(first / "page-1.json"), str(last / "page-1.json"))


def test_synop_skips_runs_without_success_marker(tmp_path: Path) -> None:
    _write_run(tmp_path, "measured_at=2026-11-06T12", RUN_A, 1, complete=False)
    complete = _write_run(tmp_path, "measured_at=2026-11-06T12", RUN_B, 1, complete=True)

    actual = list_complete_synop_run_files(str(tmp_path), date(2026, 11, 6), date(2026, 11, 6))

    assert actual == (str(complete / "page-1.json"),)


def test_synop_partition_with_an_invalid_hour_fails(tmp_path: Path) -> None:
    _write_run(tmp_path, "measured_at=2026-11-06T24", RUN_A, 1, complete=True)

    with pytest.raises(ValueError, match="measured_at=2026-11-06T24"):
        list_complete_synop_run_files(str(tmp_path), date(2026, 11, 6), date(2026, 11, 6))


def test_synop_reversed_range_fails(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="from_date 2026-11-07 is after to_date 2026-11-06"):
        list_complete_synop_run_files(str(tmp_path), date(2026, 11, 7), date(2026, 11, 6))


def _write_archive_run(report_dir: Path, version: str, run: str, *, complete: bool) -> Path:
    run_dir = report_dir / version / run
    run_dir.mkdir(parents=True)
    (run_dir / "2026_09_s.zip").touch()
    if complete:
        (run_dir / "_SUCCESS").touch()
    return run_dir


ARCHIVE_V1 = "file=2026_09_s/last_modified=20261023T081500Z/sha256=" + "ab" * 32
ARCHIVE_V2 = "file=2026_09_s/last_modified=20261030T081707Z/sha256=" + "cd" * 32
ARCHIVE_YEAR = "file=2025_295_s/last_modified=20260217T075242Z/sha256=" + "ef" * 32


def test_archive_lists_complete_runs_of_every_version(tmp_path: Path) -> None:
    first = _write_archive_run(tmp_path, ARCHIVE_V1, RUN_A, complete=True)
    second = _write_archive_run(tmp_path, ARCHIVE_V2, RUN_A, complete=True)
    yearly = _write_archive_run(tmp_path, ARCHIVE_YEAR, RUN_B, complete=True)

    actual = list_complete_archive_runs(str(tmp_path))

    assert actual == tuple(sorted((str(first), str(second), str(yearly))))


def test_archive_skips_runs_without_success_marker(tmp_path: Path) -> None:
    _write_archive_run(tmp_path, ARCHIVE_V1, RUN_A, complete=False)
    complete = _write_archive_run(tmp_path, ARCHIVE_V1, RUN_B, complete=True)

    actual = list_complete_archive_runs(str(tmp_path))

    assert actual == (str(complete),)


def test_archive_ignores_entries_outside_the_layout(tmp_path: Path) -> None:
    run_dir = _write_archive_run(tmp_path, ARCHIVE_V1, RUN_A, complete=True)
    (tmp_path / "notes").mkdir()
    (tmp_path / "file=2026_09_s" / "stray.zip").touch()
    (tmp_path / "file=2026_09_s" / "tmp").mkdir()
    (tmp_path / ARCHIVE_V1 / "tmp").mkdir()

    actual = list_complete_archive_runs(str(tmp_path))

    assert actual == (str(run_dir),)


def test_archive_missing_report_directory_lists_nothing(tmp_path: Path) -> None:
    assert list_complete_archive_runs(str(tmp_path / "absent")) == ()
