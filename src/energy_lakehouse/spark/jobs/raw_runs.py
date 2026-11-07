import os
from collections.abc import Callable
from datetime import UTC, date, datetime

from energy_lakehouse.raw_layout import (
    ARCHIVE_FILE_PREFIX,
    BUSINESS_DATE_PREFIX,
    LAST_MODIFIED_PREFIX,
    MEASURED_AT_PREFIX,
    RUN_ID_PREFIX,
    SHA256_PREFIX,
    SUCCESS_MARKER,
)


def list_complete_run_files(report_dir: str, from_date: date, to_date: date) -> tuple[str, ...]:
    """Page files of every run that has _SUCCESS, for business dates from_date..to_date inclusive.

    A missing report directory lists nothing: a report without stored runs is not an error here.
    """
    return _list_complete_run_files_in_range(
        report_dir, BUSINESS_DATE_PREFIX, date.fromisoformat, from_date, to_date
    )


def list_complete_synop_run_files(
    report_dir: str, from_date: date, to_date: date
) -> tuple[str, ...]:
    """Like list_complete_run_files, over every measured_at hour of the UTC days in the range."""
    return _list_complete_run_files_in_range(
        report_dir, MEASURED_AT_PREFIX, _parse_measured_at_day, from_date, to_date
    )


def list_complete_archive_runs(report_dir: str) -> tuple[str, ...]:
    """Run directories with _SUCCESS under every file=/last_modified=/sha256= version (ADR 0006)."""
    try:
        files = _list_dirs(report_dir)
    except FileNotFoundError:
        return ()
    runs: list[str] = []
    for file_dir in _dirs_with_prefix(files, ARCHIVE_FILE_PREFIX):
        for modified_dir in _dirs_with_prefix(_list_dirs(file_dir), LAST_MODIFIED_PREFIX):
            for version_dir in _dirs_with_prefix(_list_dirs(modified_dir), SHA256_PREFIX):
                runs.extend(
                    run.path
                    for run in _list_dirs(version_dir)
                    if run.name.startswith(RUN_ID_PREFIX)
                    and os.path.isfile(os.path.join(run.path, SUCCESS_MARKER))
                )
    return tuple(sorted(runs))


def _parse_measured_at_day(value: str) -> date:
    return datetime.strptime(value, "%Y-%m-%dT%H").replace(tzinfo=UTC).date()


def _list_complete_run_files_in_range(
    report_dir: str,
    prefix: str,
    parse_day: Callable[[str], date],
    from_date: date,
    to_date: date,
) -> tuple[str, ...]:
    if from_date > to_date:
        msg = f"from_date {from_date} is after to_date {to_date}"
        raise ValueError(msg)
    try:
        partitions = _list_dirs(report_dir)
    except FileNotFoundError:
        return ()
    files: list[str] = []
    for partition in partitions:
        if not partition.name.startswith(prefix):
            continue
        try:
            day = parse_day(partition.name.removeprefix(prefix))
        except ValueError as err:
            # The ingestion writes only valid values, so another name means the layout is broken.
            msg = f"invalid partition {partition.path}"
            raise ValueError(msg) from err
        if from_date <= day <= to_date:
            files.extend(_list_complete_run_files_of(partition.path))
    return tuple(sorted(files))


def _list_complete_run_files_of(partition_dir: str) -> list[str]:
    files: list[str] = []
    for run in _list_dirs(partition_dir):
        if not run.name.startswith(RUN_ID_PREFIX):
            continue
        with os.scandir(run.path) as entries:
            names = {entry.name: entry.path for entry in entries if entry.is_file()}
        if SUCCESS_MARKER in names:
            files.extend(path for name, path in names.items() if name != SUCCESS_MARKER)
    return files


def _dirs_with_prefix(dirs: list[os.DirEntry[str]], prefix: str) -> list[str]:
    return [entry.path for entry in dirs if entry.name.startswith(prefix)]


def _list_dirs(path: str) -> list[os.DirEntry[str]]:
    with os.scandir(path) as entries:
        return [entry for entry in entries if entry.is_dir()]
