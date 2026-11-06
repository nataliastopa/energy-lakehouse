import os
from datetime import date

from energy_lakehouse.raw_layout import BUSINESS_DATE_PREFIX, RUN_ID_PREFIX, SUCCESS_MARKER


def list_complete_run_files(report_dir: str, from_date: date, to_date: date) -> tuple[str, ...]:
    """Page files of every run that has _SUCCESS, for business dates from_date..to_date inclusive.

    A missing report directory lists nothing: a report without stored runs is not an error here.
    """
    if from_date > to_date:
        msg = f"from_date {from_date} is after to_date {to_date}"
        raise ValueError(msg)
    try:
        partitions = _list_dirs(report_dir)
    except FileNotFoundError:
        return ()
    files: list[str] = []
    for partition in partitions:
        if not partition.name.startswith(BUSINESS_DATE_PREFIX):
            continue
        try:
            business_date = date.fromisoformat(partition.name.removeprefix(BUSINESS_DATE_PREFIX))
        except ValueError as err:
            # The ingestion writes only valid dates, so another name means the layout is broken.
            msg = f"invalid partition {partition.path}"
            raise ValueError(msg) from err
        if from_date <= business_date <= to_date:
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


def _list_dirs(path: str) -> list[os.DirEntry[str]]:
    with os.scandir(path) as entries:
        return [entry for entry in entries if entry.is_dir()]
