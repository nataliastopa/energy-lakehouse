import os
import zipfile
from collections.abc import Sequence
from dataclasses import dataclass

from energy_lakehouse.errors import RawLayoutError
from energy_lakehouse.raw_layout import SUCCESS_MARKER

# The archive CSVs are Windows-1250 (ADR 0006, I4); the ingestion checked that they decode.
ENCODING = "cp1250"


@dataclass(frozen=True)
class RawFile:
    file_path: str
    body: str


def check_member_names(zip_name: str, names: Sequence[str]) -> None:
    # A non-CSV member would land in bronze as if it were data; an empty zip would load nothing.
    if not names or any(not name.endswith(".csv") or "/" in name for name in names):
        msg = f"{zip_name} must hold only .csv members, got {list(names)}"
        raise RawLayoutError(msg)


def read_csv_members(run_dir: str) -> tuple[RawFile, ...]:
    """One RawFile per CSV member of every zip in a complete archive run (ADR 0012).

    file_path is the run directory plus the member name, so bronze takes the member as file_name.
    """
    with os.scandir(run_dir) as entries:
        zip_paths = sorted(e.path for e in entries if e.is_file() and e.name != SUCCESS_MARKER)
    files: list[RawFile] = []
    for zip_path in zip_paths:
        with zipfile.ZipFile(zip_path) as archive:
            names = archive.namelist()
            check_member_names(os.path.basename(zip_path), names)
            files.extend(
                RawFile(file_path=f"{run_dir}/{name}", body=archive.read(name).decode(ENCODING))
                for name in names
            )
    return tuple(files)
