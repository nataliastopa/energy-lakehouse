import csv
import io
import re
import zipfile
import zlib
from collections.abc import Iterator, Mapping
from datetime import datetime, timedelta
from email.utils import format_datetime, parsedate_to_datetime

from energy_lakehouse.errors import SourceIncompleteError, SourceSchemaError
from energy_lakehouse.ingestion.imgw.archive.catalog import ArchiveFile, MonthlyFile

# s_t_nagłówek.csv has 107 column names (tests/fixtures/README.md).
COLUMN_COUNT = 107
# ADR 0006, I4: the bytes seen decode to Polish letters only in Windows-1250.
ENCODING = "cp1250"
# Column positions of NSP, ROK and MC in s_t_nagłówek.csv.
_STATION_CODE, _YEAR, _MONTH = 0, 2, 3
_CONTENT_LENGTH = re.compile(r"[0-9]+")


def parse_last_modified(headers: Mapping[str, str]) -> datetime:
    value = headers.get("last-modified")
    if value is None:
        msg = "IMGW archive response has no last-modified header; the version cannot be named"
        raise SourceSchemaError(msg)
    msg = f"invalid IMGW archive last-modified {value!r}: expected 'Tue, 17 Feb 2026 07:52:42 GMT'"
    try:
        parsed = parsedate_to_datetime(value)
    except ValueError as err:
        raise SourceSchemaError(msg) from err
    # parsedate_to_datetime also accepts numeric offsets and ignores a wrong weekday; only the
    # GMT form seen in every response names a version unambiguously.
    if parsed.utcoffset() != timedelta(0) or format_datetime(parsed, usegmt=True) != value:
        raise SourceSchemaError(msg)
    return parsed


def check_content_length(body: bytes, headers: Mapping[str, str]) -> None:
    value = headers.get("content-length")
    if value is None or not _CONTENT_LENGTH.fullmatch(value):
        msg = f"IMGW archive response has no valid content-length header: {value!r}"
        raise SourceSchemaError(msg)
    if len(body) != int(value):
        msg = f"IMGW archive body has {len(body)} bytes, content-length says {value}"
        raise SourceIncompleteError(msg)


def read_member(body: bytes, file: ArchiveFile) -> str:
    try:
        with zipfile.ZipFile(io.BytesIO(body)) as archive:
            names = archive.namelist()
            if names != [file.member_name]:
                msg = (
                    f"IMGW archive {file.stem}.zip must hold only {file.member_name}, "
                    f"found: {', '.join(names)}"
                )
                raise SourceSchemaError(msg)
            # read() checks the CRC-32 of the member, so a corrupt archive fails here.
            data = archive.read(file.member_name)
    except (zipfile.BadZipFile, zlib.error) as err:
        msg = f"IMGW archive {file.stem}.zip is not a valid zip: {err}"
        raise SourceSchemaError(msg) from err
    try:
        return data.decode(ENCODING)
    except UnicodeDecodeError as err:
        msg = f"IMGW archive member {file.member_name} is not valid {ENCODING}: {err}"
        raise SourceSchemaError(msg) from err


def check_rows(text: str, file: ArchiveFile) -> None:
    station_codes: set[str] = set()
    row_count = 0
    for index, row in _read_rows(text, file):
        _check_row_identity(index, row, file)
        station_codes.add(row[_STATION_CODE])
        row_count += 1
    if row_count == 0:
        msg = f"IMGW archive member {file.member_name} has no rows"
        raise SourceIncompleteError(msg)
    if not isinstance(file, MonthlyFile):
        _check_station(station_codes, file.station, file.member_name)


def _read_rows(text: str, file: ArchiveFile) -> Iterator[tuple[int, list[str]]]:
    # Quoted cloud descriptions contain commas, so a plain split would miscount fields.
    reader = csv.reader(io.StringIO(text, newline=""))
    try:
        for index, row in enumerate(reader):
            if len(row) != COLUMN_COUNT:
                msg = (
                    f"IMGW archive member {file.member_name} row {index} has {len(row)} fields, "
                    f"expected {COLUMN_COUNT}"
                )
                raise SourceSchemaError(msg)
            yield index, row
    except csv.Error as err:
        msg = f"IMGW archive member {file.member_name} is not valid CSV: {err}"
        raise SourceSchemaError(msg) from err


def _check_row_identity(index: int, row: list[str], file: ArchiveFile) -> None:
    # The raw path is built from the request, so the rows must describe the file asked for.
    expected = {_YEAR: str(file.year)}
    if isinstance(file, MonthlyFile):
        expected[_MONTH] = f"{file.month:02d}"
    for column, value in expected.items():
        if row[column] != value:
            msg = (
                f"IMGW archive member {file.member_name} row {index} has {row[column]!r} "
                f"in column {column}, expected {value!r}"
            )
            raise SourceIncompleteError(msg)


def _check_station(station_codes: set[str], station: str, member_name: str) -> None:
    # ADR 0006, I5: the file number is the last three digits of NSP. Seen, not documented.
    if len(station_codes) != 1 or not next(iter(station_codes)).endswith(station):
        found = ", ".join(sorted(station_codes))
        msg = (
            f"IMGW archive member {member_name} has station codes {found}, "
            f"expected one ending in {station}"
        )
        raise SourceIncompleteError(msg)
