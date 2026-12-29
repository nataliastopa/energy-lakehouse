import csv
import io
import re
import zipfile
import zlib
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime, parsedate_to_datetime

from energy_lakehouse.errors import SourceIncompleteError, SourceSchemaError
from energy_lakehouse.ingestion.imgw.archive.catalog import ArchiveFile, MonthlyFile

# s_t_nagłówek.csv has 107 column names (tests/fixtures/README.md).
COLUMN_COUNT = 107
# ADR 0006, I4: the bytes seen decode to Polish letters only in Windows-1250.
ENCODING = "cp1250"
# Column positions of NSP, POST, ROK, MC, DZ and GG in s_t_nagłówek.csv.
_STATION_CODE, _STATION_NAME, _YEAR, _MONTH, _DAY, _HOUR = 0, 1, 2, 3, 4, 5
_LINE_END = "\r\n"

# The rules of spark/silver/weather.py (ADR 0021), so that a value silver would fail on never
# reaches raw. Written twice because the Airflow image has no PySpark; a test feeds the same bad
# records to both. [0-9], not \d, which matches non-ASCII digits too.
_STATION = re.compile(r"[0-9]{6}([0-9]{3})")
_TWO_DIGITS = re.compile(r"[0-9]{2}")
# The position of each value silver uses; its status is in the next column.
_MEASUREMENTS = {
    "NOG": (21, re.compile(r"[0-9]")),
    "FWR": (25, re.compile(r"[0-9]{1,3}(\.[0-9])?")),
    "TEMP": (29, re.compile(r"-?[0-9]{1,3}(\.[0-9])?")),
}
# s_t_format.txt: 8 is no measurement, 9 no phenomenon. UWAGA!.txt: older files wrote a missing
# value as 0.
_MISSING_STATUSES = ("8", "9")
_MISSING_VALUES = ("", "0")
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
    _check_line_ends(text, file)
    station_codes: set[str] = set()
    station_hours: set[tuple[str, datetime]] = set()
    row_count = 0
    for index, row in _read_rows(text, file):
        _check_row_identity(index, row, file)
        _check_measurements(index, row, file)
        station_hour = _parse_station_hour(index, row, file)
        if station_hour in station_hours:
            station, hour = station_hour
            msg = (
                f"IMGW archive member {file.member_name} row {index} repeats station {station} "
                f"at {hour.isoformat()}"
            )
            raise SourceIncompleteError(msg)
        station_hours.add(station_hour)
        station_codes.add(row[_STATION_CODE])
        row_count += 1
    if row_count == 0:
        msg = f"IMGW archive member {file.member_name} has no rows"
        raise SourceIncompleteError(msg)
    if not isinstance(file, MonthlyFile):
        _check_station(station_codes, file.station, file.member_name)


def _check_line_ends(text: str, file: ArchiveFile) -> None:
    # Silver splits the member on CRLF; the csv module also accepts a lone LF or CR.
    for index, line in enumerate(text.split(_LINE_END)):
        if "\n" in line or "\r" in line:
            msg = f"IMGW archive member {file.member_name} line {index} does not end with CRLF"
            raise SourceSchemaError(msg)


def _read_rows(text: str, file: ArchiveFile) -> Iterator[tuple[int, list[str]]]:
    # Quoted cloud descriptions contain commas, so a plain split would miscount fields. Strict,
    # because the default mode drops quotes that Spark keeps, as in "35323029"5.
    reader = csv.reader(io.StringIO(text, newline=""), strict=True)
    try:
        for index, row in enumerate(reader):
            # A quoted field may hold a line break; silver would cut the row in two there.
            if reader.line_num != index + 1:
                msg = f"IMGW archive member {file.member_name} row {index} spans several lines"
                raise SourceSchemaError(msg)
            if len(row) != COLUMN_COUNT:
                msg = (
                    f"IMGW archive member {file.member_name} row {index} has {len(row)} fields, "
                    f"expected {COLUMN_COUNT}"
                )
                raise SourceSchemaError(msg)
            # Silver reads a backslash as the escape character, the csv module a doubled quote, so
            # the two could split such a row into different fields.
            if any('"' in value or "\\" in value for value in row):
                msg = (
                    f"IMGW archive member {file.member_name} row {index} has a quote or a "
                    "backslash inside a value"
                )
                raise SourceSchemaError(msg)
            yield index, row
    except csv.Error as err:
        msg = f"IMGW archive member {file.member_name} is not valid CSV: {err}"
        raise SourceSchemaError(msg) from err


def _check_row_identity(index: int, row: list[str], file: ArchiveFile) -> None:
    # The raw path is built from the request, so the rows must describe the file asked for.
    expected = {("ROK", _YEAR): str(file.year)}
    if isinstance(file, MonthlyFile):
        expected["MC", _MONTH] = f"{file.month:02d}"
    for (name, column), value in expected.items():
        if row[column] != value:
            msg = (
                f"IMGW archive member {file.member_name} row {index} has {row[column]!r} "
                f"in column {name}, expected {value!r}"
            )
            raise SourceIncompleteError(msg)


def _build_value_error(index: int, file: ArchiveFile, column: str, value: str) -> SourceSchemaError:
    return SourceSchemaError(
        f"IMGW archive member {file.member_name} row {index} has an invalid {column}: {value}"
    )


def _check_measurements(index: int, row: list[str], file: ArchiveFile) -> None:
    for column, (position, pattern) in _MEASUREMENTS.items():
        value, status = row[position], row[position + 1].strip(" ")
        is_missing = status in _MISSING_STATUSES and value in _MISSING_VALUES
        is_value = status == "" and pattern.fullmatch(value) is not None
        if not is_missing and not is_value:
            raise _build_value_error(index, file, column, f"{value!r} with status {status!r}")


def _parse_station_hour(index: int, row: list[str], file: ArchiveFile) -> tuple[str, datetime]:
    station = _STATION.fullmatch(row[_STATION_CODE])
    if station is None:
        raise _build_value_error(index, file, "NSP", repr(row[_STATION_CODE]))
    if row[_STATION_NAME] == "":
        raise _build_value_error(index, file, "POST", repr(row[_STATION_NAME]))
    parts = row[_YEAR : _HOUR + 1]
    if not all(_TWO_DIGITS.fullmatch(part) for part in parts[1:]):
        raise _build_value_error(index, file, "ROK-MC-DZ GG", repr(" ".join(parts)))
    try:
        year, month, day, hour = map(int, parts)
        return station[1], datetime(year, month, day, hour, tzinfo=UTC)
    except ValueError as err:
        raise _build_value_error(index, file, "ROK-MC-DZ GG", repr(" ".join(parts))) from err


def _check_station(station_codes: set[str], station: str, member_name: str) -> None:
    # ADR 0006, I5: the file number is the last three digits of NSP. Seen, not documented.
    if len(station_codes) != 1 or not next(iter(station_codes)).endswith(station):
        found = ", ".join(sorted(station_codes))
        msg = (
            f"IMGW archive member {member_name} has station codes {found}, "
            f"expected one ending in {station}"
        )
        raise SourceIncompleteError(msg)
