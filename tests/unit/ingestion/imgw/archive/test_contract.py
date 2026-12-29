import csv
import io
import re
import zipfile
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from energy_lakehouse.errors import SourceIncompleteError, SourceSchemaError
from energy_lakehouse.ingestion.imgw.archive.catalog import MonthlyFile, StationYearFile
from energy_lakehouse.ingestion.imgw.archive.contract import (
    check_content_length,
    check_rows,
    parse_last_modified,
    read_member,
)

FIXTURES = Path(__file__).parents[4] / "fixtures" / "imgw"
YEARLY = (FIXTURES / "terminowe-synop-2025-295_2026-11-03.zip").read_bytes()
MONTHLY = (FIXTURES / "terminowe-synop-2026-02_2026-11-04.zip").read_bytes()
YEARLY_FILE = StationYearFile(2025, "295")
MONTHLY_FILE = MonthlyFile(2026, 2)
# The headers recorded for the fixtures in tests/fixtures/README.md.
YEARLY_LAST_MODIFIED = "Tue, 17 Feb 2026 07:52:42 GMT"


def member_bytes(body: bytes) -> bytes:
    with zipfile.ZipFile(io.BytesIO(body)) as archive:
        return archive.read(archive.namelist()[0])


YEARLY_CSV = member_bytes(YEARLY)
YEARLY_TEXT = YEARLY_CSV.decode("cp1250")
MONTHLY_TEXT = member_bytes(MONTHLY).decode("cp1250")


def rezip(members: dict[str, bytes]) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, data in members.items():
            archive.writestr(name, data)
    return buffer.getvalue()


def replace_in_line(text: str, index: int, old: str, new: str) -> str:
    lines = text.split("\r\n")
    assert old in lines[index]
    lines[index] = lines[index].replace(old, new, 1)
    return "\r\n".join(lines)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (YEARLY_LAST_MODIFIED, datetime(2026, 2, 17, 7, 52, 42, tzinfo=UTC)),
        ("Fri, 30 Oct 2026 08:17:07 GMT", datetime(2026, 10, 30, 8, 17, 7, tzinfo=UTC)),
    ],
)
def test_parses_last_modified_as_utc(value, expected) -> None:
    parsed = parse_last_modified({"last-modified": value})

    assert parsed == expected
    assert parsed.utcoffset() == timedelta(0)


def test_missing_last_modified_breaks_the_contract() -> None:
    with pytest.raises(SourceSchemaError, match="last-modified"):
        parse_last_modified({"content-length": "338453"})


@pytest.mark.parametrize(
    "value",
    [
        "",
        "yesterday",
        # Not the IMF-fixdate form seen: a numeric offset, no weekday, a wrong weekday.
        "Tue, 17 Feb 2026 07:52:42 -0000",
        "Tue, 17 Feb 2026 08:52:42 +0100",
        "17 Feb 2026 07:52:42 GMT",
        "Wed, 17 Feb 2026 07:52:42 GMT",
    ],
    ids=["empty", "text", "minus-zero", "plus-one", "no-weekday", "wrong-weekday"],
)
def test_unparseable_last_modified_breaks_the_contract(value) -> None:
    with pytest.raises(SourceSchemaError, match="last-modified"):
        parse_last_modified({"last-modified": value})


def test_matching_content_length_passes() -> None:
    check_content_length(YEARLY, {"content-length": "338453"})


def test_short_body_is_incomplete() -> None:
    with pytest.raises(SourceIncompleteError, match="338452"):
        check_content_length(YEARLY[:-1], {"content-length": "338453"})


@pytest.mark.parametrize("headers", [{}, {"content-length": "abc"}, {"content-length": "+338453"}])
def test_missing_or_invalid_content_length_breaks_the_contract(headers) -> None:
    with pytest.raises(SourceSchemaError, match="content-length"):
        check_content_length(YEARLY, headers)


def test_yearly_fixture_passes() -> None:
    text = read_member(YEARLY, YEARLY_FILE)

    assert text == YEARLY_TEXT
    # 0xa3 is "Ł" in Windows-1250: BIAŁYSTOK.
    assert text.startswith('"353230295",BIAŁYSTOK,"2025","01","01","00",')
    check_rows(text, YEARLY_FILE)


def test_monthly_fixture_passes() -> None:
    text = read_member(MONTHLY, MONTHLY_FILE)

    # 0x8c and 0x9c are letters only in Windows-1250 (ADR 0006, F14).
    assert "Ś" in text
    check_rows(text, MONTHLY_FILE)


def test_body_that_is_not_a_zip_breaks_the_contract() -> None:
    with pytest.raises(SourceSchemaError, match="zip"):
        read_member(b"<html>Not Found</html>", YEARLY_FILE)


def test_truncated_zip_breaks_the_contract() -> None:
    with pytest.raises(SourceSchemaError, match="zip"):
        read_member(YEARLY[:-100], YEARLY_FILE)


@pytest.mark.parametrize("offset", [1000, len(YEARLY) // 2])
def test_corrupt_compressed_data_breaks_the_contract(offset) -> None:
    corrupt = bytearray(YEARLY)
    corrupt[offset] ^= 0xFF

    with pytest.raises(SourceSchemaError, match="zip"):
        read_member(bytes(corrupt), YEARLY_FILE)


def test_second_member_breaks_the_contract() -> None:
    body = rezip({"s_t_295_2025.csv": YEARLY_CSV, "extra.txt": b""})

    with pytest.raises(SourceSchemaError, match=r"extra\.txt"):
        read_member(body, YEARLY_FILE)


def test_wrong_member_name_breaks_the_contract() -> None:
    # The yearly fixture requested as another station: the member name tells them apart.
    with pytest.raises(SourceSchemaError, match=r"s_t_295_2025\.csv"):
        read_member(YEARLY, StationYearFile(2025, "100"))


def test_byte_undefined_in_cp1250_breaks_the_contract() -> None:
    body = rezip({"s_t_295_2025.csv": YEARLY_CSV.replace(b"\xa3", b"\x81", 1)})

    with pytest.raises(SourceSchemaError, match="cp1250"):
        read_member(body, YEARLY_FILE)


def test_row_with_missing_field_breaks_the_contract() -> None:
    lines = YEARLY_TEXT.split("\r\n")
    lines[5] = lines[5].rsplit(",", 1)[0]

    with pytest.raises(SourceSchemaError, match="row 5 has 106 fields"):
        check_rows("\r\n".join(lines), YEARLY_FILE)


def test_field_over_the_csv_limit_breaks_the_contract() -> None:
    # The csv module refuses fields longer than 131072 characters by default.
    text = YEARLY_TEXT + "x" * 131073 + "\r\n"

    with pytest.raises(SourceSchemaError, match="not valid CSV"):
        check_rows(text, YEARLY_FILE)


def test_quoted_commas_are_not_field_separators() -> None:
    # 803 fixture rows have commas inside quoted cloud text (tests/fixtures/README.md); a naive
    # split would count 108 or 109 fields and fail the yearly fixture.
    assert any(len(line.split(",")) > 107 for line in YEARLY_TEXT.split("\r\n"))

    check_rows(YEARLY_TEXT, YEARLY_FILE)


def test_empty_member_is_incomplete() -> None:
    with pytest.raises(SourceIncompleteError, match="no rows"):
        check_rows("", YEARLY_FILE)


def test_row_from_another_year_is_incomplete() -> None:
    text = replace_in_line(YEARLY_TEXT, 100, ',"2025",', ',"2024",')

    with pytest.raises(SourceIncompleteError, match=r"row 100.*2024"):
        check_rows(text, YEARLY_FILE)


def test_yearly_file_requested_for_another_year_is_incomplete() -> None:
    with pytest.raises(SourceIncompleteError, match=r"row 0.*2025"):
        check_rows(YEARLY_TEXT, StationYearFile(2024, "295"))


def test_monthly_row_from_another_month_is_incomplete() -> None:
    # The February rows checked as if they were March.
    with pytest.raises(SourceIncompleteError, match=r"row 0.*02"):
        check_rows(MONTHLY_TEXT, MonthlyFile(2026, 3))


def test_yearly_file_with_second_station_is_incomplete() -> None:
    text = replace_in_line(YEARLY_TEXT, 200, '"353230295"', '"353230296"')

    with pytest.raises(SourceIncompleteError, match="353230296"):
        check_rows(text, YEARLY_FILE)


def test_yearly_station_must_match_file_number() -> None:
    # ADR 0006, I5: NNN is the last three digits of NSP.
    with pytest.raises(SourceIncompleteError, match=r"353230295.*100"):
        check_rows(YEARLY_TEXT, StationYearFile(2025, "100"))


def test_monthly_file_allows_many_stations() -> None:
    stations = {line.split(",", 1)[0] for line in MONTHLY_TEXT.split("\r\n") if line}

    assert len(stations) == 57
    check_rows(MONTHLY_TEXT, MONTHLY_FILE)


# Column positions from s_t_nagłówek.csv (ADR 0021).
COLUMNS = {"NSP": 0, "POST": 1, "ROK": 2, "MC": 3, "DZ": 4, "GG": 5, "NOG": 21, "WNOG": 22}
COLUMNS |= {"FWR": 25, "WFWR": 26, "TEMP": 29, "WTEMP": 30}


def read_rows(text: str, count: int | None = None) -> list[list[str]]:
    return list(csv.reader(io.StringIO(text, newline="")))[:count]


def dump_rows(rows: list[list[str]]) -> str:
    out = io.StringIO()
    csv.writer(out, lineterminator="\r\n").writerows(rows)
    return out.getvalue()


def with_fields(row: list[str], fields: dict[str, str]) -> list[str]:
    changed = list(row)
    for name, value in fields.items():
        changed[COLUMNS[name]] = value
    return changed


def yearly_with(fields: dict[str, str]) -> str:
    first, second, third = read_rows(YEARLY_TEXT, 3)
    return dump_rows([first, with_fields(second, fields), third])


@pytest.mark.parametrize(
    ("fields", "column", "value"),
    [
        ({"TEMP": "0.65"}, "TEMP", "'0.65'"),
        ({"TEMP": ""}, "TEMP", "''"),
        ({"TEMP": "5", "WTEMP": "8"}, "TEMP", "'5'"),
        ({"TEMP": "0.6", "WTEMP": "7"}, "TEMP", "'7'"),
        ({"TEMP": "", "WTEMP": "7"}, "TEMP", "'7'"),
        ({"FWR": "-1"}, "FWR", "'-1'"),
        ({"NOG": "10", "WNOG": ""}, "NOG", "'10'"),
        ({"POST": ""}, "POST", "''"),
        ({"NSP": "35323029"}, "NSP", "'35323029'"),
        ({"NSP": "3532302950"}, "NSP", "'3532302950'"),
        ({"GG": "24"}, "GG", "24"),
        ({"GG": "1"}, "GG", "1"),
        ({"MC": "02", "DZ": "30"}, "DZ", "02 30"),
        ({"MC": "02", "DZ": "29"}, "DZ", "02 29"),
    ],
)
def test_value_silver_would_fail_on_breaks_the_contract(fields, column, value) -> None:
    with pytest.raises(SourceSchemaError, match=rf"row 1 .*{column}.*{re.escape(value)}"):
        check_rows(yearly_with(fields), YEARLY_FILE)


@pytest.mark.parametrize(
    "fields",
    [
        {"TEMP": "", "WTEMP": "8"},
        {"FWR": "", "WFWR": "9"},
        # Older files wrote a missing value as 0 with the status (UWAGA!.txt, ADR 0021).
        {"TEMP": "0", "WTEMP": "8", "FWR": "0", "WFWR": "8", "NOG": "0", "WNOG": "8"},
        {"NOG": "9", "WNOG": ""},
        {"TEMP": "-12.3"},
    ],
)
def test_missing_and_boundary_values_pass(fields) -> None:
    check_rows(yearly_with(fields), YEARLY_FILE)


def test_leap_day_passes() -> None:
    (row,) = read_rows(YEARLY_TEXT, 1)

    check_rows(
        dump_rows([with_fields(row, {"ROK": "2024", "MC": "02", "DZ": "29"})]),
        StationYearFile(2024, "295"),
    )


@pytest.mark.parametrize(("month", "day"), [("03", "30"), ("10", "26")])
def test_warsaw_dst_days_have_24_distinct_utc_hours(month, day) -> None:
    rows = [row for row in read_rows(YEARLY_TEXT) if row[3:5] == [month, day]]

    assert [row[5] for row in rows] == [f"{hour:02d}" for hour in range(24)]
    check_rows(dump_rows(rows), YEARLY_FILE)


@pytest.mark.parametrize(
    "fields",
    # The second NSP differs, but silver keys on its last three digits.
    [{}, {"TEMP": "9.9"}, {"NSP": "999999600"}],
    ids=["identical", "other-value", "same-station-number"],
)
def test_repeated_station_and_hour_is_incomplete(fields) -> None:
    first, second = read_rows(MONTHLY_TEXT, 2)
    assert first[0].endswith("600")
    text = dump_rows([first, second, with_fields(first, fields)])

    with pytest.raises(SourceIncompleteError, match=r"row 2 .*600.*2026-02-01T00:00"):
        check_rows(text, MONTHLY_FILE)


@pytest.mark.parametrize("count", [-1, 1], ids=["every-line", "one-line"])
def test_lf_line_end_breaks_the_contract(count) -> None:
    text = dump_rows(read_rows(YEARLY_TEXT, 3)).replace("\r\n", "\n", count)

    with pytest.raises(SourceSchemaError, match="CRLF"):
        check_rows(text, YEARLY_FILE)


def test_line_break_inside_a_quoted_field_breaks_the_contract() -> None:
    text = yearly_with({"POST": "BIAŁY\r\nSTOK"})
    assert '"BIAŁY\r\nSTOK"' in text

    with pytest.raises(SourceSchemaError, match="row 1 spans several lines"):
        check_rows(text, YEARLY_FILE)
