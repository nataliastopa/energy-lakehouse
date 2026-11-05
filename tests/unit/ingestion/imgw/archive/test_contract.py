import io
import zipfile
from datetime import UTC, datetime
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
    assert parsed.utcoffset().total_seconds() == 0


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
