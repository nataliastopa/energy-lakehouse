import pytest

from energy_lakehouse.ingestion.imgw.archive.catalog import (
    MonthlyFile,
    StationYearFile,
    build_archive_url,
)

ROOT = (
    "https://danepubliczne.imgw.pl/data/dane_pomiarowo_obserwacyjne/dane_meteorologiczne/"
    "terminowe/synop"
)


def test_station_year_url_matches_fetched_fixture_url() -> None:
    # The URL recorded in tests/fixtures/README.md for terminowe-synop-2025-295_2026-11-03.zip.
    assert build_archive_url(StationYearFile(2025, "295")) == f"{ROOT}/2025/2025_295_s.zip"


def test_monthly_url_matches_fetched_fixture_url() -> None:
    # The URL recorded in tests/fixtures/README.md for terminowe-synop-2026-02_2026-11-04.zip.
    assert build_archive_url(MonthlyFile(2026, 2)) == f"{ROOT}/2026/2026_02_s.zip"


@pytest.mark.parametrize(
    ("file", "stem", "member_name"),
    [
        (MonthlyFile(2026, 2), "2026_02_s", "s_t_02_2026.csv"),
        (MonthlyFile(2026, 12), "2026_12_s", "s_t_12_2026.csv"),
        (StationYearFile(2025, "295"), "2025_295_s", "s_t_295_2025.csv"),
        # A leading zero is part of the station number, not padding to strip.
        (StationYearFile(2025, "001"), "2025_001_s", "s_t_001_2025.csv"),
    ],
    ids=["february", "december", "bialystok", "leading-zero"],
)
def test_stem_and_member_name(file, stem, member_name) -> None:
    assert file.stem == stem
    assert file.member_name == member_name


@pytest.mark.parametrize("month", [0, 13, -1])
def test_monthly_file_rejects_invalid_month(month) -> None:
    with pytest.raises(ValueError, match="month"):
        MonthlyFile(2026, month)


@pytest.mark.parametrize("year", [999, 10000])
def test_rejects_year_that_is_not_four_digits(year) -> None:
    with pytest.raises(ValueError, match="year"):
        MonthlyFile(year, 1)
    with pytest.raises(ValueError, match="year"):
        StationYearFile(year, "295")


# The last one is "295" in full-width digits, which \d would accept.
@pytest.mark.parametrize("station", ["29", "2950", "29a", "", "\uff12\uff19\uff15"])
def test_station_year_file_rejects_station_that_is_not_three_ascii_digits(station) -> None:
    with pytest.raises(ValueError, match="station"):
        StationYearFile(2025, station)
