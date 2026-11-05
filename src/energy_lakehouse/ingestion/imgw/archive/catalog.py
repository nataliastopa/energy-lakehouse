import re
from dataclasses import dataclass

# The archive root and layout recorded in tests/fixtures/README.md, "Archive" (ADR 0006).
ARCHIVE_URL = (
    "https://danepubliczne.imgw.pl/data/dane_pomiarowo_obserwacyjne/dane_meteorologiczne/"
    "terminowe/synop"
)
# [0-9], not \d, which matches non-ASCII digits too.
_STATION = re.compile(r"[0-9]{3}")
_FIRST_FOUR_DIGIT_YEAR = 1000
_LAST_FOUR_DIGIT_YEAR = 9999
_LAST_MONTH = 12


def _check_year(year: int) -> None:
    # The year is part of the URL and the raw path, so it must have exactly one spelling.
    if not _FIRST_FOUR_DIGIT_YEAR <= year <= _LAST_FOUR_DIGIT_YEAR:
        msg = f"invalid IMGW archive year {year}: expected four digits"
        raise ValueError(msg)


@dataclass(frozen=True)
class MonthlyFile:
    """All stations for one month: the layout of the current year."""

    year: int
    month: int

    def __post_init__(self) -> None:
        _check_year(self.year)
        if not 1 <= self.month <= _LAST_MONTH:
            msg = f"invalid IMGW archive month {self.month}: expected 1 to 12"
            raise ValueError(msg)

    @property
    def stem(self) -> str:
        return f"{self.year}_{self.month:02d}_s"

    @property
    def member_name(self) -> str:
        return f"s_t_{self.month:02d}_{self.year}.csv"


@dataclass(frozen=True)
class StationYearFile:
    """One station for one year: the layout of closed years since 2001."""

    year: int
    # The three-digit file number, not the nine-digit NSP code.
    station: str

    def __post_init__(self) -> None:
        _check_year(self.year)
        if not _STATION.fullmatch(self.station):
            msg = f"invalid IMGW archive station {self.station!r}: expected three digits"
            raise ValueError(msg)

    @property
    def stem(self) -> str:
        return f"{self.year}_{self.station}_s"

    @property
    def member_name(self) -> str:
        return f"s_t_{self.station}_{self.year}.csv"


type ArchiveFile = MonthlyFile | StationYearFile


def build_archive_url(file: ArchiveFile) -> str:
    return f"{ARCHIVE_URL}/{file.year}/{file.stem}.zip"
