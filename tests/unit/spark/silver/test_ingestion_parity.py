"""Every record that silver fails on must already be rejected by ingestion.

The rules are written twice, because the Airflow image has no PySpark. One list of bad records
goes through both, so a listed rule changed on one side only fails here; a new rule needs a new
case.
"""

import csv
import io
import itertools
import json
import zipfile
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import cast

import pytest
import requests
from py4j.protocol import Py4JJavaError
from pyspark.errors import SparkRuntimeException
from pyspark.sql import DataFrame, SparkSession

from energy_lakehouse.errors import SourceIncompleteError, SourceSchemaError
from energy_lakehouse.ingestion.http import HttpClient
from energy_lakehouse.ingestion.imgw.archive.catalog import MonthlyFile
from energy_lakehouse.ingestion.imgw.archive.contract import ENCODING, check_rows
from energy_lakehouse.ingestion.pse.client import build_report_url, fetch_business_date
from energy_lakehouse.ingestion.pse.models import HisWlkCalRow, PseRow, RcePlnRow
from energy_lakehouse.spark.schemas import BRONZE_SCHEMA
from energy_lakehouse.spark.silver.energy_price import split_energy_price
from energy_lakehouse.spark.silver.grid_generation import split_grid_generation
from energy_lakehouse.spark.silver.weather import build_weather_hourly

FIXTURES = Path(__file__).parents[3] / "fixtures"
INGESTED_AT = datetime(2026, 11, 7, 12, 0, 5, tzinfo=UTC)
RUN_ID = "1a1a1a1a-0000-4000-8000-000000000001"
BUSINESS_DATE = date(2026, 10, 15)
MONTHLY_FILE = MonthlyFile(2026, 2)
MONTHLY_PARTITION = (
    "file=2026_02_s/last_modified=20260331T064159Z/"
    "sha256=2260f4a13dbd800b337cd13e3a7834dd0f2c2b9fe3e22bc8893eb197a17ae319"
)
REJECTED = (SourceSchemaError, SourceIncompleteError)
# See test_energy_price: parallel raise_error failures surface through py4j.
RAISED = (SparkRuntimeException, Py4JJavaError)

type Row = dict[str, object]
type Split = Callable[[DataFrame], tuple[DataFrame, DataFrame]]


@dataclass(frozen=True)
class _Response:
    content: bytes
    status_code: int = 200
    headers: Mapping[str, str] = field(default_factory=dict)


class _PagesSession:
    """Answers each request with the next page, whatever the URL."""

    def __init__(self, pages: list[str]) -> None:
        self._pages = iter(pages)

    def get(self, url: str, *, timeout: object) -> _Response:
        return _Response(next(self._pages).encode())


@dataclass(frozen=True)
class PseReport:
    name: str
    row_model: type[PseRow]
    split: Split
    value_fields: tuple[str, ...]


PSE_REPORTS = [
    PseReport("rce-pln", RcePlnRow, split_energy_price, ("rce_pln",)),
    PseReport("his-wlk-cal", HisWlkCalRow, split_grid_generation, ("pv", "wi", "demand")),
]


def _load_day(report: PseReport) -> list[Row]:
    text = (FIXTURES / "pse" / f"{report.name}_{BUSINESS_DATE}.json").read_text(encoding="utf-8")
    rows: list[Row] = json.loads(text)["value"]
    return rows


def _pages(report: PseReport, *pages: list[Row]) -> list[str]:
    # ingestion follows nextLink; silver reads each page as its own file.
    url = build_report_url(report.row_model, BUSINESS_DATE)
    bodies: list[dict[str, object]] = [{"value": rows} for rows in pages]
    for number, body in enumerate(bodies[:-1], start=2):
        body["nextLink"] = f"{url}&page={number}"
    return [json.dumps(body) for body in bodies]


def _ingest_pse(report: PseReport, pages: list[str]) -> None:
    # HttpClient uses only get(), so the fake does not implement the rest of Session.
    session = cast(requests.Session, _PagesSession(pages))
    http = HttpClient(session, sleep=lambda _: None)
    fetch_business_date(http, report.row_model, BUSINESS_DATE)


def _build_pse(spark: SparkSession, report: PseReport, pages: list[str]) -> DataFrame:
    partition = f"business_date={BUSINESS_DATE}"
    bronze = [
        ("pse", report.name, partition, RUN_ID, f"page-{number}.json", body, INGESTED_AT)
        for number, body in enumerate(pages, start=1)
    ]
    rows, _ = report.split(spark.createDataFrame(bronze, BRONZE_SCHEMA))
    return rows


class _Absent:
    def __str__(self) -> str:
        return "absent"


ABSENT = _Absent()
BAD_PSE_FIELDS: list[tuple[str, object]] = [
    ("publication_ts_utc", None),
    ("publication_ts_utc", ABSENT),
    ("publication_ts_utc", "2026-10-14 11:43:14"),
    ("publication_ts_utc", "2026-10-14 11:43:14.1234567"),
    ("publication_ts_utc", "2026-10-14 1:43:14.140"),
    ("publication_ts_utc", "2026-10-4 11:43:14.140"),
    ("publication_ts_utc", "2026-02-30 11:43:14.140"),
    ("dtime_utc", None),
    ("dtime_utc", "2026-10-15T00:15:00"),
    ("business_date", None),
    ("business_date", "15.10.2026"),
]
BAD_PSE_CASES = [
    pytest.param(report, name, value, id=f"{report.name}-{name}-{value}")
    for report in PSE_REPORTS
    for name, value in [
        *BAD_PSE_FIELDS,
        *((name, value) for name in report.value_fields for value in (None, ABSENT)),
    ]
]


@pytest.mark.parametrize(("report", "name", "value"), BAD_PSE_CASES)
def test_bad_pse_record_fails_in_both(
    spark: SparkSession, report: PseReport, name: str, value: object
) -> None:
    rows = _load_day(report)
    if value is ABSENT:
        del rows[40][name]
    else:
        rows[40][name] = value
    pages = _pages(report, rows)

    with pytest.raises(REJECTED, match=name):
        _ingest_pse(report, pages)
    with pytest.raises(RAISED, match=f"missing or invalid {name}"):
        _build_pse(spark, report, pages).collect()


@pytest.mark.parametrize("report", PSE_REPORTS, ids=lambda report: report.name)
@pytest.mark.parametrize(
    "dtime_utc", ["2026-10-15 08:16:00", "2026-10-16 08:15:00"], ids=["off-grid", "next-day"]
)
def test_misplaced_pse_period_reaches_neither(
    spark: SparkSession, report: PseReport, dtime_utc: str
) -> None:
    # Still 96 distinct periods of the right business_date.
    rows = _load_day(report)
    rows[40]["dtime_utc"] = dtime_utc
    pages = _pages(report, rows)

    with pytest.raises(SourceIncompleteError, match=r"does not end a 15-minute period"):
        _ingest_pse(report, pages)
    # Silver quarantines the day instead of failing.
    assert _build_pse(spark, report, pages).count() == 0


@pytest.mark.parametrize("report", PSE_REPORTS, ids=lambda report: report.name)
def test_empty_pse_page_fails_in_both(spark: SparkSession, report: PseReport) -> None:
    # The first page alone is a complete day.
    pages = _pages(report, _load_day(report), [])

    with pytest.raises(REJECTED, match="page 2"):
        _ingest_pse(report, pages)
    with pytest.raises(RAISED, match=r"page-2\.json"):
        _build_pse(spark, report, pages).collect()


@pytest.mark.parametrize("report", PSE_REPORTS, ids=lambda report: report.name)
def test_unchanged_pse_day_passes_in_both(spark: SparkSession, report: PseReport) -> None:
    rows = _load_day(report)
    pages = _pages(report, rows[:50], rows[50:])

    _ingest_pse(report, pages)

    assert _build_pse(spark, report, pages).count() == 96


# Column positions from s_t_nagłówek.csv (ADR 0021).
COLUMNS = {"NSP": 0, "POST": 1, "MC": 3, "DZ": 4, "GG": 5, "NOG": 21, "WNOG": 22}
COLUMNS |= {"FWR": 25, "WFWR": 26, "TEMP": 29, "WTEMP": 30}


def _archive_rows() -> list[list[str]]:
    path = FIXTURES / "imgw" / "terminowe-synop-2026-02_2026-11-04.zip"
    with zipfile.ZipFile(path) as archive, archive.open(MONTHLY_FILE.member_name) as member:
        text = io.TextIOWrapper(member, encoding=ENCODING, newline="")
        return list(itertools.islice(csv.reader(text), 3))


def _dump(rows: list[list[str]]) -> str:
    out = io.StringIO()
    csv.writer(out, lineterminator="\r\n").writerows(rows)
    return out.getvalue()


def _archive_with(fields: dict[str, str]) -> str:
    rows = _archive_rows()
    for name, value in fields.items():
        rows[1][COLUMNS[name]] = value
    return _dump(rows)


def _repeat_first_row(fields: dict[str, str]) -> str:
    rows = _archive_rows()
    repeated = list(rows[0])
    for name, value in fields.items():
        repeated[COLUMNS[name]] = value
    return _dump([*rows, repeated])


def _build_archive(spark: SparkSession, body: str) -> DataFrame:
    row = ("imgw", "synop_archive", MONTHLY_PARTITION, RUN_ID, "a.csv", body, INGESTED_AT)
    return build_weather_hourly(
        spark.createDataFrame([], BRONZE_SCHEMA),
        spark.createDataFrame([row], BRONZE_SCHEMA),
        date(2026, 2, 1),
        date(2026, 2, 28),
    )


INVALID = "row has a missing or invalid"
REPEATED = "run has the same station and hour twice"
MALFORMED = "MALFORMED_RECORD_IN_PARSING"
# What ingestion says for each reason of silver.
INGESTION_REASONS = {
    **{f"{INVALID} {name}": f"invalid {name}" for name in ("TEMP", "FWR", "NOG", "POST")},
    f"{INVALID} NSP": "invalid NSP|not valid CSV",
    f"{INVALID} hour": "invalid ROK-MC-DZ GG",
    REPEATED: "repeats station",
    MALFORMED: "CRLF|spans several lines|quote or a backslash",
}
# The body and the reason silver gives, so that a case cannot pass by failing on something else.
BAD_ARCHIVE_BODIES = {
    "temp-two-decimals": (_archive_with({"TEMP": "0.65"}), f"{INVALID} TEMP"),
    "temp-empty-without-status": (_archive_with({"TEMP": ""}), f"{INVALID} TEMP"),
    "temp-value-with-status-8": (_archive_with({"TEMP": "5", "WTEMP": "8"}), f"{INVALID} TEMP"),
    "temp-unknown-status": (_archive_with({"TEMP": "0.6", "WTEMP": "7"}), f"{INVALID} TEMP"),
    "fwr-negative": (_archive_with({"FWR": "-1"}), f"{INVALID} FWR"),
    "nog-two-digits": (_archive_with({"NOG": "10", "WNOG": ""}), f"{INVALID} NOG"),
    "post-empty": (_archive_with({"POST": ""}), f"{INVALID} POST"),
    "nsp-eight-digits": (_archive_with({"NSP": "34919060"}), f"{INVALID} NSP"),
    "nsp-ten-digits": (_archive_with({"NSP": "3491906000"}), f"{INVALID} NSP"),
    "hour-24": (_archive_with({"GG": "24"}), f"{INVALID} hour"),
    "hour-one-digit": (_archive_with({"GG": "1"}), f"{INVALID} hour"),
    "february-30": (_archive_with({"DZ": "30"}), f"{INVALID} hour"),
    "repeated-hour": (_repeat_first_row({}), REPEATED),
    # Silver keys on the last three digits of NSP.
    "repeated-station-number": (_repeat_first_row({"NSP": "999999600"}), REPEATED),
    "lf-every-line": (_dump(_archive_rows()).replace("\r\n", "\n"), MALFORMED),
    "lf-one-line": (_dump(_archive_rows()).replace("\r\n", "\n", 1), MALFORMED),
    "line-break-in-field": (_archive_with({"POST": "BIELSKO\r\nBIAŁA"}), MALFORMED),
    # Spark escapes a quote with a backslash, the csv module by doubling it, so the two split
    # such a field at different commas.
    "doubled-quote-and-comma": (_archive_with({"POST": 'BIELSKO"BIAŁA,'}), MALFORMED),
    "backslash-before-closing-quote": (_archive_with({"POST": "BIELSKO,BIAŁA\\"}), MALFORMED),
    # The csv module in its default mode reads this as a valid NSP.
    "text-after-closing-quote": (
        _dump(_archive_rows()).replace("349190600", '"34919060"0', 1),
        f"{INVALID} NSP",
    ),
}


@pytest.mark.parametrize(
    ("body", "reason"), BAD_ARCHIVE_BODIES.values(), ids=BAD_ARCHIVE_BODIES.keys()
)
def test_bad_archive_record_fails_in_both(spark: SparkSession, body: str, reason: str) -> None:
    # Silver first: a case that silver accepts does not belong on this list.
    with pytest.raises(RAISED, match=reason):
        _build_archive(spark, body).collect()
    with pytest.raises(REJECTED, match=INGESTION_REASONS[reason]):
        check_rows(body, MONTHLY_FILE)


def test_unchanged_archive_rows_pass_in_both(spark: SparkSession) -> None:
    body = _dump(_archive_rows())

    check_rows(body, MONTHLY_FILE)

    assert _build_archive(spark, body).count() == 3
