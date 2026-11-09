import json
import re
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from py4j.protocol import Py4JJavaError
from pyspark.errors import SparkRuntimeException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as sf
from pyspark.testing import assertDataFrameEqual

from energy_lakehouse import timeutils
from energy_lakehouse.ingestion.contract import decode_json
from energy_lakehouse.ingestion.pse.contract import validate_rows
from energy_lakehouse.ingestion.pse.models import RcePlnRow
from energy_lakehouse.spark.schemas import (
    BRONZE_SCHEMA,
    ENERGY_PRICE_QUARANTINE_SCHEMA,
    ENERGY_PRICE_SCHEMA,
)
from energy_lakehouse.spark.silver.energy_price import (
    count_expected_periods,
    split_energy_price,
)

PSE_FIXTURES = Path(__file__).parents[3] / "fixtures" / "pse"
INGESTED_AT = datetime(2026, 11, 7, 12, 0, 5, tzinfo=UTC)
RUN_A = "1a1a1a1a-0000-4000-8000-000000000001"
RUN_B = "2b2b2b2b-0000-4000-8000-000000000002"
OCTOBER_15 = "rce-pln_2026-10-15.json"
PUBLICATION_FORMAT = "%Y-%m-%d %H:%M:%S.%f"
# When parallel stages both hit raise_error, Spark reports STAGE_MATERIALIZATION_MULTIPLE_FAILURES
# through py4j instead of a SparkRuntimeException; the message names the field either way.
RAISED = (SparkRuntimeException, Py4JJavaError)


class _Number(str):
    """Number text as PSE sent it, so a modified page keeps 5 decimals and stays a number."""


type Page = dict[str, list[dict[str, object]]]


def _read_fixture(name: str) -> str:
    return (PSE_FIXTURES / name).read_text(encoding="utf-8")


def _load_page(body: str) -> Page:
    page: Page = json.loads(body, parse_float=_Number, parse_int=_Number)
    return page


def _dump_value(value: object) -> str:
    return str(value) if isinstance(value, _Number) else json.dumps(value)


def _dump_page(page: Page) -> str:
    rows = [
        "{" + ",".join(f"{json.dumps(key)}:{_dump_value(v)}" for key, v in row.items()) + "}"
        for row in page["value"]
    ]
    return '{"value":[' + ",".join(rows) + "]}"


def _modify_rows(body: str, change: str) -> str:
    page = _load_page(body)
    rows = page["value"]
    if change == "drop_one":
        del rows[40]
    elif change == "duplicate_one":
        rows.append(dict(rows[40]))
    elif change == "reverse":
        rows.reverse()
    return _dump_page(page)


def _set_field(body: str, field: str, value: str, row_index: int | None = None) -> str:
    page = _load_page(body)
    for index, row in enumerate(page["value"]):
        if row_index is None or index == row_index:
            row[field] = _Number(value) if field == "rce_pln" else value
    return _dump_page(page)


def _bronze(spark: SparkSession, pages: list[tuple[str, str, str]]) -> DataFrame:
    # (run_id, file_name, body); the transformation does not read raw_partition.
    rows = [
        ("pse", "rce-pln", "business_date=2026-10-15", run_id, file_name, body, INGESTED_AT)
        for run_id, file_name, body in pages
    ]
    return spark.createDataFrame(rows, BRONZE_SCHEMA)


def _expected_prices(spark: SparkSession, body: str, run_id: str) -> DataFrame:
    # Independent oracle: the ingestion contract and timeutils, not Spark.
    rows = validate_rows(decode_json(body.encode("utf-8"), "PSE"), RcePlnRow)
    publications = {
        datetime.strptime(str(raw["publication_ts_utc"]), PUBLICATION_FORMAT).replace(tzinfo=UTC)
        for raw in _load_page(body)["value"]
    }
    (publication,) = publications
    return spark.createDataFrame(
        [
            (
                timeutils.compute_period_start_utc(row.dtime_utc),
                row.dtime_utc,
                row.business_date,
                row.rce_pln,
                publication,
                run_id,
                INGESTED_AT,
            )
            for row in rows
        ],
        ENERGY_PRICE_SCHEMA,
    )


def _quarantine_row(
    business_date: date, run_id: str, counts: tuple[int, int, int], reason: str
) -> tuple[date, str, datetime, int, int, int, str]:
    expected, found, distinct = counts
    return (business_date, run_id, INGESTED_AT, expected, found, distinct, reason)


@pytest.fixture(params=["UTC", "Europe/Warsaw"])
def any_session_tz(spark: SparkSession, request: pytest.FixtureRequest) -> Iterator[SparkSession]:
    # Parsing and the Warsaw calendar must not depend on the session time zone.
    spark.conf.set("spark.sql.session.timeZone", str(request.param))
    yield spark
    spark.conf.set("spark.sql.session.timeZone", "UTC")


@pytest.mark.parametrize(
    ("fixture", "periods"),
    [
        ("rce-pln_2026-03-29.json", 92),
        ("rce-pln_2026-04-05.json", 96),
        ("rce-pln_2026-10-25.json", 100),
        # publication_ts_utc with 6 fraction digits, as PSE sent it up to business date 2024-10-23.
        ("rce-pln_2024-09-15.json", 96),
    ],
)
def test_fixture_day_gives_every_period(
    any_session_tz: SparkSession, fixture: str, periods: int
) -> None:
    body = _read_fixture(fixture)

    prices, quarantine = split_energy_price(_bronze(any_session_tz, [(RUN_A, "page-1.json", body)]))

    expected = _expected_prices(any_session_tz, body, RUN_A)
    assert expected.count() == periods
    assertDataFrameEqual(prices, expected)
    assert quarantine.count() == 0


def test_negative_prices_keep_all_decimals(spark: SparkSession) -> None:
    body = _read_fixture("rce-pln_2026-04-05.json")

    prices, _ = split_energy_price(_bronze(spark, [(RUN_A, "page-1.json", body)]))

    lowest = prices.agg(sf.min("price_pln_per_mwh")).first()
    assert lowest is not None
    assert str(lowest[0]) == "-761.26000"


def test_trailing_zeros_beyond_scale_parse_without_rounding(any_session_tz: SparkSession) -> None:
    # Ingestion accepts this value (#63), so silver must keep it exactly.
    body = _set_field(_read_fixture(OCTOBER_15), "rce_pln", "1.1234500", row_index=0)
    validate_rows(decode_json(body.encode("utf-8"), "PSE"), RcePlnRow)

    prices, quarantine = split_energy_price(_bronze(any_session_tz, [(RUN_A, "page-1.json", body)]))

    first_end = datetime(2026, 10, 14, 22, 15, tzinfo=UTC)
    first_end_micros = (first_end - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)
    first = prices.where(sf.unix_micros("period_end_utc") == first_end_micros).collect()
    assert [row["price_pln_per_mwh"] for row in first] == [Decimal("1.12345")]
    assert str(first[0]["price_pln_per_mwh"]) == "1.12345"
    assert prices.count() == 96
    assert quarantine.count() == 0


@pytest.mark.parametrize(
    ("publication_ts_utc", "expected"),
    [
        ("2026-10-14 11:43:14.1", datetime(2026, 10, 14, 11, 43, 14, 100000, tzinfo=UTC)),
        ("2026-10-14 11:43:14.123456", datetime(2026, 10, 14, 11, 43, 14, 123456, tzinfo=UTC)),
    ],
)
def test_publication_accepts_1_to_6_fraction_digits(
    any_session_tz: SparkSession, publication_ts_utc: str, expected: datetime
) -> None:
    body = _set_field(_read_fixture(OCTOBER_15), "publication_ts_utc", publication_ts_utc)

    prices, _ = split_energy_price(_bronze(any_session_tz, [(RUN_A, "page-1.json", body)]))

    actual = prices.select(sf.unix_micros("publication_ts_utc")).distinct().collect()
    expected_micros = (expected - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)
    assert [row[0] for row in actual] == [expected_micros]


@pytest.mark.parametrize(
    ("business_date", "periods"),
    [(date(2026, 3, 29), 92), (date(2026, 10, 15), 96), (date(2026, 10, 25), 100)],
)
def test_count_expected_periods_on_dst_and_normal_days(
    any_session_tz: SparkSession, business_date: date, periods: int
) -> None:
    days = any_session_tz.createDataFrame([(business_date,)], "business_date date")

    row = days.select(count_expected_periods(sf.col("business_date"))).first()

    assert row is not None
    assert row[0] == periods


def test_count_expected_periods_matches_timeutils(any_session_tz: SparkSession) -> None:
    first, last = date(2024, 6, 1), date(2027, 12, 31)
    days = any_session_tz.createDataFrame(
        [(first + timedelta(days=n),) for n in range((last - first).days + 1)],
        "business_date date",
    )

    actual = days.select("business_date", count_expected_periods(sf.col("business_date")))

    expected = any_session_tz.createDataFrame(
        [(day, timeutils.count_expected_periods(day)) for (day,) in days.collect()],
        "business_date date, periods int",
    )
    assertDataFrameEqual(actual, expected, ignoreColumnName=True)


def test_paged_run_gives_both_business_dates(spark: SparkSession) -> None:
    # Page 1 ends four periods into 2026-10-15, so a page boundary does not follow business_date.
    bronze = _bronze(
        spark,
        [
            (RUN_A, "page-1.json", _read_fixture("rce-pln_2026-10-14_2026-10-15_page1.json")),
            (RUN_A, "page-2.json", _read_fixture("rce-pln_2026-10-14_2026-10-15_page2.json")),
        ],
    )

    prices, quarantine = split_energy_price(bronze)

    counts = prices.groupBy("business_date").count()
    expected = spark.createDataFrame(
        [(date(2026, 10, 14), 96), (date(2026, 10, 15), 96)], "business_date date, count long"
    )
    assertDataFrameEqual(counts, expected)
    assert quarantine.count() == 0


def test_input_order_does_not_change_the_result(spark: SparkSession) -> None:
    pages = [
        (RUN_A, "page-1.json", _read_fixture(OCTOBER_15)),
        (RUN_A, "page-2.json", _read_fixture("rce-pln_2026-03-29.json")),
        (RUN_B, "page-1.json", _read_fixture("rce-pln_2026-10-25.json")),
    ]
    shuffled = [(run, name, _modify_rows(body, "reverse")) for run, name, body in reversed(pages)]

    prices, quarantine = split_energy_price(_bronze(spark, pages))
    prices_shuffled, quarantine_shuffled = split_energy_price(
        _bronze(spark, shuffled).repartition(3)
    )

    assertDataFrameEqual(prices_shuffled, prices)
    assertDataFrameEqual(quarantine_shuffled, quarantine)


def test_same_publication_is_decided_by_run_id(spark: SparkSession) -> None:
    body = _read_fixture(OCTOBER_15)
    bronze = _bronze(spark, [(RUN_B, "page-1.json", body), (RUN_A, "page-1.json", body)])

    prices, _ = split_energy_price(bronze)

    assertDataFrameEqual(prices, _expected_prices(spark, body, RUN_B))


def test_later_publication_wins_over_larger_run_id(spark: SparkSession) -> None:
    original = _read_fixture(OCTOBER_15)
    republished = _set_field(
        _set_field(original, "publication_ts_utc", "2026-10-14 15:00:00.000"),
        "rce_pln",
        "123.45000",
        row_index=0,
    )
    bronze = _bronze(spark, [(RUN_B, "page-1.json", original), (RUN_A, "page-1.json", republished)])

    prices, _ = split_energy_price(bronze)

    assertDataFrameEqual(prices, _expected_prices(spark, republished, RUN_A))


def test_run_is_ranked_by_its_latest_publication(spark: SparkSession) -> None:
    # Run A's pages carry 10:00 and 11:43; run B's single page 11:00 sits between them.
    page = _load_page(_read_fixture(OCTOBER_15))
    first_half = _dump_page({"value": page["value"][:48]})
    second_half = _dump_page({"value": page["value"][48:]})
    bronze = _bronze(
        spark,
        [
            (
                RUN_A,
                "page-1.json",
                _set_field(first_half, "publication_ts_utc", "2026-10-14 10:00:00.000"),
            ),
            (RUN_A, "page-2.json", second_half),
            (
                RUN_B,
                "page-1.json",
                _set_field(
                    _read_fixture(OCTOBER_15), "publication_ts_utc", "2026-10-14 11:00:00.000"
                ),
            ),
        ],
    )

    prices, quarantine = split_energy_price(bronze)

    runs = prices.groupBy("source_run_id").count()
    assertDataFrameEqual(
        runs, spark.createDataFrame([(RUN_A, 96)], "source_run_id string, count long")
    )
    assert quarantine.count() == 0


def test_older_run_does_not_change_the_result(spark: SparkSession) -> None:
    latest = _read_fixture(OCTOBER_15)
    older = _set_field(
        _set_field(latest, "publication_ts_utc", "2026-10-13 09:00:00.000"), "rce_pln", "1.00000"
    )

    prices_latest, _ = split_energy_price(_bronze(spark, [(RUN_A, "page-1.json", latest)]))
    prices_both, _ = split_energy_price(
        _bronze(spark, [(RUN_A, "page-1.json", latest), (RUN_B, "page-1.json", older)])
    )

    assertDataFrameEqual(prices_both, prices_latest)


def test_applied_twice_gives_the_same_result(spark: SparkSession) -> None:
    bronze = _bronze(spark, [(RUN_A, "page-1.json", _read_fixture("rce-pln_2026-10-25.json"))])

    first, _ = split_energy_price(bronze)
    second, _ = split_energy_price(bronze)

    assertDataFrameEqual(second, first)


@pytest.mark.parametrize(
    ("change", "found", "distinct", "reason"),
    [
        ("drop_one", 95, 95, "period_count_mismatch"),
        ("duplicate_one", 97, 96, "duplicate_periods"),
    ],
)
def test_incomplete_day_goes_to_quarantine(
    spark: SparkSession, change: str, found: int, distinct: int, reason: str
) -> None:
    complete = _read_fixture("rce-pln_2026-03-29.json")
    broken = _modify_rows(_read_fixture(OCTOBER_15), change)
    bronze = _bronze(spark, [(RUN_A, "page-1.json", broken), (RUN_B, "page-1.json", complete)])

    prices, quarantine = split_energy_price(bronze)

    assertDataFrameEqual(prices, _expected_prices(spark, complete, RUN_B))
    expected = spark.createDataFrame(
        [_quarantine_row(date(2026, 10, 15), RUN_A, (96, found, distinct), reason)],
        ENERGY_PRICE_QUARANTINE_SCHEMA,
    )
    assertDataFrameEqual(quarantine, expected)


@pytest.mark.parametrize(
    "dtime_utc",
    [
        "2026-10-15 22:15:00",  # the first period of the next day
        "2026-10-15 10:07:00",  # inside the day, but not on the 15-minute grid
    ],
)
def test_period_outside_the_day_goes_to_quarantine(spark: SparkSession, dtime_utc: str) -> None:
    body = _set_field(_read_fixture(OCTOBER_15), "dtime_utc", dtime_utc, row_index=40)

    prices, quarantine = split_energy_price(_bronze(spark, [(RUN_A, "page-1.json", body)]))

    assert prices.count() == 0
    expected = spark.createDataFrame(
        [_quarantine_row(date(2026, 10, 15), RUN_A, (96, 96, 96), "period_outside_business_date")],
        ENERGY_PRICE_QUARANTINE_SCHEMA,
    )
    assertDataFrameEqual(quarantine, expected)


def test_incomplete_latest_run_is_not_replaced_by_an_older_one(spark: SparkSession) -> None:
    older = _read_fixture(OCTOBER_15)
    latest = _modify_rows(
        _set_field(older, "publication_ts_utc", "2026-10-14 15:00:00.000"), "drop_one"
    )
    bronze = _bronze(spark, [(RUN_A, "page-1.json", older), (RUN_B, "page-1.json", latest)])

    prices, quarantine = split_energy_price(bronze)

    assert prices.count() == 0
    expected = spark.createDataFrame(
        [_quarantine_row(date(2026, 10, 15), RUN_B, (96, 95, 95), "period_count_mismatch")],
        ENERGY_PRICE_QUARANTINE_SCHEMA,
    )
    assertDataFrameEqual(quarantine, expected)


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("rce_pln", "null", "rce_pln"),
        ("dtime_utc", "2026-10-15T00:15:00", "dtime_utc"),
        ("business_date", "15.10.2026", "business_date"),
        ("publication_ts_utc", "2026-10-14 11:43:14", "publication_ts_utc"),
        ("publication_ts_utc", "2026-10-14 11:43:14.1234567", "publication_ts_utc"),
    ],
)
def test_missing_or_invalid_field_fails(
    spark: SparkSession, field: str, value: str, message: str
) -> None:
    body = _set_field(_read_fixture(OCTOBER_15), field, value, row_index=3)
    prices, _ = split_energy_price(_bronze(spark, [(RUN_A, "page-1.json", body)]))

    with pytest.raises(RAISED, match=message):
        prices.collect()


def test_absent_rce_pln_fails(spark: SparkSession) -> None:
    page = _load_page(_read_fixture(OCTOBER_15))
    del page["value"][3]["rce_pln"]
    prices, _ = split_energy_price(_bronze(spark, [(RUN_A, "page-1.json", _dump_page(page))]))

    with pytest.raises(RAISED, match="rce_pln"):
        prices.collect()


@pytest.mark.parametrize("body", ['{"value":[]}', "{}"])
def test_page_without_rows_fails(spark: SparkSession, body: str) -> None:
    # An empty run would otherwise vanish and let an older run win.
    prices, _ = split_energy_price(_bronze(spark, [(RUN_A, "page-1.json", body)]))

    with pytest.raises(RAISED, match=re.escape("page-1.json")):
        prices.collect()


@pytest.mark.parametrize(
    "change",
    [
        lambda body: body[:-10],  # truncated
        lambda body: body.replace('"rce_pln":816.59000', '"rce_pln":true', 1),  # changed type
    ],
)
def test_malformed_page_fails(spark: SparkSession, change: Callable[[str], str]) -> None:
    body = change(_read_fixture(OCTOBER_15))
    assert body != _read_fixture(OCTOBER_15)
    prices, _ = split_energy_price(_bronze(spark, [(RUN_A, "page-1.json", body)]))

    with pytest.raises(Py4JJavaError, match="MALFORMED_RECORD_IN_PARSING"):
        prices.collect()
