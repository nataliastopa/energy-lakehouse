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
from energy_lakehouse.ingestion.pse.models import HisWlkCalRow
from energy_lakehouse.spark.schemas import (
    BRONZE_SCHEMA,
    GRID_GENERATION_QUARANTINE_SCHEMA,
    GRID_GENERATION_SCHEMA,
)
from energy_lakehouse.spark.silver.grid_generation import split_grid_generation

PSE_FIXTURES = Path(__file__).parents[3] / "fixtures" / "pse"
INGESTED_AT = datetime(2026, 11, 7, 12, 0, 5, tzinfo=UTC)
RUN_A = "1a1a1a1a-0000-4000-8000-000000000001"
RUN_B = "2b2b2b2b-0000-4000-8000-000000000002"
OCTOBER_15 = "his-wlk-cal_2026-10-15.json"
PUBLICATION_FORMAT = "%Y-%m-%d %H:%M:%S.%f"
POWER_FIELDS = ("pv", "wi", "demand")
# See test_energy_price: parallel raise_error failures surface through py4j.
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
            row[field] = _Number(value) if field in POWER_FIELDS else value
    return _dump_page(page)


def _bronze(spark: SparkSession, pages: list[tuple[str, str, str]]) -> DataFrame:
    # (run_id, file_name, body); the transformation does not read raw_partition.
    rows = [
        ("pse", "his-wlk-cal", "business_date=2026-10-15", run_id, file_name, body, INGESTED_AT)
        for run_id, file_name, body in pages
    ]
    return spark.createDataFrame(rows, BRONZE_SCHEMA)


def _expected_generation(spark: SparkSession, body: str, run_id: str) -> DataFrame:
    # Independent oracle: the ingestion contract and timeutils, not Spark.
    rows = validate_rows(decode_json(body.encode("utf-8"), "PSE"), HisWlkCalRow)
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
                row.pv,
                row.wi,
                row.demand,
                publication,
                run_id,
                INGESTED_AT,
            )
            for row in rows
        ],
        GRID_GENERATION_SCHEMA,
    )


def _quarantine_row(
    business_date: date, run_id: str, counts: tuple[int, int, int], reason: str
) -> tuple[date, str, datetime, int, int, int, str]:
    expected, found, distinct = counts
    return (business_date, run_id, INGESTED_AT, expected, found, distinct, reason)


def _micros(value: datetime) -> int:
    return (value - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)


@pytest.fixture(params=["UTC", "Europe/Warsaw"])
def any_session_tz(spark: SparkSession, request: pytest.FixtureRequest) -> Iterator[SparkSession]:
    # Parsing and the Warsaw calendar must not depend on the session time zone.
    spark.conf.set("spark.sql.session.timeZone", str(request.param))
    yield spark
    spark.conf.set("spark.sql.session.timeZone", "UTC")


@pytest.mark.parametrize(
    ("fixture", "periods"),
    [
        ("his-wlk-cal_2026-03-29.json", 92),
        ("his-wlk-cal_2026-04-05.json", 96),
        ("his-wlk-cal_2026-10-15.json", 96),
        ("his-wlk-cal_2026-10-25.json", 100),
    ],
)
def test_fixture_day_gives_every_period(
    any_session_tz: SparkSession, fixture: str, periods: int
) -> None:
    body = _read_fixture(fixture)

    generation, quarantine = split_grid_generation(
        _bronze(any_session_tz, [(RUN_A, "page-1.json", body)])
    )

    expected = _expected_generation(any_session_tz, body, RUN_A)
    assert expected.count() == periods
    assertDataFrameEqual(generation, expected)
    assert quarantine.count() == 0


def test_power_keeps_all_decimals(spark: SparkSession) -> None:
    body = _read_fixture(OCTOBER_15)

    generation, _ = split_grid_generation(_bronze(spark, [(RUN_A, "page-1.json", body)]))

    first_end = datetime(2026, 10, 14, 22, 15, tzinfo=UTC)
    (first,) = generation.where(sf.unix_micros("period_end_utc") == _micros(first_end)).collect()
    assert str(first["pv_generation_mw"]) == "0.00000"
    assert str(first["wind_generation_mw"]) == "4084.20300"
    assert str(first["demand_mw"]) == "16715.15200"


@pytest.mark.parametrize("field", POWER_FIELDS)
def test_trailing_zeros_beyond_scale_parse_without_rounding(
    any_session_tz: SparkSession, field: str
) -> None:
    # Ingestion accepts this value, so silver must keep it exactly.
    body = _set_field(_read_fixture(OCTOBER_15), field, "1.1234500", row_index=0)
    validate_rows(decode_json(body.encode("utf-8"), "PSE"), HisWlkCalRow)

    generation, quarantine = split_grid_generation(
        _bronze(any_session_tz, [(RUN_A, "page-1.json", body)])
    )

    assertDataFrameEqual(generation, _expected_generation(any_session_tz, body, RUN_A))
    assert quarantine.count() == 0


@pytest.mark.parametrize(
    ("publication_ts_utc", "expected"),
    [
        ("2026-10-16 00:52:06.1", datetime(2026, 10, 16, 0, 52, 6, 100000, tzinfo=UTC)),
        ("2026-10-16 00:52:06.123456", datetime(2026, 10, 16, 0, 52, 6, 123456, tzinfo=UTC)),
    ],
)
def test_publication_accepts_1_to_6_fraction_digits(
    any_session_tz: SparkSession, publication_ts_utc: str, expected: datetime
) -> None:
    body = _set_field(_read_fixture(OCTOBER_15), "publication_ts_utc", publication_ts_utc)

    generation, _ = split_grid_generation(_bronze(any_session_tz, [(RUN_A, "page-1.json", body)]))

    actual = generation.select(sf.unix_micros("publication_ts_utc")).distinct().collect()
    assert [row[0] for row in actual] == [_micros(expected)]


def test_input_order_does_not_change_the_result(spark: SparkSession) -> None:
    pages = [
        (RUN_A, "page-1.json", _read_fixture(OCTOBER_15)),
        (RUN_A, "page-2.json", _read_fixture("his-wlk-cal_2026-03-29.json")),
        (RUN_B, "page-1.json", _read_fixture("his-wlk-cal_2026-10-25.json")),
    ]
    shuffled = [(run, name, _modify_rows(body, "reverse")) for run, name, body in reversed(pages)]

    generation, quarantine = split_grid_generation(_bronze(spark, pages))
    generation_shuffled, quarantine_shuffled = split_grid_generation(
        _bronze(spark, shuffled).repartition(3)
    )

    assert generation.count() == 96 + 92 + 100
    assertDataFrameEqual(generation_shuffled, generation)
    assertDataFrameEqual(quarantine_shuffled, quarantine)


def test_same_publication_is_decided_by_run_id(spark: SparkSession) -> None:
    body = _read_fixture(OCTOBER_15)
    bronze = _bronze(spark, [(RUN_B, "page-1.json", body), (RUN_A, "page-1.json", body)])

    generation, _ = split_grid_generation(bronze)

    assertDataFrameEqual(generation, _expected_generation(spark, body, RUN_B))


def test_later_publication_wins_over_larger_run_id(spark: SparkSession) -> None:
    original = _read_fixture(OCTOBER_15)
    republished = _set_field(
        _set_field(original, "publication_ts_utc", "2026-10-16 06:00:00.000"),
        "demand",
        "17000.00000",
        row_index=0,
    )
    bronze = _bronze(spark, [(RUN_B, "page-1.json", original), (RUN_A, "page-1.json", republished)])

    generation, _ = split_grid_generation(bronze)

    assertDataFrameEqual(generation, _expected_generation(spark, republished, RUN_A))


def test_run_is_ranked_by_its_latest_publication(spark: SparkSession) -> None:
    # Run A's pages carry 00:00 and 00:52; run B's single page 00:30 sits between them.
    page = _load_page(_read_fixture(OCTOBER_15))
    first_half = _dump_page({"value": page["value"][:48]})
    second_half = _dump_page({"value": page["value"][48:]})
    bronze = _bronze(
        spark,
        [
            (
                RUN_A,
                "page-1.json",
                _set_field(first_half, "publication_ts_utc", "2026-10-16 00:00:00.000"),
            ),
            (RUN_A, "page-2.json", second_half),
            (
                RUN_B,
                "page-1.json",
                _set_field(
                    _read_fixture(OCTOBER_15), "publication_ts_utc", "2026-10-16 00:30:00.000"
                ),
            ),
        ],
    )

    generation, quarantine = split_grid_generation(bronze)

    runs = generation.groupBy("source_run_id").count()
    assertDataFrameEqual(
        runs, spark.createDataFrame([(RUN_A, 96)], "source_run_id string, count long")
    )
    assert quarantine.count() == 0


def test_older_run_does_not_change_the_result(spark: SparkSession) -> None:
    latest = _read_fixture(OCTOBER_15)
    older = _set_field(
        _set_field(latest, "publication_ts_utc", "2026-10-15 09:00:00.000"), "wi", "1.00000"
    )

    generation_latest, _ = split_grid_generation(_bronze(spark, [(RUN_A, "page-1.json", latest)]))
    generation_both, _ = split_grid_generation(
        _bronze(spark, [(RUN_A, "page-1.json", latest), (RUN_B, "page-1.json", older)])
    )

    assertDataFrameEqual(generation_both, generation_latest)


def test_applied_twice_gives_the_same_result(spark: SparkSession) -> None:
    bronze = _bronze(spark, [(RUN_A, "page-1.json", _read_fixture("his-wlk-cal_2026-10-25.json"))])

    first, _ = split_grid_generation(bronze)
    second, _ = split_grid_generation(bronze)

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
    complete = _read_fixture("his-wlk-cal_2026-03-29.json")
    broken = _modify_rows(_read_fixture(OCTOBER_15), change)
    bronze = _bronze(spark, [(RUN_A, "page-1.json", broken), (RUN_B, "page-1.json", complete)])

    generation, quarantine = split_grid_generation(bronze)

    assertDataFrameEqual(generation, _expected_generation(spark, complete, RUN_B))
    expected = spark.createDataFrame(
        [_quarantine_row(date(2026, 10, 15), RUN_A, (96, found, distinct), reason)],
        GRID_GENERATION_QUARANTINE_SCHEMA,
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

    generation, quarantine = split_grid_generation(_bronze(spark, [(RUN_A, "page-1.json", body)]))

    assert generation.count() == 0
    expected = spark.createDataFrame(
        [_quarantine_row(date(2026, 10, 15), RUN_A, (96, 96, 96), "period_outside_business_date")],
        GRID_GENERATION_QUARANTINE_SCHEMA,
    )
    assertDataFrameEqual(quarantine, expected)


def test_incomplete_latest_run_is_not_replaced_by_an_older_one(spark: SparkSession) -> None:
    older = _read_fixture(OCTOBER_15)
    latest = _modify_rows(
        _set_field(older, "publication_ts_utc", "2026-10-16 06:00:00.000"), "drop_one"
    )
    bronze = _bronze(spark, [(RUN_A, "page-1.json", older), (RUN_B, "page-1.json", latest)])

    generation, quarantine = split_grid_generation(bronze)

    assert generation.count() == 0
    expected = spark.createDataFrame(
        [_quarantine_row(date(2026, 10, 15), RUN_B, (96, 95, 95), "period_count_mismatch")],
        GRID_GENERATION_QUARANTINE_SCHEMA,
    )
    assertDataFrameEqual(quarantine, expected)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("pv", "null"),
        ("wi", "null"),
        ("demand", "null"),
        ("dtime_utc", "2026-10-15T00:15:00"),
        ("business_date", "15.10.2026"),
        ("publication_ts_utc", "2026-10-16 00:52:06"),
        ("publication_ts_utc", "2026-10-16 00:52:06.1234567"),
    ],
)
def test_missing_or_invalid_field_fails(spark: SparkSession, field: str, value: str) -> None:
    body = _set_field(_read_fixture(OCTOBER_15), field, value, row_index=3)
    generation, _ = split_grid_generation(_bronze(spark, [(RUN_A, "page-1.json", body)]))

    with pytest.raises(RAISED, match=f"PSE his-wlk-cal row has a missing or invalid {field}"):
        generation.collect()


@pytest.mark.parametrize("field", POWER_FIELDS)
def test_absent_power_field_fails(spark: SparkSession, field: str) -> None:
    page = _load_page(_read_fixture(OCTOBER_15))
    del page["value"][3][field]
    generation, _ = split_grid_generation(
        _bronze(spark, [(RUN_A, "page-1.json", _dump_page(page))])
    )

    with pytest.raises(RAISED, match=field):
        generation.collect()


@pytest.mark.parametrize("body", ['{"value":[]}', "{}"])
def test_page_without_rows_fails(spark: SparkSession, body: str) -> None:
    # An empty run would otherwise vanish and let an older run win.
    generation, _ = split_grid_generation(_bronze(spark, [(RUN_A, "page-1.json", body)]))

    with pytest.raises(RAISED, match=re.escape("page-1.json")):
        generation.collect()


@pytest.mark.parametrize(
    "change",
    [
        lambda body: body[:-10],  # truncated
        lambda body: body.replace('"demand":16715.15200', '"demand":true', 1),  # changed type
        # 8 integer digits do not fit decimal(12,5).
        lambda body: body.replace('"demand":16715.15200', '"demand":12345678.00000', 1),
    ],
    ids=["truncated", "changed-type", "over-precision"],
)
def test_malformed_page_fails(spark: SparkSession, change: Callable[[str], str]) -> None:
    body = change(_read_fixture(OCTOBER_15))
    assert body != _read_fixture(OCTOBER_15)
    generation, _ = split_grid_generation(_bronze(spark, [(RUN_A, "page-1.json", body)]))

    with pytest.raises(Py4JJavaError, match="MALFORMED_RECORD_IN_PARSING"):
        generation.collect()


def test_negative_power_is_kept(spark: SparkSession) -> None:
    # No sign rule: no PSE source says these fields cannot be negative.
    body = _set_field(_read_fixture(OCTOBER_15), "pv", "-0.50000", row_index=0)

    generation, quarantine = split_grid_generation(_bronze(spark, [(RUN_A, "page-1.json", body)]))

    lowest = generation.agg(sf.min("pv_generation_mw")).first()
    assert lowest is not None
    assert lowest[0] == Decimal("-0.50000")
    assert quarantine.count() == 0
