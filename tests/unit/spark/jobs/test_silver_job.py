from collections.abc import Iterator
from datetime import UTC, date, datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.testing import assertDataFrameEqual

from energy_lakehouse.spark.jobs.silver_job import (
    SilverJobArgs,
    build_create_table_sql,
    build_table_names,
    parse_args,
    read_bronze_pages,
)
from energy_lakehouse.spark.schemas import (
    BRONZE_SCHEMA,
    ENERGY_PRICE_SCHEMA,
    GRID_GENERATION_SCHEMA,
)

VALID = ["--environment", "dev", "--from-date", "2026-11-01", "--to-date", "2026-11-05"]
INGESTED_AT = datetime(2026, 11, 7, 12, 0, 5, tzinfo=UTC)
RUN_ID = "0f8b2c4e-5d6a-4b7c-8d9e-0a1b2c3d4e5f"
BRONZE_VIEW = "bronze_rce_pln"


def test_parse_args() -> None:
    assert parse_args(VALID) == SilverJobArgs(
        environment="dev", from_date=date(2026, 11, 1), to_date=date(2026, 11, 5)
    )


def test_parse_args_accepts_a_single_day() -> None:
    args = parse_args(
        ["--environment", "prod", "--from-date", "2026-11-05", "--to-date", "2026-11-05"]
    )

    assert args.from_date == args.to_date == date(2026, 11, 5)


@pytest.mark.parametrize(
    "argv",
    [
        ["--environment", "dev", "--from-date", "2026-11-01"],
        ["--environment", "dev", "--from-date", "", "--to-date", "2026-11-05"],
        ["--environment", "test", "--from-date", "2026-11-01", "--to-date", "2026-11-05"],
        ["--environment", "dev", "--from-date", "2026-11-06", "--to-date", "2026-11-05"],
    ],
    ids=["missing to-date", "empty from-date", "unknown environment", "from after to"],
)
def test_parse_args_rejects(argv: list[str]) -> None:
    with pytest.raises(SystemExit):
        parse_args(argv)


def test_build_table_names() -> None:
    names = build_table_names(parse_args(VALID))

    assert names.bronze == "workspace.dev_bronze.pse_rce_pln"
    assert names.silver == "workspace.dev_silver.energy_price"
    assert names.quarantine == "workspace.dev_silver.energy_price_quarantine"


def test_parse_args_defaults_to_rce_pln() -> None:
    # The bundle job and the transform trigger predate --report and must keep loading rce-pln.
    assert parse_args(VALID).report == "rce-pln"


def test_parse_args_accepts_his_wlk_cal() -> None:
    assert parse_args([*VALID, "--report", "his-wlk-cal"]).report == "his-wlk-cal"


@pytest.mark.parametrize("report", ["synop", "", "rce_pln"])
def test_parse_args_rejects_unknown_report(report: str) -> None:
    with pytest.raises(SystemExit):
        parse_args([*VALID, "--report", report])


def test_build_table_names_for_his_wlk_cal() -> None:
    names = build_table_names(parse_args([*VALID, "--report", "his-wlk-cal"]))

    assert names.bronze == "workspace.dev_bronze.pse_his_wlk_cal"
    assert names.silver == "workspace.dev_silver.grid_generation"
    assert names.quarantine == "workspace.dev_silver.grid_generation_quarantine"


def test_build_create_table_sql_for_grid_generation(spark: SparkSession) -> None:
    sql = build_create_table_sql("workspace.dev_silver.grid_generation", GRID_GENERATION_SCHEMA)

    for column in ("pv_generation_mw", "wind_generation_mw", "demand_mw"):
        assert f"{column} DECIMAL(12,5) NOT NULL" in sql


def test_build_create_table_sql(spark: SparkSession) -> None:
    sql = build_create_table_sql("workspace.dev_silver.energy_price", ENERGY_PRICE_SCHEMA)

    assert sql.startswith("create table if not exists workspace.dev_silver.energy_price (")
    assert "price_pln_per_mwh DECIMAL(12,5) NOT NULL" in sql


@pytest.fixture
def bronze_view(spark: SparkSession) -> Iterator[str]:
    rows = [
        ("pse", "rce-pln", f"business_date={day}", RUN_ID, "page-1.json", day, INGESTED_AT)
        for day in ("2026-10-31", "2026-11-01", "2026-11-05", "2026-11-06")
    ]
    spark.createDataFrame(rows, BRONZE_SCHEMA).createOrReplaceTempView(BRONZE_VIEW)
    yield BRONZE_VIEW
    spark.catalog.dropTempView(BRONZE_VIEW)


def test_read_bronze_pages_keeps_both_ends_of_the_range(
    spark: SparkSession, bronze_view: str
) -> None:
    pages = read_bronze_pages(spark, bronze_view, date(2026, 11, 1), date(2026, 11, 5))

    expected = spark.createDataFrame([("2026-11-01",), ("2026-11-05",)], "body string")
    assertDataFrameEqual(pages.select("body"), expected)
