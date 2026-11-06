import logging
from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from energy_lakehouse.spark.jobs.bronze_job import (
    BronzeJobArgs,
    build_create_table_sql,
    build_table_name,
    main,
    parse_args,
    read_raw_files,
)

PSE_FIXTURES = Path(__file__).parents[3] / "fixtures" / "pse"
RUN_ID = "run_id=0f8b2c4e-5d6a-4b7c-8d9e-0a1b2c3d4e5f"
VALID = [
    "--environment",
    "dev",
    "--source",
    "pse",
    "--report",
    "rce-pln",
    "--from-date",
    "2026-11-01",
    "--to-date",
    "2026-11-05",
]


def _with(option: str, value: str) -> list[str]:
    argv = list(VALID)
    argv[argv.index(option) + 1] = value
    return argv


def test_parse_args() -> None:
    assert parse_args(VALID) == BronzeJobArgs(
        environment="dev",
        source="pse",
        report="rce-pln",
        from_date=date(2026, 11, 1),
        to_date=date(2026, 11, 5),
    )


def test_parse_args_accepts_prod_and_a_one_day_range() -> None:
    argv = _with("--environment", "prod")
    argv = [*argv[:-1], "2026-11-01"]

    args = parse_args(argv)

    assert (args.environment, args.from_date, args.to_date) == (
        "prod",
        date(2026, 11, 1),
        date(2026, 11, 1),
    )


@pytest.mark.parametrize(
    "argv",
    [
        pytest.param(_with("--environment", "test"), id="unknown-environment"),
        pytest.param(_with("--source", "imgw"), id="unknown-source"),
        pytest.param(_with("--report", "pdgsz"), id="unknown-report"),
        pytest.param(_with("--from-date", "2026-11-31"), id="invalid-date"),
        pytest.param(_with("--to-date", "05.11.2026"), id="not-iso-date"),
        pytest.param(_with("--from-date", "2026-11-06"), id="reversed-range"),
        pytest.param(VALID[:-2], id="missing-to-date"),
    ],
)
def test_parse_args_rejects(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        parse_args(argv)

    assert exc_info.value.code == 2


@pytest.mark.parametrize(
    ("environment", "report", "expected"),
    [
        ("dev", "rce-pln", "workspace.dev_bronze.pse_rce_pln"),
        ("prod", "his-wlk-cal", "workspace.prod_bronze.pse_his_wlk_cal"),
    ],
)
def test_build_table_name(environment: str, report: str, expected: str) -> None:
    argv = _with("--environment", environment)
    argv[argv.index("--report") + 1] = report
    args = parse_args(argv)

    assert build_table_name(args) == expected


def test_create_table_sql_keeps_not_null_from_the_schema(spark: SparkSession) -> None:
    sql = build_create_table_sql("workspace.dev_bronze.pse_rce_pln")

    assert sql == (
        "create table if not exists workspace.dev_bronze.pse_rce_pln ("
        "source STRING NOT NULL,report STRING NOT NULL,raw_partition STRING NOT NULL,"
        "run_id STRING NOT NULL,file_name STRING NOT NULL,body STRING NOT NULL,"
        "ingested_at_utc TIMESTAMP NOT NULL)"
    )


def test_read_raw_files_keeps_each_body_exactly_as_stored(
    spark: SparkSession, tmp_path: Path
) -> None:
    run_dir = tmp_path / "pse" / "rce-pln" / "business_date=2026-10-15" / RUN_ID
    run_dir.mkdir(parents=True)
    body = (PSE_FIXTURES / "rce-pln_2026-10-15.json").read_bytes()
    page = run_dir / "page-1.json"
    page.write_bytes(body)

    rows = read_raw_files(spark, (str(page),)).collect()

    assert len(rows) == 1
    assert rows[0]["body"] == body.decode("utf-8")
    expected_tail = f"/pse/rce-pln/business_date=2026-10-15/{RUN_ID}/page-1.json"
    assert rows[0]["file_path"].endswith(expected_tail)


def test_main_without_complete_runs_warns_and_succeeds(caplog: pytest.LogCaptureFixture) -> None:
    # No /Volumes locally, so the listing finds nothing and the job must not start Spark.
    with caplog.at_level(logging.WARNING):
        assert main(VALID) == 0

    assert "no complete runs" in caplog.text
