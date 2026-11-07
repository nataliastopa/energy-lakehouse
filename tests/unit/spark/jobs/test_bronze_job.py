import logging
import shutil
import zipfile
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from energy_lakehouse.spark.bronze import build_bronze_rows
from energy_lakehouse.spark.jobs.bronze_job import (
    BronzeJobArgs,
    build_create_table_sql,
    build_table_name,
    main,
    parse_args,
    read_archive_run,
    read_raw_files,
)

PSE_FIXTURES = Path(__file__).parents[3] / "fixtures" / "pse"
ARCHIVE_FIXTURE = (
    Path(__file__).parents[3] / "fixtures" / "imgw" / "terminowe-synop-2025-295_2026-11-03.zip"
)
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


def _argv(source: str, report: str, from_date: str, to_date: str) -> list[str]:
    # The bundle passes every job parameter, with "" for one that was not given.
    return [
        "--environment",
        "dev",
        "--source",
        source,
        "--report",
        report,
        "--from-date",
        from_date,
        "--to-date",
        to_date,
    ]


@pytest.mark.parametrize(
    ("source", "report", "from_date", "to_date"),
    [
        ("pse", "his-wlk-cal", date(2026, 11, 1), date(2026, 11, 5)),
        ("imgw", "synop", date(2026, 11, 6), date(2026, 11, 7)),
        ("imgw", "synop_archive", None, None),
    ],
)
def test_parse_args_accepts_each_pair(
    source: str, report: str, from_date: date | None, to_date: date | None
) -> None:
    argv = _argv(source, report, str(from_date or ""), str(to_date or ""))

    assert parse_args(argv) == BronzeJobArgs(
        environment="dev", source=source, report=report, from_date=from_date, to_date=to_date
    )


def test_parse_args_accepts_synop_archive_without_date_options() -> None:
    args = parse_args(["--environment", "dev", "--source", "imgw", "--report", "synop_archive"])

    assert (args.from_date, args.to_date) == (None, None)


@pytest.mark.parametrize(
    "argv",
    [
        pytest.param(_with("--environment", "test"), id="unknown-environment"),
        pytest.param(_with("--source", "imgw"), id="pse-report-with-imgw"),
        pytest.param(_argv("pse", "synop", "2026-11-06", "2026-11-07"), id="imgw-report-with-pse"),
        pytest.param(_with("--report", "pdgsz"), id="unknown-report"),
        pytest.param(_with("--from-date", "2026-11-31"), id="invalid-date"),
        pytest.param(_with("--to-date", "05.11.2026"), id="not-iso-date"),
        pytest.param(_with("--from-date", "2026-11-06"), id="reversed-range"),
        pytest.param(VALID[:-2], id="missing-to-date"),
        pytest.param(_with("--from-date", ""), id="empty-from-date"),
        pytest.param(_argv("imgw", "synop", "2026-11-06", ""), id="synop-empty-to-date"),
        pytest.param(_argv("imgw", "synop", "2026-11-07", "2026-11-06"), id="synop-reversed"),
        pytest.param(_argv("imgw", "synop_archive", "2026-11-06", ""), id="archive-from-date"),
        pytest.param(_argv("imgw", "synop_archive", "", "2026-11-06"), id="archive-to-date"),
    ],
)
def test_parse_args_rejects(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        parse_args(argv)

    assert exc_info.value.code == 2


@pytest.mark.parametrize(
    ("environment", "source", "report", "expected"),
    [
        ("dev", "pse", "rce-pln", "workspace.dev_bronze.pse_rce_pln"),
        ("prod", "pse", "his-wlk-cal", "workspace.prod_bronze.pse_his_wlk_cal"),
        ("dev", "imgw", "synop", "workspace.dev_bronze.imgw_synop"),
        ("prod", "imgw", "synop_archive", "workspace.prod_bronze.imgw_synop_archive"),
    ],
)
def test_build_table_name(environment: str, source: str, report: str, expected: str) -> None:
    argv = (
        _argv(source, report, "", "")
        if report == "synop_archive"
        else _argv(source, report, "2026-11-01", "2026-11-05")
    )
    argv[argv.index("--environment") + 1] = environment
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


@pytest.mark.parametrize(
    "argv",
    [
        pytest.param(VALID, id="pse"),
        pytest.param(_argv("imgw", "synop", "2026-11-06", "2026-11-07"), id="synop"),
        pytest.param(_argv("imgw", "synop_archive", "", ""), id="synop-archive"),
    ],
)
def test_main_without_complete_runs_warns_and_succeeds(
    argv: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    # No /Volumes locally, so the listing finds nothing and the job must not start Spark.
    with caplog.at_level(logging.WARNING):
        assert main(argv) == 0

    assert "no complete runs" in caplog.text


def test_read_archive_run_gives_one_bronze_row_per_csv_member(
    spark: SparkSession, tmp_path: Path
) -> None:
    version = "file=2025_295_s/last_modified=20260217T075242Z/sha256=" + "ab" * 32
    run_dir = tmp_path / "imgw" / "synop_archive" / version / RUN_ID
    run_dir.mkdir(parents=True)
    shutil.copyfile(ARCHIVE_FIXTURE, run_dir / "2025_295_s.zip")
    (run_dir / "_SUCCESS").touch()
    with zipfile.ZipFile(ARCHIVE_FIXTURE) as archive:
        body = archive.read("s_t_295_2025.csv").decode("cp1250")
    ingested_at = datetime(2026, 11, 7, 12, tzinfo=UTC)

    files = read_archive_run(spark, str(run_dir))
    rows = build_bronze_rows(files, "imgw", "synop_archive", ingested_at).collect()

    assert [(r.raw_partition, r.run_id, r.file_name) for r in rows] == [
        (version, RUN_ID.removeprefix("run_id="), "s_t_295_2025.csv")
    ]
    assert rows[0].body == body
