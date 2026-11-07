import argparse
import functools
import logging
import operator
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from energy_lakehouse.raw_layout import CATALOG, Environment, build_landing_dir
from energy_lakehouse.spark.bronze import build_bronze_rows
from energy_lakehouse.spark.jobs.archive_zip import read_csv_members
from energy_lakehouse.spark.jobs.raw_runs import (
    list_complete_archive_runs,
    list_complete_run_files,
    list_complete_synop_run_files,
)
from energy_lakehouse.spark.schemas import (
    BRONZE_KEY,
    BRONZE_SCHEMA,
    RAW_FILE_SCHEMA,
    RAW_TEXT_SCHEMA,
)

logger = logging.getLogger(__name__)

ENVIRONMENTS: tuple[Environment, ...] = ("dev", "prod")
# One table per source and report (ADR 0012).
TABLES: dict[tuple[str, str], str] = {
    ("pse", "rce-pln"): "pse_rce_pln",
    ("pse", "his-wlk-cal"): "pse_his_wlk_cal",
    ("imgw", "synop"): "imgw_synop",
    ("imgw", "synop_archive"): "imgw_synop_archive",
}
# Versions are listed whole, without a date range (ADR 0012).
UNDATED_REPORTS = frozenset({("imgw", "synop_archive")})
_INCOMING = "incoming"


@dataclass(frozen=True)
class BronzeJobArgs:
    environment: Environment
    source: str
    report: str
    from_date: date | None
    to_date: date | None


def _parse_optional_date(value: str) -> date | None:
    # The bundle passes every job parameter; an empty one means it was not given.
    return date.fromisoformat(value) if value else None


def parse_args(argv: Sequence[str] | None = None) -> BronzeJobArgs:
    parser = argparse.ArgumentParser(description="Load complete raw runs into bronze (ADR 0012).")
    parser.add_argument("--environment", required=True, choices=ENVIRONMENTS)
    parser.add_argument("--source", required=True)
    parser.add_argument("--report", required=True)
    # Business dates for PSE, UTC days for IMGW synop; both ends included.
    parser.add_argument("--from-date", type=_parse_optional_date)
    parser.add_argument("--to-date", type=_parse_optional_date)
    namespace = parser.parse_args(argv)
    args = BronzeJobArgs(
        environment=namespace.environment,
        source=namespace.source,
        report=namespace.report,
        from_date=namespace.from_date,
        to_date=namespace.to_date,
    )
    pair = (args.source, args.report)
    if pair not in TABLES:
        valid = ", ".join(f"{s}/{r}" for s, r in TABLES)
        parser.error(f"unknown source/report {args.source}/{args.report}, expected one of {valid}")
    if pair in UNDATED_REPORTS:
        if args.from_date is not None or args.to_date is not None:
            parser.error(f"{args.source}/{args.report} takes no --from-date or --to-date")
    elif args.from_date is None or args.to_date is None:
        parser.error(f"{args.source}/{args.report} requires --from-date and --to-date")
    elif args.from_date > args.to_date:
        parser.error(f"--from-date {args.from_date} is after --to-date {args.to_date}")
    return args


def build_table_name(args: BronzeJobArgs) -> str:
    return f"{CATALOG}.{args.environment}_bronze.{TABLES[(args.source, args.report)]}"


def build_create_table_sql(table: str) -> str:
    # Needs an active session: toDDL is resolved by Spark, also over Spark Connect.
    return f"create table if not exists {table} ({BRONZE_SCHEMA.toDDL()})"


def read_raw_files(spark: SparkSession, paths: Sequence[str]) -> DataFrame:
    # wholetext gives one row per file, with the body exactly as stored (ADR 0012).
    return (
        spark.read.schema(RAW_TEXT_SCHEMA)
        .text(list(paths), wholetext=True)
        .select(F.col("_metadata.file_path").alias("file_path"), F.col("value").alias("body"))
    )


def read_archive_run(spark: SparkSession, run_dir: str) -> DataFrame:
    # Spark cannot read zip, so the driver unzips and decodes (ADR 0012).
    members = [asdict(member) for member in read_csv_members(run_dir)]
    return spark.createDataFrame(members, RAW_FILE_SCHEMA)


def merge_new_rows(rows: DataFrame, table: str) -> None:
    # A run already in bronze is never updated, so a rerun leaves the table unchanged.
    condition = functools.reduce(
        operator.and_,
        [F.col(f"{table}.{key}") == F.col(f"{_INCOMING}.{key}") for key in BRONZE_KEY],
    )
    rows.alias(_INCOMING).mergeInto(table, condition).whenNotMatched().insertAll().merge()


def _list_inputs(args: BronzeJobArgs, report_dir: str) -> tuple[str, ...]:
    if (args.source, args.report) in UNDATED_REPORTS:
        return list_complete_archive_runs(report_dir)
    if args.from_date is None or args.to_date is None:
        msg = f"{args.source}/{args.report} requires from_date and to_date"
        raise ValueError(msg)
    if args.source == "imgw":
        return list_complete_synop_run_files(report_dir, args.from_date, args.to_date)
    return list_complete_run_files(report_dir, args.from_date, args.to_date)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    ingested_at_utc = datetime.now(UTC)
    report_dir = f"{build_landing_dir(args.environment)}/{args.source}/{args.report}"
    inputs = _list_inputs(args, report_dir)
    partition = "all" if args.from_date is None else f"{args.from_date}..{args.to_date}"
    if not inputs:
        logger.warning(
            "no complete runs in %s (source=%s report=%s partition=%s)",
            report_dir,
            args.source,
            args.report,
            partition,
        )
        return 0

    spark = SparkSession.builder.getOrCreate()
    table = build_table_name(args)
    spark.sql(build_create_table_sql(table))
    rows_before = spark.table(table).count()
    if (args.source, args.report) in UNDATED_REPORTS:
        # One MERGE per run keeps one archive version at a time in driver memory.
        for run_dir in inputs:
            files = read_archive_run(spark, run_dir)
            merge_new_rows(
                build_bronze_rows(files, args.source, args.report, ingested_at_utc), table
            )
    else:
        files = read_raw_files(spark, inputs)
        merge_new_rows(build_bronze_rows(files, args.source, args.report, ingested_at_utc), table)
    rows_after = spark.table(table).count()
    logger.info(
        "merged %d inputs into %s: %d new rows, %d total (source=%s report=%s partition=%s)",
        len(inputs),
        table,
        rows_after - rows_before,
        rows_after,
        args.source,
        args.report,
        partition,
    )
    return 0
