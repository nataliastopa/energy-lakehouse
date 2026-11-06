import argparse
import functools
import logging
import operator
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from energy_lakehouse.raw_layout import CATALOG, Environment, build_landing_dir
from energy_lakehouse.spark.bronze import build_bronze_rows
from energy_lakehouse.spark.jobs.raw_runs import list_complete_run_files
from energy_lakehouse.spark.schemas import BRONZE_KEY, BRONZE_SCHEMA, RAW_TEXT_SCHEMA

logger = logging.getLogger(__name__)

ENVIRONMENTS: tuple[Environment, ...] = ("dev", "prod")
# One table per source and report (ADR 0012).
TABLES: dict[tuple[str, str], str] = {
    ("pse", "rce-pln"): "pse_rce_pln",
    ("pse", "his-wlk-cal"): "pse_his_wlk_cal",
}
_INCOMING = "incoming"


@dataclass(frozen=True)
class BronzeJobArgs:
    environment: Environment
    source: str
    report: str
    from_date: date
    to_date: date


def parse_args(argv: Sequence[str] | None = None) -> BronzeJobArgs:
    parser = argparse.ArgumentParser(description="Load complete raw runs into bronze (ADR 0012).")
    parser.add_argument("--environment", required=True, choices=ENVIRONMENTS)
    parser.add_argument("--source", required=True, choices=sorted({s for s, _ in TABLES}))
    parser.add_argument("--report", required=True, choices=sorted({r for _, r in TABLES}))
    # Business dates, both ends included.
    parser.add_argument("--from-date", required=True, type=date.fromisoformat)
    parser.add_argument("--to-date", required=True, type=date.fromisoformat)
    namespace = parser.parse_args(argv)
    args = BronzeJobArgs(
        environment=namespace.environment,
        source=namespace.source,
        report=namespace.report,
        from_date=namespace.from_date,
        to_date=namespace.to_date,
    )
    if args.from_date > args.to_date:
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


def merge_new_rows(rows: DataFrame, table: str) -> None:
    # A run already in bronze is never updated, so a rerun leaves the table unchanged.
    condition = functools.reduce(
        operator.and_,
        [F.col(f"{table}.{key}") == F.col(f"{_INCOMING}.{key}") for key in BRONZE_KEY],
    )
    rows.alias(_INCOMING).mergeInto(table, condition).whenNotMatched().insertAll().merge()


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    ingested_at_utc = datetime.now(UTC)
    report_dir = f"{build_landing_dir(args.environment)}/{args.source}/{args.report}"
    paths = list_complete_run_files(report_dir, args.from_date, args.to_date)
    partition = f"{args.from_date}..{args.to_date}"
    if not paths:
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
    files = read_raw_files(spark, paths)
    merge_new_rows(build_bronze_rows(files, args.source, args.report, ingested_at_utc), table)
    rows_after = spark.table(table).count()
    logger.info(
        "merged %d files into %s: %d new rows, %d total (source=%s report=%s partition=%s)",
        len(paths),
        table,
        rows_after - rows_before,
        rows_after,
        args.source,
        args.report,
        partition,
    )
    return 0
