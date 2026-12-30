import argparse
import functools
import logging
import operator
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from energy_lakehouse.raw_layout import CATALOG, Environment
from energy_lakehouse.spark.jobs.bronze_job import ENVIRONMENTS, TABLES
from energy_lakehouse.spark.schemas import (
    BRONZE_SCHEMA,
    ENERGY_PRICE_KEY,
    ENERGY_PRICE_QUARANTINE_KEY,
    ENERGY_PRICE_QUARANTINE_SCHEMA,
    ENERGY_PRICE_SCHEMA,
    GRID_GENERATION_KEY,
    GRID_GENERATION_QUARANTINE_KEY,
    GRID_GENERATION_QUARANTINE_SCHEMA,
    GRID_GENERATION_SCHEMA,
    WEATHER_HOURLY_KEY,
    WEATHER_HOURLY_SCHEMA,
)
from energy_lakehouse.spark.silver.energy_price import split_energy_price
from energy_lakehouse.spark.silver.grid_generation import split_grid_generation
from energy_lakehouse.spark.silver.weather import (
    build_weather_hourly,
    select_archive_files,
    select_synop_hours,
)

logger = logging.getLogger(__name__)

_INCOMING = "incoming"
# Same default as the report parameter in resources/silver.yml, which always passes --report.
DEFAULT_REPORT = "rce-pln"


@dataclass(frozen=True)
class SilverReport:
    table: str
    schema: T.StructType
    key: tuple[str, ...]
    quarantine_schema: T.StructType
    quarantine_key: tuple[str, ...]
    # A matched row is updated only when one of these differs (ADR 0014, ADR 0018).
    compared_columns: tuple[str, ...]
    split: Callable[[DataFrame], tuple[DataFrame, DataFrame]]


REPORTS: dict[str, SilverReport] = {
    "rce-pln": SilverReport(
        table="energy_price",
        schema=ENERGY_PRICE_SCHEMA,
        key=ENERGY_PRICE_KEY,
        quarantine_schema=ENERGY_PRICE_QUARANTINE_SCHEMA,
        quarantine_key=ENERGY_PRICE_QUARANTINE_KEY,
        compared_columns=("price_pln_per_mwh", "publication_ts_utc"),
        split=split_energy_price,
    ),
    "his-wlk-cal": SilverReport(
        table="grid_generation",
        schema=GRID_GENERATION_SCHEMA,
        key=GRID_GENERATION_KEY,
        quarantine_schema=GRID_GENERATION_QUARANTINE_SCHEMA,
        quarantine_key=GRID_GENERATION_QUARANTINE_KEY,
        compared_columns=(
            "pv_generation_mw",
            "wind_generation_mw",
            "demand_mw",
            "publication_ts_utc",
        ),
        split=split_grid_generation,
    ),
}

# Both IMGW bronze tables into one table, with no quarantine (ADR 0021).
WEATHER_REPORT = "synop"
WEATHER_TABLE = "weather_hourly"
# A new archive version or a newer current run with the same values still changes source_run_id;
# a rerun that picks the same run changes nothing.
WEATHER_COMPARED_COLUMNS = (
    "station_name",
    "temperature_c",
    "wind_speed_ms",
    "cloud_cover_oktas",
    "is_sky_obscured",
    "source",
    "source_run_id",
)


@dataclass(frozen=True)
class SilverJobArgs:
    environment: Environment
    from_date: date
    to_date: date
    report: str = DEFAULT_REPORT


@dataclass(frozen=True)
class TableNames:
    bronze: str
    silver: str
    quarantine: str


@dataclass(frozen=True)
class WeatherTableNames:
    current: str
    archive: str
    silver: str


def parse_args(argv: Sequence[str] | None = None) -> SilverJobArgs:
    parser = argparse.ArgumentParser(
        description="Load a bronze report into silver (ADR 0014, ADR 0018, ADR 0021)."
    )
    parser.add_argument("--environment", required=True, choices=ENVIRONMENTS)
    # Business dates for PSE, UTC days of observed_at_utc for synop; both ends included.
    parser.add_argument("--from-date", required=True, type=date.fromisoformat)
    parser.add_argument("--to-date", required=True, type=date.fromisoformat)
    parser.add_argument("--report", choices=(*REPORTS, WEATHER_REPORT), default=DEFAULT_REPORT)
    namespace = parser.parse_args(argv)
    args = SilverJobArgs(
        environment=namespace.environment,
        from_date=namespace.from_date,
        to_date=namespace.to_date,
        report=namespace.report,
    )
    if args.from_date > args.to_date:
        parser.error(f"--from-date {args.from_date} is after --to-date {args.to_date}")
    return args


def build_table_names(args: SilverJobArgs) -> TableNames:
    silver = f"{CATALOG}.{args.environment}_silver.{REPORTS[args.report].table}"
    return TableNames(
        bronze=f"{CATALOG}.{args.environment}_bronze.{TABLES[('pse', args.report)]}",
        silver=silver,
        quarantine=f"{silver}_quarantine",
    )


def build_weather_table_names(args: SilverJobArgs) -> WeatherTableNames:
    bronze = f"{CATALOG}.{args.environment}_bronze"
    return WeatherTableNames(
        current=f"{bronze}.{TABLES[('imgw', 'synop')]}",
        archive=f"{bronze}.{TABLES[('imgw', 'synop_archive')]}",
        silver=f"{CATALOG}.{args.environment}_silver.{WEATHER_TABLE}",
    )


def build_create_table_sql(table: str, schema: T.StructType) -> str:
    # Needs an active session: toDDL is resolved by Spark, also over Spark Connect.
    return f"create table if not exists {table} ({schema.toDDL()})"


def read_bronze_pages(spark: SparkSession, table: str, from_date: date, to_date: date) -> DataFrame:
    # ISO dates after the same prefix sort as dates, so a string range selects the partitions.
    partition = F.col("raw_partition")
    return spark.table(table).filter(
        partition.between(f"business_date={from_date}", f"business_date={to_date}")
    )


def _match_on(table: str, keys: Sequence[str]) -> Column:
    return functools.reduce(
        operator.and_, [F.col(f"{table}.{key}") == F.col(f"{_INCOMING}.{key}") for key in keys]
    )


def build_changed(table: str, columns: Sequence[str]) -> Column:
    # Null-safe: weather values can be null, and a plain != would never see null becoming a value.
    return functools.reduce(
        operator.or_,
        [
            ~F.col(f"{table}.{column}").eqNullSafe(F.col(f"{_INCOMING}.{column}"))
            for column in columns
        ],
    )


def merge_silver(
    rows: DataFrame, table: str, key: Sequence[str], compared_columns: Sequence[str]
) -> None:
    # Updating only on a change keeps a rerun from rewriting source_run_id and ingestion time.
    (
        rows.alias(_INCOMING)
        .mergeInto(table, _match_on(table, key))
        .whenMatched(build_changed(table, compared_columns))
        .updateAll()
        .whenNotMatched()
        .insertAll()
        .merge()
    )


def merge_quarantine(rows: DataFrame, table: str, key: Sequence[str]) -> None:
    (
        rows.alias(_INCOMING)
        .mergeInto(table, _match_on(table, key))
        .whenNotMatched()
        .insertAll()
        .merge()
    )


def read_current_synop(spark: SparkSession, table: str) -> DataFrame:
    # Prod has no current-hour ingest, and bronze creates the table only when it loads a run
    # (ADR 0023, amendment 2026-11-11), so the archive alone must still reach silver.
    if spark.catalog.tableExists(table):
        return spark.table(table)
    logger.warning("%s does not exist; loading weather from the archive only", table)
    return spark.createDataFrame([], BRONZE_SCHEMA)


def run_weather(spark: SparkSession, args: SilverJobArgs) -> None:
    tables = build_weather_table_names(args)
    spark.sql(build_create_table_sql(tables.silver, WEATHER_HOURLY_SCHEMA))
    rows = build_weather_hourly(
        select_synop_hours(read_current_synop(spark, tables.current), args.from_date, args.to_date),
        select_archive_files(spark.table(tables.archive), args.from_date, args.to_date),
        args.from_date,
        args.to_date,
    )
    rows_before = spark.table(tables.silver).count()
    merge_silver(rows, tables.silver, WEATHER_HOURLY_KEY, WEATHER_COMPARED_COLUMNS)
    rows_after = spark.table(tables.silver).count()
    logger.info(
        "merged into %s: %d new rows, %d total (source=imgw report=%s partition=%s..%s)",
        tables.silver,
        rows_after - rows_before,
        rows_after,
        args.report,
        args.from_date,
        args.to_date,
    )


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    partition = f"{args.from_date}..{args.to_date}"
    spark = SparkSession.builder.getOrCreate()
    if args.report == WEATHER_REPORT:
        run_weather(spark, args)
        return 0
    report = REPORTS[args.report]
    tables = build_table_names(args)
    spark.sql(build_create_table_sql(tables.silver, report.schema))
    spark.sql(build_create_table_sql(tables.quarantine, report.quarantine_schema))

    rows, quarantine = report.split(
        read_bronze_pages(spark, tables.bronze, args.from_date, args.to_date)
    )
    rows_before = spark.table(tables.silver).count()
    quarantine_before = spark.table(tables.quarantine).count()
    merge_silver(rows, tables.silver, report.key, report.compared_columns)
    merge_quarantine(quarantine, tables.quarantine, report.quarantine_key)
    rows_after = spark.table(tables.silver).count()
    quarantine_after = spark.table(tables.quarantine).count()
    logger.info(
        "merged into %s: %d new rows, %d total (source=pse report=%s partition=%s)",
        tables.silver,
        rows_after - rows_before,
        rows_after,
        args.report,
        partition,
    )
    if quarantine_after > quarantine_before:
        logger.warning(
            "%d incomplete business dates added to %s (source=pse report=%s partition=%s)",
            quarantine_after - quarantine_before,
            tables.quarantine,
            args.report,
            partition,
        )
    return 0
