import argparse
import functools
import logging
import operator
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from energy_lakehouse.raw_layout import CATALOG, Environment
from energy_lakehouse.spark.jobs.bronze_job import ENVIRONMENTS, TABLES
from energy_lakehouse.spark.schemas import (
    ENERGY_PRICE_KEY,
    ENERGY_PRICE_QUARANTINE_KEY,
    ENERGY_PRICE_QUARANTINE_SCHEMA,
    ENERGY_PRICE_SCHEMA,
)
from energy_lakehouse.spark.silver.energy_price import split_energy_price

logger = logging.getLogger(__name__)

_INCOMING = "incoming"


@dataclass(frozen=True)
class SilverJobArgs:
    environment: Environment
    from_date: date
    to_date: date


@dataclass(frozen=True)
class TableNames:
    bronze: str
    energy_price: str
    quarantine: str


def parse_args(argv: Sequence[str] | None = None) -> SilverJobArgs:
    parser = argparse.ArgumentParser(description="Load bronze rce-pln into silver (ADR 0014).")
    parser.add_argument("--environment", required=True, choices=ENVIRONMENTS)
    # Business dates, both ends included.
    parser.add_argument("--from-date", required=True, type=date.fromisoformat)
    parser.add_argument("--to-date", required=True, type=date.fromisoformat)
    namespace = parser.parse_args(argv)
    args = SilverJobArgs(
        environment=namespace.environment,
        from_date=namespace.from_date,
        to_date=namespace.to_date,
    )
    if args.from_date > args.to_date:
        parser.error(f"--from-date {args.from_date} is after --to-date {args.to_date}")
    return args


def build_table_names(args: SilverJobArgs) -> TableNames:
    silver = f"{CATALOG}.{args.environment}_silver"
    return TableNames(
        bronze=f"{CATALOG}.{args.environment}_bronze.{TABLES[('pse', 'rce-pln')]}",
        energy_price=f"{silver}.energy_price",
        quarantine=f"{silver}.energy_price_quarantine",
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


def merge_energy_price(rows: DataFrame, table: str) -> None:
    # Updating only on a change keeps a rerun from rewriting source_run_id and ingestion time.
    changed = functools.reduce(
        operator.or_,
        [
            F.col(f"{table}.{column}") != F.col(f"{_INCOMING}.{column}")
            for column in ("price_pln_per_mwh", "publication_ts_utc")
        ],
    )
    (
        rows.alias(_INCOMING)
        .mergeInto(table, _match_on(table, ENERGY_PRICE_KEY))
        .whenMatched(changed)
        .updateAll()
        .whenNotMatched()
        .insertAll()
        .merge()
    )


def merge_quarantine(rows: DataFrame, table: str) -> None:
    (
        rows.alias(_INCOMING)
        .mergeInto(table, _match_on(table, ENERGY_PRICE_QUARANTINE_KEY))
        .whenNotMatched()
        .insertAll()
        .merge()
    )


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    partition = f"{args.from_date}..{args.to_date}"
    spark = SparkSession.builder.getOrCreate()
    tables = build_table_names(args)
    spark.sql(build_create_table_sql(tables.energy_price, ENERGY_PRICE_SCHEMA))
    spark.sql(build_create_table_sql(tables.quarantine, ENERGY_PRICE_QUARANTINE_SCHEMA))

    prices, quarantine = split_energy_price(
        read_bronze_pages(spark, tables.bronze, args.from_date, args.to_date)
    )
    prices_before = spark.table(tables.energy_price).count()
    quarantine_before = spark.table(tables.quarantine).count()
    merge_energy_price(prices, tables.energy_price)
    merge_quarantine(quarantine, tables.quarantine)
    prices_after = spark.table(tables.energy_price).count()
    quarantine_after = spark.table(tables.quarantine).count()
    logger.info(
        "merged into %s: %d new rows, %d total (source=pse report=rce-pln partition=%s)",
        tables.energy_price,
        prices_after - prices_before,
        prices_after,
        partition,
    )
    if quarantine_after > quarantine_before:
        logger.warning(
            "%d incomplete business dates added to %s (source=pse report=rce-pln partition=%s)",
            quarantine_after - quarantine_before,
            tables.quarantine,
            partition,
        )
    return 0
