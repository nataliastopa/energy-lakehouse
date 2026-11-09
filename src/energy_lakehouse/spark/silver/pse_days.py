from collections.abc import Mapping

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from energy_lakehouse.timeutils import PERIOD_LENGTH, WARSAW

_PERIOD_MICROS = int(PERIOD_LENGTH.total_seconds()) * 1_000_000
# PSE timestamps carry no offset (ADR 0002); appending one makes parsing independent of the
# session time zone.
_UTC_SUFFIX = "+00:00"
_DTIME_UTC_PATTERN = "yyyy-MM-dd HH:mm:ssXXX"
# PSE sent 6 fraction digits up to business date 2024-10-23 and 3 since (ADR 0014); in parsing,
# SSSSSS accepts 1 to 6 digits, and a missing fraction or a 7th digit fails.
_PUBLICATION_TS_UTC_PATTERN = "yyyy-MM-dd HH:mm:ss.SSSSSSXXX"
_DAY = ["business_date", "source_run_id"]


def _warsaw_midnight(day: Column) -> Column:
    zero = F.lit(0)
    return F.make_timestamp(
        F.year(day), F.month(day), F.dayofmonth(day), zero, zero, zero, F.lit(WARSAW.key)
    )


def _day_length_micros(day: Column) -> Column:
    # Warsaw DST changes happen at 02:00/03:00, so local midnight is never skipped or repeated.
    return F.unix_micros(_warsaw_midnight(F.date_add(day, 1))) - F.unix_micros(
        _warsaw_midnight(day)
    )


def count_expected_periods(business_date: Column) -> Column:
    return (_day_length_micros(business_date) / _PERIOD_MICROS).cast(T.IntegerType())


def _parse_utc(text: Column, pattern: str) -> Column:
    # try_ gives null on a bad value whether or not ANSI mode is on; _require makes it an error.
    return F.try_to_timestamp(F.concat(text, F.lit(_UTC_SUFFIX)), F.lit(pattern))


def _require(value: Column, report: str, field: str) -> Column:
    message = F.concat(
        F.lit(f"PSE {report} row has a missing or invalid {field}: run_id="),
        F.col("run_id"),
        F.lit(" file_name="),
        F.col("file_name"),
    )
    return F.when(value.isNotNull(), value).otherwise(F.raise_error(message))


def parse_pse_pages(
    bronze: DataFrame, page_schema: T.StructType, report: str, values: Mapping[str, str]
) -> DataFrame:
    """One row per period of every page; a page that breaks the contract fails the query.

    values maps each used source field to its silver column, in output order.
    """
    page = F.from_json(F.col("body"), page_schema, {"mode": "FAILFAST"})
    # explode_outer keeps a page without rows as one null row, which _require then rejects;
    # explode would drop it silently and let an older run win.
    rows = bronze.select(
        "run_id", "file_name", "ingested_at_utc", F.explode_outer(page["value"]).alias("row")
    )
    period_end_utc = _require(
        _parse_utc(F.col("row.dtime_utc"), _DTIME_UTC_PATTERN), report, "dtime_utc"
    )
    return rows.select(
        (period_end_utc - F.lit(PERIOD_LENGTH)).alias("period_start_utc"),
        period_end_utc.alias("period_end_utc"),
        _require(
            F.try_to_date(F.col("row.business_date"), "yyyy-MM-dd"), report, "business_date"
        ).alias("business_date"),
        *(
            _require(F.col(f"row.{field}"), report, field).alias(column)
            for field, column in values.items()
        ),
        _require(
            _parse_utc(F.col("row.publication_ts_utc"), _PUBLICATION_TS_UTC_PATTERN),
            report,
            "publication_ts_utc",
        ).alias("publication_ts_utc"),
        F.col("run_id").alias("source_run_id"),
        F.col("ingested_at_utc").alias("bronze_ingested_at_utc"),
    )


def select_latest_runs(periods: DataFrame) -> DataFrame:
    """Per business date, all periods of the run with the latest publication (ADR 0014)."""
    runs = periods.groupBy(_DAY).agg(F.max("publication_ts_utc").alias("run_publication_ts_utc"))
    # run_id breaks ties only so that the choice is deterministic.
    ranking = Window.partitionBy("business_date").orderBy(
        F.col("run_publication_ts_utc").desc(), F.col("source_run_id").desc()
    )
    latest = runs.withColumn("rank", F.row_number().over(ranking)).filter(F.col("rank") == 1)
    return periods.join(latest.select(_DAY), _DAY, "left_semi")


def check_completeness(periods: DataFrame) -> DataFrame:
    """One row per (business_date, run); reason is null when the day is complete."""
    day_start = F.unix_micros(_warsaw_midnight(F.col("business_date")))
    offset = F.unix_micros(F.col("period_start_utc")) - day_start
    # Also catches a start off the 15-minute grid, which distinct and expected counts can miss.
    is_outside = (
        (offset < 0)
        | (offset >= _day_length_micros(F.col("business_date")))
        | (offset % _PERIOD_MICROS != 0)
    )
    days = (
        periods.withColumn("is_outside", is_outside)
        .groupBy(_DAY)
        .agg(
            F.max("bronze_ingested_at_utc").alias("bronze_ingested_at_utc"),
            F.count(F.lit(1)).cast(T.IntegerType()).alias("found_periods"),
            F.count_distinct("period_start_utc").cast(T.IntegerType()).alias("distinct_periods"),
            F.max("is_outside").alias("has_outside_period"),
        )
        .withColumn("expected_periods", count_expected_periods(F.col("business_date")))
    )
    reason = (
        F.when(F.col("found_periods") != F.col("distinct_periods"), F.lit("duplicate_periods"))
        .when(F.col("has_outside_period"), F.lit("period_outside_business_date"))
        .when(
            F.col("distinct_periods") != F.col("expected_periods"),
            F.lit("period_count_mismatch"),
        )
    )
    return days.withColumn("reason", reason).drop("has_outside_period")


def split_complete_days(
    periods: DataFrame, silver_schema: T.StructType, quarantine_schema: T.StructType
) -> tuple[DataFrame, DataFrame]:
    """Silver rows of complete days and quarantine rows of incomplete ones, latest run only."""
    latest = select_latest_runs(periods)
    days = check_completeness(latest)
    complete = days.filter(F.col("reason").isNull()).select(_DAY)
    rows = latest.join(complete, _DAY, "left_semi").select(silver_schema.fieldNames())
    quarantine = days.filter(F.col("reason").isNotNull()).select(quarantine_schema.fieldNames())
    return rows, quarantine
