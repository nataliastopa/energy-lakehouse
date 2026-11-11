from datetime import UTC, date, datetime, time, timedelta

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from energy_lakehouse.spark.schemas import (
    IMGW_SYNOP_ARCHIVE_COLUMNS,
    IMGW_SYNOP_PAGE_SCHEMA,
    TEMPERATURE_TYPE,
    WEATHER_HOURLY_KEY,
    WEATHER_HOURLY_SCHEMA,
    WIND_SPEED_TYPE,
)

_CURRENT, _ARCHIVE = "current", "archive"
_CURRENT_REPORT, _ARCHIVE_REPORT = "synop", "synop_archive"
# Archive beats current for the same station and hour (ADR 0021).
_PRIORITY = {_ARCHIVE: 0, _CURRENT: 1}

# The hour fields are UTC (ADR 0021); an explicit offset makes parsing independent of the session
# time zone.
_UTC_PATTERN = "yyyy-MM-dd HH:mm:ssXXX"
_HOUR_SUFFIX = ":00:00+00:00"
_API_HOUR = r"^[0-9]{1,2}$"

# Station numbers: the API id is 12 plus the 3-digit number, the archive NSP ends in it (ADR 0021).
_API_STATION = r"^12([0-9]{3})$"
_ARCHIVE_STATION = r"^[0-9]{6}([0-9]{3})$"

# Both sources send at most one decimal; a longer value fails instead of being rounded by the
# cast (ADR 0021). [0-9], not \d, which matches non-ASCII digits too.
_TEMPERATURE = r"^-?[0-9]{1,3}(\.[0-9])?$"
_WIND_SPEED = r"^[0-9]{1,3}(\.[0-9])?$"
# NOG is a one-digit code: 0 to 8 oktas, 9 sky obscured (WMO code table 2700, ADR 0021).
_CLOUD_CODE = r"^[0-9]$"
_SKY_OBSCURED = "9"
# s_t_format.txt: status 8 is no measurement, 9 no phenomenon; an empty status is a value.
_MISSING_STATUSES = ("8", "9")
# UWAGA!.txt: older files wrote a missing value as 0 next to the status.
_OLD_MISSING_VALUE = "0"

_ARCHIVE_PARTITION = (
    r"^file=([0-9]{4})_([0-9]{2}|[0-9]{3})_s/"
    r"last_modified=([0-9]{8}T[0-9]{6}Z)/sha256=([0-9a-f]{64})$"
)
_LAST_MODIFIED_PATTERN = "yyyyMMdd'T'HHmmssX"
_MONTH_DIGITS = 2
# The archive members use CRLF (ADR 0006, F13). Ingestion rejects any row without 107 fields, so
# the only empty line is the one after the final CRLF.
_LINE_END = "\r\n"
_ARCHIVE_DDL = ", ".join(f"`{name}` string" for name in IMGW_SYNOP_ARCHIVE_COLUMNS)
_MICROS_PER_SECOND = 1_000_000


def _fail(report: str, field: str) -> Column:
    return F.raise_error(
        F.concat(
            F.lit(f"IMGW {report} row has a missing or invalid {field}: run_id="),
            F.col("run_id"),
            F.lit(" file_name="),
            F.col("file_name"),
        )
    )


def _require(value: Column, report: str, field: str) -> Column:
    return F.when(value.isNotNull(), value).otherwise(_fail(report, field))


def _parse_hour(text: Column) -> Column:
    # try_ gives null on a bad value whether or not ANSI mode is on; _require makes it an error.
    return F.try_to_timestamp(F.concat(text, F.lit(_HOUR_SUFFIX)), F.lit(_UTC_PATTERN))


def _station_number(code: Column, pattern: str) -> Column:
    return F.when(code.rlike(pattern), F.regexp_extract(code, pattern, 1))


def _decimal(text: Column, pattern: str, data_type: T.DecimalType) -> Column:
    return F.when(text.rlike(pattern), text.cast(data_type))


def _current_measurement(field: str, pattern: str, data_type: T.DecimalType) -> Column:
    # JSON null is the API's only form of a missing value (ADR 0005).
    text = F.col(f"row.{field}")
    return F.when(text.isNull(), F.lit(None).cast(data_type)).otherwise(
        _require(_decimal(text, pattern, data_type), _CURRENT_REPORT, field)
    )


def _status(name: str) -> Column:
    return F.trim(F.coalesce(F.col(f"csv.W{name}"), F.lit("")))


def _is_missing(name: str) -> Column:
    value = F.col(f"csv.{name}")
    return _status(name).isin(*_MISSING_STATUSES) & (value.isNull() | (value == _OLD_MISSING_VALUE))


def _archive_measurement(name: str, pattern: str, data_type: T.DecimalType) -> Column:
    value = F.col(f"csv.{name}")
    return (
        F.when(_is_missing(name), F.lit(None).cast(data_type))
        .when((_status(name) == "") & value.rlike(pattern), value.cast(data_type))
        .otherwise(_fail(_ARCHIVE_REPORT, name))
    )


def _cloud_columns() -> tuple[Column, Column]:
    code = F.col("csv.NOG")
    is_code = (_status("NOG") == "") & code.rlike(_CLOUD_CODE)
    is_obscured = code == _SKY_OBSCURED
    cloud = (
        F.when(_is_missing("NOG"), F.lit(None).cast(T.IntegerType()))
        .when(is_code & ~is_obscured, code.cast(T.IntegerType()))
        .when(is_code, F.lit(None).cast(T.IntegerType()))
        .otherwise(_fail(_ARCHIVE_REPORT, "NOG"))
    )
    obscured = (
        F.when(_is_missing("NOG"), F.lit(None).cast(T.BooleanType()))
        .when(is_code, is_obscured)
        .otherwise(_fail(_ARCHIVE_REPORT, "NOG"))
    )
    return cloud, obscured


def _require_unique_hours(rows: DataFrame, report: str) -> DataFrame:
    # Two rows for one station and hour in one run would leave the precedence undecided.
    per_run = Window.partitionBy(*WEATHER_HOURLY_KEY, "source_run_id", "file_name")
    message = F.concat(
        F.lit(f"IMGW {report} run has the same station and hour twice: run_id="),
        F.col("source_run_id"),
        F.lit(" file_name="),
        F.col("file_name"),
    )
    return rows.withColumn(
        "station_id",
        F.when(F.count(F.lit(1)).over(per_run) == 1, F.col("station_id")).otherwise(
            F.raise_error(message)
        ),
    )


def _parse_current(bronze: DataFrame) -> DataFrame:
    page = F.from_json(F.col("body"), IMGW_SYNOP_PAGE_SCHEMA, {"mode": "FAILFAST"})
    # explode_outer keeps an empty page as one null row, which _require then rejects.
    rows = bronze.select(
        "run_id", "file_name", "ingested_at_utc", F.explode_outer(page).alias("row")
    )
    code = F.col("row.id_stacji")
    hour = F.when(
        F.col("row.godzina_pomiaru").rlike(_API_HOUR), F.lpad("row.godzina_pomiaru", 2, "0")
    )
    parsed = rows.select(
        _require(_station_number(code, _API_STATION), _CURRENT_REPORT, "id_stacji").alias(
            "station_id"
        ),
        code.alias("source_station_code"),
        _require(F.col("row.stacja"), _CURRENT_REPORT, "stacja").alias("station_name"),
        _require(
            _parse_hour(F.concat(F.col("row.data_pomiaru"), F.lit(" "), hour)),
            _CURRENT_REPORT,
            "hour",
        ).alias("observed_at_utc"),
        _current_measurement("temperatura", _TEMPERATURE, TEMPERATURE_TYPE).alias("temperature_c"),
        _current_measurement("predkosc_wiatru", _WIND_SPEED, WIND_SPEED_TYPE).alias(
            "wind_speed_ms"
        ),
        # The API has no cloud field (tests/fixtures/README.md).
        F.lit(None).cast(T.IntegerType()).alias("cloud_cover_oktas"),
        F.lit(None).cast(T.BooleanType()).alias("is_sky_obscured"),
        F.lit(_CURRENT).alias("source"),
        F.col("run_id").alias("source_run_id"),
        F.col("ingested_at_utc").alias("bronze_ingested_at_utc"),
        F.col("file_name"),
        # No publication time in the body, so the newest run is the latest bronze load.
        F.col("ingested_at_utc").alias("version_at_utc"),
        F.lit("").alias("version_hash"),
    )
    return _require_unique_hours(parsed, _CURRENT_REPORT)


def _archive_version(group: int) -> Column:
    partition = F.col("raw_partition")
    checked = F.when(partition.rlike(_ARCHIVE_PARTITION), partition).otherwise(
        F.raise_error(
            F.concat(F.lit(f"IMGW {_ARCHIVE_REPORT} raw_partition outside the layout: "), partition)
        )
    )
    return F.regexp_extract(checked, _ARCHIVE_PARTITION, group)


def _parse_archive(bronze: DataFrame) -> DataFrame:
    lines = bronze.select(
        "raw_partition",
        "run_id",
        "file_name",
        "ingested_at_utc",
        F.explode(F.split(F.col("body"), _LINE_END)).alias("line"),
    ).where(F.col("line") != "")
    rows = lines.select(
        "*", F.from_csv(F.col("line"), _ARCHIVE_DDL, {"mode": "FAILFAST"}).alias("csv")
    )
    code = F.col("csv.NSP")
    hour = F.concat(
        F.col("csv.ROK"),
        F.lit("-"),
        F.col("csv.MC"),
        F.lit("-"),
        F.col("csv.DZ"),
        F.lit(" "),
        F.col("csv.GG"),
    )
    cloud, obscured = _cloud_columns()
    last_modified = F.try_to_timestamp(_archive_version(3), F.lit(_LAST_MODIFIED_PATTERN))
    parsed = rows.select(
        _require(_station_number(code, _ARCHIVE_STATION), _ARCHIVE_REPORT, "NSP").alias(
            "station_id"
        ),
        code.alias("source_station_code"),
        _require(F.col("csv.POST"), _ARCHIVE_REPORT, "POST").alias("station_name"),
        _require(_parse_hour(hour), _ARCHIVE_REPORT, "hour").alias("observed_at_utc"),
        _archive_measurement("TEMP", _TEMPERATURE, TEMPERATURE_TYPE).alias("temperature_c"),
        _archive_measurement("FWR", _WIND_SPEED, WIND_SPEED_TYPE).alias("wind_speed_ms"),
        cloud.alias("cloud_cover_oktas"),
        obscured.alias("is_sky_obscured"),
        F.lit(_ARCHIVE).alias("source"),
        F.col("run_id").alias("source_run_id"),
        F.col("ingested_at_utc").alias("bronze_ingested_at_utc"),
        F.col("file_name"),
        _require(last_modified, _ARCHIVE_REPORT, "last_modified").alias("version_at_utc"),
        _archive_version(4).alias("version_hash"),
    )
    return _require_unique_hours(parsed, _ARCHIVE_REPORT)


def _start_micros(day: date) -> int:
    return int(datetime.combine(day, time(), UTC).timestamp()) * _MICROS_PER_SECOND


def select_synop_hours(bronze: DataFrame, from_date: date, to_date: date) -> DataFrame:
    """Current-hour runs whose measured_at= hour lies on the UTC days, both ends included."""
    # Fixed-width hours after the same prefix sort as times, so a string range selects them.
    return bronze.where(
        F.col("raw_partition").between(f"measured_at={from_date}T00", f"measured_at={to_date}T23")
    )


def select_archive_files(bronze: DataFrame, from_date: date, to_date: date) -> DataFrame:
    """Archive versions whose file covers part of the UTC days: its month or station-year."""
    year = _archive_version(1).cast(T.IntegerType())
    period = _archive_version(2)
    month_index = year * 12 + period.cast(T.IntegerType())
    in_range = F.when(
        F.length(period) == _MONTH_DIGITS,
        month_index.between(
            from_date.year * 12 + from_date.month, to_date.year * 12 + to_date.month
        ),
    ).otherwise(year.between(from_date.year, to_date.year))
    return bronze.where(in_range)


def build_weather_hourly(
    current: DataFrame, archive: DataFrame, from_date: date, to_date: date
) -> DataFrame:
    """One row per station and UTC hour on the days given, by the precedence of ADR 0021."""
    # Bronze keys make an identical row the same file read twice, never a second run.
    rows = _parse_current(current.distinct()).unionByName(_parse_archive(archive.distinct()))
    priority = F.when(F.col("source") == _ARCHIVE, _PRIORITY[_ARCHIVE]).otherwise(
        _PRIORITY[_CURRENT]
    )
    ranking = Window.partitionBy(*WEATHER_HOURLY_KEY).orderBy(
        priority.asc(),
        F.col("version_at_utc").desc(),
        F.col("version_hash").desc(),
        F.col("source_run_id").desc(),
    )
    observed = F.unix_micros(F.col("observed_at_utc"))
    end = _start_micros(to_date + timedelta(days=1))
    return (
        rows.withColumn("rank", F.row_number().over(ranking))
        .where((F.col("rank") == 1) & (observed >= _start_micros(from_date)) & (observed < end))
        .select(WEATHER_HOURLY_SCHEMA.fieldNames())
    )
