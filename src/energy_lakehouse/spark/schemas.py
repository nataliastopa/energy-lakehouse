from pyspark.sql import types as T

# ADR 0012. Key: (source, report, raw_partition, run_id, file_name).
BRONZE_SCHEMA = T.StructType(
    [
        T.StructField("source", T.StringType(), nullable=False),
        T.StructField("report", T.StringType(), nullable=False),
        T.StructField("raw_partition", T.StringType(), nullable=False),
        T.StructField("run_id", T.StringType(), nullable=False),
        T.StructField("file_name", T.StringType(), nullable=False),
        T.StructField("body", T.StringType(), nullable=False),
        T.StructField("ingested_at_utc", T.TimestampType(), nullable=False),
    ]
)

BRONZE_KEY = ("source", "report", "raw_partition", "run_id", "file_name")

# The text reader's only column; with wholetext, one row per file (ADR 0012).
RAW_TEXT_SCHEMA = T.StructType([T.StructField("value", T.StringType())])

# Archive CSV members decoded on the driver, in the shape read_raw_files gives (ADR 0012).
RAW_FILE_SCHEMA = T.StructType(
    [
        T.StructField("file_path", T.StringType(), nullable=False),
        T.StructField("body", T.StringType(), nullable=False),
    ]
)

# Used rce-pln fields only; from_json ignores the others (ADR 0014). Timestamps stay strings so
# they are parsed with an explicit UTC offset. Scale 5 matches what PSE sends (ADR 0014).
PRICE_TYPE = T.DecimalType(12, 5)
RCE_PLN_PAGE_SCHEMA = T.StructType(
    [
        T.StructField(
            "value",
            T.ArrayType(
                T.StructType(
                    [
                        T.StructField("rce_pln", PRICE_TYPE),
                        T.StructField("dtime_utc", T.StringType()),
                        T.StructField("business_date", T.StringType()),
                        T.StructField("publication_ts_utc", T.StringType()),
                    ]
                )
            ),
        )
    ]
)

# ADR 0014. Key: period_start_utc.
ENERGY_PRICE_SCHEMA = T.StructType(
    [
        T.StructField("period_start_utc", T.TimestampType(), nullable=False),
        T.StructField("period_end_utc", T.TimestampType(), nullable=False),
        T.StructField("business_date", T.DateType(), nullable=False),
        T.StructField("price_pln_per_mwh", PRICE_TYPE, nullable=False),
        T.StructField("publication_ts_utc", T.TimestampType(), nullable=False),
        T.StructField("source_run_id", T.StringType(), nullable=False),
        T.StructField("bronze_ingested_at_utc", T.TimestampType(), nullable=False),
    ]
)

ENERGY_PRICE_KEY = ("period_start_utc",)

# One row per business date whose selected run is incomplete (ADR 0014).
ENERGY_PRICE_QUARANTINE_SCHEMA = T.StructType(
    [
        T.StructField("business_date", T.DateType(), nullable=False),
        T.StructField("source_run_id", T.StringType(), nullable=False),
        T.StructField("bronze_ingested_at_utc", T.TimestampType(), nullable=False),
        T.StructField("expected_periods", T.IntegerType(), nullable=False),
        T.StructField("found_periods", T.IntegerType(), nullable=False),
        T.StructField("distinct_periods", T.IntegerType(), nullable=False),
        T.StructField("reason", T.StringType(), nullable=False),
    ]
)

ENERGY_PRICE_QUARANTINE_KEY = ("business_date", "source_run_id")

# Used his-wlk-cal fields only (ADR 0018). Scale 5 matches what PSE sends; precision 12 is
# headroom over the largest observed value, not a physical limit.
POWER_TYPE = T.DecimalType(12, 5)
HIS_WLK_CAL_PAGE_SCHEMA = T.StructType(
    [
        T.StructField(
            "value",
            T.ArrayType(
                T.StructType(
                    [
                        T.StructField("pv", POWER_TYPE),
                        T.StructField("wi", POWER_TYPE),
                        T.StructField("demand", POWER_TYPE),
                        T.StructField("dtime_utc", T.StringType()),
                        T.StructField("business_date", T.StringType()),
                        T.StructField("publication_ts_utc", T.StringType()),
                    ]
                )
            ),
        )
    ]
)

# ADR 0018. Key: period_start_utc.
GRID_GENERATION_SCHEMA = T.StructType(
    [
        T.StructField("period_start_utc", T.TimestampType(), nullable=False),
        T.StructField("period_end_utc", T.TimestampType(), nullable=False),
        T.StructField("business_date", T.DateType(), nullable=False),
        T.StructField("pv_generation_mw", POWER_TYPE, nullable=False),
        T.StructField("wind_generation_mw", POWER_TYPE, nullable=False),
        T.StructField("demand_mw", POWER_TYPE, nullable=False),
        T.StructField("publication_ts_utc", T.TimestampType(), nullable=False),
        T.StructField("source_run_id", T.StringType(), nullable=False),
        T.StructField("bronze_ingested_at_utc", T.TimestampType(), nullable=False),
    ]
)

GRID_GENERATION_KEY = ("period_start_utc",)

# The same completeness check gives the same quarantine columns (ADR 0018).
GRID_GENERATION_QUARANTINE_SCHEMA = ENERGY_PRICE_QUARANTINE_SCHEMA
GRID_GENERATION_QUARANTINE_KEY = ENERGY_PRICE_QUARANTINE_KEY
