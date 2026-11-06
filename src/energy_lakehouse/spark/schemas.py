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
