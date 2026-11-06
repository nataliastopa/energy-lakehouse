from datetime import datetime, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

_PARTITION = r"((?:[a-z0-9_]+=[^/]+/)*[a-z0-9_]+=[^/]+)"
_RUN_ID = r"run_id=([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})"
_FILE_NAME = r"([^/]+)"


def _build_path_pattern(source: str, report: str) -> str:
    # Anchored on the source rather than the volume root, so a dbfs: or file: scheme in front of
    # the path does not matter. \Q...\E quotes the names in Java regex.
    return rf"/\Q{source}\E/\Q{report}\E/{_PARTITION}/{_RUN_ID}/{_FILE_NAME}$"


def build_bronze_rows(
    files: DataFrame, source: str, report: str, ingested_at_utc: datetime
) -> DataFrame:
    """A path outside the raw layout fails the query rather than giving a row with an empty key."""
    if ingested_at_utc.utcoffset() != timedelta(0):
        msg = f"ingested_at_utc must be UTC, got {ingested_at_utc!r}"
        raise ValueError(msg)

    pattern = _build_path_pattern(source, report)
    path = F.col("file_path")
    checked_path = F.when(path.rlike(pattern), path).otherwise(
        F.raise_error(
            F.concat(F.lit(f"path does not match the raw layout of {source}/{report}: "), path)
        )
    )
    return files.select(
        F.lit(source).alias("source"),
        F.lit(report).alias("report"),
        F.regexp_extract(checked_path, pattern, 1).alias("raw_partition"),
        F.regexp_extract(checked_path, pattern, 2).alias("run_id"),
        F.regexp_extract(checked_path, pattern, 3).alias("file_name"),
        F.col("body"),
        F.lit(ingested_at_utc).alias("ingested_at_utc"),
    )
