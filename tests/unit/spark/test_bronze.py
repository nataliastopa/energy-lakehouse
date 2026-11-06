from datetime import UTC, datetime, timedelta, timezone

import pytest
from pyspark.errors import SparkRuntimeException
from pyspark.sql import SparkSession
from pyspark.testing import assertDataFrameEqual

from energy_lakehouse.spark.bronze import build_bronze_rows
from energy_lakehouse.spark.schemas import BRONZE_SCHEMA

INGESTED_AT = datetime(2026, 11, 6, 17, 0, 5, tzinfo=UTC)
RUN_ID = "0f8b2c4e-5d6a-4b7c-8d9e-0a1b2c3d4e5f"
SHA256 = "ab" * 32
LANDING = "/Volumes/workspace/dev_raw/landing"
FILES_SCHEMA = "file_path string, body string"


def _bronze_row(
    source: str, report: str, raw_partition: str, file_name: str, body: str
) -> tuple[str, str, str, str, str, str, datetime]:
    return (source, report, raw_partition, RUN_ID, file_name, body, INGESTED_AT)


def test_pse_business_date_path(spark: SparkSession) -> None:
    run_dir = f"{LANDING}/pse/rce-pln/business_date=2026-11-05/run_id={RUN_ID}"
    files = spark.createDataFrame(
        [(f"{run_dir}/page-1.json", "first page"), (f"{run_dir}/page-2.json", "second page")],
        FILES_SCHEMA,
    )

    actual = build_bronze_rows(files, "pse", "rce-pln", INGESTED_AT)

    expected = spark.createDataFrame(
        [
            _bronze_row("pse", "rce-pln", "business_date=2026-11-05", "page-1.json", "first page"),
            _bronze_row("pse", "rce-pln", "business_date=2026-11-05", "page-2.json", "second page"),
        ],
        BRONZE_SCHEMA,
    )
    assertDataFrameEqual(actual, expected)


def test_imgw_synop_measured_at_path(spark: SparkSession) -> None:
    path = f"{LANDING}/imgw/synop/measured_at=2026-11-06T14/run_id={RUN_ID}/page-1.json"
    files = spark.createDataFrame([(path, "synop page")], FILES_SCHEMA)

    actual = build_bronze_rows(files, "imgw", "synop", INGESTED_AT)

    expected = spark.createDataFrame(
        [_bronze_row("imgw", "synop", "measured_at=2026-11-06T14", "page-1.json", "synop page")],
        BRONZE_SCHEMA,
    )
    assertDataFrameEqual(actual, expected)


def test_imgw_archive_keeps_all_three_partition_segments(spark: SparkSession) -> None:
    partition = f"file=2025_295_s/last_modified=20260201T101500Z/sha256={SHA256}"
    # The job passes the zip member name in place of the zip's file name (ADR 0012).
    path = f"{LANDING}/imgw/synop_archive/{partition}/run_id={RUN_ID}/s_t_295_2025.csv"
    files = spark.createDataFrame([(path, "csv member")], FILES_SCHEMA)

    actual = build_bronze_rows(files, "imgw", "synop_archive", INGESTED_AT)

    expected = spark.createDataFrame(
        [_bronze_row("imgw", "synop_archive", partition, "s_t_295_2025.csv", "csv member")],
        BRONZE_SCHEMA,
    )
    assertDataFrameEqual(actual, expected)


@pytest.mark.parametrize(
    "bad_path",
    [
        pytest.param(f"{LANDING}/pse/rce-pln/business_date=2026-11-05/page-1.json", id="no-run-id"),
        pytest.param(
            f"{LANDING}/pse/his-wlk-cal/business_date=2026-11-05/run_id={RUN_ID}/page-1.json",
            id="other-report",
        ),
        pytest.param(f"{LANDING}/pse/rce-pln/2026-11-05/run_id={RUN_ID}/page-1.json", id="no-key"),
        pytest.param(
            f"{LANDING}/pse/rce-pln/business_date=2026-11-05/run_id=latest/page-1.json",
            id="run-id-not-uuid",
        ),
    ],
)
def test_path_outside_the_layout_fails_the_whole_batch(spark: SparkSession, bad_path: str) -> None:
    good_path = f"{LANDING}/pse/rce-pln/business_date=2026-11-05/run_id={RUN_ID}/page-1.json"
    files = spark.createDataFrame([(good_path, "good"), (bad_path, "bad")], FILES_SCHEMA)

    with pytest.raises(SparkRuntimeException, match="does not match the raw layout"):
        build_bronze_rows(files, "pse", "rce-pln", INGESTED_AT).collect()


@pytest.mark.parametrize(
    "ingested_at",
    [
        pytest.param(datetime(2026, 11, 6, 18, 0, 5), id="naive"),  # noqa: DTZ001
        pytest.param(
            datetime(2026, 11, 6, 18, 0, 5, tzinfo=timezone(timedelta(hours=1))), id="cet"
        ),
    ],
)
def test_ingested_at_must_be_utc(spark: SparkSession, ingested_at: datetime) -> None:
    files = spark.createDataFrame([], FILES_SCHEMA)

    with pytest.raises(ValueError, match="ingested_at_utc must be UTC"):
        build_bronze_rows(files, "pse", "rce-pln", ingested_at)
