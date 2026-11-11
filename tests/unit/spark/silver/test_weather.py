import csv
import io
import json
import zipfile
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from py4j.protocol import Py4JJavaError
from pyspark.errors import SparkRuntimeException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as sf
from pyspark.testing import assertDataFrameEqual

from energy_lakehouse.ingestion.contract import decode_json
from energy_lakehouse.ingestion.imgw.archive.contract import ENCODING
from energy_lakehouse.ingestion.imgw.contract import validate_synop
from energy_lakehouse.spark.schemas import BRONZE_SCHEMA, WEATHER_HOURLY_SCHEMA
from energy_lakehouse.spark.silver.weather import (
    build_weather_hourly,
    select_archive_files,
    select_synop_hours,
)

IMGW_FIXTURES = Path(__file__).parents[3] / "fixtures" / "imgw"
CURRENT_FIXTURE = "synop_2026-11-03.json"
YEARLY_FIXTURE = "terminowe-synop-2025-295_2026-11-03.zip"
MONTHLY_FIXTURE = "terminowe-synop-2026-02_2026-11-04.zip"
CURRENT_PARTITION = "measured_at=2026-11-03T17"
YEARLY_PARTITION = (
    "file=2025_295_s/last_modified=20260217T075242Z/"
    "sha256=6a0826dc55b4b9d6388a90e82e1f29e62803080689ca06d93bb8b7d4355ca558"
)
MONTHLY_PARTITION = (
    "file=2026_02_s/last_modified=20260331T064159Z/"
    "sha256=2260f4a13dbd800b337cd13e3a7834dd0f2c2b9fe3e22bc8893eb197a17ae319"
)
INGESTED_AT = datetime(2026, 11, 7, 12, 0, 5, tzinfo=UTC)
RUN_A = "1a1a1a1a-0000-4000-8000-000000000001"
RUN_B = "2b2b2b2b-0000-4000-8000-000000000002"
# Column positions from s_t_nagłówek.csv (ADR 0021).
NSP, ROK, MC, DZ, GG, NOG, WNOG, FWR, WFWR, TEMP, WTEMP = 0, 2, 3, 4, 5, 21, 22, 25, 26, 29, 30
RAISED = (SparkRuntimeException, Py4JJavaError)
FIRST_DAY = date(2026, 11, 3)

type BronzeRow = tuple[str, str, str, str, str, str, datetime]


def _read_member(name: str) -> str:
    with zipfile.ZipFile(IMGW_FIXTURES / name) as archive:
        (member,) = archive.namelist()
        return archive.read(member).decode(ENCODING)


def _read_current() -> str:
    return (IMGW_FIXTURES / CURRENT_FIXTURE).read_text(encoding="utf-8")


def _rows(body: str) -> list[list[str]]:
    return list(csv.reader(io.StringIO(body, newline="")))


def _dump(rows: list[list[str]]) -> str:
    # Quoting differs from IMGW's, which the parser must not care about.
    out = io.StringIO()
    csv.writer(out, lineterminator="\r\n").writerows(rows)
    return out.getvalue()


def _yearly_lines(count: int) -> list[list[str]]:
    return _rows(_read_member(YEARLY_FIXTURE))[:count]


def _set(row: list[str], **fields: str) -> list[str]:
    columns = {"NSP": NSP, "ROK": ROK, "MC": MC, "DZ": DZ, "GG": GG, "NOG": NOG, "WNOG": WNOG}
    columns |= {"FWR": FWR, "WFWR": WFWR, "TEMP": TEMP, "WTEMP": WTEMP}
    changed = list(row)
    for name, value in fields.items():
        changed[columns[name]] = value
    return changed


def _at_current_hour(row: list[str], temp: str) -> list[str]:
    # The current fixture's hour, so both sources describe Białystok 2026-11-03 17 UTC.
    return _set(row, ROK="2026", MC="11", DZ="03", GG="17", TEMP=temp, WTEMP="")


def _current_page(change: dict[str, object] | None = None, index: int = 0) -> str:
    page: list[dict[str, object]] = json.loads(_read_current())
    if change is not None:
        page[index].update(change)
    return json.dumps(page)


def _current(body: str, run_id: str = RUN_A, ingested_at: datetime = INGESTED_AT) -> BronzeRow:
    return ("imgw", "synop", CURRENT_PARTITION, run_id, "synop.json", body, ingested_at)


def _archive(
    body: str, partition: str = YEARLY_PARTITION, run_id: str = RUN_A, member: str = "a.csv"
) -> BronzeRow:
    return ("imgw", "synop_archive", partition, run_id, member, body, INGESTED_AT)


def _build(
    spark: SparkSession,
    current: list[BronzeRow],
    archive: list[BronzeRow],
    from_date: date = date(2000, 1, 1),
    to_date: date = date(2099, 12, 31),
) -> DataFrame:
    return build_weather_hourly(
        spark.createDataFrame(current, BRONZE_SCHEMA),
        spark.createDataFrame(archive, BRONZE_SCHEMA),
        from_date,
        to_date,
    )


def _measurement(value: str, status: str) -> Decimal | None:
    # Oracle, written from the IMGW description and kept apart from the Spark code.
    return None if status in {"8", "9"} else Decimal(value)


def _cloud(value: str, status: str) -> tuple[int | None, bool | None]:
    if status in {"8", "9"}:
        return None, None
    return (None, True) if value == "9" else (int(value), False)


def _expected_archive(
    spark: SparkSession, body: str, run_id: str = RUN_A, ingested_at: datetime = INGESTED_AT
) -> DataFrame:
    rows = []
    for row in _rows(body):
        hour = datetime(int(row[ROK]), int(row[MC]), int(row[DZ]), int(row[GG]), tzinfo=UTC)
        cloud, obscured = _cloud(row[NOG], row[WNOG])
        rows.append(
            (
                row[NSP][-3:],
                row[NSP],
                row[1],
                hour,
                _measurement(row[TEMP], row[WTEMP]),
                _measurement(row[FWR], row[WFWR]),
                cloud,
                obscured,
                "archive",
                run_id,
                ingested_at,
            )
        )
    return spark.createDataFrame(rows, WEATHER_HOURLY_SCHEMA)


def _expected_current(
    spark: SparkSession, body: str, run_id: str = RUN_A, ingested_at: datetime = INGESTED_AT
) -> DataFrame:
    names = {item["id_stacji"]: item["stacja"] for item in json.loads(body)}
    rows = [
        (
            row.id_stacji[-3:],
            row.id_stacji,
            names[row.id_stacji],
            row.measured_at_utc,
            row.temperatura,
            row.predkosc_wiatru,
            None,
            None,
            "current",
            run_id,
            ingested_at,
        )
        for row in validate_synop(decode_json(body.encode("utf-8"), "IMGW"))
    ]
    return spark.createDataFrame(rows, WEATHER_HOURLY_SCHEMA)


def _micros(value: datetime) -> int:
    return (value - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)


def _only(rows: DataFrame, station_id: str) -> DataFrame:
    return rows.where(sf.col("station_id") == station_id)


@pytest.fixture(params=["UTC", "Europe/Warsaw"])
def any_session_tz(spark: SparkSession, request: pytest.FixtureRequest) -> Iterator[SparkSession]:
    # The hour fields are UTC (ADR 0021); the session time zone must not shift them.
    spark.conf.set("spark.sql.session.timeZone", str(request.param))
    yield spark
    spark.conf.set("spark.sql.session.timeZone", "UTC")


def test_current_fixture_gives_one_row_per_station(any_session_tz: SparkSession) -> None:
    body = _read_current()

    rows = _build(any_session_tz, [_current(body)], [])

    expected = _expected_current(any_session_tz, body)
    assert expected.count() == 62
    assertDataFrameEqual(rows, expected)


def test_yearly_archive_fixture_gives_every_hour(any_session_tz: SparkSession) -> None:
    body = _read_member(YEARLY_FIXTURE)

    rows = _build(any_session_tz, [], [_archive(body)])

    expected = _expected_archive(any_session_tz, body)
    assert expected.count() == 8759
    assertDataFrameEqual(rows, expected)


def test_monthly_archive_fixture_marks_obscured_sky(spark: SparkSession) -> None:
    body = _read_member(MONTHLY_FIXTURE)

    rows = _build(spark, [], [_archive(body, MONTHLY_PARTITION)])

    assertDataFrameEqual(rows, _expected_archive(spark, body))
    obscured = rows.where(sf.col("is_sky_obscured"))
    assert obscured.count() == 941
    assert obscured.where(sf.col("cloud_cover_oktas").isNotNull()).count() == 0
    assert rows.where(sf.col("is_sky_obscured").isNull()).count() == 16729


def test_values_and_names_are_kept_as_sent(spark: SparkSession) -> None:
    rows = _build(spark, [_current(_read_current())], [])

    (first,) = (
        _only(rows, "295").withColumn("observed", sf.unix_micros("observed_at_utc")).collect()
    )
    assert first["source_station_code"] == "12295"
    assert first["station_name"] == "Białystok"
    assert first["observed"] == _micros(datetime(2026, 11, 3, 17, tzinfo=UTC))
    assert str(first["temperature_c"]) == "7.2"
    assert str(first["wind_speed_ms"]) == "1.0"


type Parsed = tuple[Decimal | None, Decimal | None, int | None, bool | None]


@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        # temperature_c, wind_speed_ms, cloud_cover_oktas, is_sky_obscured
        ({"TEMP": "", "WTEMP": "8"}, (None, Decimal("2.0"), None, None)),
        # Older files wrote a missing value as 0 with the status (UWAGA!.txt, ADR 0021).
        ({"TEMP": "0", "WTEMP": "8", "FWR": "0", "WFWR": "9"}, (None, None, None, None)),
        ({"NOG": "0", "WNOG": "9"}, (Decimal("0.6"), Decimal("2.0"), None, None)),
        ({"NOG": "8", "WNOG": ""}, (Decimal("0.6"), Decimal("2.0"), 8, False)),
        ({"NOG": "9", "WNOG": ""}, (Decimal("0.6"), Decimal("2.0"), None, True)),
    ],
)
def test_archive_status_rules(
    spark: SparkSession, fields: dict[str, str], expected: Parsed
) -> None:
    (row,) = _yearly_lines(1)

    (result,) = _build(spark, [], [_archive(_dump([_set(row, **fields)]))]).collect()

    columns = ("temperature_c", "wind_speed_ms", "cloud_cover_oktas", "is_sky_obscured")
    assert tuple(result[column] for column in columns) == expected


def test_archive_wins_over_current(any_session_tz: SparkSession) -> None:
    (row,) = _yearly_lines(1)
    archive = _dump([_at_current_hour(row, "-3.4")])
    current = _read_current()

    rows = _build(any_session_tz, [_current(current, RUN_B)], [_archive(archive, run_id=RUN_A)])

    expected = _expected_current(any_session_tz, current, RUN_B).where(
        sf.col("station_id") != "295"
    )
    assertDataFrameEqual(rows, expected.unionByName(_expected_archive(any_session_tz, archive)))
    (bialystok,) = _only(rows, "295").collect()
    assert (bialystok["source"], str(bialystok["temperature_c"])) == ("archive", "-3.4")


def test_no_current_rows_gives_the_archive_rows(any_session_tz: SparkSession) -> None:
    # Prod has no current-hour ingest (ADR 0023, amendment 2026-11-11, #105).
    archive = _dump(_yearly_lines(3))

    rows = _build(any_session_tz, [], [_archive(archive)])

    assertDataFrameEqual(rows, _expected_archive(any_session_tz, archive))


def test_newest_archive_version_wins_whatever_the_layout(spark: SparkSession) -> None:
    (row,) = _yearly_lines(1)
    # The monthly file of the same month, replaced before the station-year file appeared.
    older_partition = "file=2025_01_s/last_modified=20260205T000000Z/sha256=" + "b" * 64
    older = _archive(_dump([_set(row, TEMP="1.0")]), older_partition)
    newer = _archive(_dump([_set(row, TEMP="2.0")]), YEARLY_PARTITION, RUN_B)

    rows = _build(spark, [], [newer, older])

    (result,) = rows.collect()
    assert (str(result["temperature_c"]), result["source_run_id"]) == ("2.0", RUN_B)


def test_same_last_modified_is_decided_by_sha256_then_run_id(spark: SparkSession) -> None:
    (row,) = _yearly_lines(1)
    low_hash = YEARLY_PARTITION.replace("sha256=6a", "sha256=00")
    by_hash = [
        _archive(_dump([_set(row, TEMP="1.0")]), low_hash, RUN_B),
        _archive(_dump([_set(row, TEMP="2.0")]), YEARLY_PARTITION, RUN_A),
    ]
    by_run = [
        _archive(_dump([_set(row, TEMP="1.0")]), YEARLY_PARTITION, RUN_A),
        _archive(_dump([_set(row, TEMP="2.0")]), YEARLY_PARTITION, RUN_B),
    ]

    (hash_winner,) = _build(spark, [], by_hash).collect()
    (run_winner,) = _build(spark, [], by_run).collect()

    assert (str(hash_winner["temperature_c"]), hash_winner["source_run_id"]) == ("2.0", RUN_A)
    assert (str(run_winner["temperature_c"]), run_winner["source_run_id"]) == ("2.0", RUN_B)


def test_newest_current_run_wins(spark: SparkSession) -> None:
    later = INGESTED_AT + timedelta(hours=1)
    first = _current(_read_current(), RUN_B)
    second = _current(_current_page({"temperatura": "8.1"}, index=0), RUN_A, later)
    tied = [
        _current(_read_current(), RUN_A),
        _current(_current_page({"temperatura": "8.1"}), RUN_B),
    ]

    rows = _build(spark, [first, second], [])
    tied_rows = _build(spark, tied, [])

    assertDataFrameEqual(rows, _expected_current(spark, second[5], RUN_A, later))
    assertDataFrameEqual(tied_rows, _expected_current(spark, tied[1][5], RUN_B))


def test_input_order_duplicates_and_older_runs_do_not_change_the_result(
    spark: SparkSession,
) -> None:
    lines = _yearly_lines(48)
    archive = [_archive(_dump(lines)), _archive(_dump(lines[:24]), run_id=RUN_B)]
    current = [_current(_read_current())]
    older_current = _current(
        _current_page({"temperatura": "-1.0"}), RUN_B, datetime(2026, 1, 1, tzinfo=UTC)
    )
    shuffled = [_archive(_dump(list(reversed(lines))), run_id=RUN_A)]

    rows = _build(spark, current, archive)
    again = _build(spark, [*current, *current, older_current], list(reversed(archive)))
    reordered = build_weather_hourly(
        spark.createDataFrame(current, BRONZE_SCHEMA).repartition(3),
        spark.createDataFrame([*shuffled, archive[1]], BRONZE_SCHEMA).repartition(3),
        date(2000, 1, 1),
        date(2099, 12, 31),
    )

    assert rows.count() == 62 + 48
    assertDataFrameEqual(again, rows)
    assertDataFrameEqual(reordered, rows)


def test_applied_twice_gives_the_same_result(spark: SparkSession) -> None:
    current = [_current(_read_current())]
    archive = [_archive(_dump(_yearly_lines(24)))]

    first = _build(spark, current, archive).collect()
    second = _build(spark, current, archive).collect()

    assert sorted(first) == sorted(second)


def test_range_keeps_both_ends_in_utc(any_session_tz: SparkSession) -> None:
    # 2025-01-01 00..23 and 2025-01-02 00..23 UTC; only the first day is in range.
    archive = [_archive(_dump(_yearly_lines(48)))]

    rows = _build(any_session_tz, [], archive, date(2025, 1, 1), date(2025, 1, 1))

    hours = [row[0] for row in rows.select(sf.unix_micros("observed_at_utc")).collect()]
    first = datetime(2025, 1, 1, tzinfo=UTC)
    assert sorted(hours) == [_micros(first + timedelta(hours=hour)) for hour in range(24)]


def test_select_synop_hours_keeps_both_ends(spark: SparkSession) -> None:
    partitions = ["2026-11-02T23", "2026-11-03T00", "2026-11-04T23", "2026-11-05T00"]
    bronze = spark.createDataFrame(
        [
            ("imgw", "synop", f"measured_at={p}", RUN_A, "synop.json", p, INGESTED_AT)
            for p in partitions
        ],
        BRONZE_SCHEMA,
    )

    selected = select_synop_hours(bronze, FIRST_DAY, date(2026, 11, 4))

    assert sorted(row["body"] for row in selected.collect()) == partitions[1:3]


@pytest.mark.parametrize(
    ("stem", "selected"),
    [
        ("2026_10_s", False),
        ("2026_11_s", True),
        ("2026_12_s", False),
        ("2025_295_s", False),
        ("2026_295_s", True),
    ],
)
def test_select_archive_files_by_month_or_year(
    spark: SparkSession, stem: str, *, selected: bool
) -> None:
    partition = YEARLY_PARTITION.replace("2025_295_s", stem)
    bronze = spark.createDataFrame([_archive("", partition)], BRONZE_SCHEMA)

    result = select_archive_files(bronze, FIRST_DAY, date(2026, 11, 30))

    assert result.count() == int(selected)


@pytest.mark.parametrize(
    "partition",
    [
        "file=2026_11/last_modified=20260331T064159Z/sha256=" + "a" * 64,
        "file=2026_11_s/last_modified=2026-03-31T06:41:59Z/sha256=" + "a" * 64,
        "file=2026_11_s/last_modified=20260331T064159Z/sha256=xyz",
    ],
)
def test_archive_partition_outside_the_layout_fails(spark: SparkSession, partition: str) -> None:
    rows = _build(spark, [], [_archive(_dump(_yearly_lines(1)), partition)])

    with pytest.raises(RAISED, match="IMGW synop_archive raw_partition"):
        rows.collect()


@pytest.mark.parametrize(
    ("fields", "field"),
    [
        ({"NSP": "35323029"}, "NSP"),
        ({"NSP": ""}, "NSP"),
        ({"ROK": ""}, "hour"),
        ({"MC": "13"}, "hour"),
        ({"GG": "24"}, "hour"),
        ({"TEMP": "0.65"}, "TEMP"),
        ({"TEMP": "abc"}, "TEMP"),
        ({"TEMP": "5", "WTEMP": "8"}, "TEMP"),
        ({"TEMP": "", "WTEMP": ""}, "TEMP"),
        ({"TEMP": "0.6", "WTEMP": "7"}, "TEMP"),
        ({"FWR": "-1"}, "FWR"),
        ({"NOG": "10", "WNOG": ""}, "NOG"),
    ],
)
def test_invalid_archive_field_fails(
    spark: SparkSession, fields: dict[str, str], field: str
) -> None:
    (row,) = _yearly_lines(1)
    rows = _build(spark, [], [_archive(_dump([_set(row, **fields)]))])

    with pytest.raises(RAISED, match=f"IMGW synop_archive row has a missing or invalid {field}"):
        rows.collect()


@pytest.mark.parametrize(
    ("change", "field"),
    [
        ({"id_stacji": "1229"}, "id_stacji"),
        ({"id_stacji": "353230295"}, "id_stacji"),
        ({"id_stacji": None}, "id_stacji"),
        ({"stacja": None}, "stacja"),
        ({"data_pomiaru": "03.11.2026"}, "hour"),
        ({"godzina_pomiaru": "24"}, "hour"),
        ({"godzina_pomiaru": "007"}, "hour"),
        ({"temperatura": "7.25"}, "temperatura"),
        ({"predkosc_wiatru": "1e3"}, "predkosc_wiatru"),
    ],
)
def test_invalid_current_field_fails(
    spark: SparkSession, change: dict[str, object], field: str
) -> None:
    rows = _build(spark, [_current(_current_page(change, index=3))], [])

    with pytest.raises(RAISED, match=f"IMGW synop row has a missing or invalid {field}"):
        rows.collect()


def test_missing_current_measurement_is_null(spark: SparkSession) -> None:
    body = _current_page({"temperatura": None, "predkosc_wiatru": None}, index=0)

    rows = _build(spark, [_current(body)], [])

    assertDataFrameEqual(rows, _expected_current(spark, body))


def test_unpadded_current_hour_is_accepted(spark: SparkSession) -> None:
    rows = _build(spark, [_current(_current_page({"godzina_pomiaru": "7"}, index=0))], [])

    hours = {row[0] for row in rows.select(sf.unix_micros("observed_at_utc")).collect()}
    assert _micros(datetime(2026, 11, 3, 7, tzinfo=UTC)) in hours


@pytest.mark.parametrize("body", ["[]", "{}", '[{"id_stacji": "12295"', "not json"])
def test_empty_or_malformed_current_page_fails(spark: SparkSession, body: str) -> None:
    rows = _build(spark, [_current(body)], [])

    with pytest.raises(RAISED):
        rows.collect()


def test_duplicate_hour_within_one_archive_run_fails(spark: SparkSession) -> None:
    (row,) = _yearly_lines(1)
    rows = _build(spark, [], [_archive(_dump([row, _set(row, TEMP="9.9")]))])

    with pytest.raises(RAISED, match="IMGW synop_archive run has the same station and hour twice"):
        rows.collect()


@pytest.mark.parametrize("fields", [108, 106], ids=["extra field", "missing field"])
def test_archive_row_with_wrong_field_count_fails(spark: SparkSession, fields: int) -> None:
    (row,) = _yearly_lines(1)
    rows = _build(spark, [], [_archive(_dump([[*row, "extra"][:fields]]))])

    with pytest.raises(RAISED, match="MALFORMED_RECORD_IN_PARSING"):
        rows.collect()
