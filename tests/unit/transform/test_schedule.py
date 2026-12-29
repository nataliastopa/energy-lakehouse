from calendar import monthrange
from datetime import UTC, date, datetime, time, timedelta

import pytest

from energy_lakehouse.ingestion.imgw.archive.schedule import list_scheduled_months
from energy_lakehouse.timeutils import WARSAW
from energy_lakehouse.transform.schedule import (
    JobRequest,
    build_manual_request,
    build_scheduled_request,
    check_layer,
)

# 16:30 Europe/Warsaw, the transform schedule, on ordinary and DST days.
WINTER = datetime(2026, 11, 6, 15, 30, tzinfo=UTC)
FALL_BACK = datetime(2026, 10, 25, 15, 30, tzinfo=UTC)
SPRING_FORWARD = datetime(2026, 3, 29, 14, 30, tzinfo=UTC)
MARCH_FIRST = datetime(2026, 3, 1, 15, 30, tzinfo=UTC)
YEAR_END = datetime(2026, 12, 31, 15, 30, tzinfo=UTC)
NEW_YEAR = datetime(2027, 1, 1, 15, 30, tzinfo=UTC)
# Still November in UTC.
AFTER_WARSAW_MIDNIGHT = datetime(2026, 12, 1, 0, 30, tzinfo=WARSAW)


@pytest.mark.parametrize("layer", ["bronze", "silver"])
@pytest.mark.parametrize(
    ("run_time", "from_date", "rce_pln_to", "his_wlk_cal_to"),
    [
        (WINTER, date(2026, 10, 1), date(2026, 11, 7), date(2026, 11, 5)),
        (FALL_BACK, date(2026, 9, 1), date(2026, 10, 26), date(2026, 10, 24)),
        (SPRING_FORWARD, date(2026, 2, 1), date(2026, 3, 30), date(2026, 3, 28)),
        (MARCH_FIRST, date(2026, 2, 1), date(2026, 3, 2), date(2026, 2, 28)),
        (YEAR_END, date(2026, 11, 1), date(2027, 1, 1), date(2026, 12, 30)),
        (NEW_YEAR, date(2026, 12, 1), date(2027, 1, 2), date(2026, 12, 31)),
        (AFTER_WARSAW_MIDNIGHT, date(2026, 11, 1), date(2026, 12, 2), date(2026, 11, 30)),
    ],
    ids=[
        "ordinary-day",
        "fall-back",
        "spring-forward",
        "march-first",
        "year-end",
        "new-year",
        "after-warsaw-midnight",
    ],
)
def test_pse_runs_from_the_previous_warsaw_month_to_the_ingested_business_date(
    run_time, from_date, rce_pln_to, his_wlk_cal_to, layer
) -> None:
    assert build_scheduled_request("pse", "rce-pln", run_time, layer=layer) == JobRequest(
        "pse", "rce-pln", from_date, rce_pln_to
    )
    assert build_scheduled_request("pse", "his-wlk-cal", run_time, layer=layer) == JobRequest(
        "pse", "his-wlk-cal", from_date, his_wlk_cal_to
    )


@pytest.mark.parametrize("run_time", [WINTER, FALL_BACK, SPRING_FORWARD, YEAR_END, NEW_YEAR])
def test_bronze_synop_covers_eight_dates_both_ends_included(run_time) -> None:
    request = build_scheduled_request("imgw", "synop", run_time)
    assert request.from_date is not None
    assert request.to_date == run_time.date()
    assert request.to_date - request.from_date == timedelta(days=7)


def test_synop_ends_at_the_utc_date_of_the_run() -> None:
    assert build_scheduled_request("imgw", "synop", WINTER) == JobRequest(
        "imgw", "synop", date(2026, 10, 30), date(2026, 11, 6)
    )


def test_synop_uses_the_utc_date_not_the_warsaw_date() -> None:
    # 00:30 in Warsaw on 2026-11-07 is still 2026-11-06 in UTC; IMGW hours are UTC (ADR 0005).
    run_time = datetime(2026, 11, 7, 0, 30, tzinfo=WARSAW)
    assert build_scheduled_request("imgw", "synop", run_time).to_date == date(2026, 11, 6)


@pytest.mark.parametrize(
    ("run_time", "from_date", "to_date"),
    [
        (WINTER, date(2026, 1, 1), date(2026, 11, 6)),
        (SPRING_FORWARD, date(2026, 1, 1), date(2026, 3, 29)),
        (FALL_BACK, date(2026, 1, 1), date(2026, 10, 25)),
        # 00:30 Warsaw on the first of a month is still the last day of the previous month in UTC.
        (AFTER_WARSAW_MIDNIGHT, date(2026, 1, 1), date(2026, 11, 30)),
        (YEAR_END, date(2026, 1, 1), date(2026, 12, 31)),
        (datetime(2027, 1, 1, 0, 30, tzinfo=WARSAW), date(2026, 1, 1), date(2026, 12, 31)),
        (NEW_YEAR, date(2026, 1, 1), date(2027, 1, 1)),
        (datetime(2027, 1, 31, 16, 30, tzinfo=WARSAW), date(2026, 1, 1), date(2027, 1, 31)),
        (datetime(2027, 2, 1, 0, 30, tzinfo=WARSAW), date(2026, 1, 1), date(2027, 1, 31)),
        (datetime(2027, 2, 1, 16, 30, tzinfo=WARSAW), date(2027, 1, 1), date(2027, 2, 1)),
        (datetime(2027, 3, 1, 16, 30, tzinfo=WARSAW), date(2027, 1, 1), date(2027, 3, 1)),
    ],
    ids=[
        "ordinary-day",
        "spring-forward",
        "fall-back",
        "after-warsaw-midnight",
        "year-end",
        "new-year-after-warsaw-midnight",
        "new-year",
        "january-last",
        "february-first-after-warsaw-midnight",
        "february-first",
        "march-first",
    ],
)
def test_silver_synop_runs_from_the_first_ingested_month_to_the_utc_run_date(
    run_time: datetime, from_date: date, to_date: date
) -> None:
    assert build_scheduled_request("imgw", "synop", run_time, layer="silver") == JobRequest(
        "imgw", "synop", from_date, to_date
    )


@pytest.mark.parametrize("local_time", [time(0, 30), time(16, 30)], ids=["00:30", "16:30"])
def test_silver_synop_covers_every_month_the_archive_ingest_requests(local_time: time) -> None:
    first_day = date(2026, 12, 1)
    for offset in range((date(2027, 3, 31) - first_day).days + 1):
        run_time = datetime.combine(first_day + timedelta(days=offset), local_time, tzinfo=WARSAW)
        run_date = run_time.astimezone(UTC).date()
        months = [scheduled.file for scheduled in list_scheduled_months(run_time)]
        # Without this the loop below would pass on an empty list.
        assert months, run_time

        request = build_scheduled_request("imgw", "synop", run_time, layer="silver")

        assert request.from_date is not None
        assert request.to_date is not None
        for month in months:
            month_end = date(month.year, month.month, monthrange(month.year, month.month)[1])
            assert request.from_date <= date(month.year, month.month, 1), (run_time, month)
            assert request.to_date >= min(month_end, run_date), (run_time, month)


@pytest.mark.parametrize(
    ("source", "report"), [("pse", "rce-pln"), ("pse", "his-wlk-cal"), ("imgw", "synop")]
)
def test_layer_changes_no_range_but_silver_synop(source, report) -> None:
    bronze = build_scheduled_request(source, report, WINTER)

    assert build_scheduled_request(source, report, WINTER, layer="bronze") == bronze
    assert build_scheduled_request(source, report, WINTER, layer="gold") == bronze
    if report != "synop":
        assert build_scheduled_request(source, report, WINTER, layer="silver") == bronze


def test_silver_synop_rejects_naive_run_time() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        build_scheduled_request(
            "imgw",
            "synop",
            datetime(2026, 11, 6, 15, 30),  # noqa: DTZ001
            layer="silver",
        )


def test_archive_takes_no_dates() -> None:
    assert build_scheduled_request("imgw", "synop_archive", WINTER) == JobRequest(
        "imgw", "synop_archive", None, None
    )


@pytest.mark.parametrize(("source", "report"), [("pse", "rce-pln"), ("imgw", "synop")])
def test_scheduled_rejects_naive_run_time(source, report) -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        build_scheduled_request(source, report, datetime(2026, 11, 6, 15, 30))  # noqa: DTZ001


def test_scheduled_rejects_unknown_report() -> None:
    with pytest.raises(ValueError, match="unknown source/report pse/synop"):
        build_scheduled_request("pse", "synop", WINTER)


def test_manual_dated_report() -> None:
    assert build_manual_request(
        "imgw", "synop", date(2026, 11, 1), date(2026, 11, 1)
    ) == JobRequest("imgw", "synop", date(2026, 11, 1), date(2026, 11, 1))


def test_manual_archive_without_dates() -> None:
    assert build_manual_request("imgw", "synop_archive", None, None) == JobRequest(
        "imgw", "synop_archive", None, None
    )


@pytest.mark.parametrize(
    ("source", "report", "from_date", "to_date", "message"),
    [
        ("pse", "rce-pln", None, date(2026, 11, 1), "requires --from-date and --to-date"),
        ("pse", "rce-pln", date(2026, 11, 1), None, "requires --from-date and --to-date"),
        ("pse", "rce-pln", date(2026, 11, 2), date(2026, 11, 1), "is after --to-date"),
        ("imgw", "synop_archive", date(2026, 11, 1), None, "takes no --from-date or --to-date"),
        ("imgw", "archive", None, None, "unknown source/report imgw/archive"),
    ],
)
def test_manual_rejects_invalid_requests(source, report, from_date, to_date, message) -> None:
    with pytest.raises(ValueError, match=message):
        build_manual_request(source, report, from_date, to_date)


@pytest.mark.parametrize(
    ("layer", "source", "report"),
    [
        ("bronze", "pse", "rce-pln"),
        ("bronze", "imgw", "synop_archive"),
        ("silver", "pse", "rce-pln"),
        ("silver", "pse", "his-wlk-cal"),
        ("silver", "imgw", "synop"),
        ("gold", "pse", "rce-pln"),
    ],
)
def test_check_layer_accepts(layer, source, report) -> None:
    check_layer(layer, source, report)


def test_silver_layer_rejects_the_archive() -> None:
    with pytest.raises(ValueError, match="layer silver has no job for imgw/synop_archive"):
        check_layer("silver", "imgw", "synop_archive")


@pytest.mark.parametrize(
    ("source", "report"),
    [("pse", "his-wlk-cal"), ("imgw", "synop"), ("imgw", "synop_archive")],
)
def test_gold_layer_takes_only_rce_pln(source, report) -> None:
    with pytest.raises(ValueError, match=f"layer gold has no job for {source}/{report}"):
        check_layer("gold", source, report)
