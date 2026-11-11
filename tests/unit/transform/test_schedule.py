from datetime import UTC, date, datetime, timedelta

import pytest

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


@pytest.mark.parametrize(
    ("run_time", "report", "from_date", "to_date"),
    [
        (WINTER, "rce-pln", date(2026, 10, 31), date(2026, 11, 7)),
        (WINTER, "his-wlk-cal", date(2026, 10, 29), date(2026, 11, 5)),
        (FALL_BACK, "rce-pln", date(2026, 10, 19), date(2026, 10, 26)),
        (FALL_BACK, "his-wlk-cal", date(2026, 10, 17), date(2026, 10, 24)),
        (SPRING_FORWARD, "rce-pln", date(2026, 3, 23), date(2026, 3, 30)),
        (SPRING_FORWARD, "his-wlk-cal", date(2026, 3, 21), date(2026, 3, 28)),
    ],
)
def test_pse_ends_at_business_date_of_the_ingest_run(run_time, report, from_date, to_date) -> None:
    assert build_scheduled_request("pse", report, run_time) == JobRequest(
        "pse", report, from_date, to_date
    )


def test_lookback_covers_eight_dates_both_ends_included() -> None:
    request = build_scheduled_request("pse", "rce-pln", WINTER)
    assert request.from_date is not None
    assert request.to_date is not None
    assert request.to_date - request.from_date == timedelta(days=7)


def test_pse_range_crosses_the_year() -> None:
    run_time = datetime(2027, 1, 1, 15, 30, tzinfo=UTC)
    assert build_scheduled_request("pse", "rce-pln", run_time) == JobRequest(
        "pse", "rce-pln", date(2026, 12, 26), date(2027, 1, 2)
    )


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
        (WINTER, date(2026, 10, 1), date(2026, 11, 6)),
        # 00:30 Warsaw on 2026-12-01 is still November in UTC, so October is the previous month.
        (datetime(2026, 12, 1, 0, 30, tzinfo=WARSAW), date(2026, 10, 1), date(2026, 11, 30)),
        (datetime(2026, 12, 1, 15, 30, tzinfo=UTC), date(2026, 11, 1), date(2026, 12, 1)),
        (datetime(2026, 3, 1, 15, 30, tzinfo=UTC), date(2026, 2, 1), date(2026, 3, 1)),
        (datetime(2027, 1, 1, 15, 30, tzinfo=UTC), date(2026, 12, 1), date(2027, 1, 1)),
        (datetime(2027, 1, 31, 15, 30, tzinfo=UTC), date(2026, 12, 1), date(2027, 1, 31)),
    ],
)
def test_silver_synop_starts_on_the_first_day_of_the_previous_utc_month(
    run_time, from_date, to_date
) -> None:
    assert build_scheduled_request("imgw", "synop", run_time, layer="silver") == JobRequest(
        "imgw", "synop", from_date, to_date
    )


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
