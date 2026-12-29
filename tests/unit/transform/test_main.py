import pytest
from databricks.sdk.service.jobs import RunResultState

from energy_lakehouse.transform.__main__ import main


@pytest.fixture(autouse=True)
def settings_environment(monkeypatch) -> None:
    monkeypatch.setenv("ENERGY_LAKEHOUSE_ENVIRONMENT", "dev")
    monkeypatch.setenv("ENERGY_LAKEHOUSE_DATABRICKS_PROFILE", "energy-lakehouse-dev-ingest")


@pytest.mark.parametrize(
    ("source", "report", "parameters"),
    [
        ("pse", "rce-pln", ("pse", "rce-pln", "2026-10-01", "2026-11-07")),
        ("pse", "his-wlk-cal", ("pse", "his-wlk-cal", "2026-10-01", "2026-11-05")),
        ("imgw", "synop", ("imgw", "synop", "2026-10-30", "2026-11-06")),
        ("imgw", "synop_archive", ("imgw", "synop_archive", "", "")),
    ],
)
def test_scheduled_derives_the_range_from_the_run_time(jobs, source, report, parameters) -> None:
    assert main(["scheduled", source, report, "2026-11-06T15:30:00Z"], jobs=jobs) == 0

    keys = ("source", "report", "from_date", "to_date")
    assert jobs.listed_names == ["bronze-dev"]
    assert jobs.started[0][1] == dict(zip(keys, parameters, strict=True))


def test_layer_defaults_to_bronze(jobs) -> None:
    argv = ["scheduled", "pse", "rce-pln", "2026-11-06T15:30:00Z", "--layer", "bronze"]

    assert main(argv, jobs=jobs) == 0

    assert jobs.listed_names == ["bronze-dev"]


def test_scheduled_silver_gets_the_bronze_rce_pln_dates(jobs) -> None:
    argv = ["scheduled", "pse", "rce-pln", "2026-11-06T15:30:00Z", "--layer", "silver"]

    assert main(argv, jobs=jobs) == 0

    assert jobs.listed_names == ["silver-dev"]
    assert jobs.started[0][1] == {
        "report": "rce-pln",
        "from_date": "2026-10-01",
        "to_date": "2026-11-07",
    }


def test_scheduled_silver_his_wlk_cal_gets_the_bronze_his_wlk_cal_dates(jobs) -> None:
    run_time = "2026-11-06T15:30:00Z"

    assert main(["scheduled", "pse", "his-wlk-cal", run_time], jobs=jobs) == 0
    assert main(["scheduled", "pse", "his-wlk-cal", run_time, "--layer", "silver"], jobs=jobs) == 0

    assert jobs.listed_names == ["bronze-dev", "silver-dev"]
    bronze, silver = (parameters for _, parameters in jobs.started)
    assert bronze is not None
    assert silver == {
        "report": "his-wlk-cal",
        "from_date": bronze["from_date"],
        "to_date": bronze["to_date"],
    }
    assert silver["from_date"] == "2026-10-01"
    assert silver["to_date"] == "2026-11-05"


def test_scheduled_silver_synop_gets_the_first_ingested_month_to_the_run_date(jobs) -> None:
    run_time = "2026-11-06T15:30:00Z"

    assert main(["scheduled", "imgw", "synop", run_time], jobs=jobs) == 0
    assert main(["scheduled", "imgw", "synop", run_time, "--layer", "silver"], jobs=jobs) == 0

    assert jobs.listed_names == ["bronze-dev", "silver-dev"]
    bronze, silver = (parameters for _, parameters in jobs.started)
    assert bronze is not None
    assert (bronze["from_date"], bronze["to_date"]) == ("2026-10-30", "2026-11-06")
    assert silver == {"report": "synop", "from_date": "2026-01-01", "to_date": "2026-11-06"}


def test_manual_silver_synop_passes_the_given_dates(jobs) -> None:
    argv = ["manual", "imgw", "synop", "--from-date", "2025-01-01", "--to-date", "2026-11-11"]

    assert main([*argv, "--layer", "silver"], jobs=jobs) == 0

    assert jobs.started[0][1] == {
        "report": "synop",
        "from_date": "2025-01-01",
        "to_date": "2026-11-11",
    }


def test_manual_silver_passes_the_given_dates(jobs) -> None:
    argv = ["manual", "pse", "rce-pln", "--from-date", "2024-06-14", "--to-date", "2026-11-06"]

    assert main([*argv, "--layer", "silver"], jobs=jobs) == 0

    assert jobs.listed_names == ["silver-dev"]
    assert jobs.started[0][1] == {
        "report": "rce-pln",
        "from_date": "2024-06-14",
        "to_date": "2026-11-06",
    }


def test_scheduled_gold_starts_its_job_without_parameters(jobs) -> None:
    argv = ["scheduled", "pse", "rce-pln", "2026-11-06T15:30:00Z", "--layer", "gold"]

    assert main(argv, jobs=jobs) == 0

    assert jobs.listed_names == ["gold-dev"]
    assert jobs.started[0][1] is None


def test_failed_gold_run_returns_one(build_run, jobs, capsys) -> None:
    jobs.outcome = build_run(RunResultState.FAILED, "Task dbt failed")
    argv = ["scheduled", "pse", "rce-pln", "2026-11-06T15:30:00Z", "--layer", "gold"]

    assert main(argv, jobs=jobs) == 1

    assert capsys.readouterr().err.startswith("error: gold-dev run 7001 ended with result FAILED")


def test_manual_passes_the_given_dates(jobs) -> None:
    argv = ["manual", "pse", "rce-pln", "--from-date", "2024-06-14", "--to-date", "2024-06-30"]

    assert main(argv, jobs=jobs) == 0

    assert jobs.started[0][1] == {
        "source": "pse",
        "report": "rce-pln",
        "from_date": "2024-06-14",
        "to_date": "2024-06-30",
    }


def test_manual_archive_without_dates(jobs) -> None:
    assert main(["manual", "imgw", "synop_archive"], jobs=jobs) == 0

    assert jobs.started[0][1] == {
        "source": "imgw",
        "report": "synop_archive",
        "from_date": "",
        "to_date": "",
    }


def test_failed_run_returns_one_with_one_line_on_stderr(build_run, jobs, capsys) -> None:
    jobs.outcome = build_run(RunResultState.FAILED, "Task bronze failed\nwith a traceback")

    assert main(["scheduled", "pse", "rce-pln", "2026-11-06T15:30:00Z"], jobs=jobs) == 1

    err = capsys.readouterr().err
    assert err.startswith("error: bronze-dev run 7001 ended with result FAILED")
    assert err.count("\n") == 1


def test_missing_settings_return_one_before_any_call(jobs, monkeypatch, capsys) -> None:
    monkeypatch.delenv("ENERGY_LAKEHOUSE_ENVIRONMENT")

    assert main(["manual", "imgw", "synop_archive"], jobs=jobs) == 1

    assert "ENERGY_LAKEHOUSE_ENVIRONMENT" in capsys.readouterr().err
    assert jobs.started == []


@pytest.mark.parametrize(
    "argv",
    [
        ["scheduled", "pse", "rce-pln", "2026-11-06T16:30:00+01:00"],
        ["scheduled", "pse", "rce-pln", "2026-11-06T15:30:00"],
        ["scheduled", "pse", "synop", "2026-11-06T15:30:00Z"],
        ["scheduled", "imgw", "synop_archive"],
        ["scheduled", "pse/rce-pln", "2026-11-06T15:30:00Z"],
        ["manual", "pse", "rce-pln"],
        ["manual", "pse", "rce-pln", "--from-date", "2026-11-02", "--to-date", "2026-11-01"],
        ["manual", "pse", "rce-pln", "--from-date", "20261101", "--to-date", "2026-11-01"],
        ["manual", "imgw", "synop_archive", "--from-date", "2026-11-01"],
        ["manual", "imgw", "archive"],
        ["scheduled", "imgw", "synop_archive", "2026-11-06T15:30:00Z", "--layer", "silver"],
        ["manual", "imgw", "synop_archive", "--layer", "silver"],
        ["manual", "pse", "rce-pln", "--layer", "silver"],
        ["manual", "imgw", "synop", "--layer", "silver"],
        ["manual", "pse", "his-wlk-cal", "--from-date", "2026-11-01", "--layer", "silver"],
        ["scheduled", "imgw", "synop", "2026-11-06T15:30:00Z", "--layer", "gold"],
        ["scheduled", "pse", "his-wlk-cal", "2026-11-06T15:30:00Z", "--layer", "gold"],
        ["scheduled", "imgw", "synop_archive", "2026-11-06T15:30:00Z", "--layer", "gold"],
        ["manual", "imgw", "synop_archive", "--layer", "gold"],
        ["scheduled", "pse", "rce-pln", "2026-11-06T15:30:00Z", "--layer", "platinum"],
    ],
)
def test_invalid_arguments_exit_two_without_any_call(jobs, argv) -> None:
    with pytest.raises(SystemExit) as exit_info:
        main(argv, jobs=jobs)

    assert exit_info.value.code == 2
    assert jobs.listed_names == []
