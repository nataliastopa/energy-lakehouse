import logging
import re
from datetime import date, timedelta
from pathlib import Path

import pytest
from databricks.sdk.errors import OperationFailed, OperationTimeout
from databricks.sdk.service.jobs import BaseJob, RunResultState

from energy_lakehouse.errors import JobRunError
from energy_lakehouse.transform.schedule import JobRequest
from energy_lakehouse.transform.trigger import WAIT_TIMEOUT, run_bronze, run_gold, run_silver

RESOURCES = Path(__file__).parents[3] / "resources"
PSE = JobRequest("pse", "rce-pln", date(2026, 10, 31), date(2026, 11, 7))
ARCHIVE = JobRequest("imgw", "synop_archive", None, None)
IDENTITY = "run_id=7001 source=pse report=rce-pln partition=2026-10-31..2026-11-07"


def test_success_starts_the_job_by_name_with_its_parameters(jobs, caplog) -> None:
    caplog.set_level(logging.INFO)

    assert run_bronze(jobs, "dev", PSE) == 7001

    assert jobs.listed_names == ["bronze-dev"]
    assert jobs.started == [
        (
            42,
            {
                "source": "pse",
                "report": "rce-pln",
                "from_date": "2026-10-31",
                "to_date": "2026-11-07",
            },
        )
    ]
    assert jobs.waiters[0].timeouts == [WAIT_TIMEOUT]
    assert jobs.cancelled == []
    assert f"bronze-dev succeeded: {IDENTITY}" in caplog.messages


def test_undated_report_passes_empty_dates(jobs) -> None:
    run_bronze(jobs, "prod", ARCHIVE)

    assert jobs.listed_names == ["bronze-prod"]
    assert jobs.started[0][1] == {
        "source": "imgw",
        "report": "synop_archive",
        "from_date": "",
        "to_date": "",
    }


def test_wait_ends_before_the_airflow_execution_timeout() -> None:
    # execution_timeout in airflow/dags/ingestion_defaults.py; cancel_run needs the rest.
    assert timedelta(minutes=20) > WAIT_TIMEOUT


def test_every_job_times_out_between_the_wait_and_the_airflow_execution_timeout() -> None:
    limits: dict[str, list[int]] = {}
    for path in RESOURCES.glob("*.yml"):
        # Job keys have four spaces and the job's own settings six; a task's timeout is deeper.
        _, _, jobs = path.read_text(encoding="utf-8").partition("\n  jobs:\n")
        for key, settings in re.findall(r"^ {4}(\w+):\n((?: {6}.*\n|\n)+)", jobs, re.MULTILINE):
            found = re.findall(r"^ {6}timeout_seconds: (\d+)$", settings, re.MULTILINE)
            limits[key] = [int(value) for value in found]

    assert limits.keys() == {"bronze", "silver", "gold"}
    for values in limits.values():
        assert len(values) == 1
        assert WAIT_TIMEOUT < timedelta(seconds=values[0]) < timedelta(minutes=20)


@pytest.mark.parametrize(
    "result_state",
    [
        RunResultState.FAILED,
        RunResultState.CANCELED,
        RunResultState.SUCCESS_WITH_FAILURES,
        RunResultState.MAXIMUM_CONCURRENT_RUNS_REACHED,
        None,
    ],
)
def test_any_result_but_success_fails(build_run, jobs, caplog, result_state) -> None:
    # The SDK waiter returns normally on TERMINATED and SKIPPED, whatever the result.
    jobs.outcome = build_run(result_state, "Task bronze failed")

    with pytest.raises(JobRunError, match="Task bronze failed"):
        run_bronze(jobs, "dev", PSE)

    assert jobs.cancelled == []
    assert any(m.startswith(f"bronze-dev did not succeed: {IDENTITY}") for m in caplog.messages)


def test_run_without_state_fails(build_run, jobs) -> None:
    run = build_run(RunResultState.SUCCESS)
    run.state = None
    jobs.outcome = run

    with pytest.raises(JobRunError, match="result None"):
        run_bronze(jobs, "dev", PSE)


@pytest.mark.parametrize(
    "error", [TimeoutError("timed out after 0:15:00"), OperationTimeout("timed out")]
)
def test_timeout_cancels_the_run_and_fails(jobs, caplog, error) -> None:
    jobs.outcome = error

    with pytest.raises(JobRunError, match="not finished after 0:15:00"):
        run_bronze(jobs, "dev", PSE)

    assert jobs.cancelled == [7001]
    assert f"bronze-dev not finished after 0:15:00, cancelling: {IDENTITY}" in caplog.messages


def test_internal_error_fails_without_cancel(jobs, caplog) -> None:
    jobs.outcome = OperationFailed("failed to reach TERMINATED or SKIPPED, got INTERNAL_ERROR")

    with pytest.raises(JobRunError, match="INTERNAL_ERROR"):
        run_bronze(jobs, "dev", PSE)

    assert jobs.cancelled == []
    assert any(m.startswith(f"bronze-dev failed: {IDENTITY}") for m in caplog.messages)


@pytest.mark.parametrize(
    ("found", "count"),
    [([], 0), ([BaseJob(job_id=1), BaseJob(job_id=2)], 2), ([BaseJob(job_id=None)], 1)],
)
def test_job_must_be_found_exactly_once(jobs, found, count) -> None:
    jobs.jobs = found

    with pytest.raises(JobRunError, match=f"expected one job named bronze-dev, found {count}"):
        run_bronze(jobs, "dev", PSE)

    assert jobs.started == []


def test_silver_starts_its_job_with_the_report_and_dates(jobs, caplog) -> None:
    caplog.set_level(logging.INFO)

    assert run_silver(jobs, "dev", PSE) == 7001

    assert jobs.listed_names == ["silver-dev"]
    assert jobs.started == [
        (42, {"report": "rce-pln", "from_date": "2026-10-31", "to_date": "2026-11-07"})
    ]
    assert jobs.waiters[0].timeouts == [WAIT_TIMEOUT]
    assert f"silver-dev succeeded: {IDENTITY}" in caplog.messages


def test_silver_passes_the_report_of_the_request(jobs) -> None:
    request = JobRequest("pse", "his-wlk-cal", date(2026, 10, 29), date(2026, 11, 5))

    run_silver(jobs, "prod", request)

    assert jobs.listed_names == ["silver-prod"]
    assert jobs.started == [
        (42, {"report": "his-wlk-cal", "from_date": "2026-10-29", "to_date": "2026-11-05"})
    ]


def test_silver_synop_passes_report_synop_and_its_range(jobs, caplog) -> None:
    caplog.set_level(logging.INFO)
    request = JobRequest("imgw", "synop", date(2026, 10, 1), date(2026, 11, 6))

    run_silver(jobs, "dev", request)

    assert jobs.listed_names == ["silver-dev"]
    assert jobs.started == [
        (42, {"report": "synop", "from_date": "2026-10-01", "to_date": "2026-11-06"})
    ]
    identity = "run_id=7001 source=imgw report=synop partition=2026-10-01..2026-11-06"
    assert f"silver-dev succeeded: {identity}" in caplog.messages


def test_silver_timeout_cancels_the_run_and_fails(jobs) -> None:
    jobs.outcome = TimeoutError("timed out after 0:15:00")

    with pytest.raises(JobRunError, match="silver-dev run 7001 not finished after 0:15:00"):
        run_silver(jobs, "dev", PSE)

    assert jobs.cancelled == [7001]


def test_silver_any_result_but_success_fails(build_run, jobs) -> None:
    jobs.outcome = build_run(RunResultState.SUCCESS_WITH_FAILURES, "Task silver failed")

    with pytest.raises(JobRunError, match="silver-dev run 7001 ended with result"):
        run_silver(jobs, "dev", PSE)

    assert jobs.cancelled == []


def test_silver_rejects_an_undated_request(jobs) -> None:
    with pytest.raises(ValueError, match="silver-dev requires from_date and to_date"):
        run_silver(jobs, "dev", ARCHIVE)

    assert jobs.listed_names == []


def test_gold_starts_its_job_without_parameters(jobs, caplog) -> None:
    caplog.set_level(logging.INFO)

    assert run_gold(jobs, "dev", PSE) == 7001

    assert jobs.listed_names == ["gold-dev"]
    # resources/gold.yml declares no job parameters.
    assert jobs.started == [(42, None)]
    assert jobs.waiters[0].timeouts == [WAIT_TIMEOUT]
    assert jobs.cancelled == []
    assert f"gold-dev succeeded: {IDENTITY}" in caplog.messages


def test_gold_timeout_cancels_the_run_and_fails(jobs) -> None:
    jobs.outcome = OperationTimeout("timed out")

    with pytest.raises(JobRunError, match="gold-dev run 7001 not finished after 0:15:00"):
        run_gold(jobs, "dev", PSE)

    assert jobs.cancelled == [7001]


@pytest.mark.parametrize("result_state", [RunResultState.FAILED, RunResultState.CANCELED, None])
def test_gold_any_result_but_success_fails(build_run, jobs, result_state) -> None:
    jobs.outcome = build_run(result_state, "Task dbt failed")

    with pytest.raises(JobRunError, match=r"gold-dev run 7001 ended with result .*Task dbt failed"):
        run_gold(jobs, "dev", PSE)

    assert jobs.cancelled == []


def test_gold_internal_error_fails_without_cancel(jobs) -> None:
    jobs.outcome = OperationFailed("failed to reach TERMINATED or SKIPPED, got INTERNAL_ERROR")

    with pytest.raises(JobRunError, match=r"gold-dev run 7001 failed: .*INTERNAL_ERROR"):
        run_gold(jobs, "dev", PSE)

    assert jobs.cancelled == []


def test_gold_job_must_be_found_exactly_once(jobs) -> None:
    jobs.jobs = [BaseJob(job_id=1), BaseJob(job_id=2)]

    with pytest.raises(JobRunError, match="expected one job named gold-prod, found 2"):
        run_gold(jobs, "prod", PSE)

    assert jobs.started == []
