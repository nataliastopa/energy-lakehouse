import logging
from collections.abc import Iterator
from datetime import timedelta
from typing import Protocol

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import OperationFailed
from databricks.sdk.service.jobs import BaseJob, Run, RunResultState

from energy_lakehouse.errors import JobRunError
from energy_lakehouse.raw_layout import Environment
from energy_lakehouse.transform.schedule import JobRequest

logger = logging.getLogger(__name__)

# execution_timeout in airflow/dags/ingestion_defaults.py is 20 minutes; the remaining 5 leave
# time for cancel_run before Airflow kills the task (ADR 0013).
WAIT_TIMEOUT = timedelta(minutes=15)


class RunWaiter(Protocol):
    # Wait[Run] from run_now exposes the started run's id before the run ends.
    @property
    def run_id(self) -> int: ...
    def result(self, timeout: timedelta = ...) -> Run: ...


class JobsClient(Protocol):
    def list(self, *, name: str | None = None) -> Iterator[BaseJob]: ...
    def run_now(
        self, job_id: int, *, job_parameters: dict[str, str] | None = None
    ) -> RunWaiter: ...
    def cancel_run(self, run_id: int) -> object: ...


def create_jobs_client(profile: str) -> JobsClient:
    return WorkspaceClient(profile=profile).jobs


def build_job_name(environment: Environment) -> str:
    return f"bronze-{environment}"


def build_silver_job_name(environment: Environment) -> str:
    return f"silver-{environment}"


def build_gold_job_name(environment: Environment) -> str:
    return f"gold-{environment}"


def build_job_parameters(request: JobRequest) -> dict[str, str]:
    # The bundle declares every parameter; an empty one means "not given" (resources/bronze.yml).
    return {
        "source": request.source,
        "report": request.report,
        "from_date": request.from_date.isoformat() if request.from_date else "",
        "to_date": request.to_date.isoformat() if request.to_date else "",
    }


def build_silver_job_parameters(job_name: str, request: JobRequest) -> dict[str, str]:
    # resources/silver.yml declares the report and the date range; the silver job rejects an
    # empty range.
    if request.from_date is None or request.to_date is None:
        msg = f"{job_name} requires from_date and to_date, got {request}"
        raise ValueError(msg)
    return {
        "report": request.report,
        "from_date": request.from_date.isoformat(),
        "to_date": request.to_date.isoformat(),
    }


def run_bronze(jobs: JobsClient, environment: Environment, request: JobRequest) -> int:
    return _run_job(jobs, build_job_name(environment), build_job_parameters(request), request)


def run_silver(jobs: JobsClient, environment: Environment, request: JobRequest) -> int:
    job_name = build_silver_job_name(environment)
    parameters = build_silver_job_parameters(job_name, request)
    return _run_job(jobs, job_name, parameters, request)


def run_gold(jobs: JobsClient, environment: Environment, request: JobRequest) -> int:
    # resources/gold.yml declares no parameters: dbt builds every gold model on each run.
    return _run_job(jobs, build_gold_job_name(environment), None, request)


def _run_job(
    jobs: JobsClient, job_name: str, job_parameters: dict[str, str] | None, request: JobRequest
) -> int:
    waiter = jobs.run_now(_find_job_id(jobs, job_name), job_parameters=job_parameters)
    run_id = waiter.run_id
    identity = _describe_run(run_id, request)
    logger.info("%s started: %s", job_name, identity)
    try:
        run = waiter.result(timeout=WAIT_TIMEOUT)
    except TimeoutError as err:
        # OperationTimeout is a TimeoutError too. Cancelling keeps a later retry from racing it.
        logger.error("%s not finished after %s, cancelling: %s", job_name, WAIT_TIMEOUT, identity)
        jobs.cancel_run(run_id)
        msg = f"{job_name} run {run_id} not finished after {WAIT_TIMEOUT}; cancel requested"
        raise JobRunError(msg) from err
    except OperationFailed as err:
        logger.error("%s failed: %s: %s", job_name, identity, err)
        msg = f"{job_name} run {run_id} failed: {err}"
        raise JobRunError(msg) from err
    # The SDK waiter also returns on TERMINATED and SKIPPED runs that did not succeed.
    result_state = run.state.result_state if run.state else None
    if result_state != RunResultState.SUCCESS:
        message = run.state.state_message if run.state else None
        logger.error("%s did not succeed: %s result=%s", job_name, identity, result_state)
        result = result_state.value if result_state else None
        msg = f"{job_name} run {run_id} ended with result {result}: {message} ({run.run_page_url})"
        raise JobRunError(msg)
    logger.info("%s succeeded: %s", job_name, identity)
    return run_id


def _find_job_id(jobs: JobsClient, name: str) -> int:
    job_ids = [job.job_id for job in jobs.list(name=name)]
    if len(job_ids) != 1 or job_ids[0] is None:
        msg = f"expected one job named {name}, found {len(job_ids)}"
        raise JobRunError(msg)
    return job_ids[0]


def _describe_run(run_id: int, request: JobRequest) -> str:
    if request.from_date is None or request.to_date is None:
        partition = "all"
    else:
        partition = f"{request.from_date.isoformat()}..{request.to_date.isoformat()}"
    return f"run_id={run_id} source={request.source} report={request.report} partition={partition}"
