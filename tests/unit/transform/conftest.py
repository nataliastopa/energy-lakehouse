from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import timedelta

import pytest
from databricks.sdk.service.jobs import BaseJob, Run, RunLifeCycleState, RunResultState, RunState

JOB_ID = 42
RUN_ID = 7001


def build_run(result_state: RunResultState | None, message: str = "") -> Run:
    return Run(
        run_id=RUN_ID,
        run_page_url=f"https://example.invalid/jobs/{JOB_ID}/runs/{RUN_ID}",
        state=RunState(
            life_cycle_state=RunLifeCycleState.TERMINATED,
            result_state=result_state,
            state_message=message,
        ),
    )


@dataclass
class FakeWaiter:
    outcome: Run | Exception
    run_id: int = RUN_ID
    timeouts: list[timedelta] = field(default_factory=list)

    def result(self, timeout: timedelta = timedelta(minutes=20)) -> Run:
        self.timeouts.append(timeout)
        if isinstance(self.outcome, Exception):
            raise self.outcome
        return self.outcome


@dataclass
class FakeJobs:
    jobs: list[BaseJob] = field(default_factory=lambda: [BaseJob(job_id=JOB_ID)])
    outcome: Run | Exception = field(default_factory=lambda: build_run(RunResultState.SUCCESS))
    listed_names: list[str | None] = field(default_factory=list)
    started: list[tuple[int, dict[str, str] | None]] = field(default_factory=list)
    cancelled: list[int] = field(default_factory=list)
    waiters: list[FakeWaiter] = field(default_factory=list)

    def list(self, *, name: str | None = None) -> Iterator[BaseJob]:
        self.listed_names.append(name)
        return iter(self.jobs)

    def run_now(self, job_id: int, *, job_parameters: dict[str, str] | None = None) -> FakeWaiter:
        self.started.append((job_id, job_parameters))
        waiter = FakeWaiter(self.outcome)
        self.waiters.append(waiter)
        return waiter

    def cancel_run(self, run_id: int) -> object:
        self.cancelled.append(run_id)
        return None


@pytest.fixture
def jobs() -> FakeJobs:
    return FakeJobs()


@pytest.fixture(name="build_run")
def build_run_fixture() -> Callable[..., Run]:
    return build_run
