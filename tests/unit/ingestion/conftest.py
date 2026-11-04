from collections import defaultdict, deque
from dataclasses import dataclass

import pytest


@dataclass(frozen=True)
class FakeResponse:
    status_code: int
    content: bytes = b""


# A status code with an empty body, a 200 body, or an exception raised by get().
type Outcome = int | bytes | Exception


class FakeSession:
    def __init__(self) -> None:
        self._outcomes: defaultdict[str, deque[Outcome]] = defaultdict(deque)
        self.urls: list[str] = []
        self.timeouts: list[object] = []

    def add(self, url: str, *outcomes: Outcome) -> None:
        self._outcomes[url].extend(outcomes)

    def get(self, url: str, *, timeout: object) -> FakeResponse:
        self.urls.append(url)
        self.timeouts.append(timeout)
        if not self._outcomes[url]:
            pytest.fail(f"unexpected request to {url}")
        outcome = self._outcomes[url].popleft()
        if isinstance(outcome, Exception):
            raise outcome
        if isinstance(outcome, bytes):
            return FakeResponse(200, outcome)
        return FakeResponse(outcome)


class RecordingSleep:
    def __init__(self) -> None:
        self.calls: list[float] = []

    def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)


@pytest.fixture
def session() -> FakeSession:
    return FakeSession()


@pytest.fixture
def sleep() -> RecordingSleep:
    return RecordingSleep()
