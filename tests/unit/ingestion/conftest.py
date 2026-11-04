from collections import defaultdict, deque
from dataclasses import dataclass
from typing import BinaryIO

import pytest
from databricks.sdk.errors import AlreadyExists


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


class FakeFilesClient:
    """Like the SDK files client: an existing path with overwrite=False raises AlreadyExists."""

    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}
        self.calls: list[tuple[str, bool]] = []
        self._failures: list[tuple[str, Exception]] = []

    def fail_when(self, path_suffix: str, error: Exception) -> None:
        self._failures.append((path_suffix, error))

    def upload(self, file_path: str, contents: BinaryIO, *, overwrite: bool) -> None:
        self.calls.append((file_path, overwrite))
        for suffix, error in self._failures:
            if file_path.endswith(suffix):
                raise error
        if file_path in self.files and not overwrite:
            raise AlreadyExists("The file being created already exists.")
        self.files[file_path] = contents.read()


@pytest.fixture
def files() -> FakeFilesClient:
    return FakeFilesClient()
