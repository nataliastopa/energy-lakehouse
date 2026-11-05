from collections import defaultdict, deque
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from typing import BinaryIO

import pytest
from databricks.sdk.errors import AlreadyExists, NotFound
from databricks.sdk.service.files import DirectoryEntry, GetMetadataResponse


@dataclass(frozen=True)
class FakeResponse:
    status_code: int
    content: bytes = b""
    headers: Mapping[str, str] = field(default_factory=dict)


# A status code with an empty body, a 200 body, a full response, or an exception raised by get().
type Outcome = int | bytes | FakeResponse | Exception


class FakeSession:
    def __init__(self) -> None:
        self._outcomes: defaultdict[str, deque[Outcome]] = defaultdict(deque)
        self.urls: list[str] = []
        self.timeouts: list[object] = []

    def add(self, url: str, *outcomes: Outcome) -> None:
        self._outcomes[url].extend(outcomes)

    def add_response(self, url: str, body: bytes, headers: Mapping[str, str]) -> None:
        self._outcomes[url].append(FakeResponse(200, body, headers))

    def get(self, url: str, *, timeout: object) -> FakeResponse:
        self.urls.append(url)
        self.timeouts.append(timeout)
        if not self._outcomes[url]:
            pytest.fail(f"unexpected request to {url}")
        outcome = self._outcomes[url].popleft()
        if isinstance(outcome, Exception):
            raise outcome
        if isinstance(outcome, FakeResponse):
            return outcome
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
    """Like the SDK files client: an existing path with overwrite=False raises AlreadyExists, and
    a missing file or directory raises NotFound. Directories exist only through the files in them,
    as in a volume after uploads."""

    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}
        self.calls: list[tuple[str, bool]] = []
        self.listed: list[str] = []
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

    def list_directory_contents(self, directory_path: str) -> Iterator[DirectoryEntry]:
        self.listed.append(directory_path)
        prefix = f"{directory_path}/"
        children = {
            path[len(prefix) :].split("/")[0] for path in self.files if path.startswith(prefix)
        }
        if not children:
            raise NotFound(f"directory {directory_path} does not exist")
        for name in sorted(children):
            is_directory = f"{prefix}{name}" not in self.files
            yield DirectoryEntry(name=name, path=f"{prefix}{name}", is_directory=is_directory)

    def get_metadata(self, file_path: str) -> GetMetadataResponse:
        if file_path not in self.files:
            raise NotFound(f"file {file_path} does not exist")
        return GetMetadataResponse(content_length=len(self.files[file_path]))


@pytest.fixture
def files() -> FakeFilesClient:
    return FakeFilesClient()
