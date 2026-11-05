import logging
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from http import HTTPStatus

import requests
from tenacity import (
    Retrying,
    before_sleep_log,
    retry_if_exception_type,
    retry_if_not_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from energy_lakehouse.errors import SourceRequestError, SourceUnavailableError

logger = logging.getLogger(__name__)

# Politeness limit chosen by this project, not a limit published by a data source.
MIN_REQUEST_INTERVAL_SECONDS = 1.0
# The values below are chosen by this project, not documented by any source.
# (connect, read) as requests expects it.
REQUEST_TIMEOUT_SECONDS = (5.0, 30.0)
MAX_ATTEMPTS = 4
# Waits of 2 s, 4 s and 8 s between the 4 attempts.
BACKOFF_MULTIPLIER_SECONDS = 2
BACKOFF_MAX_SECONDS = 30


class _ServerError(Exception):
    def __init__(self, url: str, status_code: int) -> None:
        super().__init__(f"GET {url} returned HTTP {status_code}")


_RETRYABLE = (
    requests.ConnectionError,
    requests.Timeout,
    requests.exceptions.ChunkedEncodingError,
    _ServerError,
)
# A subclass of ConnectionError, but usually a certificate or configuration problem that a retry
# cannot fix.
_NOT_RETRYABLE = requests.exceptions.SSLError


@dataclass(frozen=True)
class HttpResponse:
    body: bytes
    # Lowercase names: HTTP header names are case-insensitive, so lookups use one spelling.
    headers: Mapping[str, str]


class HttpClient:
    def __init__(
        self, session: requests.Session, sleep: Callable[[float], None] = time.sleep
    ) -> None:
        self._session = session
        self._sleep = sleep
        self._has_requested = False

    def get(self, url: str) -> bytes:
        return self.get_response(url).body

    def get_response(self, url: str) -> HttpResponse:
        retrying = Retrying(
            stop=stop_after_attempt(MAX_ATTEMPTS),
            wait=wait_exponential(multiplier=BACKOFF_MULTIPLIER_SECONDS, max=BACKOFF_MAX_SECONDS),
            retry=retry_if_exception_type(_RETRYABLE) & retry_if_not_exception_type(_NOT_RETRYABLE),
            sleep=self._sleep,
            before_sleep=before_sleep_log(logger, logging.WARNING),
            reraise=True,
        )
        try:
            return retrying(self._get_once, url)
        except _NOT_RETRYABLE:
            raise
        except _RETRYABLE as err:
            msg = f"GET {url} failed after {MAX_ATTEMPTS} attempts: {err}"
            raise SourceUnavailableError(msg) from err

    def _get_once(self, url: str) -> HttpResponse:
        # Sleeping after the previous response, not timing it, keeps the gap at least this long
        # without a clock; retries go through here too.
        if self._has_requested:
            self._sleep(MIN_REQUEST_INTERVAL_SECONDS)
        self._has_requested = True

        response = self._session.get(url, timeout=REQUEST_TIMEOUT_SECONDS)
        status_code = response.status_code
        if status_code >= HTTPStatus.INTERNAL_SERVER_ERROR:
            raise _ServerError(url, status_code)
        if status_code != HTTPStatus.OK:
            raise SourceRequestError(url, status_code)
        headers = {name.lower(): value for name, value in response.headers.items()}
        return HttpResponse(response.content, headers)
