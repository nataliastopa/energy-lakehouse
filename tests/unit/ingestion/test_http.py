from pathlib import Path

import pytest
import requests

from energy_lakehouse.errors import SourceRequestError, SourceUnavailableError
from energy_lakehouse.ingestion.http import (
    MAX_ATTEMPTS,
    MIN_REQUEST_INTERVAL_SECONDS,
    REQUEST_TIMEOUT_SECONDS,
    HttpClient,
)

URL = "https://api.raporty.pse.pl/api/rce-pln?$filter=business_date%20eq%20'2026-10-15'"
OTHER_URL = "https://api.raporty.pse.pl/api/his-wlk-cal?$filter=business_date%20eq%20'2026-10-15'"
BODY = (Path(__file__).parents[2] / "fixtures" / "pse" / "rce-pln_2026-10-15.json").read_bytes()
# The approved backoff: 2 s, 4 s, 8 s between the 4 attempts.
BACKOFF = [2, 4, 8]


def test_returns_body_unchanged_with_timeout(session, sleep) -> None:
    session.add(URL, BODY)

    body = HttpClient(session, sleep=sleep).get(URL)

    assert body == BODY
    assert session.timeouts == [REQUEST_TIMEOUT_SECONDS]
    assert REQUEST_TIMEOUT_SECONDS == (5.0, 30.0)
    assert sleep.calls == []


def test_get_response_keeps_body_and_headers_with_lowercase_names(session, sleep) -> None:
    # Header names are case-insensitive in HTTP; IMGW sends lowercase, others may not.
    headers = {"Last-Modified": "Tue, 17 Feb 2026 07:52:42 GMT", "content-length": "5"}
    session.add_response(URL, b"bytes", headers)

    response = HttpClient(session, sleep=sleep).get_response(URL)

    assert response.body == b"bytes"
    assert response.headers == {
        "last-modified": "Tue, 17 Feb 2026 07:52:42 GMT",
        "content-length": "5",
    }


def test_get_response_retries_like_get(session, sleep) -> None:
    session.add(URL, 503)
    session.add_response(URL, BODY, {"content-length": str(len(BODY))})

    response = HttpClient(session, sleep=sleep).get_response(URL)

    assert response.body == BODY
    assert session.urls == [URL, URL]


def test_waits_minimum_interval_before_every_request_after_the_first(session, sleep) -> None:
    session.add(URL, BODY)
    session.add(OTHER_URL, BODY)
    client = HttpClient(session, sleep=sleep)

    client.get(URL)
    client.get(OTHER_URL)

    assert sleep.calls == [MIN_REQUEST_INTERVAL_SECONDS]
    assert MIN_REQUEST_INTERVAL_SECONDS >= 1
    assert session.urls == [URL, OTHER_URL]


@pytest.mark.parametrize(
    "failure",
    [
        requests.ConnectionError("connection refused"),
        requests.exceptions.ProxyError("proxy refused"),
        requests.Timeout("read timed out"),
        requests.exceptions.ChunkedEncodingError("connection broken mid-body"),
        503,
        500,
    ],
    ids=["connection", "proxy", "timeout", "chunked", "503", "500"],
)
def test_retries_transient_failure_then_succeeds(session, sleep, failure) -> None:
    session.add(URL, failure, BODY)

    body = HttpClient(session, sleep=sleep).get(URL)

    assert body == BODY
    assert session.urls == [URL, URL]
    # Backoff first, then the rate limit before the retried request.
    assert sleep.calls == [BACKOFF[0], MIN_REQUEST_INTERVAL_SECONDS]


@pytest.mark.parametrize(
    ("failure", "cause"),
    [
        (502, "502"),
        (requests.ConnectionError("connection refused"), "connection refused"),
    ],
    ids=["5xx", "network"],
)
def test_exhausted_retries_raise_source_unavailable(session, sleep, failure, cause) -> None:
    session.add(URL, *[failure] * MAX_ATTEMPTS)

    with pytest.raises(SourceUnavailableError, match=cause) as excinfo:
        HttpClient(session, sleep=sleep).get(URL)

    assert MAX_ATTEMPTS == 4
    assert session.urls == [URL] * MAX_ATTEMPTS
    assert excinfo.value.__cause__ is not None
    assert sleep.calls == [
        BACKOFF[0],
        MIN_REQUEST_INTERVAL_SECONDS,
        BACKOFF[1],
        MIN_REQUEST_INTERVAL_SECONDS,
        BACKOFF[2],
        MIN_REQUEST_INTERVAL_SECONDS,
    ]


@pytest.mark.parametrize("status_code", [400, 404, 429])
def test_client_error_is_not_retried(session, sleep, status_code) -> None:
    session.add(URL, status_code, BODY)

    with pytest.raises(SourceRequestError, match=str(status_code)) as excinfo:
        HttpClient(session, sleep=sleep).get(URL)

    assert excinfo.value.status_code == status_code
    assert session.urls == [URL]
    assert sleep.calls == []


def test_unexpected_success_status_is_not_accepted(session, sleep) -> None:
    session.add(URL, 204)

    with pytest.raises(SourceRequestError, match="204"):
        HttpClient(session, sleep=sleep).get(URL)

    assert session.urls == [URL]


# SSLError subclasses ConnectionError, but it is usually configuration, not a transient failure.
@pytest.mark.parametrize(
    "error",
    [requests.exceptions.InvalidURL("bad url"), requests.exceptions.SSLError("bad certificate")],
    ids=["invalid-url", "ssl"],
)
def test_configuration_error_is_not_retried_or_wrapped(session, sleep, error) -> None:
    session.add(URL, error, BODY)

    with pytest.raises(type(error)) as excinfo:
        HttpClient(session, sleep=sleep).get(URL)

    assert excinfo.value is error
    assert session.urls == [URL]
    assert sleep.calls == []
