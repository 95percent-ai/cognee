"""``WahaClient``: the request it sends, its retries, and what its errors may say.

Everything goes through ``httpx`` with a mocked transport; no WAHA server is needed.
"""

import io

import httpx
import pytest

from cognee.tasks.ingestion.connectors.whatsapp import (
    MESSAGES_ROUTE,
    SESSION_ROUTE,
    WahaAPIError,
    WahaAuthError,
    WahaClient,
    WahaSessionError,
    WahaUnavailableError,
    build_whatsapp_service,
)
from cognee.tasks.ingestion.connectors.whatsapp_media import FILES_ROUTE

KEY = "waha-secret-key-123"
BASE = "http://waha.internal:3000"
SESSION = "cognee_secret_session"


def _client(handler, **kwargs) -> WahaClient:
    return WahaClient(
        BASE, KEY, transport=httpx.MockTransport(handler), sleep=lambda seconds: None, **kwargs
    )


def test_a_call_sends_the_key_in_a_header_and_fills_the_route():
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=[{"id": "m"}])

    answer = _client(handler).call(
        MESSAGES_ROUTE, params={"limit": 2, "filter.timestamp.lte": 99}, session=SESSION
    )
    assert answer == [{"id": "m"}]
    request = seen[0]
    assert request.method == "GET"
    assert request.url.path == f"/api/{SESSION}/chats/all/messages"
    assert dict(request.url.params) == {"limit": "2", "filter.timestamp.lte": "99"}
    assert request.headers["X-Api-Key"] == KEY
    assert KEY not in str(request.url)


def test_a_path_value_cannot_leave_its_segment():
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.raw_path)
        return httpx.Response(200, json={})

    _client(handler).call(SESSION_ROUTE, session="../admin?x=1")
    assert seen == [b"/api/sessions/..%2Fadmin%3Fx%3D1"]


def test_a_base_url_with_a_path_and_a_trailing_slash_is_kept():
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        return httpx.Response(200, json={})

    client = WahaClient(f"{BASE}/waha/", KEY, transport=httpx.MockTransport(handler))
    client.call(SESSION_ROUTE, session="s")
    assert seen == ["/waha/api/sessions/s"]


def test_a_5xx_is_retried_and_then_answered():
    answers = [httpx.Response(503), httpx.Response(502), httpx.Response(200, json={"ok": 1})]
    waits = []
    client = WahaClient(
        BASE,
        KEY,
        transport=httpx.MockTransport(lambda request: answers.pop(0)),
        sleep=waits.append,
    )
    assert client.call(SESSION_ROUTE, session=SESSION) == {"ok": 1}
    assert waits == [1, 2]


def test_an_outage_that_outlasts_the_retries_is_unavailable():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(503, text=f"upstream said {KEY}")

    with pytest.raises(WahaUnavailableError) as raised:
        _client(handler).call(SESSION_ROUTE, session=SESSION)
    assert raised.value.code == "http_503" and len(calls) == 4


def test_a_server_that_cannot_be_reached_is_unavailable():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"cannot reach {request.url}")

    with pytest.raises(WahaUnavailableError) as raised:
        _client(handler).call(SESSION_ROUTE, session=SESSION)
    assert raised.value.code == "unreachable_ConnectError"
    assert raised.value.__cause__ is None and raised.value.__suppress_context__


@pytest.mark.parametrize(
    ("status", "error", "code"),
    [
        (401, WahaAuthError, "http_401"),
        (403, WahaAuthError, "http_403"),
        (422, WahaSessionError, "session_not_working"),
        (404, WahaAPIError, "http_404"),
        (400, WahaAPIError, "http_400"),
    ],
)
def test_an_error_answer_is_typed_and_not_retried(status, error, code):
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(status, json={"error": "details", "session": SESSION})

    with pytest.raises(error) as raised:
        _client(handler).call(SESSION_ROUTE, session=SESSION)
    assert type(raised.value) is error and raised.value.code == code
    assert raised.value.route == SESSION_ROUTE and len(calls) == 1


def test_an_answer_that_is_not_json_is_an_error():
    with pytest.raises(WahaAPIError) as raised:
        _client(lambda request: httpx.Response(200, text="<html>")).call(SESSION_ROUTE, session="s")
    assert raised.value.code == "invalid_response"


def test_a_redirect_is_not_followed():
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.host)
        return httpx.Response(302, headers={"Location": "http://elsewhere.example/steal"})

    with pytest.raises(WahaAPIError) as raised:
        _client(handler).call(SESSION_ROUTE, session=SESSION)
    assert raised.value.code == "http_302" and seen == ["waha.internal"]


def test_errors_and_the_repr_name_the_route_and_nothing_secret():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(403, text=f"key {KEY} refused for {SESSION}")

    client = _client(handler)
    with pytest.raises(WahaAuthError) as raised:
        client.call(MESSAGES_ROUTE, session=SESSION)
    text = f"{raised.value!s} {raised.value!r} {client!r}"
    assert "/api/{session}/chats/all/messages" in text
    assert KEY not in text and SESSION not in text and "waha.internal" not in text


def test_the_host_check_runs_before_every_attempt_and_wait():
    answers = [httpx.Response(503), httpx.Response(200, json={})]
    checks = []
    client = _client(lambda request: answers.pop(0))
    client.call(SESSION_ROUTE, check_active=lambda: checks.append(1), session=SESSION)
    # before the first attempt, before the wait, before the retry
    assert len(checks) == 3


def test_a_revoked_connection_sends_no_request():
    class Revoked(Exception):
        pass

    def check():
        raise Revoked()

    sent = []
    client = _client(lambda request: sent.append(1) or httpx.Response(200, json={}))
    with pytest.raises(Revoked):
        client.call(SESSION_ROUTE, check_active=check, session=SESSION)
    assert sent == []


@pytest.mark.parametrize(
    "base_url",
    ["", "waha:3000", "ftp://waha:3000", "http://", "http://user:pass@waha:3000", None],
)
def test_a_base_url_that_is_not_plain_http_is_refused(base_url):
    with pytest.raises(ValueError) as raised:
        WahaClient(base_url, KEY)
    assert "pass" not in str(raised.value)


@pytest.mark.parametrize("key", ["", "  ", "has space", "tab\tkey", "ünïcode", None])
def test_a_key_that_cannot_be_a_header_is_refused_without_echoing_it(key):
    with pytest.raises(ValueError) as raised:
        WahaClient(BASE, key)
    assert "WAHA API key" in str(raised.value)
    assert not key or key.strip() == "" or key not in str(raised.value)


def test_the_service_builder_returns_a_client():
    assert isinstance(build_whatsapp_service(BASE, KEY), WahaClient)


# --- downloading an attachment ---

FILE_PATH = f"/api/files/{SESSION}/AC847C1DE23C5AD2E9E6246355099D4D.oga"


def test_a_download_streams_the_file_with_the_key_in_a_header():
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, content=b"OggS voice")

    target = io.BytesIO()
    _client(handler).download(FILE_PATH, target)
    assert target.getvalue() == b"OggS voice"
    assert seen[0].url.path == FILE_PATH and seen[0].headers["X-Api-Key"] == KEY
    assert seen[0].url.host == "waha.internal"  # the configured server, whatever WAHA named


def test_a_download_retried_after_a_5xx_holds_only_the_last_answer():
    answers = iter([httpx.Response(503, content=b"half"), httpx.Response(200, content=b"whole")])
    target = io.BytesIO()
    _client(lambda request: next(answers)).download(FILE_PATH, target)
    assert target.getvalue() == b"whole"


def test_a_download_follows_no_redirect_and_its_errors_name_no_path():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(302, headers={"Location": "https://elsewhere.example/x"})

    with pytest.raises(WahaAPIError) as raised:
        _client(handler).download(FILE_PATH, io.BytesIO())
    message = str(raised.value)
    assert raised.value.route == FILES_ROUTE
    assert SESSION not in message and "AC847C1D" not in message and KEY not in message


def test_a_file_waha_no_longer_holds_is_an_error_and_a_lost_key_is_typed():
    with pytest.raises(WahaAPIError, match="http_404"):
        _client(lambda request: httpx.Response(404)).download(FILE_PATH, io.BytesIO())
    with pytest.raises(WahaAuthError):
        _client(lambda request: httpx.Response(401)).download(FILE_PATH, io.BytesIO())
