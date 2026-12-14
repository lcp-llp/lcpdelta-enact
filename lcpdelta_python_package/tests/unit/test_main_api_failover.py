import httpx
import pytest

from lcp_delta.common.api_helper_base import APIHelperBase
from lcp_delta.common.http import main_api_routes


FRONT_DOOR = "enact.lcp.com"
ONE = "enact-mainapi-one.lcp.uk.com"
TWO = "enact-mainapi-two.lcp.uk.com"


@pytest.fixture(autouse=True)
def production_defaults(monkeypatch):
    monkeypatch.delenv("ENACT_ENV", raising=False)
    monkeypatch.delenv("ENACT_MAIN_API_PREFERRED_BACKUP", raising=False)


def mock_http(monkeypatch, handler):
    client, async_client = httpx.Client, httpx.AsyncClient
    transport = httpx.MockTransport(handler)
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: client(transport=transport, **kwargs))
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: async_client(transport=transport, **kwargs))


def test_cold_start_tries_both_origins_and_recovers(monkeypatch):
    now = 100
    calls = []
    monkeypatch.setattr(main_api_routes, "monotonic", lambda: now)

    def handle(request):
        host = request.url.host
        calls.append((host, request.url.path))
        if host == FRONT_DOOR and now == 100:
            raise httpx.ConnectTimeout("Front Door timed out", request=request)
        if host == ONE:
            return httpx.Response(503)
        if request.url.path.endswith("/auth/token"):
            return httpx.Response(200, text="token")
        assert request.headers["Authorization"] == "Bearer token"
        return httpx.Response(200, json={"ok": True})

    mock_http(monkeypatch, handle)
    client = APIHelperBase("user", "key")
    endpoint = client.endpoints.SERIES_DATA
    assert client._post_request(endpoint, {"id": 1}) == {"ok": True}
    now += 31
    assert client._get_request(endpoint) == {"ok": True}
    assert client._get_request(endpoint) == {"ok": True}
    assert calls == [
        (FRONT_DOOR, "/api/auth/token"),
        (ONE, "/auth/token"),
        (TWO, "/auth/token"),
        (TWO, "/EnactAPI/Series/Data_V2"),
        (FRONT_DOOR, "/api/EnactAPI/Series/Data_V2"),
        (FRONT_DOOR, "/api/EnactAPI/Series/Data_V2"),
    ]


@pytest.mark.asyncio
async def test_async_failover_prefers_two_and_refreshes_token(monkeypatch):
    calls = []
    monkeypatch.setenv("ENACT_MAIN_API_PREFERRED_BACKUP", "two")

    def handle(request):
        host = request.url.host
        calls.append(host)
        if len(calls) == 1:
            return httpx.Response(200, text="expired-token")
        if host == FRONT_DOOR:
            return httpx.Response(504)
        if host == TWO:
            return httpx.Response(502)
        if request.url.path == "/auth/token":
            return httpx.Response(200, text="new-token")
        if request.headers["Authorization"] == "Bearer expired-token":
            return httpx.Response(401, headers={"WWW-Authenticate": "Bearer"})
        assert request.headers["Authorization"] == "Bearer new-token"
        return httpx.Response(200, json={"ok": True})

    mock_http(monkeypatch, handle)
    client = APIHelperBase("user", "key")
    assert await client._post_request_async(client.endpoints.SERIES_DATA, {}) == {"ok": True}
    assert calls == [FRONT_DOOR, FRONT_DOOR, TWO, ONE, FRONT_DOOR, TWO, ONE, ONE]


@pytest.mark.parametrize("status", [403, 404, 429, 503])
def test_failed_token_status_and_attempt_limit(monkeypatch, status):
    calls = []

    def handle(request):
        calls.append(request.url.host)
        return httpx.Response(status)

    mock_http(monkeypatch, handle)
    with pytest.raises(httpx.HTTPStatusError) as error:
        APIHelperBase("user", "key")
    assert error.value.response.status_code == status
    assert calls == ([FRONT_DOOR, ONE, TWO] if status == 503 else [FRONT_DOOR])


def test_invalid_backup_preference(monkeypatch):
    monkeypatch.setenv("ENACT_MAIN_API_PREFERRED_BACKUP", "https://example.com")
    with pytest.raises(ValueError, match="ENACT_MAIN_API_PREFERRED_BACKUP"):
        APIHelperBase("user", "key")
