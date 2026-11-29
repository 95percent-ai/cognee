"""The integration's own WAHA calls: what a session is created with, the chat list, and the
request itself against a local server (the key in a header, typed errors, no redirect).
"""

import pytest
import pytest_asyncio
from aiohttp import web

from cognee.modules.integrations.whatsapp import waha
from cognee.modules.integrations.whatsapp import whatsapp_settings as settings_module
from cognee.tasks.ingestion.connectors.whatsapp import (
    WahaAPIError,
    WahaAuthError,
    WahaSessionError,
    WahaUnavailableError,
)
from cognee.tasks.ingestion.connectors.whatsapp_ids import LidDirectory

ACCOUNT = "12025550100@c.us"
ANA = "12025550101@c.us"
TEAM = "120363000000000001@g.us"
KEY = "waha-admin-key"


# --- the pure steps ---


def test_a_session_is_created_with_its_webhook_its_owner_and_the_store_on():
    config = waha.session_config(
        webhook_url="https://cognee.example/api/v1/integrations/whatsapp/events",
        hmac_key="hmac-secret",
        user_id="user-1",
    )
    assert config == {
        "webhooks": [
            {
                "url": "https://cognee.example/api/v1/integrations/whatsapp/events",
                "events": [
                    "session.status",
                    "message.any",
                    "message.edited",
                    "message.revoked",
                    "message.reaction",
                ],
                "hmac": {"key": "hmac-secret"},
            }
        ],
        "metadata": {"cognee.user_id": "user-1"},
        "ignore": {"status": True, "channels": True, "broadcast": True},
        "noweb": {"store": {"enabled": True, "fullSync": True}, "markOnline": False},
    }


def test_the_chat_list_names_people_and_groups_and_leaves_the_rest_out():
    chats = [
        {"id": "12025550101@s.whatsapp.net", "conversationTimestamp": 30},  # NOWEB's form
        {"id": TEAM, "name": "ignored: the group list names it"},
        {"id": "12025550109@c.us"},
        {"id": ANA},  # the same chat again, as WAHA can list it
        {"id": "status@broadcast"},
        {"id": "120363000000000009@newsletter"},
        {"id": ACCOUNT},
        "not a chat",
    ]
    listed = waha.listed_chats(
        chats,
        account_id=ACCOUNT,
        own_name="Oli Owner",
        contacts={ANA: "Ana Lee"},
        groups={TEAM: "Launch team"},
    )
    assert listed == [
        {"id": ANA, "name": "Ana Lee", "kind": "direct"},
        {"id": TEAM, "name": "Launch team", "kind": "group"},
        {"id": "12025550109@c.us", "name": "+12025550109", "kind": "direct"},
        {"id": ACCOUNT, "name": "Oli Owner", "kind": "direct"},
    ]


def test_a_chat_listed_under_its_lid_is_listed_under_its_number_and_named_by_either():
    """WAHA lists a chat under whichever id WhatsApp used, and a contact it knows only by
    LID under the LID; the list keys a chat the way the sync does."""
    listed = waha.listed_chats(
        [{"id": "100000000000001@lid"}, {"id": "12025550109@s.whatsapp.net"}, {"id": "9@lid"}],
        account_id=ACCOUNT,
        own_name="",
        contacts={"100000000000001@lid": "ana_l"},
        groups={},
        lids=LidDirectory(
            {"100000000000001@lid": "12025550109@c.us"}  # the same chat, listed twice
        ),
    )
    assert listed == [
        {"id": "12025550109@c.us", "name": "ana_l", "kind": "direct"},
        {"id": "9@lid", "name": "9@lid", "kind": "direct"},
    ]


def test_a_group_waha_does_not_name_is_listed_by_its_id():
    listed = waha.listed_chats(
        [{"id": TEAM}], account_id=ACCOUNT, own_name="", contacts={}, groups={}
    )
    assert listed == [{"id": TEAM, "name": TEAM, "kind": "group"}]


# --- the request ---


@pytest_asyncio.fixture
async def server(monkeypatch):
    """A local WAHA stand-in; ``handlers`` maps ``(method, path)`` to an answer."""
    seen, handlers = [], {}

    async def handle(request: web.Request) -> web.StreamResponse:
        seen.append(request)
        answer = handlers.get((request.method, request.path))
        if answer is None:
            return web.json_response({"message": "Not Found"}, status=404)
        return await answer(request) if callable(answer) else answer

    app = web.Application()
    app.router.add_route("*", "/{tail:.*}", handle)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    monkeypatch.setattr(settings_module.whatsapp_settings, "waha_url", f"http://127.0.0.1:{port}/")
    monkeypatch.setattr(settings_module.whatsapp_settings, "waha_api_key", KEY)

    class Server:
        pass

    server = Server()
    server.seen, server.handlers, server.port = seen, handlers, port
    yield server
    await runner.cleanup()


@pytest.mark.asyncio
async def test_a_request_carries_the_key_in_a_header_and_fills_the_route(server):
    server.handlers["GET", "/api/sessions/cognee_abc"] = web.json_response({"status": "WORKING"})
    assert await waha.session_info("cognee_abc") == {"status": "WORKING"}
    (request,) = server.seen
    assert request.headers["X-Api-Key"] == KEY and KEY not in str(request.url)


@pytest.mark.asyncio
async def test_a_session_waha_does_not_have_is_none(server):
    assert await waha.session_info("cognee_gone") is None


@pytest.mark.asyncio
async def test_creating_a_session_posts_its_name_and_config_and_starts_it(server):
    bodies = []

    async def created(request):
        bodies.append(await request.json())
        return web.json_response({"name": "cognee_abc", "status": "STARTING"}, status=201)

    server.handlers["POST", "/api/sessions"] = created
    await waha.create_session("cognee_abc", {"metadata": {"cognee.user_id": "u"}})
    assert bodies == [
        {"name": "cognee_abc", "start": True, "config": {"metadata": {"cognee.user_id": "u"}}}
    ]


@pytest.mark.asyncio
async def test_the_engine_the_qr_value_and_a_removed_session(server):
    server.handlers["GET", "/api/server/version"] = web.json_response({"engine": "NOWEB"})
    server.handlers["GET", "/api/cognee_abc/auth/qr"] = web.json_response({"value": "qr-value"})
    server.handlers["DELETE", "/api/sessions/cognee_abc"] = web.Response(status=200)
    assert await waha.server_engine() == "NOWEB"
    assert await waha.session_qr("cognee_abc") == "qr-value"
    assert server.seen[-1].query["format"] == "raw"
    assert await waha.delete_session("cognee_abc") is None


@pytest.mark.parametrize(
    ("status", "error"),
    [
        (401, WahaAuthError),
        (422, WahaSessionError),
        (503, WahaUnavailableError),
        (400, WahaAPIError),
    ],
)
@pytest.mark.asyncio
async def test_an_error_answer_is_the_sources_typed_error(server, status, error):
    server.handlers["GET", "/api/server/version"] = web.json_response(
        {"error": f"refused {KEY}"}, status=status
    )
    with pytest.raises(error) as raised:
        await waha.server_engine()
    assert type(raised.value) is error and KEY not in str(raised.value)
    assert "/api/server/version" in str(raised.value)


@pytest.mark.asyncio
async def test_a_server_that_cannot_be_reached_is_unavailable(monkeypatch):
    monkeypatch.setattr(settings_module.whatsapp_settings, "waha_url", "http://127.0.0.1:9")
    monkeypatch.setattr(settings_module.whatsapp_settings, "waha_api_key", KEY)
    with pytest.raises(WahaUnavailableError) as raised:
        await waha.server_engine()
    assert raised.value.code.startswith("unreachable_")


@pytest.mark.parametrize("status", [301, 302, 303, 307, 308])
@pytest.mark.asyncio
async def test_no_call_follows_a_redirect(server, status):
    """The request carries the server's key (SDK-832): a 3xx is an error, not a hop."""
    reached = []

    async def elsewhere(request):
        reached.append(request.headers.get("X-Api-Key"))
        return web.json_response({"engine": "NOWEB"})

    server.handlers["GET", "/stolen"] = elsewhere
    server.handlers["GET", "/api/server/version"] = web.Response(
        status=status, headers={"Location": f"http://localhost:{server.port}/stolen"}
    )
    server.handlers["POST", "/api/sessions"] = web.Response(
        status=status, headers={"Location": f"http://localhost:{server.port}/stolen"}
    )
    with pytest.raises(WahaAPIError):
        await waha.server_engine()
    with pytest.raises(WahaAPIError):
        await waha.create_session("cognee_abc", {})
    assert reached == []


@pytest.mark.asyncio
async def test_an_unconfigured_server_is_named_before_any_request(monkeypatch):
    monkeypatch.setattr(settings_module.whatsapp_settings, "waha_url", "")
    with pytest.raises(RuntimeError, match="WHATSAPP_WAHA_URL is not configured"):
        await waha.server_engine()


@pytest.mark.asyncio
async def test_the_syncable_chats_are_read_in_pages_and_named(server, monkeypatch):
    monkeypatch.setattr(waha, "_PAGE", 2)
    chats = [{"id": "777@lid"}, {"id": TEAM}, {"id": "status@broadcast"}]

    async def paged(request):
        offset, limit = int(request.query["offset"]), int(request.query["limit"])
        return web.json_response(chats[offset : offset + limit])

    async def contacts(request):
        assert request.query["session"] == "cognee_abc"
        listed = [{"id": ANA, "name": "Ana Lee"}]
        return web.json_response(listed[int(request.query["offset"]) :])

    server.handlers["GET", "/api/cognee_abc/chats"] = paged
    server.handlers["GET", "/api/contacts/all"] = contacts
    server.handlers["GET", "/api/cognee_abc/groups"] = web.json_response(
        {TEAM: {"id": TEAM, "subject": "Launch team"}}
    )
    server.handlers["GET", "/api/cognee_abc/lids"] = web.json_response(
        [{"lid": "777@lid", "pn": ANA}]
    )
    listed = await waha.syncable_chats("cognee_abc", account_id=ACCOUNT, own_name="Oli")
    assert listed == [
        {"id": ANA, "name": "Ana Lee", "kind": "direct"},
        {"id": TEAM, "name": "Launch team", "kind": "group"},
    ]
    chat_requests = [r for r in server.seen if r.path == "/api/cognee_abc/chats"]
    assert [r.query["offset"] for r in chat_requests] == ["0", "2"]
    assert chat_requests[0].query["sortBy"] == "conversationTimestamp"
