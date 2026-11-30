"""Connecting a WhatsApp account: the pairing token, starting, completing and cancelling a
pairing, the adapter behind the generic routes, chat exclusion, and the HTTP routes.

WAHA and the credential store are stand-ins; ``test_whatsapp_waha.py`` covers the calls.
"""

import importlib
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from cognee.modules.integrations import ingestion
from cognee.modules.integrations.credentials import CrossUserConflictError
from cognee.modules.integrations.registry import get_integration
from cognee.modules.integrations.whatsapp import adapter as adapter_module
from cognee.modules.integrations.whatsapp import chats as chats_module
from cognee.modules.integrations.whatsapp import pairing
from cognee.modules.integrations.whatsapp import whatsapp_settings as settings_module
from cognee.modules.integrations.whatsapp.adapter import WhatsAppIntegration
from cognee.modules.users.methods import get_authenticated_user
from cognee.tasks.ingestion.connectors.whatsapp import MESSAGES_ROUTE, WahaUnavailableError

ROUTER = importlib.import_module("cognee.api.v1.whatsapp.routers.get_whatsapp_router")

USER = UUID("22222222-2222-2222-2222-222222222222")
OTHER_USER = UUID("33333333-3333-3333-3333-333333333333")
ACCOUNT = "12025550100@c.us"
ANA = "12025550101@c.us"
TEAM = "120363000000000001@g.us"
SECRET = "signing-secret"
SESSION = "cognee_" + "ab" * 16


def credential(session=SESSION, user_id=USER, status="active", **metadata):
    return SimpleNamespace(
        id=UUID("11111111-1111-1111-1111-111111111111"),
        provider="whatsapp",
        provider_account_id=ACCOUNT,
        user_id=user_id,
        status=status,
        provider_metadata={"session": session, **metadata},
    )


def working(session_account=ACCOUNT, name="Oli Owner"):
    return {"status": "WORKING", "me": {"id": session_account, "pushName": name}}


@pytest.fixture
def seams(monkeypatch):
    """WAHA, the credential store and the first sync, replaced where ``pairing`` reads them."""
    settings = settings_module.whatsapp_settings
    monkeypatch.setattr(settings, "webhook_url", "https://cognee.example/events")
    monkeypatch.setattr(settings, "webhook_hmac_key", "hmac-secret")
    monkeypatch.setattr(settings, "waha_url", "http://waha:3000")
    monkeypatch.setattr(settings, "frontend_base_url", "https://app.example/")
    monkeypatch.setattr(pairing, "oauth_state_signing_key", lambda: SECRET)
    mocks = SimpleNamespace(
        engine=AsyncMock(return_value="NOWEB"),
        create=AsyncMock(),
        info=AsyncMock(return_value={"status": "SCAN_QR_CODE", "me": None}),
        qr=AsyncMock(return_value="qr-value"),
        delete=AsyncMock(),
        existing=AsyncMock(return_value=None),
        upsert=AsyncMock(
            side_effect=lambda **kwargs: credential(kwargs["provider_metadata"]["session"])
        ),
        paused=AsyncMock(return_value=False),
        spawn=Mock(side_effect=lambda coro, description: coro.close()),
    )
    monkeypatch.setattr(pairing.waha, "server_engine", mocks.engine)
    monkeypatch.setattr(pairing.waha, "create_session", mocks.create)
    monkeypatch.setattr(pairing.waha, "session_info", mocks.info)
    monkeypatch.setattr(pairing.waha, "session_qr", mocks.qr)
    monkeypatch.setattr(pairing.waha, "delete_session", mocks.delete)
    monkeypatch.setattr(pairing, "get_credential_by_account", mocks.existing)
    monkeypatch.setattr(pairing, "upsert_credential", mocks.upsert)
    monkeypatch.setattr(ingestion, "sync_is_paused", mocks.paused)
    monkeypatch.setattr("cognee.modules.integrations.background.spawn_background", mocks.spawn)
    return mocks


def token(session=SESSION, user_id=USER) -> str:
    return pairing.pairing_token(user_id, session, SECRET)


# --- the token ---


def test_a_token_names_its_session_for_its_user_only():
    assert pairing.session_of_token(token(), USER, SECRET) == SESSION
    assert pairing.session_of_token(token(), OTHER_USER, SECRET) is None
    assert pairing.session_of_token(token(), USER, "another-secret") is None
    assert pairing.session_of_token("not-a-token", USER, SECRET) is None
    assert pairing.session_of_token(token() + "x", USER, SECRET) is None


def test_a_token_for_a_session_cognee_did_not_name_is_refused():
    assert pairing.session_of_token(token("default"), USER, SECRET) is None


def test_a_token_expires(monkeypatch):
    minted = token()
    monkeypatch.setattr("cognee.modules.integrations.oauth_flow.time.time", lambda: 2e10)
    assert pairing.session_of_token(minted, USER, SECRET) is None


def test_session_names_are_unguessable_and_ones_waha_accepts():
    names = {pairing.new_session_name() for _ in range(50)}
    assert len(names) == 50
    assert all(pairing._SESSION_NAME.fullmatch(name) and len(name) <= 54 for name in names)


def test_the_account_of_a_session_is_known_only_once_it_works():
    assert pairing.account_of(working("12025550100:7@s.whatsapp.net")) == (ACCOUNT, "Oli Owner")
    assert pairing.account_of({"status": "SCAN_QR_CODE", "me": None}) is None
    assert pairing.account_of({"status": "WORKING", "me": None}) is None
    assert pairing.account_of({"status": "STOPPED", "me": {"id": ACCOUNT}}) is None


# --- starting ---


@pytest.mark.asyncio
async def test_starting_creates_a_session_with_cognees_webhook_and_returns_its_token(seams):
    minted = await pairing.start_pairing(USER)
    (call,) = seams.create.await_args_list
    session, config = call.args
    assert pairing.session_of_token(minted, USER, SECRET) == session
    assert config["webhooks"][0]["url"] == "https://cognee.example/events"
    assert config["webhooks"][0]["hmac"] == {"key": "hmac-secret"}
    assert config["metadata"] == {"cognee.user_id": str(USER)}


@pytest.mark.parametrize("engine", ["WEBJS", "WPP", ""])
@pytest.mark.asyncio
async def test_an_engine_without_a_readable_store_is_refused_before_a_session_exists(seams, engine):
    seams.engine.return_value = engine
    with pytest.raises(pairing.WhatsAppPairingError, match="NOWEB or GOWS"):
        await pairing.start_pairing(USER)
    seams.create.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_deployment_that_cannot_finish_a_pairing_creates_no_session(seams, monkeypatch):
    monkeypatch.setattr(settings_module.whatsapp_settings, "webhook_hmac_key", "")
    with pytest.raises(RuntimeError, match="WHATSAPP_WEBHOOK_HMAC_KEY"):
        await pairing.start_pairing(USER)

    def no_keyring():
        raise RuntimeError("INTEGRATION_CREDENTIALS_KEYS is not configured")

    monkeypatch.setattr(pairing, "oauth_state_signing_key", no_keyring)
    with pytest.raises(RuntimeError, match="INTEGRATION_CREDENTIALS_KEYS"):
        await pairing.start_pairing(USER)
    seams.engine.assert_not_awaited()
    seams.create.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_unreachable_waha_creates_no_session(seams):
    seams.engine.side_effect = WahaUnavailableError(MESSAGES_ROUTE, "http_503")
    with pytest.raises(WahaUnavailableError):
        await pairing.start_pairing(USER)
    seams.create.assert_not_awaited()


# --- the status, and completing ---


@pytest.mark.asyncio
async def test_a_waiting_pairing_shows_its_qr_code_and_stores_nothing(seams):
    state = await pairing.pairing_status(USER, token())
    assert state == pairing.Pairing(status="SCAN_QR_CODE", qr="qr-value")
    assert not state.connected
    seams.upsert.assert_not_awaited()

    seams.info.return_value = {"status": "STARTING", "me": None}
    assert await pairing.pairing_status(USER, token()) == pairing.Pairing(status="STARTING")


@pytest.mark.asyncio
async def test_a_working_session_becomes_the_connection_and_starts_the_first_sync(seams):
    seams.info.return_value = working()
    state = await pairing.pairing_status(USER, token())

    assert state.connected and state.account_id == ACCOUNT and state.status == "WORKING"
    (call,) = seams.upsert.await_args_list
    assert call.kwargs["provider"] == "whatsapp" and call.kwargs["user_id"] == USER
    assert call.kwargs["provider_account_id"] == ACCOUNT
    assert call.kwargs["auth_type"] == "api_key" and call.kwargs["token_payload"] == {}
    assert call.kwargs["account_label"] == "Oli Owner"
    # Only the session and the pairing time: stored exclusions survive the merge.
    assert set(call.kwargs["provider_metadata"]) == {"session", "paired_at"}
    assert call.kwargs["provider_metadata"]["session"] == SESSION
    assert seams.spawn.call_count == 1
    seams.delete.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_account_without_a_name_is_labelled_by_its_number(seams):
    seams.info.return_value = working(name="")
    await pairing.pairing_status(USER, token())
    assert seams.upsert.await_args.kwargs["account_label"] == "+12025550100"


@pytest.mark.asyncio
async def test_polling_a_completed_pairing_changes_nothing(seams):
    seams.info.return_value = working()
    seams.existing.return_value = credential()
    state = await pairing.pairing_status(USER, token())
    assert state.connected
    seams.upsert.assert_not_awaited()
    assert seams.spawn.call_count == 0


@pytest.mark.asyncio
async def test_pairing_an_account_again_removes_its_previous_session(seams):
    seams.info.return_value = working()
    seams.existing.return_value = credential(session="cognee_" + "cd" * 16)
    await pairing.pairing_status(USER, token())
    seams.upsert.assert_awaited_once()
    seams.delete.assert_awaited_once_with("cognee_" + "cd" * 16)


@pytest.mark.asyncio
async def test_a_previous_session_that_cannot_be_removed_does_not_undo_the_pairing(seams):
    seams.info.return_value = working()
    seams.existing.return_value = credential(session="cognee_" + "cd" * 16)
    seams.delete.side_effect = WahaUnavailableError(MESSAGES_ROUTE, "http_503")
    assert (await pairing.pairing_status(USER, token())).connected


@pytest.mark.asyncio
async def test_an_account_another_user_holds_is_refused_and_its_new_session_removed(seams):
    seams.info.return_value = working()
    seams.upsert.side_effect = CrossUserConflictError(ACCOUNT)
    with pytest.raises(CrossUserConflictError):
        await pairing.pairing_status(USER, token())
    seams.delete.assert_awaited_once_with(SESSION)
    assert seams.spawn.call_count == 0


@pytest.mark.asyncio
async def test_a_paused_owner_gets_no_first_sync(seams):
    seams.info.return_value = working()
    seams.paused.return_value = True
    assert (await pairing.pairing_status(USER, token())).connected
    assert seams.spawn.call_count == 0


@pytest.mark.asyncio
async def test_a_token_of_another_user_or_a_gone_session_is_refused(seams):
    with pytest.raises(pairing.PairingTokenError):
        await pairing.pairing_status(OTHER_USER, token())
    seams.info.assert_not_awaited()

    seams.info.return_value = None
    with pytest.raises(pairing.PairingGoneError):
        await pairing.pairing_status(USER, token())


# --- cancelling ---


@pytest.mark.asyncio
async def test_cancelling_removes_a_session_that_was_not_paired(seams):
    await pairing.cancel_pairing(USER, token())
    seams.delete.assert_awaited_once_with(SESSION)


@pytest.mark.asyncio
async def test_cancelling_does_not_remove_the_session_of_a_connection(seams):
    seams.info.return_value = working()
    seams.existing.return_value = credential()
    with pytest.raises(pairing.WhatsAppPairingError, match="Disconnect it instead"):
        await pairing.cancel_pairing(USER, token())
    seams.delete.assert_not_awaited()


# --- the adapter ---


def test_the_adapter_is_registered_and_names_the_account_dataset():
    integration = get_integration("whatsapp")
    assert isinstance(integration, WhatsAppIntegration)
    assert integration.resource_selection_key is None
    assert integration.dataset_name(credential()) == ingestion.dataset_name_for_account(
        "whatsapp", "", ACCOUNT
    )


def test_connect_leads_to_the_pairing_page_and_is_a_503_when_unconfigured(seams, monkeypatch):
    integration = WhatsAppIntegration()
    assert integration.authorize_url("state") == "https://app.example/integrations/whatsapp"
    assert integration.frontend_base_url() == "https://app.example/"
    monkeypatch.setattr(settings_module.whatsapp_settings, "waha_url", "")
    # The generic authorize route answers 503 for a RuntimeError.
    with pytest.raises(RuntimeError, match="WHATSAPP_WAHA_URL"):
        integration.authorize_url("state")


@pytest.mark.asyncio
async def test_the_oauth_half_has_nothing_to_exchange():
    integration = WhatsAppIntegration()
    with pytest.raises(RuntimeError, match="QR code"):
        await integration.exchange_code("code")
    with pytest.raises(RuntimeError, match="QR code"):
        integration.parse_installation({})


@pytest.mark.asyncio
async def test_disconnecting_removes_the_waha_session_and_never_raises(monkeypatch):
    removed = AsyncMock()
    monkeypatch.setattr(adapter_module.waha, "delete_session", removed)
    await WhatsAppIntegration().revoke_remote(credential())
    removed.assert_awaited_once_with(SESSION)

    removed.side_effect = WahaUnavailableError(MESSAGES_ROUTE, "http_503")
    await WhatsAppIntegration().revoke_remote(credential())
    lost = credential()
    lost.provider_metadata = {}
    await WhatsAppIntegration().revoke_remote(lost)
    assert removed.await_count == 2


@pytest.mark.asyncio
async def test_sync_now_and_the_install_hook_run_the_account_sync(monkeypatch):
    synced, paused = AsyncMock(), AsyncMock(return_value=False)
    monkeypatch.setattr(adapter_module, "sync_whatsapp", synced)
    monkeypatch.setattr(ingestion, "sync_is_paused", paused)
    await WhatsAppIntegration().sync_now(credential())
    await WhatsAppIntegration().on_installed(credential())
    assert synced.await_count == 2

    paused.return_value = True
    await WhatsAppIntegration().on_installed(credential())
    assert synced.await_count == 2


# --- chat exclusion ---


def test_only_ids_of_people_and_groups_as_the_sync_keys_them_can_be_excluded():
    assert chats_module.invalid_chat_ids([ANA, TEAM, "777@lid"]) == []
    invalid = ["status@broadcast", "12025550101@s.whatsapp.net", "ana", "", "1@newsletter"]
    assert chats_module.invalid_chat_ids([ANA, *invalid]) == invalid


def test_listed_chats_say_whether_they_are_excluded_and_keep_the_ones_waha_lost():
    listed = [{"id": ANA, "name": "Ana Lee", "kind": "direct"}]
    assert chats_module.with_exclusion_flags(listed, [TEAM]) == [
        {"id": ANA, "name": "Ana Lee", "kind": "direct", "excluded": False},
        {"id": TEAM, "name": TEAM, "kind": "group", "excluded": True},
    ]
    assert chats_module.with_exclusion_flags(listed, [ANA])[0]["excluded"] is True


@pytest.mark.asyncio
async def test_a_changed_exclusion_list_is_stored_and_starts_a_sync(monkeypatch):
    stored = {"session": SESSION, "excluded_chats": [ANA]}
    started = AsyncMock()

    async def change(provider, account_id, change_fn):
        stored.update(change_fn(dict(stored)))
        return credential(**stored)

    monkeypatch.setattr(chats_module, "change_provider_metadata", change)
    monkeypatch.setattr(chats_module, "start_sync", started)

    assert await chats_module.set_excluded_chats(credential(), [TEAM, ANA, TEAM]) == [ANA, TEAM]
    assert stored["excluded_chats"] == [ANA, TEAM]
    started.assert_awaited_once()

    # The same list again: nothing changed, no sync.
    await chats_module.set_excluded_chats(credential(), [ANA, TEAM])
    started.assert_awaited_once()


# --- the routes ---


class _User:
    id = USER


@pytest.fixture
def client():
    app = FastAPI()
    app.include_router(ROUTER.get_whatsapp_router(), prefix="/api/v1/whatsapp")
    app.dependency_overrides[get_authenticated_user] = lambda: _User()
    return TestClient(app)


def test_the_pairing_routes_start_show_and_cancel_a_pairing(client, seams):
    started = client.post("/api/v1/whatsapp/pairing")
    assert started.status_code == 200
    minted = started.json()["token"]

    waiting = client.get("/api/v1/whatsapp/pairing", params={"token": minted})
    assert waiting.json() == {
        "status": "SCAN_QR_CODE",
        "qr": "qr-value",
        "connected": False,
        "accountId": None,
    }

    seams.info.return_value = working()
    done = client.get("/api/v1/whatsapp/pairing", params={"token": minted})
    assert done.json() == {"status": "WORKING", "qr": None, "connected": True, "accountId": ACCOUNT}

    seams.info.return_value = {"status": "SCAN_QR_CODE", "me": None}
    assert client.delete("/api/v1/whatsapp/pairing", params={"token": minted}).status_code == 204


def test_the_pairing_routes_answer_each_failure_with_its_own_status(client, seams, monkeypatch):
    assert client.get("/api/v1/whatsapp/pairing", params={"token": "bad"}).status_code == 400

    seams.info.return_value = None
    assert client.get("/api/v1/whatsapp/pairing", params={"token": token()}).status_code == 404

    seams.info.return_value = working()
    seams.upsert.side_effect = CrossUserConflictError(ACCOUNT)
    conflict = client.get("/api/v1/whatsapp/pairing", params={"token": token()})
    assert conflict.status_code == 409 and ACCOUNT not in conflict.text

    seams.engine.return_value = "WEBJS"
    assert client.post("/api/v1/whatsapp/pairing").status_code == 409

    seams.engine.side_effect = WahaUnavailableError(MESSAGES_ROUTE, "http_503")
    unreachable = client.post("/api/v1/whatsapp/pairing")
    assert unreachable.status_code == 502 and "http_503" not in unreachable.text

    monkeypatch.setattr(settings_module.whatsapp_settings, "webhook_url", "")
    unconfigured = client.post("/api/v1/whatsapp/pairing")
    assert unconfigured.status_code == 503 and "WHATSAPP_" not in unconfigured.text


def test_the_chat_routes_list_and_save_exclusions(client, monkeypatch):
    connection = AsyncMock(return_value=credential())
    monkeypatch.setattr(ROUTER, "get_active_credential_for_user", connection)
    monkeypatch.setattr(
        ROUTER.chats,
        "list_chats",
        AsyncMock(
            return_value=[{"id": ANA, "name": "Ana Lee", "kind": "direct", "excluded": True}]
        ),
    )
    saved = AsyncMock(return_value=[ANA])
    monkeypatch.setattr(ROUTER.chats, "set_excluded_chats", saved)

    listed = client.get("/api/v1/whatsapp/chats")
    assert listed.json() == {
        "chats": [{"id": ANA, "name": "Ana Lee", "kind": "direct", "excluded": True}]
    }
    answer = client.put("/api/v1/whatsapp/chats", json={"chatIds": [ANA]})
    assert answer.json() == {"excludedChatIds": [ANA]}
    saved.assert_awaited_once()

    refused = client.put("/api/v1/whatsapp/chats", json={"chatIds": [ANA, "status@broadcast"]})
    assert refused.status_code == 422 and "status@broadcast" not in refused.text
    saved.assert_awaited_once()


def test_the_chat_routes_need_a_connection(client, monkeypatch):
    monkeypatch.setattr(ROUTER, "get_active_credential_for_user", AsyncMock(return_value=None))
    assert client.get("/api/v1/whatsapp/chats").status_code == 404
    assert client.put("/api/v1/whatsapp/chats", json={"chatIds": [ANA]}).status_code == 404
