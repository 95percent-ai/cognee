"""The WAHA calls the integration makes besides the sync: sessions, the QR code, chats.

The sync reads WAHA through ``whatsapp_source``'s own client on dlt's worker thread; what
is here runs on the API's event loop. Every call goes to the operator's WAHA server
(``WHATSAPP_WAHA_URL``) and never follows a redirect, since it carries the server's key.
Errors are the source's typed ones, so they name the route and a status, never the key or
a session name.
"""

from collections.abc import Mapping
from typing import Any
from urllib.parse import quote

import aiohttp

from cognee.modules.integrations.outbound import client_session
from cognee.modules.integrations.whatsapp.whatsapp_settings import require
from cognee.tasks.ingestion.connectors.whatsapp import (
    WahaAPIError,
    WahaUnavailableError,
    contact_names,
    error_for_status,
    group_names,
)
from cognee.tasks.ingestion.connectors.whatsapp_ids import (
    NO_LIDS,
    LidDirectory,
    chat_kind,
    display_name,
    normalize_jid,
)

PROVIDER = "whatsapp"
_TIMEOUT = aiohttp.ClientTimeout(total=30)
_PAGE = 500
# What WAHA tells cognee about: the session's own state, every message (the assistant's
# commands), edits and revokes (forgetting), and reactions (ratings).
WEBHOOK_EVENTS = (
    "session.status",
    "message.any",
    "message.edited",
    "message.revoked",
    "message.reaction",
)

VERSION_ROUTE = "/api/server/version"
SESSIONS_ROUTE = "/api/sessions"
SESSION_ROUTE = "/api/sessions/{session}"
QR_ROUTE = "/api/{session}/auth/qr"
CHATS_ROUTE = "/api/{session}/chats"
CONTACTS_ROUTE = "/api/contacts/all"
GROUPS_ROUTE = "/api/{session}/groups"
LIDS_ROUTE = "/api/{session}/lids"


def session_config(*, webhook_url: str, hmac_key: str, user_id: str) -> dict[str, Any]:
    """The config a session is created with. It is set at creation because changing it
    later restarts the session.

    The store is what the sync reads, and on NOWEB it only fills when it is on while the
    account is paired; ``fullSync`` asks WhatsApp for the whole history instead of about
    90 days. ``markOnline`` is off so the phone keeps getting its notifications. The
    metadata comes back in every event, which is how an event finds its connection before
    the session has an account.
    """
    return {
        "webhooks": [
            {"url": webhook_url, "events": list(WEBHOOK_EVENTS), "hmac": {"key": hmac_key}}
        ],
        "metadata": {"cognee.user_id": user_id},
        "ignore": {"status": True, "channels": True, "broadcast": True},
        "noweb": {"store": {"enabled": True, "fullSync": True}, "markOnline": False},
    }


def listed_chats(
    chats: list[Any],
    *,
    account_id: str,
    own_name: str,
    contacts: Mapping[str, str],
    groups: Mapping[str, str],
    lids: LidDirectory = NO_LIDS,
) -> list[dict[str, str]]:
    """The chats that can be synced, ``{id, name, kind}``, in WAHA's order (newest first).

    A chat is listed under the id the sync keys it by (its number once a LID's number is
    known, see ``whatsapp_ids``), so an exclusion saved from this list matches the sync.
    Status, channels and broadcast lists are left out: they are never synced.
    """
    listed: dict[str, dict[str, str]] = {}
    for chat in chats:
        jid = lids.resolve(normalize_jid(chat.get("id") if isinstance(chat, dict) else None))
        kind = chat_kind(jid)
        if kind is None or jid in listed:
            continue
        if kind == "group":
            name = groups.get(jid, "")
        else:
            name = display_name(
                jid, account_id=account_id, own_name=own_name, contacts=contacts, lids=lids
            )
        listed[jid] = {"id": jid, "name": name or jid, "kind": kind}
    return list(listed.values())


async def request(
    method: str,
    route: str,
    *,
    json: Any = None,
    params: Mapping[str, Any] | None = None,
    **path: str,
) -> Any:
    """The decoded answer of one WAHA call; an empty body is ``None``."""
    url = require("waha_url").rstrip("/") + route.format(
        **{name: quote(value, safe="") for name, value in path.items()}
    )
    headers = {"X-Api-Key": require("waha_api_key"), "Accept": "application/json"}
    try:
        async with (
            client_session(PROVIDER, timeout=_TIMEOUT) as session,
            session.request(
                method,
                url,
                json=json,
                params=dict(params or {}),
                headers=headers,
                # The request carries the server's key: never let a redirect replay it.
                allow_redirects=False,
            ) as response,
        ):
            error = error_for_status(route, response.status)
            if error is not None:
                raise error
            body = await response.read()
            if not body:
                return None
            try:
                return await response.json(content_type=None)
            except ValueError:
                raise WahaAPIError(route, "invalid_response") from None
    except aiohttp.ClientError as exc:
        raise WahaUnavailableError(route, f"unreachable_{type(exc).__name__}") from None


async def server_engine() -> str:
    """The engine the WAHA server runs; it is the same for every session."""
    version = await request("GET", VERSION_ROUTE)
    return str((version or {}).get("engine") or "")


async def create_session(name: str, config: dict[str, Any]) -> None:
    await request("POST", SESSIONS_ROUTE, json={"name": name, "start": True, "config": config})


async def session_info(name: str) -> dict[str, Any] | None:
    """The session's status, account and config; ``None`` when WAHA has no such session."""
    try:
        return await request("GET", SESSION_ROUTE, session=name)
    except WahaAPIError as error:
        if error.code == "http_404":
            return None
        raise


async def session_qr(name: str) -> str | None:
    """The value of the QR code a session shows while it waits to be paired."""
    answer = await request("GET", QR_ROUTE, params={"format": "raw"}, session=name)
    value = (answer or {}).get("value")
    return value if isinstance(value, str) and value else None


async def delete_session(name: str) -> None:
    """Unpair, stop and remove a session; WAHA answers the same for one that is gone."""
    await request("DELETE", SESSION_ROUTE, session=name)


async def _paged(route: str, extra: Mapping[str, Any], **path: str) -> list[Any]:
    items: list[Any] = []
    while True:
        page = await request(
            "GET", route, params={"limit": _PAGE, "offset": len(items), **extra}, **path
        )
        if not isinstance(page, list):
            raise WahaAPIError(route, "invalid_response")
        items.extend(page)
        if len(page) < _PAGE:
            return items


async def syncable_chats(session: str, *, account_id: str, own_name: str) -> list[dict[str, str]]:
    """The account's chats that can be synced, named, newest first."""
    chats = await _paged(
        CHATS_ROUTE, {"sortBy": "conversationTimestamp", "sortOrder": "desc"}, session=session
    )
    contacts = contact_names(await _paged(CONTACTS_ROUTE, {"session": session}))
    groups = group_names(
        await request("GET", GROUPS_ROUTE, params={"exclude": "participants"}, session=session)
    )
    if groups is None:
        raise WahaAPIError(GROUPS_ROUTE, "invalid_response")
    lids = LidDirectory.from_entries(await _paged(LIDS_ROUTE, {}, session=session))
    return listed_chats(
        chats,
        account_id=account_id,
        own_name=own_name,
        contacts=contacts,
        groups=groups,
        lids=lids,
    )
