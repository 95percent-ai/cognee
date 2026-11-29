"""Which chats of a connected account are synced: every one, except the excluded.

The exclusions live on the connection (``excluded_chats``). The generic resource picker is
not used: it stores the resources to sync, and a chat that appears after the list was saved
would then never be synced.
"""

from typing import Any

from cognee.modules.integrations.credentials import change_provider_metadata
from cognee.modules.integrations.models.IntegrationCredential import IntegrationCredential
from cognee.modules.integrations.whatsapp import waha
from cognee.modules.integrations.whatsapp.sync import (
    EXCLUDED_CHATS_KEY,
    PROVIDER,
    excluded_chats,
    session_of,
    start_sync,
)
from cognee.tasks.ingestion.connectors.whatsapp_ids import chat_kind, normalize_jid


def invalid_chat_ids(chat_ids: list[str]) -> list[str]:
    """The ids that name no chat that can be synced: not a WhatsApp id of a person or a
    group, or not written the way the sync keys it."""
    return [
        chat
        for chat in chat_ids
        if not isinstance(chat, str) or normalize_jid(chat) != chat or chat_kind(chat) is None
    ]


def with_exclusion_flags(chats: list[dict[str, str]], excluded: list[str]) -> list[dict[str, Any]]:
    """The listed chats with ``excluded`` set, then the excluded chats WAHA no longer lists,
    so a client that saves the list back keeps them excluded."""
    listed = {chat["id"] for chat in chats}
    gone = [
        {"id": chat, "name": chat, "kind": chat_kind(chat) or "direct"}
        for chat in excluded
        if chat not in listed
    ]
    return [{**chat, "excluded": chat["id"] in excluded} for chat in [*chats, *gone]]


async def list_chats(credential: IntegrationCredential) -> list[dict[str, Any]]:
    """The account's chats, newest first, each saying whether it is excluded."""
    metadata = credential.provider_metadata or {}
    session = session_of(metadata)
    info = await waha.session_info(session) or {}
    name = (info.get("me") or {}).get("pushName")
    chats = await waha.syncable_chats(
        session,
        account_id=str(credential.provider_account_id),
        own_name=name.strip() if isinstance(name, str) else "",
    )
    return with_exclusion_flags(chats, excluded_chats(metadata))


async def set_excluded_chats(credential: IntegrationCredential, chat_ids: list[str]) -> list[str]:
    """Store the excluded chats and, when they changed, start the sync that removes them.

    The comparison is made with what is stored under the connection's lock, not with the
    copy the caller read: of two saves at once, the second must see the first's list.
    """
    wanted = sorted(set(chat_ids))
    changed = False

    def exclude(metadata: dict[str, Any]) -> dict[str, Any]:
        nonlocal changed
        changed = excluded_chats(metadata) != wanted
        return {EXCLUDED_CHATS_KEY: wanted}

    updated = await change_provider_metadata(PROVIDER, str(credential.provider_account_id), exclude)
    if changed and updated is not None:
        await start_sync(updated, "an exclusion change")
    return wanted
