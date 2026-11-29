"""Sync a paired WhatsApp account through the SDK source's accumulating, full-pass path.

Core owns the pairing, the exclusions, the authorization guards and the dataset.
``whatsapp_source`` owns the walk, the merge with what is stored, rendering and
tombstones. One account is one source, so one dlt table and one sync state; an account
is one dataset.

Every chat of the account is synced unless its id is in ``excluded_chats``. A message
leaves memory when its id is in ``excluded_messages`` (revoked in WhatsApp, or forgotten
on request); the chat it is in is marked in ``changed_chats`` so the next run re-checks
the days it already stored, also the ones WAHA no longer shows.

There is no tick here: a connection is scheduled by its sync policy
(``scheduled_sync``), like every connector but Slack. A run that its time budget cut
asks for one more run at once, so a long first pass finishes without waiting for a slot.

The steps that only compute are functions of their inputs (``marked``, ``without_read``,
``with_excluded``, ``degraded_reasons``, ``classify_error``); what touches the credential
store or WAHA is kept thin around them.
"""

from typing import Any
from uuid import uuid4

from cognee.modules.integrations import ingestion
from cognee.modules.integrations.models.IntegrationCredential import IntegrationCredential
from cognee.modules.integrations.whatsapp.whatsapp_settings import require, whatsapp_settings
from cognee.shared.logging_utils import get_logger

logger = get_logger("whatsapp_integration")

PROVIDER = "whatsapp"
DATASET_PREFIX = "whatsapp"
# The WAHA session that is logged in to the account, set when it is paired.
SESSION_KEY = "session"
# Chat ids that are not synced: ``[chat id, ...]``.
EXCLUDED_CHATS_KEY = "excluded_chats"
# Messages taken out of memory for good, by chat: ``{chat id: [message id, ...]}``.
EXCLUDED_MESSAGES_KEY = "excluded_messages"
# Chats whose stored days the next sync checks against the excluded messages:
# ``{chat id: stamp}``. Every mark writes a new stamp and a sync clears only the stamps
# it read, so a mark that arrives while a sync runs stays for the next one.
CHANGED_CHATS_KEY = "changed_chats"
SYNC_STATUS_OK = "ok"
SYNC_STATUS_DEGRADED = "degraded"
# The source's key for a run its time budget cut, and the host's for one that read nothing.
BUDGET_KEY = "failed_budget"
STALLED_KEY = "failed_stalled"
# dlt and ingestion each wrap the source's error once: one step per link, no further.
_ERROR_CHAIN_DEPTH = 5

# Why a degraded sync could not finish, one plain sentence per failure kind.
DEGRADED_REASONS = {
    "failed_session": "WhatsApp is no longer connected. Pair the account again to keep syncing.",
    "failed_auth": "The WAHA server refused its API key. Check WHATSAPP_WAHA_API_KEY.",
    "failed_unavailable": "The WAHA server was unavailable. The next sync continues.",
    "failed_budget": "Large history: the sync continues where it stopped.",
    "failed_stalled": "The WAHA server answered too slowly for a sync to make progress.",
}
# Attachments a sync could not read. They are tried again while they are in the window
# (WHATSAPP_MEDIA_MAX_AGE_HOURS) and make the sync degraded, not failed: the messages
# themselves are in memory.
MEDIA_PROBLEMS = {
    "skipped_media_needs_llm": (
        "Attachments are not read: images, audio and video need a configured LLM."
    ),
    "skipped_media_no_loader": (
        "Some attachments cannot be read on this server: a loader extra, or ffmpeg for "
        "video, is missing."
    ),
    "failed_media_unavailable": "Some attachments could not be fetched from WAHA.",
    "failed_media_conversion": "Some attachments could not be converted to text.",
    "failed_media_location": (
        "WAHA serves some attachments from storage cognee does not read from (S3)."
    ),
}
DEGRADED_REASONS = {**DEGRADED_REASONS, **MEDIA_PROBLEMS}
# The source's counters of attachments read in a run and of those left for the next one.
MEDIA_DONE_KEY = "media_done"
MEDIA_PENDING_KEY = "media_pending"
DEGRADED_FALLBACK = "Some content could not be processed. Sync again to retry."


class WhatsAppSyncError(RuntimeError):
    """A sync cannot start for this connection; the message says what to do."""


# ---------------------------------------------------------------------------
# What a connection holds: functions of its metadata.
# ---------------------------------------------------------------------------
def dataset_name_for_credential(credential: IntegrationCredential) -> str:
    """The dataset an account syncs into, named from its WhatsApp id alone."""
    return ingestion.dataset_name_for_account(
        DATASET_PREFIX, "", str(credential.provider_account_id)
    )


def session_of(metadata: dict[str, Any]) -> str:
    """The WAHA session of a paired account."""
    session = metadata.get(SESSION_KEY)
    if not isinstance(session, str) or not session:
        raise WhatsAppSyncError("Pair WhatsApp again: the connection names no WAHA session.")
    return session


def excluded_chats(metadata: dict[str, Any]) -> list[str]:
    """The excluded chat ids, sorted and deduplicated."""
    excluded = metadata.get(EXCLUDED_CHATS_KEY) or []
    if not isinstance(excluded, list) or not all(isinstance(chat, str) for chat in excluded):
        raise ValueError("WhatsApp exclusions must be a list of chat ids")
    return sorted(set(excluded))


def excluded_messages(metadata: dict[str, Any]) -> dict[str, list[str]]:
    """``{chat id: message ids}`` taken out of memory, a copy."""
    return {
        chat: list(ids) for chat, ids in (metadata.get(EXCLUDED_MESSAGES_KEY) or {}).items() if ids
    }


def chat_marks(metadata: dict[str, Any]) -> dict[str, str]:
    """``CHANGED_CHATS_KEY`` as ``{chat id: stamp}``, a copy."""
    return dict(metadata.get(CHANGED_CHATS_KEY) or {})


def marked(metadata: dict[str, Any], chat: str, stamp: str) -> dict[str, Any]:
    """The metadata patch that marks ``chat`` with a new ``stamp``."""
    return {CHANGED_CHATS_KEY: {**chat_marks(metadata), chat: stamp}}


def without_read(metadata: dict[str, Any], read: dict[str, str]) -> dict[str, Any]:
    """The patch that drops the marks a sync read; a chat marked again meanwhile carries
    another stamp and stays."""
    left = {chat: stamp for chat, stamp in chat_marks(metadata).items() if read.get(chat) != stamp}
    return {CHANGED_CHATS_KEY: left}


def with_excluded(metadata: dict[str, Any], chat: str, message_id: str) -> dict[str, Any]:
    """The patch that takes ``message_id`` of ``chat`` out of memory."""
    current = excluded_messages(metadata)
    return {EXCLUDED_MESSAGES_KEY: {**current, chat: sorted({*current.get(chat, []), message_id})}}


def degraded_reasons(counts: dict[str, int]) -> list[str]:
    """The sentences for the failure kinds ``counts`` records, in ``DEGRADED_REASONS``
    order; the general one when none is known."""
    return [text for key, text in DEGRADED_REASONS.items() if counts.get(key)] or [
        DEGRADED_FALLBACK
    ]


def classify_error(error: BaseException) -> str:
    """The count key a failed run is reported under, from the source's typed errors."""
    from cognee.tasks.ingestion.connectors.whatsapp import (
        WahaAuthError,
        WahaSessionError,
        WahaUnavailableError,
    )

    kinds = (
        (WahaSessionError, "failed_session"),
        (WahaAuthError, "failed_auth"),
        (WahaUnavailableError, "failed_unavailable"),
    )
    current: BaseException | None = error
    for _ in range(_ERROR_CHAIN_DEPTH):
        if current is None:
            break
        found = next((key for kind, key in kinds if isinstance(current, kind)), None)
        if found:
            return found
        current = current.__cause__ or current.__context__
    return "failed_ingestion"


# ---------------------------------------------------------------------------
# The sync
# ---------------------------------------------------------------------------
def build_client() -> Any:
    """The WAHA client of this deployment. The provider table builds none: a WAHA client
    needs the server's URL beside its key."""
    from cognee.tasks.ingestion.connectors.whatsapp import build_whatsapp_service

    return build_whatsapp_service(require("waha_url"), require("waha_api_key"))


async def sync_whatsapp(credential: IntegrationCredential) -> None:
    """Run a sync of the account and record its outcome."""
    await ingestion.run_sync(PROVIDER, credential, _sync_source)


async def _sync_source(
    credential: IntegrationCredential, counts: dict[str, int]
) -> tuple[str, dict[str, int]]:
    """Sync with the connection as it is now: ``run_sync`` keeps one sync per account and
    runs it once more on request with the credential it started with, so the exclusions
    and marks are read afresh here."""
    credential = await ingestion.require_active_credential(credential)
    metadata = credential.provider_metadata or {}
    session = session_of(metadata)
    client = build_client()
    marks = chat_marks(metadata)
    # The source drops each chat from this set once it has re-checked its stored days.
    unread = set(marks)
    source_factory = ingestion.source_factory(PROVIDER)
    sources: list[Any] = []

    def make_source(scope: str, resource_name: str, check_active):
        source = source_factory(
            service=client,
            session=session,
            account_id=str(credential.provider_account_id),
            resource_name=resource_name,
            check_active=check_active,
            excluded_chats=excluded_chats(metadata),
            excluded_messages=excluded_messages(metadata),
            changed_chats=unread,
            media_max_age_hours=whatsapp_settings.media_max_age_hours,
        )
        sources.append(source)
        return source

    stored: list[str] = []
    await ingestion.sync_scopes(
        PROVIDER,
        credential,
        counts,
        # One account is one source: a single scope, so one table.
        scopes=[""],
        dataset_name=dataset_name_for_credential(credential),
        make_source=make_source,
        classify_error=classify_error,
        on_scope_stored=stored.append,
    )
    if stored:
        # A run that failed stored nothing, so its marks stay for the next sync.
        await _clear_read_marks(
            credential, {chat: stamp for chat, stamp in marks.items() if chat not in unread}
        )
        source_counts = ingestion.source_counts(sources[0])
        _continue_a_cut_pass(credential, counts, source_counts)
        _continue_reading_media(credential, source_counts)
    degraded = counts["failed"] or any(counts.get(key) for key in MEDIA_PROBLEMS)
    return (SYNC_STATUS_DEGRADED if degraded else SYNC_STATUS_OK), counts


def _continue_a_cut_pass(
    credential: IntegrationCredential, counts: dict[str, int], source_counts: dict[str, int]
) -> None:
    """A run its time budget cut resumes at once, as long as it read anything; one that
    read nothing would loop, so it is reported instead."""
    if not source_counts.get(BUDGET_KEY):
        return
    if source_counts.get("scanned"):
        ingestion.request_rerun_if_running(PROVIDER, str(credential.provider_account_id))
    else:
        counts[STALLED_KEY] = counts.get(STALLED_KEY, 0) + 1


def _continue_reading_media(
    credential: IntegrationCredential, source_counts: dict[str, int]
) -> None:
    """Attachments the run's budget left unread are read by another run at once, as long as
    this one read any; one that read none is waiting on something a rerun cannot change."""
    if source_counts.get(MEDIA_PENDING_KEY) and source_counts.get(MEDIA_DONE_KEY):
        ingestion.request_rerun_if_running(PROVIDER, str(credential.provider_account_id))


async def _clear_read_marks(credential: IntegrationCredential, read: dict[str, str]) -> None:
    from cognee.modules.integrations.credentials import change_provider_metadata

    if read:
        await change_provider_metadata(
            PROVIDER,
            str(credential.provider_account_id),
            lambda metadata: without_read(metadata, read),
        )


# ---------------------------------------------------------------------------
# Changes that reach the sync from outside: events and the assistant.
# ---------------------------------------------------------------------------
async def mark_chat_changed(account_id: str, chat: str) -> None:
    """Have the next sync re-check the stored days of ``chat``."""
    from cognee.modules.integrations.credentials import change_provider_metadata

    await change_provider_metadata(
        PROVIDER, account_id, lambda metadata: marked(metadata, chat, uuid4().hex)
    )


async def exclude_message(credential: IntegrationCredential, *, chat: str, message_id: str) -> None:
    """Take one message out of the account's memory, for good.

    Records it under ``EXCLUDED_MESSAGES_KEY``, marks its chat so the next sync removes it
    from the day it is stored in, and starts that sync. The caller decides who may.
    """
    from cognee.modules.integrations.credentials import change_provider_metadata

    account_id = str(credential.provider_account_id)
    await change_provider_metadata(
        PROVIDER, account_id, lambda metadata: with_excluded(metadata, chat, message_id)
    )
    await mark_chat_changed(account_id, chat)
    await start_sync(credential, "a removed message")


async def start_sync(credential: IntegrationCredential, source: str) -> None:
    """Sync the account now, or once more after the sync already running; a paused
    connection waits for its resume."""
    from cognee.modules.integrations.background import spawn_background

    if await ingestion.sync_is_paused(PROVIDER, credential, source):
        return
    if ingestion.request_rerun_if_running(PROVIDER, str(credential.provider_account_id)):
        return
    spawn_background(sync_whatsapp(credential), description=f"WhatsApp sync after {source}")
