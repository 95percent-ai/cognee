"""Connecting a WhatsApp account: pairing a WAHA session with a QR code.

WhatsApp has no OAuth for a personal account. The owner scans a QR code with their phone
(WhatsApp > Linked devices), which logs a WAHA session in as a linked device; the session
is then the connection. The steps:

1. ``start_pairing`` creates a WAHA session for the user and returns a signed token that
   names it. Nothing is stored on cognee's side yet.
2. ``pairing_status`` reports the session's status and QR code. When the session is
   ``WORKING`` it stores the connection, keyed by the WhatsApp account's own id, and starts
   the first sync. This is the one place a pairing completes.
3. ``cancel_pairing`` removes a session that was never paired.

The token is the only link between the three calls: it is signed for one user and expires
with ``oauth_flow``'s state lifetime, so a session name alone lets nobody claim a session.
"""

import re
import secrets
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from cognee.modules.integrations import ingestion
from cognee.modules.integrations.credentials import (
    STATUS_ACTIVE,
    CrossUserConflictError,
    get_credential_by_account,
    upsert_credential,
)
from cognee.modules.integrations.crypto import oauth_state_signing_key
from cognee.modules.integrations.models.IntegrationCredential import IntegrationCredential
from cognee.modules.integrations.oauth_flow import make_state, validate_state
from cognee.modules.integrations.whatsapp import waha
from cognee.modules.integrations.whatsapp.sync import PROVIDER, SESSION_KEY, sync_whatsapp
from cognee.modules.integrations.whatsapp.whatsapp_settings import require
from cognee.shared.logging_utils import get_logger
from cognee.tasks.ingestion.connectors.whatsapp import SUPPORTED_ENGINES
from cognee.tasks.ingestion.connectors.whatsapp_ids import normalize_jid

logger = get_logger("whatsapp_integration")

# When the account was paired: the assistant answers only messages sent after it.
PAIRED_AT_KEY = "paired_at"
_SESSION_NAME = re.compile(r"cognee_[0-9a-f]{32}")
WORKING = "WORKING"
SCAN_QR_CODE = "SCAN_QR_CODE"


class WhatsAppPairingError(RuntimeError):
    """A pairing cannot go on; the message is safe to show and says what to do."""


class PairingTokenError(WhatsAppPairingError):
    """The token is not this user's, is not a pairing token, or has expired."""


class PairingGoneError(WhatsAppPairingError):
    """WAHA no longer has the session: it was cancelled, or WAHA lost its storage."""


@dataclass(frozen=True)
class Pairing:
    """What a pairing looks like right now."""

    status: str
    qr: str | None = None
    account_id: str | None = None

    @property
    def connected(self) -> bool:
        return self.account_id is not None


def new_session_name() -> str:
    """A WAHA session name nobody can guess (WAHA allows ``[a-zA-Z0-9_-]``, 54 at most)."""
    return f"cognee_{secrets.token_hex(16)}"


def pairing_token(user_id: UUID, session: str, signing_secret: str) -> str:
    return make_state(user_id, session, signing_secret=signing_secret)


def session_of_token(token: str, user_id: UUID, signing_secret: str) -> str | None:
    """The session ``token`` names, when it was minted for ``user_id`` and has not expired."""
    fields = validate_state(token, signing_secret=signing_secret, field_count=2)
    if not isinstance(fields, tuple) or fields[0] != str(user_id):
        return None
    return fields[1] if _SESSION_NAME.fullmatch(fields[1]) else None


def account_of(info: dict[str, Any]) -> tuple[str, str] | None:
    """``(account id, name)`` of a session that is logged in; ``None`` while it is not."""
    me = info.get("me") or {}
    account_id = normalize_jid(me.get("id"))
    if info.get("status") != WORKING or not account_id:
        return None
    name = me.get("pushName")
    return account_id, name.strip() if isinstance(name, str) else ""


async def start_pairing(user_id: UUID) -> str:
    """Create a WAHA session for ``user_id`` and return its pairing token.

    Everything that could fail a pairing later is checked first, so no session is left
    behind for a deployment that cannot finish one: the credentials key (the token is
    signed with a key derived from it, and the connection is encrypted with it), the
    webhook settings, WAHA being reachable, and its engine.
    """
    signing_secret = oauth_state_signing_key()
    config = waha.session_config(
        webhook_url=require("webhook_url"),
        hmac_key=require("webhook_hmac_key"),
        user_id=str(user_id),
    )
    engine = await waha.server_engine()
    if engine not in SUPPORTED_ENGINES:
        raise WhatsAppPairingError(
            "WhatsApp needs a WAHA server running the NOWEB or GOWS engine "
            f"(WHATSAPP_DEFAULT_ENGINE); this one runs {engine or 'an unknown engine'}."
        )
    session = new_session_name()
    await waha.create_session(session, config)
    return pairing_token(user_id, session, signing_secret)


async def pairing_status(user_id: UUID, token: str) -> Pairing:
    """Where the pairing ``token`` names stands; completes it once the session works."""
    session = _session_or_refuse(token, user_id)
    info = await waha.session_info(session)
    if info is None:
        raise PairingGoneError("This pairing no longer exists. Start a new one.")
    account = account_of(info)
    if account is not None:
        credential = await complete_pairing(user_id, session, *account)
        return Pairing(status=WORKING, account_id=str(credential.provider_account_id))
    status = str(info.get("status") or "")
    qr = await waha.session_qr(session) if status == SCAN_QR_CODE else None
    return Pairing(status=status, qr=qr)


async def cancel_pairing(user_id: UUID, token: str) -> None:
    """Remove the session of a pairing that was not completed."""
    session = _session_or_refuse(token, user_id)
    info = await waha.session_info(session)
    account = account_of(info) if info else None
    if account is not None:
        connected = await get_credential_by_account(PROVIDER, account[0])
        if _holds_session(connected, session):
            raise WhatsAppPairingError(
                "This WhatsApp account is connected. Disconnect it instead of cancelling."
            )
    await waha.delete_session(session)


async def complete_pairing(
    user_id: UUID, session: str, account_id: str, name: str
) -> IntegrationCredential:
    """Store the connection of a paired session and start its first sync.

    Asked again for a connection that already holds ``session`` (the page polls), it
    changes nothing. The account's previous session, when the same owner pairs it again,
    is removed after the new one is stored: until then both post events, and events of a
    session the connection does not name are dropped.
    """
    existing = await get_credential_by_account(PROVIDER, account_id)
    if _holds_session(existing, session) and existing.user_id == user_id:
        return existing
    previous = (existing.provider_metadata or {}).get(SESSION_KEY) if existing else None
    try:
        credential = await upsert_credential(
            provider=PROVIDER,
            user_id=user_id,
            provider_account_id=account_id,
            # The WAHA server's key is the operator's; a connection holds no secret.
            token_payload={},
            auth_type="api_key",
            account_label=name or f"+{account_id.partition('@')[0]}",
            # Exclusions and marks are not named, so they survive pairing again.
            provider_metadata={
                SESSION_KEY: session,
                PAIRED_AT_KEY: datetime.now(timezone.utc).isoformat(),
            },
        )
    except CrossUserConflictError:
        # WhatsApp allows several linked devices, so the session works; it is not ours.
        await waha.delete_session(session)
        raise
    if previous and previous != session:
        await _remove_previous_session(previous)
    await _first_sync(credential)
    return credential


def _session_or_refuse(token: str, user_id: UUID) -> str:
    session = session_of_token(token, user_id, oauth_state_signing_key())
    if session is None:
        raise PairingTokenError("This pairing has expired. Start a new one.")
    return session


def _holds_session(credential: IntegrationCredential | None, session: str) -> bool:
    return (
        credential is not None
        and credential.status == STATUS_ACTIVE
        and (credential.provider_metadata or {}).get(SESSION_KEY) == session
    )


async def _remove_previous_session(session: str) -> None:
    """Best effort: the connection already names the new session."""
    try:
        await waha.delete_session(session)
    except Exception:  # a session that cannot be removed must not undo a finished pairing
        logger.exception("The previous WAHA session of a WhatsApp account was not removed")


async def _first_sync(credential: IntegrationCredential) -> None:
    from cognee.modules.integrations.background import spawn_background

    if await ingestion.sync_is_paused(PROVIDER, credential, "first sync"):
        return
    spawn_background(sync_whatsapp(credential), description="WhatsApp first sync")
