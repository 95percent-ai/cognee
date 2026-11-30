"""WhatsApp pairing and chat exclusion: authenticated endpoints.

A WhatsApp account is connected by pairing a WAHA session with a QR code, which the
generic OAuth routes cannot do, and "every chat unless excluded" is the opposite of the
generic resource picker. Everything else about a connection (status, sync now, sync
policy, disconnect) is on the generic ``/api/v1/integrations/whatsapp`` routes. Events
from WAHA arrive on ``/api/v1/integrations/whatsapp/events``.
"""

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException

from cognee.api.DTO import InDTO, OutDTO
from cognee.modules.integrations.credentials import (
    CrossUserConflictError,
    get_active_credential_for_user,
)
from cognee.modules.integrations.models.IntegrationCredential import IntegrationCredential
from cognee.modules.integrations.whatsapp import chats, pairing
from cognee.modules.integrations.whatsapp.sync import PROVIDER, WhatsAppSyncError
from cognee.modules.users.methods import get_authenticated_user
from cognee.modules.users.models import User
from cognee.shared.logging_utils import get_logger
from cognee.tasks.ingestion.connectors.whatsapp import WahaAPIError

logger = get_logger("whatsapp_integration")


class PairingStartedDTO(OutDTO):
    token: str


class PairingDTO(OutDTO):
    status: str
    qr: str | None
    connected: bool
    account_id: str | None


class ChatDTO(OutDTO):
    id: str
    name: str
    kind: str
    excluded: bool


class ChatListDTO(OutDTO):
    chats: list[ChatDTO]


class SetExcludedChatsPayload(InDTO):
    chat_ids: list[str]


class ExcludedChatsDTO(OutDTO):
    excluded_chat_ids: list[str]


def http_error(error: Exception) -> HTTPException:
    """The answer for a failure of pairing or of WAHA. Messages come from this module and
    from ``pairing``; a WAHA error carries a route and a status, never a key or a name."""
    if isinstance(error, pairing.PairingTokenError):
        return HTTPException(status_code=400, detail=str(error))
    if isinstance(error, pairing.PairingGoneError):
        return HTTPException(status_code=404, detail=str(error))
    if isinstance(error, CrossUserConflictError):
        return HTTPException(
            status_code=409,
            detail="This WhatsApp account is connected to another Cognee user.",
        )
    if isinstance(error, (pairing.WhatsAppPairingError, WhatsAppSyncError)):
        return HTTPException(status_code=409, detail=str(error))
    if isinstance(error, WahaAPIError):
        logger.error("WAHA refused a WhatsApp request: %s", error)
        return HTTPException(status_code=502, detail="The WAHA server did not answer the request.")
    # A require()-style settings guard, or the credentials key: a deploy-time gap.
    logger.error("WhatsApp is not configured: %s", error)
    return HTTPException(
        status_code=503, detail="The WhatsApp integration is not configured on this server."
    )


_HANDLED = (pairing.WhatsAppPairingError, WhatsAppSyncError, CrossUserConflictError, WahaAPIError)


async def _connection(user: User, account_id: str | None) -> IntegrationCredential:
    credential = await get_active_credential_for_user(user.id, PROVIDER, account_id)
    if credential is None:
        raise HTTPException(status_code=404, detail="WhatsApp is not connected.")
    return credential


def get_whatsapp_router():
    router = APIRouter()

    @router.post("/pairing")
    async def start_pairing(
        user: Annotated[User, Depends(get_authenticated_user)],
    ) -> PairingStartedDTO:
        """Start connecting a WhatsApp account: creates a WAHA session to pair.

        Returns a token for ``GET`` and ``DELETE /pairing``. It expires after ten minutes.
        """
        try:
            return PairingStartedDTO(token=await pairing.start_pairing(user.id))
        except (*_HANDLED, RuntimeError) as error:
            raise http_error(error) from error

    @router.get("/pairing")
    async def pairing_status(
        token: str, user: Annotated[User, Depends(get_authenticated_user)]
    ) -> PairingDTO:
        """The pairing's status and, while it waits to be scanned, the QR code's value.

        Scan it with WhatsApp > Linked devices. Once the session works the account is
        connected (``connected`` is true, ``accountId`` names it) and its first sync starts:
        every chat is synced unless it is excluded with ``PUT /chats``.
        """
        try:
            state = await pairing.pairing_status(user.id, token)
        except (*_HANDLED, RuntimeError) as error:
            raise http_error(error) from error
        return PairingDTO(
            status=state.status,
            qr=state.qr,
            connected=state.connected,
            account_id=state.account_id,
        )

    @router.delete("/pairing", status_code=204)
    async def cancel_pairing(
        token: str, user: Annotated[User, Depends(get_authenticated_user)]
    ) -> None:
        """Cancel a pairing that was not completed and remove its WAHA session."""
        try:
            await pairing.cancel_pairing(user.id, token)
        except (*_HANDLED, RuntimeError) as error:
            raise http_error(error) from error

    @router.get("/chats")
    async def get_chats(
        user: Annotated[User, Depends(get_authenticated_user)], account_id: str | None = None
    ) -> ChatListDTO:
        """The connected account's chats, newest first, each saying whether it is excluded.

        Channels, status updates and broadcast lists are not listed: they are never synced.
        """
        credential = await _connection(user, account_id)
        try:
            listed = await chats.list_chats(credential)
        except (*_HANDLED, RuntimeError) as error:
            raise http_error(error) from error
        return ChatListDTO(chats=[ChatDTO(**chat) for chat in listed])

    @router.put("/chats")
    async def set_excluded_chats(
        payload: SetExcludedChatsPayload,
        user: Annotated[User, Depends(get_authenticated_user)],
        account_id: str | None = None,
    ) -> ExcludedChatsDTO:
        """Replace the list of chats that are not synced.

        A changed list starts a sync at once: the documents of a newly excluded chat are
        removed, and a chat taken off the list is synced again from what WAHA holds.
        """
        invalid = chats.invalid_chat_ids(payload.chat_ids)
        if invalid:
            raise HTTPException(
                status_code=422,
                detail=f"{len(invalid)} of the ids are not WhatsApp chat ids "
                "(<phone>@c.us or <group>@g.us).",
            )
        credential = await _connection(user, account_id)
        return ExcludedChatsDTO(
            excluded_chat_ids=await chats.set_excluded_chats(credential, payload.chat_ids)
        )

    return router
