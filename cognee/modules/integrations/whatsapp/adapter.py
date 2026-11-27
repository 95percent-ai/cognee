"""WhatsApp behind the generic integration contract.

A WhatsApp account is paired with a QR code (``pairing.py``), not connected with an OAuth
redirect, so the OAuth half of :class:`OAuthIntegration` has nothing to do here. The
adapter is registered for the other half: the generic ``/api/v1/integrations/whatsapp``
routes that list a connection's status, start a sync, hold its sync policy and
disconnect it work for WhatsApp as for any provider.
"""

from typing import Any

from cognee.modules.integrations import ingestion
from cognee.modules.integrations.base import OAuthInstallation, OAuthIntegration
from cognee.modules.integrations.models.IntegrationCredential import IntegrationCredential
from cognee.modules.integrations.whatsapp import waha
from cognee.modules.integrations.whatsapp.sync import (
    PROVIDER,
    SESSION_KEY,
    dataset_name_for_credential,
    sync_whatsapp,
)
from cognee.modules.integrations.whatsapp.whatsapp_settings import WhatsAppSettings, require
from cognee.shared.logging_utils import get_logger

logger = get_logger("whatsapp_integration")

# The page of the frontend that pairs an account.
PAIRING_PAGE = "/integrations/whatsapp"


class WhatsAppIntegration(OAuthIntegration):
    provider = PROVIDER
    settings_cls = WhatsAppSettings
    # Every chat syncs unless it is excluded (/api/v1/whatsapp/chats). The generic picker
    # stores "only these", which would leave out every chat that appears later.
    resource_selection_key = None

    def authorize_url(self, state: str) -> str:
        """Where a generic Connect button sends the browser: the pairing page. ``state``
        is not used: pairing is started by an authenticated call, with a token of its own.
        An unconfigured deployment raises ``RuntimeError``, which the route answers 503."""
        require("waha_url")
        return require("frontend_base_url").rstrip("/") + PAIRING_PAGE

    async def exchange_code(self, code: str) -> dict[str, Any]:
        raise RuntimeError("WhatsApp is paired with a QR code; it has no code to exchange")

    def parse_installation(self, token_response: dict[str, Any]) -> OAuthInstallation:
        raise RuntimeError("WhatsApp is paired with a QR code; it has no token response")

    def frontend_base_url(self) -> str:
        return require("frontend_base_url")

    def dataset_name(self, credential: IntegrationCredential) -> str:
        return dataset_name_for_credential(credential)

    async def sync_now(self, credential: IntegrationCredential) -> None:
        await sync_whatsapp(credential)

    async def on_installed(self, credential: IntegrationCredential) -> None:
        """The first sync, unless the owner's sync policy is paused."""
        if await ingestion.sync_is_paused(self.provider, credential, "install sync"):
            return
        await sync_whatsapp(credential)

    async def revoke_remote(self, credential: IntegrationCredential) -> None:
        """Unpair and remove the WAHA session, so the phone lists no linked device of a
        connection that is gone and WAHA stops posting its events.

        Never raises: an outage of WAHA must not block the local disconnect.
        """
        session = (credential.provider_metadata or {}).get(SESSION_KEY)
        if not session:
            return
        try:
            await waha.delete_session(session)
        except Exception:  # a failed removal must never block disconnect
            logger.exception("The WAHA session of a disconnected WhatsApp account was not removed")
