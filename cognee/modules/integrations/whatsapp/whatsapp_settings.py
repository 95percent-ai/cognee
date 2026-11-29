from pydantic import Field
from pydantic_settings import SettingsConfigDict

from cognee.modules.integrations.base import IntegrationSettings
from cognee.tasks.ingestion.connectors.whatsapp_media import MEDIA_MAX_AGE_HOURS


class WhatsAppSettings(IntegrationSettings):
    """Configuration for the WhatsApp integration.

    WhatsApp is reached through one WAHA server that the operator runs; these values
    name that server. A user never supplies a host: the server connects only where its
    operator pointed it. Values default to empty strings so deployments without WhatsApp
    configured (and unit tests) still boot; consumers call :func:`require` at use time,
    which fails loudly per missing value.

    The OAuth fields of :class:`IntegrationSettings` are unused except
    ``frontend_base_url`` (WHATSAPP_FRONTEND_BASE_URL), where the pairing page lives:
    a WhatsApp account is paired with a QR code, not an OAuth redirect.
    """

    model_config = SettingsConfigDict(env_prefix="WHATSAPP_", extra="ignore")

    # Base URL of the WAHA server, as this server reaches it. It must run the NOWEB or
    # the GOWS engine. Env: WHATSAPP_WAHA_URL
    waha_url: str = ""

    # WAHA's API key. An admin key: cognee creates and deletes the sessions it pairs.
    # Env: WHATSAPP_WAHA_API_KEY
    waha_api_key: str = ""

    # Where WAHA posts events: this server's /api/v1/integrations/whatsapp/events, as
    # WAHA reaches it. Env: WHATSAPP_WEBHOOK_URL
    webhook_url: str = ""

    # Signs every webhook WAHA sends (X-Webhook-Hmac); one secret for all sessions,
    # since WAHA holds every session's key anyway. Env: WHATSAPP_WEBHOOK_HMAC_KEY
    webhook_hmac_key: str = ""

    # Attachments of messages at most this many hours old are read: images described,
    # audio and video transcribed, files converted. 0 reads none. Raising it reads older
    # attachments on the next sync. Env: WHATSAPP_MEDIA_MAX_AGE_HOURS
    media_max_age_hours: int = Field(default=MEDIA_MAX_AGE_HOURS, ge=0)


whatsapp_settings = WhatsAppSettings()


def require(field_name: str) -> str:
    """Return a settings value, refusing to proceed when it is unset.

    A missing value must never degrade into a request to an empty URL or a signature
    check against an empty key: both would fail downstream without naming the problem.
    """
    value = getattr(whatsapp_settings, field_name)
    if not value:
        raise RuntimeError(f"WHATSAPP_{field_name.upper()} is not configured")
    return value
