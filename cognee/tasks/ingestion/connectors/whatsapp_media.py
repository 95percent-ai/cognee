"""Attachments of WhatsApp messages: which are read, how, and what their text becomes.

A message with an attachment is read when it is at most ``media_max_age_hours`` old (the
window, recomputed on every run, never stored). Images (stickers too) are described by the
vision model, audio is transcribed, a video gives its middle frame described and its audio
track transcribed (the video loader's ``describe_frame``); that text goes into the day's
document under the message. Any other file (PDF, Office, text) is converted to text and
becomes a row of its own, because it can be long and a day's document is ingested again
whenever its day changes.

The outcome is stored with the message (``media.state``), so an attachment is downloaded,
and paid for, once. What may pass (no LLM yet, a WAHA outage, a provider error) is not
stored: it is tried again on a later run while the message is in the window.

Downloads are few on purpose: each one makes the linked phone fetch the file from WhatsApp
when WAHA no longer holds it, and WhatsApp restricts accounts that look automated. Checks
that need no file run first; files are fetched one at a time, ``MEDIA_INTERVAL_SECONDS``
apart; only the path of WAHA's file URL is used, on the configured WAHA server.
"""

import json
import mimetypes
import os
import shutil
import tempfile
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal, Protocol, TypedDict, cast
from urllib.parse import urlparse

from cognee.shared.logging_utils import get_logger
from cognee.tasks.ingestion.connectors.whatsapp_ids import one_line

logger = get_logger("whatsapp_connector")

# The default window: the owner's choice (2026-11-28), a setting of the integration.
MEDIA_MAX_AGE_HOURS = 48
# Between two downloads. An estimate, not a measured limit: each download can make the
# linked device fetch from WhatsApp.
MEDIA_INTERVAL_SECONDS = 1.0
FILES_PATH = "/api/files/"
MESSAGE_ROUTE = "/api/{session}/chats/{chat}/messages/{message}"
# What errors name for a file download: the real path carries the session and a message id.
FILES_ROUTE = "/api/files/{file}"
# The video loader option that describes the middle frame as well.
PREFERRED_LOADERS = {"csv_loader": {}, "video_loader": {"describe_frame": True}}

MediaKind = Literal["image", "audio", "video", "file"]
MediaState = Literal["text", "file", "gone", "unreadable"]


class MediaRecord(TypedDict, total=False):
    """An attachment as the ``messages`` column stores it: what it is, and once read, the
    outcome (``state``) and, for an image, audio or video, its ``text``."""

    kind: MediaKind
    mimetype: str
    name: str
    state: MediaState
    text: str


# The extension a loader picks its parser by, for the kinds read by a model. Explicit
# because WAHA stores a voice note as ``.oga`` and Python guesses ``.oga`` for audio/ogg,
# while the audio loader lists ``ogg``.
_MEDIA_EXTENSIONS = {
    "image/jpeg": ".jpg",
    "image/png": ".png",
    "image/webp": ".webp",
    "image/gif": ".gif",
    "image/heic": ".heic",
    "audio/ogg": ".ogg",
    "audio/opus": ".ogg",
    "audio/mpeg": ".mp3",
    "audio/mp4": ".m4a",
    "audio/aac": ".aac",
    "audio/amr": ".amr",
    "audio/wav": ".wav",
    "video/mp4": ".mp4",
    "video/quicktime": ".mov",
    "video/webm": ".webm",
    "video/x-matroska": ".mkv",
}


# ---------------------------------------------------------------------------
# Pure rules
# ---------------------------------------------------------------------------
def _base_mimetype(mimetype: Any) -> str:
    return mimetype.split(";", 1)[0].strip().lower() if isinstance(mimetype, str) else ""


def media_kind(mimetype: Any) -> MediaKind | None:
    """What an attachment is, by its mimetype; ``None`` when WAHA gives none."""
    base = _base_mimetype(mimetype)
    if not base:
        return None
    head = base.split("/", 1)[0]
    return cast(MediaKind, head) if head in ("image", "audio", "video") else "file"


def media_record(message: Mapping[str, Any]) -> MediaRecord | None:
    """The attachment of a message as WAHA lists it (without downloading it)."""
    if not message.get("hasMedia"):
        return None
    media = message.get("media") if isinstance(message.get("media"), dict) else {}
    kind = media_kind(media.get("mimetype"))
    if kind is None:
        return None
    record: MediaRecord = {"kind": kind, "mimetype": _base_mimetype(media.get("mimetype"))}
    name = media.get("filename")
    if isinstance(name, str) and name.strip():
        record["name"] = one_line(name)
    return record


def file_extension(media: MediaRecord, served_path: str = "") -> str:
    """The extension the downloaded file is saved with.

    For an image, audio or video, the mimetype's (see ``_MEDIA_EXTENSIONS``); for a file,
    its own name's, else the one WAHA gave the stored file, else the mimetype's.
    """
    mimetype = media.get("mimetype", "")
    if media.get("kind") != "file" and mimetype in _MEDIA_EXTENSIONS:
        return _MEDIA_EXTENSIONS[mimetype]
    for name in (media.get("name", ""), served_path):
        extension = os.path.splitext(name)[1].lower()
        if extension:
            return extension
    return mimetypes.guess_extension(mimetype) or ""


def in_window(ts: int, now: float, max_age_hours: int) -> bool:
    return max_age_hours > 0 and now - ts <= max_age_hours * 3600


def is_pending(record: Mapping[str, Any], now: float, max_age_hours: int) -> bool:
    """An attachment in the window whose outcome is not stored yet."""
    media = record.get("media")
    return bool(media) and "state" not in media and in_window(record["ts"], now, max_age_hours)


def with_outcome(read: Mapping[str, Any], stored: Mapping[str, Any] | None) -> dict[str, Any]:
    """``read`` with the outcome ``stored`` has for the same attachment, so a message read
    again keeps what its attachment gave and is not downloaded again."""
    media, before = read.get("media"), (stored or {}).get("media")
    if not media or not before or "state" not in before or before.get("kind") != media.get("kind"):
        return dict(read)
    outcome = {key: before[key] for key in ("state", "text") if key in before}
    return {**read, "media": {**media, **outcome}}


def served_path(url: Any) -> str | None:
    """The path of WAHA's file URL when it is a file WAHA serves; its host is ignored (it
    names the container's own host)."""
    if not isinstance(url, str) or not url:
        return None
    path = urlparse(url).path
    if not path.startswith(FILES_PATH) or ".." in path.split("/"):
        return None
    return path


_VERBS = {"image": "Attached image, described", "audio": "Attached audio, transcribed"}


# The line separators ``json.dumps`` leaves as they are.
_LINE_SEPARATORS = str.maketrans({"\u0085": "\\u0085", "\u2028": "\\u2028", "\u2029": "\\u2029"})


def quoted(text: str) -> str:
    """``text`` on one line inside double quotes, written as JSON writes a string: a line
    break is ``\\n``, a quote ``\\"``.

    Everything a person wrote, said or sent is rendered this way, so it stays inside the
    quotes of its own message. It cannot start a line, and so cannot read as another
    message (``[<time> UTC] <author>: ...``) or as one of the connector's own lines. Checked
    with a model on 2026-11-30: a message whose text held such a line was read as two
    messages when written plainly, indented or fenced, and as one when quoted.
    """
    return json.dumps(text, ensure_ascii=False).translate(_LINE_SEPARATORS)


def attachment_lines(record: Mapping[str, Any]) -> list[str]:
    """What a day's document says about a message's attachment: its text when it was read,
    else its name (a file read into a row of its own is named here too)."""
    media = record.get("media") or {}
    text = media.get("text", "")
    if media.get("state") == "text" and text:
        if media.get("kind") == "video":
            return [f"Attached video: {quoted(text)}"]
        return [f"{_VERBS[media['kind']]}: {quoted(text)}"]
    files = record.get("files")
    return [f"Attached: {', '.join(files)}"] if files else []


def file_row_id(chat: str, key: str) -> str:
    return f"{chat}:file:{key}"


# ---------------------------------------------------------------------------
# Reading one attachment
# ---------------------------------------------------------------------------
class MediaReader(Protocol):
    """Turns a downloaded attachment into text. The default reads it locally; tests
    inject their own."""

    def missing(self, media: MediaRecord, extension: str) -> str | None:
        """The counter of what is missing to read it, asked before it is downloaded."""
        ...

    def read(self, path: str, media: MediaRecord) -> str:
        """The text, raising ``Unreadable`` for a file that can never be read."""
        ...


class Unreadable(Exception):
    """The file was downloaded and can never be read: stored as ``unreadable``."""


class NotNow(Exception):
    """Reading failed for a reason that may pass; ``counter`` says which."""

    def __init__(self, counter: str):
        super().__init__(counter)
        self.counter = counter


class LocalMediaReader:
    """Reads with cognee's loaders: the configured vision and speech models, ffmpeg for
    video, pypdf for PDFs, the loader engine for the rest."""

    def missing(self, media: MediaRecord, extension: str) -> str | None:
        from cognee.modules.preflight.config_preflight import llm_available
        from cognee.tasks.ingestion.connectors.file_text import loader_registered

        kind = media.get("kind")
        if kind in ("image", "audio", "video") and not llm_available():
            return "skipped_media_needs_llm"
        if kind == "video" and not (shutil.which("ffmpeg") and shutil.which("ffprobe")):
            return "skipped_media_no_loader"
        if media.get("mimetype") == "application/pdf":
            return None
        if not extension or not loader_registered(extension):
            return "skipped_media_no_loader"
        return None

    def read(self, path: str, media: MediaRecord) -> str:
        from cognee.infrastructure.llm.exceptions import LLMAPIKeyNotSetError
        from cognee.infrastructure.loaders.exceptions import UnreadableFileContentError
        from cognee.tasks.ingestion.connectors.file_text import (
            LoaderUnavailableError,
            UnreadableFileError,
            load_with_loader_engine,
            read_pdf,
        )

        try:
            if media.get("mimetype") == "application/pdf":
                with open(path, "rb") as handle:
                    return read_pdf(handle)
            return load_with_loader_engine(path, PREFERRED_LOADERS)
        except (UnreadableFileError, UnreadableFileContentError) as error:
            raise Unreadable(type(error).__name__) from error
        except LoaderUnavailableError:
            raise NotNow("skipped_media_no_loader") from None
        except LLMAPIKeyNotSetError:
            raise NotNow("skipped_media_needs_llm") from None
        except Exception as error:
            # The type only: a provider's message can quote the file's content.
            logger.warning("WhatsApp: reading an attachment failed (%s)", type(error).__name__)
            raise NotNow("failed_media_conversion") from error


@dataclass(frozen=True)
class Settled:
    """What reading one attachment gave: the media record with its outcome (``None`` when
    it is still to be read), the counter to add, and a file's text for its own row."""

    media: MediaRecord | None
    counter: str
    file_text: str = ""
    downloaded: bool = False


def settle(
    client: Any,
    reader: MediaReader,
    media: MediaRecord,
    *,
    session: str,
    chat: str,
    message_id: str,
    check_active: Callable[[], None] | None,
) -> Settled:
    """Read one attachment: WAHA's message call with ``downloadMedia=true``, the download
    from WAHA's own file path, the conversion. The caller has asked ``reader.missing``
    first, so nothing is fetched that cannot be read.

    WAHA's typed auth and session errors are raised: they stop the run, not the file.
    """
    from cognee.tasks.ingestion.connectors.whatsapp import (
        WahaAPIError,
        WahaAuthError,
        WahaSessionError,
    )

    try:
        answer = client.call(
            MESSAGE_ROUTE,
            check_active=check_active,
            params={"downloadMedia": "true"},
            session=session,
            chat=chat,
            message=message_id,
        )
    except (WahaAuthError, WahaSessionError):
        raise
    except WahaAPIError:
        return Settled(None, "failed_media_unavailable")
    found = answer.get("media") if isinstance(answer, dict) else None
    if not isinstance(found, dict) or found.get("error") or not found.get("url"):
        return Settled({**media, "state": "gone"}, "media_done", downloaded=True)
    path = served_path(found.get("url"))
    if path is None:
        return Settled(None, "failed_media_location", downloaded=True)
    extension = file_extension(media, path)
    with tempfile.TemporaryDirectory() as directory:
        target = os.path.join(directory, "attachment" + extension)
        try:
            with open(target, "wb") as handle:
                client.download(path, handle, check_active=check_active)
        except (WahaAuthError, WahaSessionError):
            raise
        except WahaAPIError:
            return Settled(None, "failed_media_unavailable", downloaded=True)
        try:
            text = (reader.read(target, media) or "").strip()
        except Unreadable:
            return Settled({**media, "state": "unreadable"}, "media_done", downloaded=True)
        except NotNow as reason:
            return Settled(None, reason.counter, downloaded=True)
    if media.get("kind") == "file":
        if not text:  # a scan with no text layer, an empty file: nothing to remember
            return Settled({**media, "state": "unreadable"}, "media_done", downloaded=True)
        return Settled({**media, "state": "file"}, "media_done", text, downloaded=True)
    return Settled({**media, "state": "text", "text": text}, "media_done", downloaded=True)
