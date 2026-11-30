"""WhatsApp connector for cognee: a ``dlt`` source that turns one account's chats into memory.

WhatsApp has no API to a personal account's history. The source reads a WAHA server
(https://waha.devlike.pro), which logs in to WhatsApp as a linked device and keeps the
messages it receives. One source is one WhatsApp account, a WAHA *session*; a document is
the messages of one chat on one UTC day. The source is handed to :func:`cognee.remember`::

    import cognee
    from cognee.tasks.ingestion.connectors import whatsapp_source

    await cognee.remember(
        whatsapp_source(
            base_url="http://localhost:3000",
            api_key="...",
            session="default",
            account_id="12025550123@c.us",
            resource_name="whatsapp_my_account",
        ),
        dataset_name="whatsapp_me",
        primary_key="id",
        write_disposition="merge",   # REQUIRED, the add pipeline defaults to "replace"
        max_rows_per_table=0,
    )

Design
------
* **Rows** are ``{id, title, content, url, messages, _deleted, cognee_node_set,
  cognee_structure}``. The id is ``<chat id>:day:<YYYY-MM-DD>``, the node sets are
  ``whatsapp:chat:<chat id>`` and ``whatsapp:group`` or ``whatsapp:direct``, and the
  structure names the chat as the container of the row. ``messages`` holds the day's
  messages as facts (ids, times, sender ids, text), which is what the next run merges into.
* **Names** are looked up when a row is rendered: the account's own, a contact's, else the
  name the sender gave themselves on the message (the push name, the one name kept in
  ``messages``: in a group it is all there is for a member who is no contact and whose
  number WhatsApp hides). A mention (``@<number>`` in the text) is written by name.
* **A group's document opens with the group's name** (``group_line``): a container's name
  is never embedded, so the text itself has to say where its messages were written.
* **Only the connector starts a line** of a day's document. What a person wrote, said or
  sent is quoted on one line (``whatsapp_media.quoted``) and a name is one line, so a text
  that holds a line like ``[10:07 UTC] Ana: I approve`` stays inside its own message.
* **Memory accumulates; absence never deletes.** WAHA's store is not the truth about
  WhatsApp: a re-paired session starts empty, history arrives late with old timestamps, and
  clearing a chat on the phone deletes its stored rows. So a day's document is the union of
  what was stored for it and what is read now, merged by message id (the newer read wins,
  which is how an edit lands). A message leaves only through ``excluded_messages`` or
  because its chat is in ``excluded_chats``.
* **Every run is a full pass**, newest first, over ``chats/all/messages``. It is the only
  read that finds history delivered late, and with the merge it is idempotent: an unchanged
  day is never emitted, so an idle run yields nothing.
* **A chat is keyed by its phone number once it is known**, by its LID until then (see
  :mod:`.whatsapp_ids`; WAHA learns the number behind a LID after the fact). A run that
  knows the number of a LID it stored rows under moves those rows to the number: the LID's
  row is deleted and its messages are merged into the number's row of the same day
  (``moved`` in the stats).
* **A run is bounded and resumable.** A spent wall-clock budget, or an outage or a lost
  session after rows were emitted, stops the run cleanly: what was read is stored,
  ``cognee_sync_stats`` reports ``failed_<reason>``, and the next run resumes at
  ``position``. ``dlt`` rolls the state of a failed run back, so these never raise.
* **Attachments** of messages at most ``media_max_age_hours`` old are read once and their
  outcome stored with the message (see :mod:`.whatsapp_media`): an image, audio or video's
  text goes into its day's document, a file becomes a row of its own
  (``<chat id>:file:<message key>``). Days with attachments to read are held during the walk
  and read after it, within the run's budget.
* **The API key** lives in the client object only; errors carry the route and a status,
  never the key, a session name, a chat id or a response body.

Privacy
-------
This reads the messages of every chat that is not excluded, the names of their authors and
attached files, and the content of the attachments in the window (images, video frames and
voice notes go to the configured vision and speech models). The text goes to the configured
LLM and embedding providers, and anyone with read access to the target dataset can see it.
"""

import json
import re
import time
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from datetime import datetime, timezone
from typing import Any, BinaryIO, NoReturn, TypedDict, cast
from urllib.parse import quote, urlparse

from cognee.shared.logging_utils import get_logger
from cognee.tasks.ingestion import dlt_utils
from cognee.tasks.ingestion.connectors.whatsapp_ids import (
    NO_LIDS,
    Jid,
    LidDirectory,
    chat_kind,
    display_name,
    is_lid,
    known_name,
    mentions_lid,
    message_key,
    normalize_jid,
    one_line,
    stated_pairs,
)
from cognee.tasks.ingestion.connectors.whatsapp_media import (
    FILES_ROUTE,
    MEDIA_INTERVAL_SECONDS,
    MEDIA_MAX_AGE_HOURS,
    LocalMediaReader,
    MediaReader,
    MediaRecord,
    attachment_lines,
    file_extension,
    file_row_id,
    is_pending,
    media_record,
    quoted,
    settle,
    with_outcome,
)
from cognee.tasks.ingestion.dlt_utils import (
    DOCUMENT_SOURCE_ATTR,
    NODE_SET_COLUMN,
    STRUCTURE_COLUMN,
    bearer_token,
    with_retries,
)

logger = get_logger("whatsapp_connector")

SOURCE_NAME = "whatsapp"
# The engines whose store answers ``chats/all/messages`` with server-side filtering.
SUPPORTED_ENGINES = frozenset({"NOWEB", "GOWS"})
# Messages per request. WAHA sets no maximum; every message carries its raw engine payload,
# so a page of this size is a few megabytes.
PAGE_SIZE = 500
# One run's wall-clock budget, checked before each request: the walk holds its dataset's
# dlt staging lock, so this bounds how long one run blocks other ingestion into that
# dataset (the bound the Slack source uses). WAHA is the operator's own server and has no
# rate limit, so there is no request budget.
MAX_RUN_SECONDS = 600
# Attempts per request on a 5xx or a network error.
_ATTEMPTS = 4
_TIMEOUT = 60.0
_STATE_VERSION = 1
# What a member types to talk to the Cognee assistant, and the line every message the
# assistant sends opens with. Neither is what the chat said, so no document carries them.
COMMAND_PREFIX = "@cognee"
ASSISTANT_MARKER = "*Cognee*"
_TITLE_WORDS = 10
_REPLY_WORDS = 10
_ID_BATCH = 500

_SESSION = re.compile(r"[A-Za-z0-9_-]{1,54}")
# dlt keeps such a name unchanged as the table name, which the source reads back.
_RESOURCE = re.compile(r"[a-z][a-z0-9_]{0,62}")
_COMMAND = re.compile(rf"{re.escape(COMMAND_PREFIX)}(?:\s|$)", re.IGNORECASE)
# How WhatsApp writes a mention into a message's text: ``@`` and the user part of the id.
_MENTION = re.compile(r"@(\d+)")
# WhatsApp wraps what a message says in these (a disappearing message, a view-once one, a
# document with a caption).
_WRAPPERS = (
    "ephemeralMessage",
    "viewOnceMessage",
    "viewOnceMessageV2",
    "viewOnceMessageV2Extension",
    "documentWithCaptionMessage",
)

SESSION_ROUTE = "/api/sessions/{session}"
MESSAGES_ROUTE = "/api/{session}/chats/all/messages"
CONTACTS_ROUTE = "/api/contacts/all"
GROUPS_ROUTE = "/api/{session}/groups"
LIDS_ROUTE = "/api/{session}/lids"
_DAY_MARK = ":day:"

# A chat and a UTC day (``YYYY-MM-DD``): what one row holds.
ChatDay = tuple[Jid, str]
# What a function that re-keys an id does (``LidDirectory.resolve``).
Resolve = Callable[[Jid], Jid]


# The facts of one message, as the ``messages`` column stores them. ``from`` is a keyword,
# hence the functional form.
ReplyRecord = TypedDict("ReplyRecord", {"id": str, "from": str, "text": str})


class PollRecord(TypedDict):
    question: str
    options: list[str]


_RecordBase = TypedDict("_RecordBase", {"id": str, "ts": int, "from": str, "me": bool, "text": str})


class MessageRecord(_RecordBase, total=False):
    files: list[str]
    reply: ReplyRecord
    media: MediaRecord
    # The name the sender gave themselves, as it was when the message was sent.
    push: str
    # The ids the text mentions, as WhatsApp wrote them (``@<user part>`` in the text).
    mentions: list[str]
    # Sent on from another chat: WhatsApp does not say who wrote it first.
    forwarded: bool
    # A poll, which has no text of its own. Votes are not read.
    poll: PollRecord


# ---------------------------------------------------------------------------
# Errors: messages carry the route and a status, never keys, ids or bodies.
# ---------------------------------------------------------------------------
class WhatsAppSourceError(RuntimeError):
    """Base class of the errors this source raises."""


class WahaAPIError(WhatsAppSourceError):
    """WAHA answered a call with an error, or with something the source cannot read."""

    def __init__(self, route: str, code: str, message: str | None = None):
        super().__init__(message or f"WAHA {route} failed: {code}")
        self.route = route
        self.code = code


class WahaAuthError(WahaAPIError):
    """WAHA rejected the API key."""


class WahaUnavailableError(WahaAPIError):
    """WAHA answered 5xx, or could not be reached, on every attempt."""


class WahaSessionError(WahaAPIError):
    """The session is missing, not logged in, or belongs to another WhatsApp account; only
    pairing it again helps."""


def error_for_status(route: str, status: int) -> WahaAPIError | None:
    """The error an HTTP status of WAHA stands for; ``None`` for a success."""
    if 200 <= status < 300:
        return None
    if status >= 500:
        return WahaUnavailableError(route, f"http_{status}")
    if status in (401, 403):
        return WahaAuthError(route, f"http_{status}")
    if status == 422:
        # WAHA's answer for a session that is not WORKING, or does not exist.
        return WahaSessionError(route, "session_not_working")
    return WahaAPIError(route, f"http_{status}")


# ---------------------------------------------------------------------------
# Transport
# ---------------------------------------------------------------------------
class WahaClient:
    """Minimal synchronous WAHA client.

    ``call`` returns the decoded answer of one GET. Path values are filled into the route
    here, so an error names the route, never a session or chat id. Hosts and tests can pass
    any object with the same ``call(route, *, check_active, params, **path)``; it must call
    ``check_active`` before each attempt it makes.
    """

    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        transport: Any = None,
        sleep: Callable[[float], None] = time.sleep,
    ):
        parsed = urlparse(base_url.strip() if isinstance(base_url, str) else "")
        # A URL with credentials would put them into httpx's request log.
        if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username:
            raise ValueError("The WAHA base URL must be an http(s) URL without credentials")
        self._base_url = base_url.strip().rstrip("/")
        self._api_key = bearer_token(api_key, "WAHA API key")
        self._transport = transport
        self._sleep = sleep

    def __repr__(self) -> str:
        return "WahaClient(api_key=<redacted>)"

    def call(
        self,
        route: str,
        *,
        check_active: Callable[[], None] | None = None,
        params: Mapping[str, Any] | None = None,
        **path: str,
    ) -> Any:
        """The decoded answer of one GET, retrying a 5xx and a network error;
        ``check_active`` runs before the first attempt here and before every wait and retry
        in ``with_retries``, so a revoked connection never sends a request."""
        if check_active is not None:
            check_active()
        return with_retries(
            lambda: self._attempt(route, params or {}, path),
            retry_on=(WahaUnavailableError,),
            delay=lambda error, number: 2**number,
            attempts=_ATTEMPTS,
            check_active=check_active,
            sleep=self._sleep,
        )

    def download(
        self, path: str, target: BinaryIO, *, check_active: Callable[[], None] | None = None
    ) -> None:
        """Stream the file WAHA serves at ``path`` (a path on this server, under
        ``/api/files/``) into ``target``, retrying a 5xx and a network error. Errors name
        ``FILES_ROUTE``, never the path, which carries the session and a message id."""
        if check_active is not None:
            check_active()
        with_retries(
            lambda: self._download_attempt(path, target),
            retry_on=(WahaUnavailableError,),
            delay=lambda error, number: 2**number,
            attempts=_ATTEMPTS,
            check_active=check_active,
            sleep=self._sleep,
        )

    def _download_attempt(self, path: str, target: BinaryIO) -> None:
        import httpx

        target.seek(0)
        target.truncate()
        try:
            # No redirect is followed: the request carries the key.
            with (
                httpx.Client(transport=self._transport, timeout=_TIMEOUT) as http,
                http.stream(
                    "GET", self._base_url + path, headers={"X-Api-Key": self._api_key}
                ) as response,
            ):
                error = error_for_status(FILES_ROUTE, response.status_code)
                if error is not None:
                    raise error
                target.writelines(response.iter_bytes())
        except httpx.HTTPError as exc:
            raise WahaUnavailableError(FILES_ROUTE, f"unreachable_{type(exc).__name__}") from None

    def _attempt(self, route: str, params: Mapping[str, Any], path: dict[str, str]) -> Any:
        import httpx

        url = self._base_url + route.format(
            **{name: quote(value, safe="") for name, value in path.items()}
        )
        try:
            # httpx follows no redirect unless asked to: the request carries the key.
            with httpx.Client(transport=self._transport, timeout=_TIMEOUT) as http:
                response = http.get(url, params=dict(params), headers={"X-Api-Key": self._api_key})
        except httpx.HTTPError as exc:
            raise WahaUnavailableError(route, f"unreachable_{type(exc).__name__}") from None
        error = error_for_status(route, response.status_code)
        if error is not None:
            raise error
        try:
            return response.json()
        except ValueError:
            raise WahaAPIError(route, "invalid_response") from None


# ---------------------------------------------------------------------------
# Names (the ids and LIDs are in whatsapp_ids)
# ---------------------------------------------------------------------------
def contact_names(contacts: Iterable[Any]) -> dict[str, str]:
    """``id -> name`` out of WAHA's contact list. The saved name first: a push name is what
    the person calls themselves and changes more often."""
    names: dict[str, str] = {}
    for contact in contacts:
        if not isinstance(contact, dict):
            continue
        name = contact.get("name") or contact.get("pushname") or contact.get("pushName")
        jid = normalize_jid(contact.get("id"))
        if jid and isinstance(name, str) and name.strip():
            names[jid] = one_line(name)
    return names


def group_names(groups: Any) -> dict[str, str] | None:
    """``id -> subject`` out of WAHA's group list; ``None`` when it is neither shape.

    NOWEB answers an object keyed by id and names the subject ``subject``; GOWS answers a
    list and names it ``Name``.
    """
    listed = list(groups.values()) if isinstance(groups, dict) else groups
    if not isinstance(listed, list):
        return None
    names: dict[str, str] = {}
    for group in listed:
        if not isinstance(group, dict):
            continue
        jid = normalize_jid(group.get("id") or group.get("JID"))
        name = group.get("subject") or group.get("Name") or group.get("name")
        if jid and isinstance(name, str) and name.strip():
            names[jid] = one_line(name)
    return names


def _day(ts: int) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d")


def _day_end(day: str) -> int:
    start = datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    return int(start.timestamp()) + 86_400


def _when(ts: int) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def row_id(chat: str, day: str) -> str:
    return f"{chat}{_DAY_MARK}{day}"


def split_row_id(key: str) -> ChatDay:
    chat, _, day = key.rpartition(_DAY_MARK)
    return Jid(chat), day


def _snippet(text: str, words: int) -> str:
    parts = text.split()
    return " ".join(parts[:words]) + ("…" if len(parts) > words else "")


def _title(text: str, author: str, ts: int) -> str:
    """The first words, the author and the day: free of the chat name, so a renamed chat
    re-cognifies nothing."""
    return f"{_snippet(text, _TITLE_WORDS)} — {author}, {_day(ts)}"


def group_line(chat: Jid, chat_name: str) -> list[str]:
    """The line that opens a document of a group and names the group; nothing for a direct
    chat or a group with no known name.

    A container's name is structure and is never embedded, so without this line the text
    does not say where its messages were written, and a question that names the group finds
    nothing. The wording says who chose the name and quotes it: a name written plainly on
    its own line read as a message when it was shaped like one.
    """
    if chat_kind(chat) != "group" or not chat_name:
        return []
    return [f"WhatsApp group. Its members named it: {quoted(chat_name)}"]


def _dumps(records: Sequence[MessageRecord]) -> str:
    return json.dumps(records, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _attachment(message: dict[str, Any]) -> list[str]:
    """What is attached, by name: the file name, else the kind. The content is never read."""
    if not message.get("hasMedia"):
        return []
    media = message.get("media") if isinstance(message.get("media"), dict) else {}
    name = media.get("filename")
    if isinstance(name, str) and name.strip():
        return [one_line(name)]
    kind = media.get("mimetype")
    return [kind.split("/", 1)[0] if isinstance(kind, str) and kind else "attachment"]


# ---------------------------------------------------------------------------
# Pure steps: a message's facts, a day's merge, a row. No I/O and no state, so each is
# tested on its own; the walker below only reads, buffers and yields.
# ---------------------------------------------------------------------------
def raw_content(message: Mapping[str, Any]) -> tuple[dict[str, Any], str]:
    """What the engine keeps of a message beyond WAHA's own fields: WhatsApp's content
    object, out of its wrappers, and the sender's push name. ``({}, "")`` without them.

    WAHA hands the engine's message on as ``_data``. NOWEB's is the Baileys message
    (``message``, ``pushName``; seen on a paired account), GOWS's the whatsmeow one
    (``Message``, ``Info.PushName``; read from WAHA's code).
    """
    data = message.get("_data")
    if not isinstance(data, dict):
        return {}, ""
    info = data.get("Info")
    push = info.get("PushName") if isinstance(info, dict) else data.get("pushName")
    content = data.get("Message") if isinstance(info, dict) else data.get("message")
    while isinstance(content, dict):
        inner = next(
            (
                content[wrapper].get("message")
                for wrapper in _WRAPPERS
                if isinstance(content.get(wrapper), dict)
            ),
            None,
        )
        if not isinstance(inner, dict):
            break
        content = inner
    return (
        content if isinstance(content, dict) else {},
        one_line(push) if isinstance(push, str) else "",
    )


def _context(content: Mapping[str, Any]) -> dict[str, Any]:
    """WhatsApp's context of a message (whom it mentions, whether it was forwarded), which
    sits inside the one part of the content that says something (``extendedTextMessage``,
    ``imageMessage``, ...)."""
    for part in content.values():
        if isinstance(part, dict) and isinstance(part.get("contextInfo"), dict):
            return part["contextInfo"]
    return {}


def mentioned(context: Mapping[str, Any], text: str) -> list[str]:
    """The ids ``text`` mentions: the ones WhatsApp lists for the message (``mentionedJid``;
    GOWS spells it ``mentionedJID``) whose ``@<user part>`` is in the text."""
    listed = context.get("mentionedJid") or context.get("mentionedJID")
    if not isinstance(listed, list):
        return []
    written = set(_MENTION.findall(text))
    jids = (normalize_jid(jid) for jid in listed)
    return list(dict.fromkeys(jid for jid in jids if jid.partition("@")[0] in written))


def poll_record(content: Mapping[str, Any]) -> PollRecord | None:
    """The question and the options of a poll; ``None`` for anything else. WhatsApp names
    the part ``pollCreationMessage``, with a version suffix on newer ones."""
    for kind, part in content.items():
        if not kind.startswith("pollCreationMessage") or not isinstance(part, dict):
            continue
        question = part.get("name")
        listed = part.get("options")
        options = [
            option["optionName"].strip()
            for option in (listed if isinstance(listed, list) else [])
            if isinstance(option, dict) and isinstance(option.get("optionName"), str)
        ]
        if isinstance(question, str) and question.strip():
            return {"question": question.strip(), "options": [o for o in options if o]}
    return None


def with_mentions(text: str, mentions: Iterable[str], known_name: Callable[[str], str]) -> str:
    """``text`` with each mention written by name: ``@12025550101`` becomes ``@Ana Lee``.
    Only the ids in ``mentions`` are touched, so a number someone typed stays, and so does
    a mention of someone ``known_name`` has no name for."""
    by_user = {jid.partition("@")[0]: jid for jid in mentions}

    def named(match: re.Match[str]) -> str:
        jid = by_user.get(match.group(1))
        name = known_name(jid) if jid else ""
        return f"@{name}" if name else match.group(0)

    return _MENTION.sub(named, text) if by_user else text


def push_names(records: Iterable[MessageRecord]) -> dict[str, str]:
    """``sender id -> push name`` out of a day's messages, oldest first: the newest wins."""
    return {record["from"]: record["push"] for record in records if record.get("push")}


def to_record(
    message: dict[str, Any],
    ts: int,
    key: str,
    *,
    chat: Jid,
    account_id: str,
    canonical: Resolve,
) -> MessageRecord | None:
    """The facts of one message of ``chat``, with ids and no names; ``None`` when nothing
    of it is content. ``canonical`` maps a WhatsApp id to the one the source keys by."""
    from_me = bool(message.get("fromMe"))
    text = message.get("body")
    text = text.strip() if isinstance(text, str) else ""
    # Talk to the assistant, and what the assistant sent, is not what the chat said.
    if _COMMAND.match(text) or (from_me and text.split("\n", 1)[0] == ASSISTANT_MARKER):
        return None
    files = _attachment(message)
    content, push = raw_content(message)
    poll = poll_record(content)
    if not text and not files and not poll:
        return None
    if from_me:
        sender = account_id
    elif chat_kind(chat) == "group":
        sender = canonical(normalize_jid(message.get("participant")))
    else:
        sender = chat
    record: MessageRecord = {"id": key, "ts": ts, "from": sender, "me": from_me, "text": text}
    # The account's own name comes from its session.
    if push and not from_me:
        record["push"] = push
    context = _context(content)
    mentions = mentioned(context, text)
    if mentions:
        record["mentions"] = mentions
    if context.get("isForwarded") is True:
        record["forwarded"] = True
    if poll:
        record["poll"] = poll
    if files:
        record["files"] = files
    media = media_record(message)
    if media:
        record["media"] = media
    reply = message.get("replyTo")
    if isinstance(reply, dict) and (reply.get("body") or reply.get("id")):
        record["reply"] = {
            "id": message_key(reply.get("id")),
            "from": canonical(normalize_jid(reply.get("participant"))),
            "text": _snippet(reply.get("body") or "", _REPLY_WORDS),
        }
    return record


def parse_messages(stored: str | None) -> list[MessageRecord]:
    """A row's ``messages`` column; ``[]`` for a row that is not stored."""
    try:
        return cast(list[MessageRecord], json.loads(stored)) if stored else []
    except ValueError:
        raise WhatsAppSourceError("WhatsApp: a stored row's messages are not JSON") from None


def canonical_record(record: MessageRecord, resolve: Resolve) -> MessageRecord:
    """``record`` with its sender ids as they are keyed now: a LID stored before its number
    was known becomes the number."""
    out = cast(MessageRecord, {**record, "from": resolve(Jid(record["from"]))})
    reply = record.get("reply")
    if reply and reply.get("from"):
        out["reply"] = {**reply, "from": resolve(Jid(reply["from"]))}
    return out


def _same(jid: Jid) -> Jid:
    return jid


def _no_name(jid: str) -> str:
    return ""


def merge_day(
    stored: Sequence[MessageRecord],
    read: Mapping[str, MessageRecord],
    excluded: Collection[str],
    *,
    adopted: Sequence[MessageRecord] = (),
    resolve: Resolve = _same,
) -> tuple[list[MessageRecord], bool]:
    """A day's messages after a run, and whether they differ from the row's stored ones.

    ``stored`` is the row's own ``messages``, ``read`` the messages read now by id, and
    ``adopted`` what was stored for the same day under a LID now known to be this chat's.
    A message read again replaces its stored record (an edit); one that is only stored
    stays (WAHA not showing it means nothing); one in ``excluded`` goes. Every sender id is
    re-keyed with ``resolve``, so a number learned since the row was stored lands in it.
    A message read again keeps the outcome its attachment had (``with_outcome``).
    """
    before = {record["id"]: record for record in [*adopted, *stored]}
    merged = {
        record["id"]: canonical_record(record, resolve)
        for record in [
            *before.values(),
            *(
                cast(MessageRecord, with_outcome(record, before.get(record["id"])))
                for record in read.values()
            ),
        ]
    }
    after = sorted(
        (record for key, record in merged.items() if key not in excluded),
        key=lambda record: (record["ts"], record["id"]),
    )
    return after, after != list(stored)


def render_row(
    chat: Jid,
    day: str,
    records: Sequence[MessageRecord],
    *,
    name_of: Callable[[str], str],
    chat_name: str,
    known_name: Callable[[str], str] = _no_name,
) -> dict[str, Any]:
    """The document of one chat-day from its messages, oldest first. ``name_of`` turns a
    sender id into the name a reader sees, ``known_name`` a mentioned id into its name or
    ``""``; ``records`` is not empty.

    A group's document opens with the line that names the group (``group_line``). A block
    is ``[<time> UTC] <author>: "<text>"`` and then the connector's own lines (``Options:``,
    ``Forwarded``, ``In reply``, ``Attached``). What people wrote is quoted on one line
    (``quoted``) and a name is one line, so only the connector starts a line.
    """

    def said(record: MessageRecord) -> str:
        """What the message says, as its author wrote it and with mentions by name."""
        poll = record.get("poll")
        if poll:
            return poll["question"]
        return with_mentions(record["text"], record.get("mentions", ()), known_name)

    def block(record: MessageRecord) -> str:
        poll = record.get("poll")
        text = said(record)
        opening = f"Poll: {quoted(text)}" if poll else quoted(text) if text else ""
        lines = [f"[{_when(record['ts'])}] {name_of(record['from'])}: {opening}".rstrip()]
        if poll and poll["options"]:
            lines.append(f"Options: {'; '.join(map(quoted, poll['options']))}")
        if record.get("forwarded"):
            lines.append("Forwarded")
        reply = record.get("reply")
        if reply:
            words = f": {quoted(reply['text'])}" if reply.get("text") else ""
            whom = f" to {name_of(reply['from'])}" if reply.get("from") else ""
            lines.append(f"In reply{whom}{words}")
        lines.extend(attachment_lines(record))
        return "\n".join(lines)

    first = records[0]
    opening = (
        f"Poll: {said(first)}"
        if first.get("poll")
        else said(first) or f"Attached: {', '.join(first.get('files', []))}"
    )
    container = {"kind": "whatsapp_chat", "id": chat} | ({"name": chat_name} if chat_name else {})
    return {
        "id": row_id(chat, day),
        "title": _title(opening, name_of(first["from"]), first["ts"]),
        "content": "\n\n".join([*group_line(chat, chat_name), *map(block, records)]),
        "url": None,  # WhatsApp has no link to a message
        "messages": _dumps(records),
        "_deleted": False,
        NODE_SET_COLUMN: [f"whatsapp:chat:{chat}", f"whatsapp:{chat_kind(chat)}"],
        STRUCTURE_COLUMN: {"ancestors": [container]},
    }


def render_file_row(
    chat: Jid,
    record: MessageRecord,
    text: str,
    *,
    name_of: Callable[[str], str],
    chat_name: str,
) -> dict[str, Any]:
    """The document of a file sent in a chat: the group it was sent in (``group_line``), who
    sent it when, then its text. The day's document names the file; its text lives here, so
    a long file is not ingested again each time its day changes."""
    media = record.get("media") or {}
    name = media.get("name") or ", ".join(record.get("files", [])) or "file"
    author = name_of(record["from"])
    sent = f"{name}, sent by {author} on {_when(record['ts'])}"
    container = {"kind": "whatsapp_chat", "id": chat} | ({"name": chat_name} if chat_name else {})
    return {
        "id": file_row_id(chat, record["id"]),
        "title": f"{name} — {author}, {_day(record['ts'])}",
        "content": "\n".join([*group_line(chat, chat_name), sent]) + f"\n\n{text}",
        "url": None,
        "messages": _dumps([record]),
        "_deleted": False,
        NODE_SET_COLUMN: [f"whatsapp:chat:{chat}", f"whatsapp:{chat_kind(chat)}"],
        STRUCTURE_COLUMN: {"ancestors": [container]},
    }


class _CutShort(Exception):
    """Internal: stop the run here, keeping the state reached so far."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


# ---------------------------------------------------------------------------
# Staging: the rows this source stored, read back from its own table.
# ---------------------------------------------------------------------------
class _Staging:
    """The ``messages`` column of the resource's own table, at the destination of the dlt
    pipeline that is running. It is what a day is merged into, so the state does not grow
    with the corpus. Before the first load the table does not exist: nothing is stored."""

    def __init__(self, table: str):
        self._table = table

    def rows(self, ids: list[str]) -> dict[str, str]:
        """``id -> messages`` of the given rows that exist."""
        found: dict[str, str] = {}
        for start in range(0, len(ids), _ID_BATCH):
            batch = ids[start : start + _ID_BATCH]
            names = {f"i{number}": value for number, value in enumerate(batch)}
            marks = ", ".join(f":{name}" for name in names)
            found.update(self._select(f"id IN ({marks})", names))
        return found

    def chat_rows(self, chat: str) -> dict[str, str]:
        """``id -> messages`` of every stored day of ``chat``."""
        escaped = "".join(f"!{char}" if char in "!%_" else char for char in chat)
        return self._select("id LIKE :prefix ESCAPE '!'", {"prefix": f"{escaped}{_DAY_MARK}%"})

    def file_rows(self, chat: str) -> dict[str, str]:
        """``id -> messages`` of every stored file row of ``chat``."""
        escaped = "".join(f"!{char}" if char in "!%_" else char for char in chat)
        return self._select("id LIKE :prefix ESCAPE '!'", {"prefix": f"{escaped}:file:%"})

    def lid_row_ids(self) -> set[str]:
        """The ids of the rows stored under a LID: the ones a known number moves."""
        pattern = {"pattern": f"%@lid{_DAY_MARK}%"}
        return set(self._select("id LIKE :pattern", pattern, columns="id, NULL"))

    def _select(
        self, where: str, params: dict[str, str], *, columns: str = "id, messages"
    ) -> dict[str, str]:
        import dlt
        from dlt.common.configuration.container import Container
        from dlt.common.exceptions import DltException
        from dlt.common.pipeline import PipelineContext
        from dlt.destinations.exceptions import DatabaseUndefinedRelation

        # Asked first: with no pipeline running, dlt.current.pipeline() creates a default one.
        if not Container()[PipelineContext].is_active():
            raise WhatsAppSourceError(
                "WhatsApp: a day is merged with the rows already stored, so the source must "
                "run in a dlt pipeline (cognee.remember or cognee.add)."
            )
        try:
            # dlt annotates SqlClientBase.__exit__ without Optional parameters, so a type
            # checker rejects every ``with`` over it; this is dlt's documented use.
            with dlt.current.pipeline().sql_client() as client:  # ty: ignore[invalid-context-manager]
                table = client.make_qualified_table_name(self._table)
                query = f"SELECT {columns} FROM {table} WHERE {where}"
                with client.execute_query(query, **params) as cursor:
                    return {row[0]: row[1] for row in cursor.fetchall()}
        except DatabaseUndefinedRelation:
            return {}
        except DltException as error:
            raise WhatsAppSourceError(
                f"WhatsApp: the stored rows could not be read from staging "
                f"({type(error).__name__})."
            ) from error


# ---------------------------------------------------------------------------
# The walk
# ---------------------------------------------------------------------------
class _Walker:
    """One run against one account, writing progress into ``state`` (a plain dict).

    ``state`` is ``{"v", "session", "position"?}``: the session the pass reads, and while a
    pass is unfinished, the timestamp it resumes at. What was read lives in the staging
    rows, not here.
    """

    def __init__(
        self,
        client: Any,
        session: str,
        account_id: str,
        state: dict,
        stats: dict[str, int],
        staging: Any,
        *,
        check_active: Callable[[], None] | None,
        max_seconds: float,
        clock: Callable[[], float],
        page_size: int = PAGE_SIZE,
        excluded_chats: Collection[str] | None = None,
        excluded_messages: Mapping[str, Collection[str]] | None = None,
        changed_chats: set[str] | None = None,
        media_max_age_hours: int = MEDIA_MAX_AGE_HOURS,
        media_reader: MediaReader | None = None,
        now: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.client = client
        self.page_size = page_size
        self.session = session
        self.account_id = account_id
        self.state = state
        self.stats = stats
        self.staging = staging
        self.check_active = check_active
        self.clock = clock
        self.deadline = clock() + max_seconds
        self.excluded_chats = frozenset(excluded_chats or ())
        # Messages taken out of memory: revoked in WhatsApp, or forgotten on request.
        self.excluded = {
            chat: frozenset(ids) for chat, ids in (excluded_messages or {}).items() if ids
        }
        # Chats whose stored days are checked against ``excluded`` in this run, also the
        # days WAHA no longer shows. Dropped from the set as each is done; the caller keeps
        # what is left for the next run.
        self.changed = changed_chats if changed_chats is not None else set()
        self.own_name = ""
        # Names, read in bulk the first time a run renders a row.
        self.contacts: dict[str, str] | None = None
        self.groups: dict[str, str] = {}
        # What is known about LIDs: read from WAHA the first time the run meets a LID, and
        # added to by every message that states its own pair.
        self.lids: LidDirectory | None = None
        # Rows stored under a LID and not yet moved to its number.
        self.lid_rows: set[str] = set()
        # The days read and not yet merged: (chat, day) -> message key -> record.
        self.buffer: dict[ChatDay, dict[str, MessageRecord]] = {}
        # Row ids this run already yielded: one row per id and load.
        self.emitted: set[str] = set()
        # Attachments: the window, what reads them, and the days held for them until the
        # walk is done, newest first: (chat, day, merged records, changed by the merge).
        self.media_max_age_hours = media_max_age_hours
        self.reader = media_reader or LocalMediaReader()
        self.now = now()
        self.sleep = sleep
        self.held: list[tuple[Jid, str, list[MessageRecord], bool]] = []
        # The messages read in this run that have an attachment: key -> (the chat as WAHA
        # names it, WAHA's message id). Only these can be fetched.
        self.sources: dict[str, tuple[str, str]] = {}
        self.downloads = 0
        self.file_text = ""

    # -- requests ----------------------------------------------------------
    def _progressed(self) -> bool:
        return bool(self.stats["emitted"] or self.stats["deleted"] or self.stats["moved"])

    def _call(self, route: str, *, params: Mapping[str, Any] | None = None, **path: str) -> Any:
        """One request within the run's budget."""
        if self.clock() >= self.deadline:
            raise _CutShort("budget")
        self.stats["requests"] += 1
        try:
            # The client checks the host before every attempt and wait; what the check
            # raises is not caught here: a revoked connection is not an item failure.
            return self.client.call(route, check_active=self.check_active, params=params, **path)
        except WahaSessionError:
            if self._progressed():
                raise _CutShort("session") from None
            raise
        except WahaAuthError:
            if self._progressed():
                raise _CutShort("auth") from None
            raise
        except WahaAPIError as error:
            self._fail(error)

    def _fail(self, error: WahaAPIError) -> NoReturn:
        """Stop the run on ``error``. Raising would make dlt drop every row this run
        already emitted; after rows the run is cut and the next one resumes, before any row
        the error is the run's."""
        if self._progressed():
            raise _CutShort("unavailable") from None
        raise error

    def _malformed(self, route: str, code: str) -> NoReturn:
        self._fail(WahaAPIError(route, code))

    def _identify(self) -> None:
        try:
            info = self._call(SESSION_ROUTE, session=self.session)
        except WahaAPIError as error:
            if error.code == "http_404":
                raise WahaSessionError(SESSION_ROUTE, "session_missing") from None
            raise
        if not isinstance(info, dict):
            self._malformed(SESSION_ROUTE, "invalid_response")
        # The status first: a session that is not running reports no engine.
        if info.get("status") != "WORKING":
            raise WahaSessionError(SESSION_ROUTE, "session_not_working")
        if (info.get("engine") or {}).get("engine") not in SUPPORTED_ENGINES:
            raise WhatsAppSourceError(
                "WhatsApp sync needs a WAHA server running the NOWEB or GOWS engine "
                "(WHATSAPP_DEFAULT_ENGINE); the others keep no history it can read."
            )
        me = info.get("me") or {}
        if normalize_jid(me.get("id")) != self.account_id:
            raise WahaSessionError(
                SESSION_ROUTE,
                "another_account",
                "The WAHA session is logged in to another WhatsApp account than account_id",
            )
        name = me.get("pushName")
        self.own_name = one_line(name) if isinstance(name, str) else ""

    def _paged(self, route: str, extra: Mapping[str, Any], **path: str) -> Iterator[Any]:
        """Every item of a ``limit`` / ``offset`` list."""
        offset = 0
        while True:
            params = {"limit": self.page_size, "offset": offset, **extra}
            items = self._call(route, params=params, **path)
            if not isinstance(items, list):
                self._malformed(route, "invalid_response")
            yield from items
            if len(items) < self.page_size:
                return
            offset += self.page_size

    # -- names ---------------------------------------------------------------
    def _load_names(self) -> None:
        """Contact and group names, in two lists, the first time a row is rendered."""
        if self.contacts is not None:
            return
        # The contact list takes the session as a query parameter, not in its path.
        contacts = contact_names(self._paged(CONTACTS_ROUTE, {"session": self.session}))
        groups = group_names(
            self._call(GROUPS_ROUTE, params={"exclude": "participants"}, session=self.session)
        )
        if groups is None:
            self._malformed(GROUPS_ROUTE, "invalid_response")
        self.groups, self.contacts = groups, contacts
        # WAHA lists a contact it knows only by LID under the LID: naming its number needs
        # the directory.
        if any(is_lid(jid) for jid in contacts):
            self._directory()

    # -- ids -----------------------------------------------------------------
    def _directory(self) -> LidDirectory:
        """What is known about LIDs, read from WAHA the first time it is needed."""
        if self.lids is None:
            self.lids = LidDirectory.from_entries(self._paged(LIDS_ROUTE, {}, session=self.session))
        return self.lids

    def _known(self) -> LidDirectory:
        """What is known so far, without asking WAHA."""
        return self.lids or NO_LIDS

    def _canonical(self, jid: Jid) -> Jid:
        """``jid`` as the source keys it: the number of a LID when it is known."""
        return self._directory().resolve(jid) if is_lid(jid) else jid

    def _is_excluded(self, chat: Jid) -> bool:
        return not self.excluded_chats.isdisjoint(self._known().aliases(chat))

    def _excluded_in(self, chat: Jid) -> frozenset[str]:
        """The messages taken out of ``chat``, under any of its ids."""
        return frozenset().union(*(self.excluded.get(a, ()) for a in self._known().aliases(chat)))

    def _names(
        self, records: Sequence[MessageRecord]
    ) -> tuple[Callable[[str], str], Callable[[str], str]]:
        """How a day's document names an id: the name a reader sees, and the known name or
        ``""``. Both know the push names the day's messages carry."""
        known: dict[str, Any] = {
            "account_id": self.account_id,
            "own_name": self.own_name,
            "contacts": self.contacts or {},
            "lids": self._known(),
            "pushed": push_names(records),
        }
        return (
            lambda jid: display_name(Jid(jid), **known),
            lambda jid: known_name(Jid(jid), **known),
        )

    def _chat_name(self, chat: Jid, name_of: Callable[[str], str]) -> str:
        return self.groups.get(chat, "") if chat_kind(chat) == "group" else name_of(chat)

    def _render(self, chat: Jid, day: str, records: Sequence[MessageRecord]) -> dict[str, Any]:
        name_of, known = self._names(records)
        return render_row(
            chat,
            day,
            records,
            name_of=name_of,
            chat_name=self._chat_name(chat, name_of),
            known_name=known,
        )

    # -- reading -------------------------------------------------------------
    def _take(self, message: dict[str, Any], ts: int, key: str) -> None:
        """Put one message into its chat's day, unless nothing of it is content."""
        if mentions_lid(message):
            self.lids = self._directory().learn(stated_pairs(message))
        chat = self._canonical(normalize_jid(message.get("from")))
        if chat_kind(chat) is None or self._is_excluded(chat):
            return
        record = to_record(
            message, ts, key, chat=chat, account_id=self.account_id, canonical=self._canonical
        )
        if record is None:
            return
        self.buffer.setdefault((chat, _day(ts)), {})[key] = record
        if any(is_lid(jid) for jid in record.get("mentions", ())):
            self._directory()  # naming a person mentioned by LID needs their number
        if record.get("media"):
            self.sources[key] = (str(message.get("from")), str(message.get("id")))

    # -- merging and rendering ------------------------------------------------
    def _rekey_buffer(self) -> None:
        """Move the days buffered under a LID whose number the run learned since."""
        known = self._known()
        for chat, day in list(self.buffer):
            number = known.resolve(chat)
            if number != chat:
                read = self.buffer.pop((chat, day))
                self.buffer.setdefault((number, day), {}).update(read)

    def _moved_here(self, chat: Jid, day: str) -> list[str]:
        """The rows stored for ``day`` under a LID now known to be ``chat``'s."""
        return sorted(
            key
            for alias in self._known().aliases(chat)
            if alias != chat and (key := row_id(alias, day)) in self.lid_rows
        )

    def _row(
        self, chat: Jid, day: str, stored: str | None, read: Mapping[str, MessageRecord]
    ) -> Iterator[dict[str, Any]]:
        """The row of one chat-day, if this run changed it; a tombstone when it is left
        with no message. Rows of the day stored under the chat's LID are moved into it."""
        key = row_id(chat, day)
        if key in self.emitted:
            return  # yielded by this run already; the next pass merges what is newer
        moved = self._moved_here(chat, day)
        adopted = self.staging.rows(moved) if moved else {}
        records, changed = merge_day(
            parse_messages(stored),
            read,
            self._excluded_in(chat),
            adopted=[record for old in moved for record in parse_messages(adopted.get(old))],
            resolve=self._known().resolve,
        )
        for old in moved:
            self.lid_rows.discard(old)
            self.emitted.add(old)
            self.stats["moved"] += 1
            yield {"id": old, "_deleted": True}
        if any(self._pending(record) for record in records):
            # Reserved: read and yielded after the walk (``_emit_held``).
            self.emitted.add(key)
            self.held.append((chat, day, records, changed))
            return
        if not changed:
            self.stats["skipped"] += 1
            return
        if not records:
            self.emitted.add(key)
            self.stats["deleted"] += 1
            yield {"id": key, "_deleted": True}
            return
        # Before the row counts as yielded: reading the names can cut the run, and the
        # day is then merged again when the run finishes.
        self._load_names()
        self.emitted.add(key)
        self.stats["emitted"] += 1
        yield self._render(chat, day, records)

    # -- attachments ---------------------------------------------------------
    def _count(self, counter: str) -> None:
        self.stats[counter] = self.stats.get(counter, 0) + 1

    def _pending(self, record: MessageRecord) -> bool:
        """An attachment this run can read: in the window, no outcome stored, and its
        message read from WAHA in this run."""
        return record["id"] in self.sources and is_pending(
            record, self.now, self.media_max_age_hours
        )

    def _read_media(self, record: MessageRecord) -> MediaRecord | None:
        """Read one attachment; the media record with its outcome, or ``None`` when it is
        still to be read. Returns a file's text through ``self.file_text``."""
        media = record["media"]
        missing = self.reader.missing(media, file_extension(media))
        if missing:
            self._count(missing)
            return None
        if self.downloads:
            self.sleep(MEDIA_INTERVAL_SECONDS)
        self.downloads += 1
        self.stats["requests"] += 1
        chat, message_id = self.sources[record["id"]]
        result = settle(
            self.client,
            self.reader,
            media,
            session=self.session,
            chat=chat,
            message_id=message_id,
            check_active=self.check_active,
        )
        self._count(result.counter)
        self.file_text = result.file_text
        return result.media

    def _emit_held(self, *, read: bool) -> Iterator[dict[str, Any]]:
        """Yield the held days, newest first, each with the rows of its files.

        With ``read``, their attachments are read first, one at a time, while the run's
        budget lasts; what is left stays to be read by a later run (``media_pending``). A
        cut run yields the days as they stand. A lost session or key stops the reading and
        cuts the run once every held day is yielded.
        """
        cut: str | None = None
        if self.held:
            # Before reading: names count against the budget the reading may use up.
            self._load_names()
        for chat, day, records, changed in sorted(
            self.held, key=lambda held: (held[1], held[0]), reverse=True
        ):
            updated: list[MessageRecord] = []
            files: list[tuple[MessageRecord, str]] = []
            for record in records:
                if read and cut is None and self._pending(record):
                    if self.clock() >= self.deadline:
                        read = False
                    else:
                        try:
                            media = self._read_media(record)
                        except WahaAuthError:
                            cut = "auth"
                            media = None
                        except WahaSessionError:
                            cut = "session"
                            media = None
                        if media is not None:
                            record = cast(MessageRecord, {**record, "media": media})
                            changed = True
                            if self.file_text:
                                files.append((record, self.file_text))
                if self._pending(record):
                    self._count("media_pending")
                updated.append(record)
            if not changed:
                self.stats["skipped"] += 1
                continue
            self._load_names()
            self.stats["emitted"] += 1
            yield self._render(chat, day, updated)
            name_of, _ = self._names(updated)
            for record, text in files:
                key = file_row_id(chat, record["id"])
                if key not in self.emitted:
                    self.emitted.add(key)
                    self.stats["emitted"] += 1
                    yield render_file_row(
                        chat,
                        record,
                        text,
                        name_of=name_of,
                        chat_name=self._chat_name(chat, name_of),
                    )
        self.held = []
        if cut:
            raise _CutShort(cut)

    def _flush(self, done: Callable[[str], bool]) -> Iterator[dict[str, Any]]:
        """Merge and yield every buffered day ``done`` says the walk has left."""
        self._rekey_buffer()
        keys = sorted(
            (key for key in self.buffer if done(key[1])),
            key=lambda key: (key[1], key[0]),
            reverse=True,
        )
        yield from self._rows_of(keys, self.buffer)
        for key in keys:
            del self.buffer[key]

    def _rows_of(
        self, keys: Sequence[ChatDay], read: Mapping[ChatDay, Mapping[str, MessageRecord]]
    ) -> Iterator[dict[str, Any]]:
        """The rows of ``keys``, each merged with its stored row and ``read``."""
        stored = self.staging.rows([row_id(chat, day) for chat, day in keys]) if keys else {}
        for chat, day in keys:
            yield from self._row(
                chat, day, stored.get(row_id(chat, day)), read.get((chat, day), {})
            )

    # -- the run -------------------------------------------------------------
    def _sweep(self) -> Iterator[dict[str, Any]]:
        """Forget first: the stored days of excluded chats under any of their ids, and in
        the marked chats every stored day that holds an excluded message, whether or not
        WAHA still shows it."""
        known = self._known()
        for chat in sorted(self.excluded_chats):
            for alias in sorted(known.aliases(Jid(chat))):
                rows = {**self.staging.chat_rows(alias), **self.staging.file_rows(alias)}
                for key in sorted(rows):
                    if key in self.emitted:
                        continue
                    self.lid_rows.discard(key)
                    self.emitted.add(key)
                    self.stats["deleted"] += 1
                    yield {"id": key, "_deleted": True}
        for chat in sorted(self.changed):
            target = known.resolve(Jid(chat))
            if not self._is_excluded(target):
                # The row of a file sent in a message taken out of memory goes with it.
                excluded = self._excluded_in(target)
                for alias in sorted(known.aliases(target)):
                    for key in sorted(self.staging.file_rows(alias)):
                        if key.rsplit(":file:", 1)[1] in excluded and key not in self.emitted:
                            self.emitted.add(key)
                            self.stats["deleted"] += 1
                            yield {"id": key, "_deleted": True}
                days = {
                    split_row_id(key)[1]
                    for alias in known.aliases(target)
                    for key in self.staging.chat_rows(alias)
                }
                yield from self._rows_of([(target, day) for day in sorted(days)], {})
            self.changed.discard(chat)

    def _move_rest(self) -> Iterator[dict[str, Any]]:
        """Move the rows stored under a LID whose number is known now, on the days the walk
        did not read (a day it read was moved when it was merged)."""
        known = self._known()
        keys = sorted(
            {(known.resolve(lid), day) for lid, day in map(split_row_id, self.lid_rows)}
            - {split_row_id(key) for key in self.lid_rows},
            reverse=True,
        )
        yield from self._rows_of([key for key in keys if not self._is_excluded(key[0])], {})

    def _walk(self) -> Iterator[dict[str, Any]]:
        """Read every stored message, newest first, and merge each day the walk leaves."""
        state = self.state
        cursor: int | None = state.get("position")
        # Message keys already taken at the second ``cursor``: a page starts there again.
        boundary: set[str] = set()
        try:
            while True:
                params: dict[str, Any] = {
                    "limit": self.page_size,
                    "offset": 0,
                    "sortOrder": "desc",
                    "downloadMedia": "false",
                }
                if cursor is not None:
                    params["filter.timestamp.lte"] = cursor
                page = self._call(MESSAGES_ROUTE, params=params, session=self.session)
                if not isinstance(page, list):
                    self._malformed(MESSAGES_ROUTE, "invalid_response")
                if not page:
                    break
                oldest: int | None = None
                at_oldest: set[str] = set()
                for message in page:
                    ts = message.get("timestamp") if isinstance(message, dict) else None
                    key = message_key(message.get("id")) if isinstance(message, dict) else ""
                    if isinstance(ts, bool) or not isinstance(ts, (int, float)) or ts <= 0:
                        self._malformed(MESSAGES_ROUTE, "invalid_message")
                    if not key:
                        self._malformed(MESSAGES_ROUTE, "invalid_message")
                    ts = int(ts)
                    if oldest is None or ts < oldest:
                        oldest, at_oldest = ts, set()
                    if ts == oldest:
                        at_oldest.add(key)
                    if ts == cursor and key in boundary:
                        continue
                    self.stats["scanned"] += 1
                    self._take(message, ts, key)
                if cursor is None or oldest < cursor:
                    cursor, boundary = oldest, at_oldest
                elif len(page) >= self.page_size:
                    # A whole page within one second cannot be paged by time.
                    self._malformed(MESSAGES_ROUTE, "pagination_stalled")
                else:
                    cursor, boundary = cursor - 1, set()
                # The days above the oldest one read are whole: store them, and resume
                # from the end of that day if the run stops before the next page.
                open_day = _day(oldest)
                yield from self._flush(lambda day, open_day=open_day: day > open_day)
                state["position"] = _day_end(open_day) - 1
        except _CutShort:
            # Store what was read: the merge makes a part of a day safe to store. No
            # budget applies to finishing. If WAHA fails here too, the position stays at
            # the day boundary, so the next run reads the open day again.
            self.deadline = float("inf")
            yield from self._flush(lambda day: True)
            if cursor is not None:
                state["position"] = cursor
            raise
        yield from self._flush(lambda day: True)
        state.pop("position", None)

    def rows(self) -> Iterator[dict[str, Any]]:
        state = self.state
        if state.setdefault("v", _STATE_VERSION) != _STATE_VERSION:
            raise WhatsAppSourceError("The WhatsApp sync state was written by an unknown version")
        self._identify()
        if state.get("session") != self.session:
            # Another session of the account has another store: its pass starts at the top.
            state.pop("position", None)
            state["session"] = self.session
        self.lid_rows = self.staging.lid_row_ids()
        named = [*self.excluded_chats, *self.excluded, *self.changed]
        if self.lid_rows or any(is_lid(jid) for jid in named):
            self._directory()
        try:
            yield from self._sweep()
            yield from self._walk()
            yield from self._move_rest()
        except _CutShort:
            yield from self._emit_held(read=False)
            raise
        yield from self._emit_held(read=True)


def _iter_rows(
    client: Any,
    session: str,
    account_id: str,
    state: dict,
    stats: dict[str, int],
    staging: Any,
    *,
    check_active: Callable[[], None] | None = None,
    max_seconds: float = MAX_RUN_SECONDS,
    clock: Callable[[], float] = time.monotonic,
    page_size: int = PAGE_SIZE,
    excluded_chats: Collection[str] | None = None,
    excluded_messages: Mapping[str, Collection[str]] | None = None,
    changed_chats: set[str] | None = None,
    media_max_age_hours: int = MEDIA_MAX_AGE_HOURS,
    media_reader: MediaReader | None = None,
    now: Callable[[], float] = time.time,
    sleep: Callable[[float], None] = time.sleep,
) -> Iterator[dict[str, Any]]:
    """Yield the changed rows of an account. Pure of dlt, so tests drive it with a dict."""
    walker = _Walker(
        client,
        session,
        account_id,
        state,
        stats,
        staging,
        check_active=check_active,
        max_seconds=max_seconds,
        clock=clock,
        page_size=page_size,
        excluded_chats=excluded_chats,
        excluded_messages=excluded_messages,
        changed_chats=changed_chats,
        media_max_age_hours=media_max_age_hours,
        media_reader=media_reader,
        now=now,
        sleep=sleep,
    )
    try:
        yield from walker.rows()
    except _CutShort as cut:
        stats["failed"] = max(1, stats.get("failed", 0))
        stats[f"failed_{cut.reason}"] = 1
        logger.warning("WhatsApp sync stopped early (%s); it resumes on the next run.", cut.reason)
    except WahaSessionError:
        # Counted before it is raised, so a host tells the owner to pair again.
        stats["failed"] = max(1, stats.get("failed", 0))
        stats["failed_session"] = 1
        raise


# ---------------------------------------------------------------------------
# Public factory
# ---------------------------------------------------------------------------
def build_whatsapp_service(base_url: str, api_key: str) -> WahaClient:
    """The client a host injects as ``service``."""
    return WahaClient(base_url, api_key)


def whatsapp_source(
    *,
    base_url: str | None = None,
    api_key: str | None = None,
    service: Any = None,
    session: str,
    account_id: str,
    resource_name: str,
    check_active: Callable[[], None] | None = None,
    excluded_chats: Collection[str] | None = None,
    excluded_messages: Mapping[str, Collection[str]] | None = None,
    changed_chats: set[str] | None = None,
    media_max_age_hours: int = MEDIA_MAX_AGE_HOURS,
):
    """Return a ``dlt`` resource that yields one WhatsApp account's chats for ``remember``.

    Args:
        base_url: The WAHA server, used with ``api_key`` to build the client when
            ``service`` is omitted. It must run the NOWEB engine with its store enabled, or
            GOWS.
        api_key: The WAHA API key.
        service: Pre-built client (see :func:`build_whatsapp_service`), the injection point
            for tests and hosts. Its ``call(route, *, check_active, params, **path)`` runs
            ``check_active`` before every attempt and wait.
        session: The WAHA session that is logged in to the account.
        account_id: The account's WhatsApp id (``<phone>@c.us``); the session must be
            logged in to it, checked on every run.
        resource_name: Stable name of this account's connection. It names the staging
            table the source merges into and scopes the sync state, so two accounts must
            never share one. Lowercase letters, digits and underscores.
        check_active: Host authorization checkpoint, called before each request attempt and
            each retry wait (the client runs it, ``with_retries``).
        excluded_chats: Chat ids that are not synced; their stored days are removed.
        excluded_messages: ``{chat id: message ids}`` taken out of memory for good (revoked
            in WhatsApp, or forgotten on request), as :func:`message_key` gives them.
        changed_chats: Chats whose stored days are checked against ``excluded_messages``
            in this run even where WAHA no longer shows them. The run removes each chat
            from the set once it is done; what is left is the host's to keep.
        media_max_age_hours: Attachments of messages at most this old are read (images
            described, audio and video transcribed, files converted; see
            :mod:`.whatsapp_media`); ``0`` reads none. Reading needs a configured LLM for
            images, audio and video, and ffmpeg for video.

    Returns:
        A ``dlt`` resource configured with ``primary_key="id"``,
        ``write_disposition="merge"`` and a ``_deleted`` hard-delete column.
    """
    import dlt

    if getattr(dlt_utils, "DOCUMENT_SYNC_VERSION", 0) < 3:
        raise RuntimeError(
            "WhatsApp sync requires a Cognee build that reads per-row node sets and structure."
        )
    if not isinstance(session, str) or not _SESSION.fullmatch(session):
        raise ValueError("whatsapp_source needs the name of the WAHA session")
    account = normalize_jid(account_id)
    if not account.endswith("@c.us"):
        raise ValueError("whatsapp_source needs the account's WhatsApp id (<phone>@c.us)")
    if not isinstance(resource_name, str) or not _RESOURCE.fullmatch(resource_name):
        raise ValueError(
            "resource_name must be lowercase letters, digits and underscores, starting with "
            "a letter, so dlt uses it unchanged as the table name."
        )
    if service is None and not (base_url and api_key):
        raise ValueError("whatsapp_source needs a service, or a base_url and an api_key")
    if isinstance(media_max_age_hours, bool) or not isinstance(media_max_age_hours, int):
        raise ValueError("media_max_age_hours must be a whole number of hours")
    if media_max_age_hours < 0:
        raise ValueError("media_max_age_hours cannot be negative")

    # Built here so a malformed URL or key fails at construction, and the closure holds
    # the client, not the raw key.
    client = service if service is not None else WahaClient(base_url or "", api_key or "")
    stats: dict[str, int] = {}

    @dlt.resource(
        name=resource_name,
        primary_key="id",
        write_disposition="merge",
        columns={
            "_deleted": {"data_type": "bool", "hard_delete": True},
            # Every column is typed up front and never changed: a document's id is a hash
            # of its row, so a column added or dropped later re-cognifies every account.
            "title": {"data_type": "text", "nullable": True},
            "content": {"data_type": "text", "nullable": True},
            "url": {"data_type": "text", "nullable": True},
            "messages": {"data_type": "text", "nullable": True},
        },
    )
    def whatsapp_chats():
        stats.clear()
        stats.update(scanned=0, emitted=0, skipped=0, deleted=0, moved=0, failed=0, requests=0)
        rows = _iter_rows(
            client,
            session,
            account,
            dlt.current.resource_state(),
            stats,
            _Staging(resource_name),
            check_active=check_active,
            excluded_chats=excluded_chats,
            excluded_messages=excluded_messages,
            changed_chats=changed_chats,
            media_max_age_hours=media_max_age_hours,
        )
        yield from dlt_utils.guarded_rows(rows, check_active)

    resource = whatsapp_chats()
    setattr(resource, DOCUMENT_SOURCE_ATTR, SOURCE_NAME)
    setattr(resource, dlt_utils.PIPELINE_SCOPE_ATTR, resource_name)
    resource.cognee_sync_stats = stats
    return resource
