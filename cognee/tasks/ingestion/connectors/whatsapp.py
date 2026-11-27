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
* **Memory accumulates; absence never deletes.** WAHA's store is not the truth about
  WhatsApp: a re-paired session starts empty, history arrives late with old timestamps, and
  clearing a chat on the phone deletes its stored rows. So a day's document is the union of
  what was stored for it and what is read now, merged by message id (the newer read wins,
  which is how an edit lands). A message leaves only through ``excluded_messages`` or
  because its chat is in ``excluded_chats``.
* **Every run is a full pass**, newest first, over ``chats/all/messages``. It is the only
  read that finds history delivered late, and with the merge it is idempotent: an unchanged
  day is never emitted, so an idle run yields nothing.
* **A run is bounded and resumable.** A spent wall-clock budget, or an outage or a lost
  session after rows were emitted, stops the run cleanly: what was read is stored,
  ``cognee_sync_stats`` reports ``failed_<reason>``, and the next run resumes at
  ``position``. ``dlt`` rolls the state of a failed run back, so these never raise.
* **The API key** lives in the client object only; errors carry the route and a status,
  never the key, a session name, a chat id or a response body.

Privacy
-------
This reads the messages of every chat that is not excluded, the names of their authors and
the names of attached files. The text goes to the configured LLM and embedding providers,
and anyone with read access to the target dataset can see it.
"""

import json
import re
import time
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from datetime import datetime, timezone
from typing import Any, NoReturn
from urllib.parse import quote, urlparse

from cognee.shared.logging_utils import get_logger
from cognee.tasks.ingestion import dlt_utils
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

SESSION_ROUTE = "/api/sessions/{session}"
MESSAGES_ROUTE = "/api/{session}/chats/all/messages"
CONTACTS_ROUTE = "/api/contacts/all"
GROUPS_ROUTE = "/api/{session}/groups"
LIDS_ROUTE = "/api/{session}/lids"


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
# Ids
# ---------------------------------------------------------------------------
def normalize_jid(value: Any) -> str:
    """A WhatsApp id as the source keys it: no device part, a phone-number id as ``@c.us``."""
    if not isinstance(value, str) or "@" not in value:
        return ""
    user, _, server = value.strip().partition("@")
    user = user.split(":", 1)[0]
    if server == "s.whatsapp.net":
        server = "c.us"
    return f"{user}@{server}" if user and server else ""


def message_key(message_id: Any) -> str:
    """The id WhatsApp gave the message, out of WAHA's ``<fromMe>_<chat>_<id>[_<sender>]``.

    Events name a message by this short id, and it is the same whichever side of an
    LID / phone-number pair the chat is listed under.
    """
    if not isinstance(message_id, str) or not message_id:
        return ""
    parts = message_id.split("_")
    return parts[2] if len(parts) >= 3 and parts[0] in ("true", "false") else message_id


def chat_kind(chat: str) -> str | None:
    """``group`` or ``direct``; ``None`` for what is never synced (status, broadcast lists,
    channels, anything else)."""
    if chat.endswith("@g.us"):
        return "group"
    if chat.endswith(("@c.us", "@lid")):
        return "direct"
    return None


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
            names[jid] = name.strip()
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
            names[jid] = name.strip()
    return names


def lid_numbers(entries: Iterable[Any]) -> dict[str, str]:
    """``LID -> phone-number id`` for the LIDs WAHA knows the number of."""
    pairs = (
        (normalize_jid(entry.get("lid")), normalize_jid(entry.get("pn")))
        for entry in entries
        if isinstance(entry, dict)
    )
    return {lid: number for lid, number in pairs if lid and number}


def display_name(jid: str, *, account_id: str, own_name: str, contacts: Mapping[str, str]) -> str:
    """The name a reader sees for ``jid``: the account's own name, the contact's, else the
    phone number, else the id as it is."""
    if jid == account_id and own_name:
        return own_name
    if contacts.get(jid):
        return contacts[jid]
    user, _, server = jid.partition("@")
    return f"+{user}" if server == "c.us" and user.isdigit() else jid or "unknown"


def _day(ts: int) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d")


def _day_end(day: str) -> int:
    start = datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    return int(start.timestamp()) + 86_400


def _when(ts: int) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def row_id(chat: str, day: str) -> str:
    return f"{chat}:day:{day}"


def _snippet(text: str, words: int) -> str:
    parts = text.split()
    return " ".join(parts[:words]) + ("…" if len(parts) > words else "")


def _title(text: str, author: str, ts: int) -> str:
    """The first words, the author and the day: free of the chat name, so a renamed chat
    re-cognifies nothing."""
    return f"{_snippet(text, _TITLE_WORDS)} — {author}, {_day(ts)}"


def _dumps(records: list[dict[str, Any]]) -> str:
    return json.dumps(records, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _attachment(message: dict[str, Any]) -> list[str]:
    """What is attached, by name: the file name, else the kind. The content is never read."""
    if not message.get("hasMedia"):
        return []
    media = message.get("media") if isinstance(message.get("media"), dict) else {}
    name = media.get("filename")
    if isinstance(name, str) and name.strip():
        return [name.strip()]
    kind = media.get("mimetype")
    return [kind.split("/", 1)[0] if isinstance(kind, str) and kind else "attachment"]


# ---------------------------------------------------------------------------
# Pure steps: a message's facts, a day's merge, a row. No I/O and no state, so each is
# tested on its own; the walker below only reads, buffers and yields.
# ---------------------------------------------------------------------------
def to_record(
    message: dict[str, Any],
    ts: int,
    key: str,
    *,
    chat: str,
    account_id: str,
    canonical: Callable[[str], str],
) -> dict[str, Any] | None:
    """The facts of one message of ``chat``, with ids and no names; ``None`` when nothing
    of it is content. ``canonical`` maps a WhatsApp id to the one the source keys by."""
    from_me = bool(message.get("fromMe"))
    text = message.get("body")
    text = text.strip() if isinstance(text, str) else ""
    # Talk to the assistant, and what the assistant sent, is not what the chat said.
    if _COMMAND.match(text) or (from_me and text.split("\n", 1)[0] == ASSISTANT_MARKER):
        return None
    files = _attachment(message)
    if not text and not files:
        return None
    if from_me:
        sender = account_id
    elif chat_kind(chat) == "group":
        sender = canonical(normalize_jid(message.get("participant")))
    else:
        sender = chat
    record: dict[str, Any] = {"id": key, "ts": ts, "from": sender, "me": from_me, "text": text}
    if files:
        record["files"] = files
    reply = message.get("replyTo")
    if isinstance(reply, dict) and (reply.get("body") or reply.get("id")):
        record["reply"] = {
            "id": message_key(reply.get("id")),
            "from": canonical(normalize_jid(reply.get("participant"))),
            "text": _snippet(reply.get("body") or "", _REPLY_WORDS),
        }
    return record


def merge_day(
    stored: str | None, read: Mapping[str, dict[str, Any]], excluded: Collection[str]
) -> tuple[list[dict[str, Any]], bool]:
    """A day's messages after a run, and whether they differ from what is stored.

    ``stored`` is the row's ``messages`` column, ``read`` the messages read now by id. A
    message read again replaces its stored record (an edit); one that is only stored stays
    (WAHA not showing it means nothing); one in ``excluded`` goes.
    """
    try:
        before = json.loads(stored) if stored else []
    except ValueError:
        raise WhatsAppSourceError("WhatsApp: a stored row's messages are not JSON") from None
    merged = {record["id"]: record for record in before} | dict(read)
    after = sorted(
        (record for key, record in merged.items() if key not in excluded),
        key=lambda record: (record["ts"], record["id"]),
    )
    return after, after != before


def render_row(
    chat: str,
    day: str,
    records: list[dict[str, Any]],
    *,
    name_of: Callable[[str], str],
    chat_name: str,
) -> dict[str, Any]:
    """The document of one chat-day from its messages, oldest first. ``name_of`` turns a
    sender id into the name a reader sees; ``records`` is not empty."""

    def block(record: dict[str, Any]) -> str:
        lines = [f"[{_when(record['ts'])}] {name_of(record['from'])}: {record['text']}".rstrip()]
        reply = record.get("reply")
        if reply:
            quoted = f': "{reply["text"]}"' if reply.get("text") else ""
            whom = f" to {name_of(reply['from'])}" if reply.get("from") else ""
            lines.append(f"In reply{whom}{quoted}")
        if record.get("files"):
            lines.append(f"Attached: {', '.join(record['files'])}")
        return "\n".join(lines)

    first = records[0]
    opening = first["text"] or f"Attached: {', '.join(first.get('files', []))}"
    container = {"kind": "whatsapp_chat", "id": chat} | ({"name": chat_name} if chat_name else {})
    return {
        "id": row_id(chat, day),
        "title": _title(opening, name_of(first["from"]), first["ts"]),
        "content": "\n\n".join(map(block, records)),
        "url": None,  # WhatsApp has no link to a message
        "messages": _dumps(records),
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
        return self._select("id LIKE :prefix ESCAPE '!'", {"prefix": f"{escaped}:day:%"})

    def _select(self, where: str, params: dict[str, str]) -> dict[str, str]:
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
                query = f"SELECT id, messages FROM {table} WHERE {where}"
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
        # Names and LID mappings, read in bulk the first time a run needs them.
        self.contacts: dict[str, str] | None = None
        self.groups: dict[str, str] = {}
        self.lids: dict[str, str] | None = None
        # The days read and not yet merged: (chat, day) -> message key -> record.
        self.buffer: dict[tuple[str, str], dict[str, dict[str, Any]]] = {}
        # Row ids this run already yielded: one row per id and load.
        self.emitted: set[str] = set()

    # -- requests ----------------------------------------------------------
    def _progressed(self) -> bool:
        return bool(self.stats["emitted"] or self.stats["deleted"])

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
        self.own_name = name.strip() if isinstance(name, str) else ""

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

    def _canonical(self, jid: str) -> str:
        """``jid`` as a phone-number id when WAHA knows the number behind an LID."""
        if not jid.endswith("@lid"):
            return jid
        if self.lids is None:
            self.lids = lid_numbers(self._paged(LIDS_ROUTE, {}, session=self.session))
        return self.lids.get(jid, jid)

    def _name(self, jid: str) -> str:
        return display_name(
            jid,
            account_id=self.account_id,
            own_name=self.own_name,
            contacts=self.contacts or {},
        )

    def _chat_name(self, chat: str) -> str:
        return self.groups.get(chat, "") if chat.endswith("@g.us") else self._name(chat)

    # -- reading -------------------------------------------------------------
    def _take(self, message: dict[str, Any], ts: int, key: str) -> None:
        """Put one message into its chat's day, unless nothing of it is content."""
        chat = self._canonical(normalize_jid(message.get("from")))
        if chat_kind(chat) is None or chat in self.excluded_chats:
            return
        record = to_record(
            message, ts, key, chat=chat, account_id=self.account_id, canonical=self._canonical
        )
        if record is not None:
            self.buffer.setdefault((chat, _day(ts)), {})[key] = record

    # -- merging and rendering ------------------------------------------------
    def _row(
        self, chat: str, day: str, stored: str | None, read: dict[str, dict[str, Any]]
    ) -> Iterator[dict[str, Any]]:
        """The row of one chat-day, if this run changed it; a tombstone when it is left
        with no message."""
        key = row_id(chat, day)
        if key in self.emitted:
            return  # yielded by this run already; the next pass merges what is newer
        records, changed = merge_day(stored, read, self.excluded.get(chat, frozenset()))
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
        yield render_row(chat, day, records, name_of=self._name, chat_name=self._chat_name(chat))

    def _flush(self, done: Callable[[str], bool]) -> Iterator[dict[str, Any]]:
        """Merge and yield every buffered day ``done`` says the walk has left."""
        keys = sorted(
            (key for key in self.buffer if done(key[1])),
            key=lambda key: (key[1], key[0]),
            reverse=True,
        )
        stored = self.staging.rows([row_id(chat, day) for chat, day in keys]) if keys else {}
        for chat, day in keys:
            yield from self._row(chat, day, stored.get(row_id(chat, day)), self.buffer[chat, day])
            del self.buffer[chat, day]

    # -- the run -------------------------------------------------------------
    def _sweep(self) -> Iterator[dict[str, Any]]:
        """Forget first: the stored days of excluded chats, and in the marked chats every
        stored day that holds an excluded message, whether or not WAHA still shows it."""
        for chat in sorted(self.excluded_chats):
            for key in sorted(self.staging.chat_rows(chat)):
                self.emitted.add(key)
                self.stats["deleted"] += 1
                yield {"id": key, "_deleted": True}
        for chat in sorted(self.changed):
            if chat not in self.excluded_chats:
                for key, stored in sorted(self.staging.chat_rows(chat).items()):
                    yield from self._row(chat, key.rsplit(":day:", 1)[1], stored, {})
            self.changed.discard(chat)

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
        yield from self._sweep()
        yield from self._walk()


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
        stats.update(scanned=0, emitted=0, skipped=0, deleted=0, failed=0, requests=0)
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
        )
        yield from dlt_utils.guarded_rows(rows, check_active)

    resource = whatsapp_chats()
    setattr(resource, DOCUMENT_SOURCE_ATTR, SOURCE_NAME)
    setattr(resource, dlt_utils.PIPELINE_SCOPE_ATTR, resource_name)
    resource.cognee_sync_stats = stats
    return resource
