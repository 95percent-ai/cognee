"""An in-memory WAHA server, shaped like the routes ``whatsapp_source`` calls.

It follows WAHA's behaviour where the source depends on it (NOWEB's shapes unless
``engine="GOWS"``): ``chats/all/messages`` orders by timestamp alone, pages rows with
``limit`` / ``offset`` and only then drops the rows it does not show (``hidden``), so a page
can come back shorter than asked; ``filter.timestamp.lte`` is inclusive; a message id is
``<fromMe>_<chat>_<id>[_<sender>]``; an edit replaces the stored message in place; a revoke
and a cleared chat delete rows. ``FakeStaging`` stands in for the source's own table.
"""

from collections.abc import Callable
from typing import Any

from cognee.tasks.ingestion.connectors.whatsapp import (
    CONTACTS_ROUTE,
    GROUPS_ROUTE,
    LIDS_ROUTE,
    MESSAGES_ROUTE,
    SESSION_ROUTE,
    WahaAPIError,
)
from cognee.tasks.ingestion.connectors.whatsapp_media import FILES_ROUTE, MESSAGE_ROUTE

SESSION = "cognee_test"
ACCOUNT = "12025550100@c.us"
OWNER = "Oli Owner"
ANA = "12025550101@c.us"
BEN = "12025550102@c.us"
TEAM = "120363000000000001@g.us"


class FakeWaha:
    def __init__(self, *, engine: str = "NOWEB"):
        self.engine = engine
        self.status = "WORKING"
        self.me: dict[str, Any] | None = {"id": ACCOUNT, "pushName": OWNER}
        # full message id -> message, in the order the store received them
        self.messages: dict[str, dict[str, Any]] = {}
        # full ids of rows the store holds and WAHA drops after paging (reactions, ...)
        self.hidden: set[str] = set()
        self.contacts: dict[str, dict[str, Any]] = {}
        self.groups: dict[str, str] = {}
        self.lids: dict[str, str] = {}
        self.calls: list[tuple[str, dict[str, Any]]] = []
        # Attachments: full message id -> the ``media`` the message call answers with
        # ``downloadMedia=true``; file path -> bytes; the paths downloaded, in order.
        self.media_answers: dict[str, dict[str, Any]] = {}
        self.files: dict[str, bytes] = {}
        self.downloads: list[str] = []
        # route -> [calls still answered, exception raised on every call after them]
        self.failures: dict[str, list] = {}

    # -- setup ---------------------------------------------------------------
    def send(
        self,
        chat: str,
        key: str,
        ts: int,
        text: str,
        *,
        sender: str | None = None,
        from_me: bool = False,
        hidden: bool = False,
        chat_alt: str | None = None,
        sender_alt: str | None = None,
        push: str | None = None,
        mentions: list[str] | None = None,
        forwarded: bool = False,
        poll: tuple[str, list[str]] | None = None,
        wrapper: str | None = None,
        **extra: Any,
    ) -> str:
        """Store one message; ``sender`` is the member who wrote it in a group.

        ``chat_alt`` / ``sender_alt`` are the other form of the chat's / sender's id, which
        NOWEB keeps in WhatsApp's message key (``remoteJidAlt``, ``participantAlt``), in
        the wire form ``<number>@s.whatsapp.net``. ``push`` is the sender's push name and
        ``mentions`` the ids the text mentions (as ``@<user part>``); ``forwarded`` marks a
        forward; ``poll`` is a question and its options, which WAHA gives no body;
        ``wrapper`` puts the content inside ``ephemeralMessage`` or the like. All of these
        live in the engine's own message, ``_data``, in the engine's shape.
        """
        full_id = f"{str(from_me).lower()}_{chat}_{key}" + (f"_{sender}" if sender else "")
        message = {
            "id": full_id,
            "timestamp": ts,
            "from": chat,
            "fromMe": from_me,
            "body": None if poll else text,
            "hasMedia": False,
            **extra,
        }
        if sender:
            message["participant"] = sender
        data: dict[str, Any] = {}
        if chat_alt or sender_alt:
            wire = {"remoteJid": chat, "fromMe": from_me, "id": key, "participant": sender or ""}
            if chat_alt:
                wire["remoteJidAlt"] = chat_alt.replace("@c.us", "@s.whatsapp.net")
            if sender_alt:
                wire["participantAlt"] = sender_alt.replace("@c.us", "@s.whatsapp.net")
            data["key"] = wire
        gows = self.engine == "GOWS"
        content = self._content(text, mentions=mentions, forwarded=forwarded, poll=poll)
        if content and wrapper:
            content = {wrapper: {"message": content}}
        if content:
            data["Message" if gows else "message"] = content
        if gows and (push or content):
            data["Info"] = {"PushName": push or ""}  # whatsmeow's message always has Info
        elif push:
            data["pushName"] = push
        if data:
            message["_data"] = data
        self.messages[full_id] = message
        if hidden:
            self.hidden.add(full_id)
        return full_id

    def _content(
        self,
        text: str,
        *,
        mentions: list[str] | None,
        forwarded: bool,
        poll: tuple[str, list[str]] | None,
    ) -> dict[str, Any]:
        """WhatsApp's content object, when the message has something WAHA's own fields do
        not carry; ``{}`` otherwise (the tests then read no ``_data`` for it)."""
        if poll:
            question, options = poll
            return {
                "pollCreationMessageV3": {
                    "name": question,
                    "options": [{"optionName": option} for option in options],
                    "selectableOptionsCount": 1,
                },
                "messageContextInfo": {"messageSecret": "c2VjcmV0"},
            }
        if not mentions and not forwarded:
            return {}
        context: dict[str, Any] = {}
        if mentions:
            listed = [jid.replace("@c.us", "@s.whatsapp.net") for jid in mentions]
            context["mentionedJID" if self.engine == "GOWS" else "mentionedJid"] = listed
        if forwarded:
            context.update(isForwarded=True, forwardingScore=1)
        return {
            "extendedTextMessage": {"text": text, "contextInfo": context},
            "messageContextInfo": {"messageSecret": "c2VjcmV0"},
        }

    def attach(
        self,
        full_id: str,
        mimetype: str,
        content: bytes = b"bytes",
        *,
        filename: str | None = None,
        answer: dict[str, Any] | None = None,
    ) -> str:
        """Give a stored message an attachment, as NOWEB lists it (no URL without
        ``downloadMedia``) and as the message call answers once it downloaded it. Returns
        the path WAHA serves the file at."""
        key = full_id.split("_")[2]
        extension = {"audio/ogg; codecs=opus": ".oga", "application/pdf": ".pdf"}.get(
            mimetype, "." + mimetype.split("/")[1].split(";")[0]
        )
        path = f"/api/files/{SESSION}/{key}{extension}"
        self.messages[full_id]["hasMedia"] = True
        self.messages[full_id]["media"] = {"url": None, "mimetype": mimetype, "filename": filename}
        self.media_answers[full_id] = answer or {
            "url": f"http://localhost:3000{path}",
            "mimetype": mimetype,
            "filename": filename,
        }
        self.files[path] = content
        return path

    def edit(self, full_id: str, text: str) -> None:
        self.messages[full_id]["body"] = text

    def revoke(self, full_id: str) -> None:
        del self.messages[full_id]

    def clear_chat(self, chat: str) -> None:
        self.messages = {key: m for key, m in self.messages.items() if m["from"] != chat}

    def reset_store(self) -> None:
        """A re-paired session: the store starts empty."""
        self.messages = {}

    def add_contact(self, jid: str, name: str = "", pushname: str = "") -> None:
        self.contacts[jid] = {"id": jid, "name": name, "pushname": pushname}

    def add_group(self, jid: str, subject: str) -> None:
        self.groups[jid] = subject

    def add_lid(self, lid: str, phone_number: str) -> None:
        self.lids[lid] = phone_number

    def fail(self, route: str, error: Exception, *, after: int = 0) -> None:
        """Answer ``after`` more calls to ``route``, then raise ``error`` until ``heal()``."""
        self.failures[route] = [after, error]

    def heal(self) -> None:
        self.failures = {}

    def requests(self, route: str) -> list[dict[str, Any]]:
        return [params for called, params in self.calls if called == route]

    # -- the API -------------------------------------------------------------
    def call(
        self,
        route: str,
        *,
        check_active: Callable[[], None] | None = None,
        params: dict[str, Any] | None = None,
        **path: str,
    ) -> Any:
        if check_active is not None:
            check_active()
        params = dict(params or {})
        self.calls.append((route, params))
        failure = self.failures.get(route)
        if failure is not None:
            if failure[0] <= 0:
                raise failure[1]
            failure[0] -= 1
        if route == SESSION_ROUTE:
            return self._session(path["session"])
        if path.get("session", params.get("session")) != SESSION:
            raise WahaAPIError(route, "http_404")
        if route == MESSAGES_ROUTE:
            return self._messages(params)
        if route == CONTACTS_ROUTE:
            return self._page(list(self.contacts.values()), params)
        if route == GROUPS_ROUTE:
            return self._groups()
        if route == MESSAGE_ROUTE:
            assert params.get("downloadMedia") == "true"
            message = self.messages.get(path["message"])
            if message is None:
                raise WahaAPIError(route, "http_404")
            return {**message, "media": self.media_answers.get(path["message"])}
        if route == LIDS_ROUTE:
            listed = [{"lid": lid, "pn": number} for lid, number in sorted(self.lids.items())]
            return self._page(listed, params)
        raise AssertionError(f"FakeWaha has no route {route}")

    def download(self, path: str, target, *, check_active=None) -> None:
        if check_active is not None:
            check_active()
        self.calls.append((FILES_ROUTE, {"path": path}))
        failure = self.failures.get(FILES_ROUTE)
        if failure is not None:
            if failure[0] <= 0:
                raise failure[1]
            failure[0] -= 1
        if path not in self.files:
            raise WahaAPIError(FILES_ROUTE, "http_404")
        self.downloads.append(path)
        target.write(self.files[path])

    def _session(self, name: str) -> dict[str, Any]:
        if name != SESSION:
            raise WahaAPIError(SESSION_ROUTE, "http_404")
        running = self.status != "STOPPED"
        return {
            "name": name,
            "status": self.status,
            "me": self.me,
            # A session that is not running reports no engine.
            "engine": {"engine": self.engine} if running else {},
        }

    def _messages(self, params: dict[str, Any]) -> list[dict[str, Any]]:
        assert params.get("downloadMedia") == "false", "media must never be downloaded"
        rows = list(self.messages.values())
        latest = params.get("filter.timestamp.lte")
        if latest is not None:
            rows = [row for row in rows if row["timestamp"] <= latest]
        rows.sort(key=lambda row: row["timestamp"], reverse=params.get("sortOrder") == "desc")
        page = self._page(rows, params)
        return [dict(row) for row in page if row["id"] not in self.hidden]

    def _page(self, rows: list, params: dict[str, Any]) -> list:
        limit = int(params.get("limit", 10))
        offset = int(params.get("offset", 0))
        return rows[offset : offset + limit]

    def _groups(self) -> Any:
        if self.engine == "GOWS":
            return [{"JID": jid, "Name": subject} for jid, subject in self.groups.items()]
        return {jid: {"id": jid, "subject": subject} for jid, subject in self.groups.items()}


class FakeStaging:
    """The source's own table: ``id -> messages``, loaded the way a dlt merge loads rows."""

    def __init__(self):
        self.stored: dict[str, str] = {}
        self.content: dict[str, str] = {}

    def rows(self, ids: list[str]) -> dict[str, str]:
        return {key: self.stored[key] for key in ids if key in self.stored}

    def chat_rows(self, chat: str) -> dict[str, str]:
        prefix = f"{chat}:day:"
        return {key: value for key, value in self.stored.items() if key.startswith(prefix)}

    def file_rows(self, chat: str) -> dict[str, str]:
        prefix = f"{chat}:file:"
        return {key: value for key, value in self.stored.items() if key.startswith(prefix)}

    def lid_row_ids(self) -> set[str]:
        return {key for key in self.stored if "@lid:day:" in key}

    def load(self, rows: list[dict[str, Any]]) -> None:
        ids = [row["id"] for row in rows]
        assert len(ids) == len(set(ids)), "one run yielded a row id twice"
        for row in rows:
            if row.get("_deleted"):
                assert row["id"] in self.stored, "a tombstone for a row that is not stored"
                del self.stored[row["id"]]
                del self.content[row["id"]]
            else:
                self.stored[row["id"]] = row["messages"]
                self.content[row["id"]] = row["content"]
