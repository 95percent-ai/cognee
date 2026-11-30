"""WhatsApp ids for the WhatsApp source and integration: their normal form, and what is known
about which phone number a LID stands for.

WhatsApp names a person either by phone number (``<number>@c.us``, ``@s.whatsapp.net`` on
the wire) or by a LID (``<n>@lid``), a private id it uses more and more. WAHA's store keys a
chat by whichever form WhatsApp used, and learns the number behind a LID over time, after
the fact: from the history sync, from contact updates, and from each NOWEB message, whose
``_data.key`` carries the other form (``remoteJidAlt``, ``participantAlt``). The same chat
can therefore be read under its LID before the number is known and under its number later.

The rule here: a chat, a sender and an exclusion are keyed by the phone number once it is
known and by the LID until then. :class:`LidDirectory` is what is known; it only grows, and
a source run that learns a number moves the rows it stored under the LID to the number.
Everything in this module is pure.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Literal, NewType

# A WhatsApp id in normal form (see ``normalize_jid``); ``Jid("")`` for no id.
Jid = NewType("Jid", str)
ChatKind = Literal["group", "direct"]

PHONE_SERVER = "c.us"
LID_SERVER = "lid"
GROUP_SERVER = "g.us"


def normalize_jid(value: Any) -> Jid:
    """``value`` as the source keys it: no device part, a phone-number id as ``@c.us``;
    ``Jid("")`` for anything that is not an id."""
    if not isinstance(value, str) or "@" not in value:
        return Jid("")
    user, _, server = value.strip().partition("@")
    user = user.split(":", 1)[0]
    if server == "s.whatsapp.net":
        server = PHONE_SERVER
    return Jid(f"{user}@{server}") if user and server else Jid("")


def one_line(name: str) -> str:
    """``name`` on one line, every run of whitespace one space. A name is written outside
    the quotes a message's text sits in, so it must not be able to start a line."""
    return " ".join(name.split())


def is_lid(jid: str) -> bool:
    return jid.endswith(f"@{LID_SERVER}")


def is_phone(jid: str) -> bool:
    return jid.endswith(f"@{PHONE_SERVER}")


def chat_kind(chat: str) -> ChatKind | None:
    """``group`` or ``direct``; ``None`` for what is never synced (status, broadcast lists,
    channels, anything else)."""
    if chat.endswith(f"@{GROUP_SERVER}"):
        return "group"
    if is_phone(chat) or is_lid(chat):
        return "direct"
    return None


def message_key(message_id: Any) -> str:
    """The id WhatsApp gave the message, out of WAHA's ``<fromMe>_<chat>_<id>[_<sender>]``.

    Events name a message by this short id, and it is the same whichever side of a LID /
    phone-number pair the chat is listed under.
    """
    if not isinstance(message_id, str) or not message_id:
        return ""
    parts = message_id.split("_")
    return parts[2] if len(parts) >= 3 and parts[0] in ("true", "false") else message_id


def _pair(first: Any, second: Any) -> tuple[Jid, Jid] | None:
    """``(lid, number)`` when one of the two ids is a LID and the other a phone number."""
    a, b = normalize_jid(first), normalize_jid(second)
    if is_lid(a) and is_phone(b):
        return a, b
    if is_lid(b) and is_phone(a):
        return b, a
    return None


def stated_pairs(message: Mapping[str, Any]) -> tuple[tuple[Jid, Jid], ...]:
    """The ``(lid, number)`` pairs a message states about itself.

    NOWEB keeps WhatsApp's message key in ``_data.key``: the chat (``remoteJid``) and, in a
    group, the sender (``participant``), each with its other form beside it (``…Alt``).
    Seen on a paired account: a direct chat read as ``<n>@lid`` with ``remoteJidAlt``
    ``<number>@s.whatsapp.net``. Other engines state nothing here.
    """
    data = message.get("_data")
    key = data.get("key") if isinstance(data, dict) else None
    if not isinstance(key, dict):
        return ()
    pairs = (
        _pair(key.get("remoteJid"), key.get("remoteJidAlt")),
        _pair(key.get("participant"), key.get("participantAlt")),
    )
    return tuple(pair for pair in pairs if pair is not None)


def mentions_lid(message: Mapping[str, Any]) -> bool:
    """Whether resolving ``message`` needs to know about LIDs: its chat, sender, quoted
    sender, or its own key names one."""
    reply = message.get("replyTo")
    named = [
        message.get("from"),
        message.get("participant"),
        reply.get("participant") if isinstance(reply, dict) else None,
    ]
    return any(is_lid(normalize_jid(jid)) for jid in named) or bool(stated_pairs(message))


@dataclass(frozen=True)
class LidDirectory:
    """``LID -> phone-number id``, as far as it is known. Immutable: ``learn`` returns a
    new directory, so a value handed out never changes under its holder."""

    numbers: Mapping[Jid, Jid] = field(default_factory=dict)
    _lids_of: Mapping[Jid, frozenset[Jid]] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        lids_of: dict[Jid, set[Jid]] = {}
        for lid, number in self.numbers.items():
            lids_of.setdefault(number, set()).add(lid)
        object.__setattr__(
            self, "_lids_of", {number: frozenset(lids) for number, lids in lids_of.items()}
        )

    @classmethod
    def from_entries(cls, entries: Iterable[Any]) -> "LidDirectory":
        """The directory WAHA's ``/lids`` list gives (``{lid, pn}`` items); an item that
        does not pair a LID with a number is left out."""
        pairs = (
            _pair(entry.get("lid"), entry.get("pn")) for entry in entries if isinstance(entry, dict)
        )
        return cls(dict(pair for pair in pairs if pair is not None))

    def learn(self, pairs: Iterable[tuple[Jid, Jid]]) -> "LidDirectory":
        """This directory with the pairs it did not know; itself when there are none.

        A LID that is known keeps its number: the directory is filled from WAHA's list
        first, which is WAHA's current knowledge, and a message can be years old.
        """
        new = {lid: number for lid, number in pairs if lid not in self.numbers}
        return LidDirectory({**self.numbers, **new}) if new else self

    def resolve(self, jid: Jid) -> Jid:
        """``jid`` as the source keys it: the phone number of a known LID, else ``jid``."""
        return self.numbers.get(jid, jid) if is_lid(jid) else jid

    def aliases(self, jid: Jid) -> frozenset[Jid]:
        """Every id known to name the same person or chat as ``jid``, ``jid`` included."""
        number = self.resolve(jid)
        return frozenset({jid, number, *self._lids_of.get(number, ())})


NO_LIDS = LidDirectory()
NO_NAMES: Mapping[str, str] = MappingProxyType({})


def known_name(
    jid: Jid,
    *,
    account_id: str,
    own_name: str,
    contacts: Mapping[str, str],
    lids: LidDirectory = NO_LIDS,
    pushed: Mapping[str, str] = NO_NAMES,
) -> str:
    """The name known for ``jid``, ``""`` when there is none: the account's own name, a
    contact's name under any of its ids (WAHA lists a contact it knows only by LID under the
    LID), else the name the person gave themselves on a message (``pushed``, by sender id).

    The push name comes last: in a group it is all there is for a member who is no contact
    and whose number WhatsApp hides, but anyone can choose any.
    """
    number = lids.resolve(jid)
    if number == account_id and own_name:
        return own_name
    aliases = sorted(lids.aliases(jid), key=lambda alias: (alias != number, alias))
    for names in (contacts, pushed):
        for alias in aliases:
            if names.get(alias):
                return names[alias]
    return ""


def display_name(
    jid: Jid,
    *,
    account_id: str,
    own_name: str,
    contacts: Mapping[str, str],
    lids: LidDirectory = NO_LIDS,
    pushed: Mapping[str, str] = NO_NAMES,
) -> str:
    """The name a reader sees for ``jid``: the known name (``known_name``), else the phone
    number, else the id as it is."""
    name = known_name(
        jid, account_id=account_id, own_name=own_name, contacts=contacts, lids=lids, pushed=pushed
    )
    if name:
        return name
    number = lids.resolve(jid)
    user, _, server = number.partition("@")
    return f"+{user}" if server == PHONE_SERVER and user.isdigit() else number or "unknown"
