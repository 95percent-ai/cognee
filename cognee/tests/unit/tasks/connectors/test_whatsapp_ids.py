"""``whatsapp_ids``: the normal form of an id, and what is known about the number behind a
LID. The message shapes are the ones a paired NOWEB account delivered (2026-11-29)."""

import pytest

from cognee.tasks.ingestion.connectors.whatsapp_ids import (
    NO_LIDS,
    Jid,
    LidDirectory,
    chat_kind,
    display_name,
    is_lid,
    is_phone,
    known_name,
    mentions_lid,
    message_key,
    normalize_jid,
    stated_pairs,
)

ACCOUNT = Jid("12025550100@c.us")
NUMBER = Jid("12025550123@c.us")
LID = Jid("100000000000001@lid")
TEAM = Jid("120363000000000001@g.us")


def live_message(**key) -> dict:
    """A direct message as NOWEB delivered it: the chat is the LID, the number beside it."""
    return {
        "id": f"false_{LID}_AC8873ED52345B57F6765C6898D58619",
        "from": LID,
        "fromMe": False,
        "body": "Hello",
        "_data": {
            "key": {
                "remoteJid": LID,
                "remoteJidAlt": "12025550123@s.whatsapp.net",
                "fromMe": False,
                "id": "AC8873ED52345B57F6765C6898D58619",
                "participant": "",
                "addressingMode": "lid",
                **key,
            },
            "pushName": "ana_l",
        },
    }


# --- the normal form ---


@pytest.mark.parametrize(
    ("raw", "normal"),
    [
        ("12025550123@s.whatsapp.net", NUMBER),
        ("12025550123:7@s.whatsapp.net", NUMBER),  # a device part
        (" 12025550123@c.us ", NUMBER),
        (LID, LID),
        ("100000000000001:12@lid", LID),
        (TEAM, TEAM),
        ("no-server", ""),
        ("@c.us", ""),
        ("12025550123@", ""),
        (None, ""),
        (42, ""),
    ],
)
def test_ids_are_normalised(raw, normal):
    assert normalize_jid(raw) == normal


def test_the_kinds_of_id():
    assert is_lid(LID) and not is_lid(NUMBER)
    assert is_phone(NUMBER) and not is_phone(LID)
    assert chat_kind(NUMBER) == chat_kind(LID) == "direct"
    assert chat_kind(TEAM) == "group"
    for never in ("status@broadcast", "1@broadcast", "1@newsletter", ""):
        assert chat_kind(never) is None


def test_the_message_key_is_the_same_under_either_id_of_a_chat():
    assert message_key(f"false_{LID}_ABC") == message_key(f"false_{NUMBER}_ABC") == "ABC"
    assert message_key(f"false_{TEAM}_ABC_{LID}") == "ABC"
    assert message_key("ABC") == "ABC" and message_key(None) == "" and message_key("") == ""


# --- what a message states ---


def test_a_live_direct_message_states_its_chats_number():
    assert stated_pairs(live_message()) == ((LID, NUMBER),)
    assert mentions_lid(live_message())


def test_a_group_message_states_its_senders_number_in_either_order():
    message = {
        "from": TEAM,
        "participant": NUMBER,
        "_data": {
            "key": {"remoteJid": TEAM, "participant": NUMBER, "participantAlt": LID},
        },
    }
    assert stated_pairs(message) == ((LID, NUMBER),)


@pytest.mark.parametrize(
    "message",
    [
        {"from": NUMBER},  # no _data: another engine, or a test
        {"from": NUMBER, "_data": None},
        {"from": NUMBER, "_data": {"key": "not a key"}},
        {"from": LID, "_data": {"key": {"remoteJid": LID}}},  # no other form
        {"from": LID, "_data": {"key": {"remoteJid": LID, "remoteJidAlt": "9@lid"}}},
        {"from": NUMBER, "_data": {"key": {"remoteJid": NUMBER, "remoteJidAlt": NUMBER}}},
    ],
)
def test_a_message_states_no_pair_unless_it_pairs_a_lid_with_a_number(message):
    assert stated_pairs(message) == ()


def test_a_lid_is_mentioned_as_chat_sender_or_quoted_sender():
    assert mentions_lid({"from": LID})
    assert mentions_lid({"from": TEAM, "participant": LID})
    assert mentions_lid({"from": NUMBER, "replyTo": {"participant": LID}})
    assert not mentions_lid({"from": NUMBER, "replyTo": "not a reply"})
    assert not mentions_lid({"from": TEAM, "participant": NUMBER})


# --- the directory ---


def test_the_directory_is_read_from_wahas_list_and_skips_what_is_not_a_pair():
    directory = LidDirectory.from_entries(
        [
            {"lid": LID, "pn": NUMBER},
            {"lid": "5@lid", "pn": "5@s.whatsapp.net"},  # the wire form
            {"lid": "6@lid", "pn": None},  # WAHA does not know the number yet
            {"lid": "7@lid"},
            {"pn": NUMBER},
            "not an entry",
        ]
    )
    assert directory.numbers == {LID: NUMBER, "5@lid": "5@c.us"}


def test_a_known_lid_resolves_to_its_number_and_anything_else_to_itself():
    directory = LidDirectory({LID: NUMBER})
    assert directory.resolve(LID) == NUMBER
    assert directory.resolve(Jid("9@lid")) == "9@lid"
    assert directory.resolve(NUMBER) == NUMBER and directory.resolve(TEAM) == TEAM
    assert NO_LIDS.resolve(LID) == LID


def test_aliases_go_both_ways_and_include_every_lid_of_a_number():
    directory = LidDirectory({LID: NUMBER, Jid("8@lid"): NUMBER})
    both = {NUMBER, LID, "8@lid"}
    assert directory.aliases(NUMBER) == directory.aliases(LID) == both
    assert directory.aliases(Jid("9@lid")) == {"9@lid"}
    assert NO_LIDS.aliases(NUMBER) == {NUMBER}


def test_learning_returns_a_new_directory_and_never_changes_one_handed_out():
    before = LidDirectory()
    after = before.learn(stated_pairs(live_message()))
    assert before.numbers == {} and before.resolve(LID) == LID
    assert after.resolve(LID) == NUMBER and after.aliases(NUMBER) == {NUMBER, LID}


def test_learning_nothing_new_returns_the_same_directory():
    directory = LidDirectory({LID: NUMBER})
    assert directory.learn([]) is directory
    assert directory.learn([(LID, NUMBER)]) is directory


def test_a_known_lid_keeps_its_number_against_an_old_message():
    """WAHA's list is read first and is current; a message can be years old."""
    directory = LidDirectory({LID: NUMBER}).learn([(LID, Jid("999@c.us"))])
    assert directory.resolve(LID) == NUMBER


def test_directories_compare_by_what_they_know():
    assert LidDirectory({LID: NUMBER}) == LidDirectory().learn([(LID, NUMBER)])
    assert LidDirectory({LID: NUMBER}) != NO_LIDS


# --- names ---


def _name(jid, contacts, lids=NO_LIDS, own_name="Acme Ltd", pushed=None, name=display_name):
    return name(
        Jid(jid),
        account_id=ACCOUNT,
        own_name=own_name,
        contacts=contacts,
        lids=lids,
        pushed=pushed or {},
    )


def test_a_contact_listed_under_its_lid_names_its_number():
    """Seen live: the contact list had ``{id: <lid>, pushname: ana_l}`` and nothing else."""
    lids = LidDirectory({LID: NUMBER})
    assert _name(NUMBER, {LID: "ana_l"}, lids) == "ana_l"
    assert _name(LID, {LID: "ana_l"}, lids) == "ana_l"


def test_the_name_under_the_number_comes_before_one_under_a_lid():
    lids = LidDirectory({LID: NUMBER})
    assert _name(LID, {LID: "ana_l", NUMBER: "Ana Lee (saved)"}, lids) == "Ana Lee (saved)"


def test_the_account_is_named_by_its_own_name_under_either_id():
    lids = LidDirectory({Jid("100000000000099@lid"): ACCOUNT})
    assert _name(ACCOUNT, {}) == "Acme Ltd"
    assert _name("100000000000099@lid", {}, lids) == "Acme Ltd"
    assert _name(ACCOUNT, {}, own_name="") == "+12025550100"


def test_without_a_name_a_number_is_shown_and_an_unknown_lid_as_it_is():
    lids = LidDirectory({LID: NUMBER})
    assert _name(LID, {}, lids) == "+12025550123"
    assert _name("9@lid", {}) == "9@lid"
    assert _name("", {}) == "unknown"


def test_a_push_name_names_a_sender_who_is_no_contact_under_either_id():
    """A group member whose number WhatsApp hides: the push name is all there is."""
    assert _name("9@lid", {}, pushed={"9@lid": "Cy"}) == "Cy"
    lids = LidDirectory({LID: NUMBER})
    assert _name(LID, {}, lids, pushed={NUMBER: "ana_l"}) == "ana_l"
    assert _name(NUMBER, {}, lids, pushed={LID: "ana_l"}) == "ana_l"


def test_a_contacts_name_and_the_accounts_own_come_before_a_push_name():
    lids = LidDirectory({LID: NUMBER})
    assert _name(NUMBER, {LID: "Ana Lee (saved)"}, lids, pushed={NUMBER: "ana_l"}) == (
        "Ana Lee (saved)"
    )
    assert _name(ACCOUNT, {}, pushed={ACCOUNT: "someone else"}) == "Acme Ltd"


def test_the_known_name_is_empty_where_the_display_name_falls_back_to_an_id():
    lids = LidDirectory({LID: NUMBER})
    assert _name(LID, {}, lids, name=known_name) == ""
    assert _name("9@lid", {}, name=known_name) == ""
    assert _name("", {}, name=known_name) == ""
    assert _name(LID, {LID: "ana_l"}, lids, name=known_name) == "ana_l"
    assert _name("9@lid", {}, pushed={"9@lid": "Cy"}, name=known_name) == "Cy"
    assert _name(ACCOUNT, {}, name=known_name) == "Acme Ltd"
