"""``whatsapp_source`` reading attachments: the window, where the text goes, the outcome
stored so nothing is fetched twice, what is tried again, the budget, and forgetting.

The walker runs against the in-memory WAHA with a fixed clock and a reader that stands in
for the loaders (no model is called).
"""

import json

import pytest

from cognee.tasks.ingestion.connectors.whatsapp import (
    WahaSessionError,
    WahaUnavailableError,
    _iter_rows,
)
from cognee.tasks.ingestion.connectors.whatsapp_media import (
    FILES_ROUTE,
    MESSAGE_ROUTE,
    NotNow,
    Unreadable,
)
from cognee.tests.unit.tasks.connectors.fake_waha import (
    ACCOUNT,
    ANA,
    SESSION,
    FakeStaging,
    FakeWaha,
)

NOW = 1_796_000_000  # 2026-11-30 00:53:20 UTC
HOUR = 3600
DAY_ID = f"{ANA}:day:2026-11-29"


def at(hours_ago: float) -> int:
    return int(NOW - hours_ago * HOUR)


class Reader:
    """Stands in for the loaders: text per kind, or what to raise."""

    def __init__(self, *, missing=None, raises=None, on_read=None):
        self.missing_counter = missing
        self.raises = raises
        self.on_read = on_read
        self.read_calls = []
        self.texts = {
            "image": "A tan dog stands on its hind legs.",
            "audio": "1 2 3 4, 1 2 3 4.",
            "video": "Middle frame (00:00:04): a dog in a kitchen.",
            "file": "Consultation notes, page one.",
        }

    def missing(self, media, extension):
        return self.missing_counter

    def read(self, path, media):
        self.read_calls.append((media["kind"], path.rsplit(".", 1)[1]))
        if self.on_read:
            self.on_read()
        if self.raises:
            raise self.raises
        return self.texts[media["kind"]]


def stats() -> dict[str, int]:
    keys = ("scanned", "emitted", "skipped", "deleted", "moved", "failed", "requests")
    return dict.fromkeys(keys, 0)


def run(fake, state, staging, reader=None, **kwargs):
    counters = stats()
    sleeps = []
    rows = list(
        _iter_rows(
            fake,
            SESSION,
            ACCOUNT,
            state,
            counters,
            staging,
            media_reader=reader or Reader(),
            now=lambda: NOW,
            sleep=sleeps.append,
            **kwargs,
        )
    )
    staging.load(rows)
    counters["sleeps"] = len(sleeps)
    return rows, counters


def chat_with(*attachments):
    """A direct chat with one message per attachment: (key, mimetype, hours ago, name)."""
    fake = FakeWaha()
    fake.add_contact(ANA, name="Ana Lee")
    for key, mimetype, hours_ago, name in attachments:
        full_id = fake.send(ANA, key, at(hours_ago), "")
        fake.attach(full_id, mimetype, filename=name)
    return fake


def records(staging, row_id=DAY_ID):
    return {record["id"]: record for record in json.loads(staging.stored[row_id])}


# --- what is read, and where its text goes ---


def test_a_photo_voice_note_and_video_in_the_window_are_read_into_the_days_document():
    fake = chat_with(
        ("P1", "image/jpeg", 3, None),
        ("V1", "audio/ogg; codecs=opus", 2, None),
        ("C1", "video/mp4", 1, None),
    )
    reader, staging = Reader(), FakeStaging()
    rows, counters = run(fake, {}, staging, reader)
    assert [row["id"] for row in rows] == [DAY_ID]
    content = staging.content[DAY_ID]
    assert 'Ana Lee:\nAttached image, described: "A tan dog stands on its hind legs."' in content
    assert 'Attached audio, transcribed: "1 2 3 4, 1 2 3 4."' in content
    assert 'Attached video: "Middle frame (00:00:04): a dog in a kitchen."' in content
    # The voice note is saved as .ogg for the loader, not WAHA's .oga.
    assert sorted(reader.read_calls) == [("audio", "ogg"), ("image", "jpg"), ("video", "mp4")]
    assert counters["media_done"] == 3 and "media_pending" not in counters
    assert records(staging)["V1"]["media"]["state"] == "text"
    # One at a time: a wait before every download after the first.
    assert counters["sleeps"] == 2


def test_a_second_run_downloads_nothing_and_emits_nothing():
    fake = chat_with(("P1", "image/jpeg", 3, None))
    state, staging = {}, FakeStaging()
    run(fake, state, staging)
    fake.calls.clear()
    fake.downloads.clear()
    rows, counters = run(fake, state, staging)
    assert rows == [] and fake.downloads == [] and fake.requests(MESSAGE_ROUTE) == []
    assert counters["skipped"] == 1


def test_an_attachment_outside_the_window_is_only_named():
    fake = chat_with(("P1", "image/jpeg", 49, None))
    staging = FakeStaging()
    run(fake, {}, staging)
    assert f"{ANA}:day:2026-11-27" in staging.stored
    assert staging.content[f"{ANA}:day:2026-11-27"].endswith("Ana Lee:\nAttached: image")
    assert fake.downloads == []


def test_a_window_of_zero_reads_nothing():
    fake = chat_with(("P1", "image/jpeg", 1, None))
    run(fake, {}, FakeStaging(), media_max_age_hours=0)
    assert fake.downloads == [] and fake.requests(MESSAGE_ROUTE) == []


def test_raising_the_window_later_reads_older_attachments():
    fake = chat_with(("P1", "image/jpeg", 60, None))
    state, staging = {}, FakeStaging()
    run(fake, state, staging)
    assert fake.downloads == []
    rows, _ = run(fake, state, staging, media_max_age_hours=72)
    assert len(fake.downloads) == 1 and rows


def test_a_pdf_becomes_a_row_of_its_own_and_the_day_names_it():
    fake = chat_with(("D1", "application/pdf", 2, "Report.pdf"))
    staging = FakeStaging()
    rows, _ = run(fake, {}, staging)
    file_id = f"{ANA}:file:D1"
    assert [row["id"] for row in rows] == [DAY_ID, file_id]
    assert staging.content[DAY_ID].endswith("Ana Lee:\nAttached: Report.pdf")
    file_row = next(row for row in rows if row["id"] == file_id)
    assert file_row["title"] == "Report.pdf — Ana Lee, 2026-11-29"
    assert file_row["content"] == (
        "Report.pdf, sent by Ana Lee on 2026-11-29 22:53 UTC\n\nConsultation notes, page one."
    )
    assert file_row["cognee_node_set"] == [f"whatsapp:chat:{ANA}", "whatsapp:direct"]
    assert json.loads(file_row["messages"])[0]["media"]["state"] == "file"
    assert records(staging)["D1"]["media"] == {
        "kind": "file",
        "mimetype": "application/pdf",
        "name": "Report.pdf",
        "state": "file",
    }


def test_a_file_sent_in_a_group_names_a_sender_known_only_by_push_name():
    cy, team = "100000000000003@lid", "120363000000000001@g.us"
    fake = FakeWaha()
    fake.add_group(team, "Launch team")
    full_id = fake.send(team, "D1", at(2), "", sender=cy, push="Cy")
    fake.attach(full_id, "application/pdf", filename="Report.pdf")
    rows, _ = run(fake, {}, FakeStaging())
    file_row = next(row for row in rows if row["id"] == f"{team}:file:D1")
    assert file_row["title"] == "Report.pdf — Cy, 2026-11-29"
    assert file_row["content"].startswith(
        'WhatsApp group. Its members named it: "Launch team"\nReport.pdf, sent by Cy on '
    )
    assert file_row["cognee_node_set"] == [f"whatsapp:chat:{team}", "whatsapp:group"]


def test_a_day_stored_without_push_names_is_written_again_and_nothing_is_fetched_again():
    """What a row stored before the push name was kept costs: one more emit, no download."""
    fake = chat_with(("P1", "image/jpeg", 3, None))
    state, staging = {}, FakeStaging()
    run(fake, state, staging)
    assert len(fake.downloads) == 1 and "push" not in records(staging)["P1"]
    fake.messages[f"false_{ANA}_P1"]["_data"] = {"pushName": "ana_l", "message": {}}
    rows, counters = run(fake, state, staging)
    assert [row["id"] for row in rows] == [DAY_ID] and len(fake.downloads) == 1
    assert records(staging)["P1"]["push"] == "ana_l"
    assert records(staging)["P1"]["media"]["state"] == "text"
    assert "media_done" not in counters
    assert run(fake, state, staging)[0] == []


# --- what is stored, and what is tried again ---


def test_with_no_llm_nothing_is_downloaded_and_it_is_read_once_there_is_one():
    fake = chat_with(("P1", "image/jpeg", 1, None))
    state, staging = {}, FakeStaging()
    _, counters = run(fake, state, staging, Reader(missing="skipped_media_needs_llm"))
    assert fake.downloads == [] and counters["skipped_media_needs_llm"] == 1
    assert counters["media_pending"] == 1
    assert staging.content[DAY_ID].endswith("Attached: image")  # the text is not held back
    _rows, counters = run(fake, state, staging, Reader())
    assert len(fake.downloads) == 1 and counters["media_done"] == 1
    assert "described" in staging.content[DAY_ID]


def test_a_file_whatsapp_no_longer_has_is_gone_and_never_asked_for_again():
    fake = FakeWaha()
    full_id = fake.send(ANA, "P1", at(1), "")
    fake.attach(full_id, "image/jpeg", answer={"url": None, "error": {"message": "410 Gone"}})
    state, staging = {}, FakeStaging()
    run(fake, state, staging)
    assert records(staging)["P1"]["media"]["state"] == "gone"
    fake.calls.clear()
    run(fake, state, staging)
    assert fake.requests(MESSAGE_ROUTE) == []


def test_an_unreadable_file_is_stored_and_not_read_again():
    fake = chat_with(("D1", "application/pdf", 1, "locked.pdf"))
    state, staging = {}, FakeStaging()
    run(fake, state, staging, Reader(raises=Unreadable("locked")))
    assert records(staging)["D1"]["media"]["state"] == "unreadable"
    assert f"{ANA}:file:D1" not in staging.stored
    fake.downloads.clear()
    run(fake, state, staging)
    assert fake.downloads == []


@pytest.mark.parametrize(
    ("reader", "counter"),
    [
        (Reader(raises=NotNow("failed_media_conversion")), "failed_media_conversion"),
        (Reader(raises=NotNow("skipped_media_no_loader")), "skipped_media_no_loader"),
    ],
)
def test_a_failure_that_may_pass_is_tried_again_on_the_next_run(reader, counter):
    fake = chat_with(("P1", "image/jpeg", 1, None))
    state, staging = {}, FakeStaging()
    _, counters = run(fake, state, staging, reader)
    assert counters[counter] == 1 and counters["media_pending"] == 1
    assert "state" not in records(staging)["P1"]["media"]
    _, counters = run(fake, state, staging, Reader())
    assert counters["media_done"] == 1


def test_a_waha_outage_on_the_download_is_tried_again():
    fake = chat_with(("P1", "image/jpeg", 1, None))
    fake.fail(FILES_ROUTE, WahaUnavailableError(FILES_ROUTE, "http_503"))
    state, staging = {}, FakeStaging()
    _, counters = run(fake, state, staging)
    assert counters["failed_media_unavailable"] == 1 and counters["failed"] == 0
    fake.heal()
    _, counters = run(fake, state, staging)
    assert counters["media_done"] == 1


def test_an_edited_message_keeps_its_attachments_text():
    fake = chat_with(("P1", "image/jpeg", 1, None))
    state, staging = {}, FakeStaging()
    run(fake, state, staging)
    fake.edit(f"false_{ANA}_P1", "now with a caption")
    fake.downloads.clear()
    rows, _ = run(fake, state, staging)
    assert fake.downloads == [] and rows
    assert staging.content[DAY_ID].endswith(
        'Ana Lee: "now with a caption"\n'
        'Attached image, described: "A tan dog stands on its hind legs."'
    )


# --- the budget and cuts ---


class Clock:
    """Monotonic time the test moves by hand."""

    def __init__(self):
        self.time = 0.0

    def __call__(self) -> float:
        return self.time


def test_a_spent_budget_leaves_the_rest_to_read_later_and_stores_the_text():
    fake = chat_with(("P1", "image/jpeg", 3, None), ("P2", "image/jpeg", 2, None))
    state, staging, clock = {}, FakeStaging(), Clock()

    def slow_read():  # the first conversion uses up the run's budget
        clock.time += 1000

    reader = Reader(on_read=slow_read)
    _, counters = run(fake, state, staging, reader, max_seconds=600, clock=clock)
    assert counters["failed"] == 0  # a spent budget is not a failed run
    assert counters["media_done"] == 1 and counters["media_pending"] == 1
    states = [r["media"].get("state") for r in records(staging).values()]
    assert sorted(states, key=str) == [None, "text"]  # the day is stored as it stands
    _, counters = run(fake, state, staging)
    assert all(r["media"].get("state") == "text" for r in records(staging).values())


def test_a_cut_walk_stores_the_held_days_without_reading_them():
    """Pages of two messages: a text-only newer day is stored, the day with the photo is
    held, then WAHA fails; the held day is stored as it stands."""
    fake = chat_with(("P1", "image/jpeg", 1, None))
    fake.send(ANA, "T0", at(0.5), "the next day already")
    fake.send(ANA, "T1", at(30), "an older message")
    messages = "/api/{session}/chats/all/messages"
    fake.fail(messages, WahaUnavailableError(messages, "http_503"), after=2)
    state, staging = {}, FakeStaging()
    _, counters = run(fake, state, staging, page_size=2)
    assert counters["failed_unavailable"] == 1
    assert fake.downloads == [] and DAY_ID in staging.stored
    assert "state" not in records(staging)["P1"]["media"]


def test_a_session_lost_while_reading_stores_every_held_day_and_cuts_the_run():
    fake = chat_with(("P1", "image/jpeg", 3, None), ("P2", "image/jpeg", 2, None))
    fake.fail(MESSAGE_ROUTE, WahaSessionError(MESSAGE_ROUTE, "session_not_working"))
    state, staging = {}, FakeStaging()
    _rows, counters = run(fake, state, staging)
    assert counters["failed_session"] == 1 and DAY_ID in staging.stored
    assert fake.downloads == []


# --- forgetting ---


def test_a_forgotten_message_takes_its_files_row_with_it():
    fake = chat_with(("D1", "application/pdf", 2, "Report.pdf"))
    state, staging = {}, FakeStaging()
    run(fake, state, staging)
    assert f"{ANA}:file:D1" in staging.stored
    fake.revoke(f"false_{ANA}_D1")
    rows, _ = run(fake, state, staging, excluded_messages={ANA: ["D1"]}, changed_chats={ANA})
    assert {"id": f"{ANA}:file:D1", "_deleted": True} in rows
    assert staging.stored == {}


def test_an_excluded_chat_takes_its_file_rows_with_it():
    fake = chat_with(("D1", "application/pdf", 2, "Report.pdf"))
    state, staging = {}, FakeStaging()
    run(fake, state, staging)
    _rows, counters = run(fake, state, staging, excluded_chats={ANA})
    assert staging.stored == {} and counters["deleted"] == 2
