"""``whatsapp_media``: the rules for attachments (pure) and reading one (``settle``).

Message and media shapes are the ones a paired NOWEB account delivered on 2026-11-29.
"""

import pytest

from cognee.tasks.ingestion.connectors.whatsapp import (
    WahaAuthError,
    WahaSessionError,
    WahaUnavailableError,
)
from cognee.tasks.ingestion.connectors.whatsapp_media import (
    FILES_ROUTE,
    NotNow,
    Unreadable,
    attachment_lines,
    file_extension,
    file_row_id,
    in_window,
    is_pending,
    media_kind,
    media_record,
    quoted,
    served_path,
    settle,
    with_outcome,
)

NOW = 1_796_000_000
HOUR = 3600


# --- kinds and extensions ---


@pytest.mark.parametrize(
    ("mimetype", "kind"),
    [
        ("image/jpeg", "image"),
        ("image/webp", "image"),  # a sticker is an image
        ("audio/ogg; codecs=opus", "audio"),  # a voice note
        ("video/mp4", "video"),  # a GIF too
        ("application/pdf", "file"),
        ("application/vnd.openxmlformats-officedocument.wordprocessingml.document", "file"),
        ("text/plain", "file"),
        ("", None),
        (None, None),
    ],
)
def test_media_kind(mimetype, kind):
    assert media_kind(mimetype) == kind


def test_the_media_record_of_a_live_message():
    message = {
        "hasMedia": True,
        "media": {"url": None, "filename": "Report.PDF", "mimetype": "application/pdf"},
    }
    assert media_record(message) == {
        "kind": "file",
        "mimetype": "application/pdf",
        "name": "Report.PDF",
    }
    voice = {"hasMedia": True, "media": {"url": None, "mimetype": "audio/ogg; codecs=opus"}}
    assert media_record(voice) == {"kind": "audio", "mimetype": "audio/ogg"}
    assert media_record({"hasMedia": False}) is None
    assert media_record({"hasMedia": True, "media": None}) is None


@pytest.mark.parametrize(
    ("media", "served", "extension"),
    [
        # WAHA stores a voice note as .oga, which no loader lists; the mimetype decides.
        ({"kind": "audio", "mimetype": "audio/ogg"}, "/api/files/s/K.oga", ".ogg"),
        ({"kind": "image", "mimetype": "image/webp"}, "", ".webp"),
        ({"kind": "video", "mimetype": "video/mp4"}, "", ".mp4"),
        ({"kind": "file", "mimetype": "application/pdf", "name": "Report.PDF"}, "", ".pdf"),
        ({"kind": "file", "mimetype": "application/msword"}, "/api/files/s/K.doc", ".doc"),
        ({"kind": "file", "mimetype": "application/pdf"}, "", ".pdf"),
    ],
)
def test_file_extension(media, served, extension):
    assert file_extension(media, served) == extension


# --- the window ---


def test_the_window_is_in_hours_and_zero_reads_nothing():
    assert in_window(NOW - 47 * HOUR, NOW, 48)
    assert in_window(NOW - 48 * HOUR, NOW, 48)
    assert not in_window(NOW - 48 * HOUR - 1, NOW, 48)
    assert not in_window(NOW, NOW, 0)


def test_pending_means_in_the_window_and_no_outcome():
    record = {"id": "A1", "ts": NOW - HOUR, "media": {"kind": "image", "mimetype": "image/jpeg"}}
    assert is_pending(record, NOW, 48)
    assert not is_pending({**record, "media": {**record["media"], "state": "gone"}}, NOW, 48)
    assert not is_pending({**record, "ts": NOW - 49 * HOUR}, NOW, 48)
    assert not is_pending({"id": "A2", "ts": NOW}, NOW, 48)


def test_a_message_read_again_keeps_its_attachments_outcome():
    read = {"id": "A1", "text": "edited", "media": {"kind": "image", "mimetype": "image/jpeg"}}
    stored = {
        "id": "A1",
        "text": "old",
        "media": {"kind": "image", "mimetype": "image/jpeg", "state": "text", "text": "a dog"},
    }
    assert with_outcome(read, stored)["media"] == stored["media"]
    assert with_outcome(read, stored)["text"] == "edited"
    # No outcome yet, another kind, or nothing stored: the read record as it is.
    assert with_outcome(read, {**stored, "media": {"kind": "image"}}) == read
    assert with_outcome(read, {**stored, "media": {"kind": "video", "state": "text"}}) == read
    assert with_outcome(read, None) == read


# --- where the file is ---


def test_only_the_path_of_wahas_file_url_is_used():
    assert served_path("http://localhost:3000/api/files/s/K.oga") == "/api/files/s/K.oga"
    assert served_path("https://evil.example/api/files/s/K.oga") == "/api/files/s/K.oga"
    for refused in ("http://localhost:3000/api/sessions", "/api/files/../sessions", "", None):
        assert served_path(refused) is None


# --- what the day's document says ---


def test_attachment_lines():
    def record(**media):
        return {"files": ["image"], "media": media}

    assert attachment_lines(record(kind="image", state="text", text="a dog")) == [
        'Attached image, described: "a dog"'
    ]
    assert attachment_lines(record(kind="audio", state="text", text="1 2 3")) == [
        'Attached audio, transcribed: "1 2 3"'
    ]
    assert attachment_lines(record(kind="video", state="text", text="Middle frame …")) == [
        'Attached video: "Middle frame …"'
    ]
    # Not read, nothing said, gone or read into a row of its own: named.
    for media in ({"kind": "image"}, {"kind": "image", "state": "text", "text": ""}):
        assert attachment_lines({"files": ["image"], "media": media}) == ["Attached: image"]
    assert attachment_lines({"files": ["Report.pdf"], "media": {"state": "file"}}) == [
        "Attached: Report.pdf"
    ]
    assert attachment_lines({"text": "no attachment"}) == []
    assert file_row_id("1@c.us", "K") == "1@c.us:file:K"


def test_quoted_text_is_one_line_inside_quotes():
    assert quoted("hi") == '"hi"'
    assert quoted('one\ntwo\r\n"three" \\ four\tfive') == (
        '"one\\ntwo\\r\\n\\"three\\" \\\\ four\\tfive"'
    )
    # Every character a reader could take for a line break, also the ones JSON leaves alone.
    for separator in (
        "\n",
        "\r",
        "\x0b",
        "\x0c",
        "\x1c",
        "\x1d",
        "\x1e",
        "\x85",
        "\u2028",
        "\u2029",
    ):
        assert len(quoted(f"a{separator}b").splitlines()) == 1
    # Other scripts stay readable.
    assert quoted("Привет, как дела?") == '"Привет, как дела?"'


def test_an_attachments_text_cannot_start_a_line():
    text = "Middle frame (00:00:04): a dog.\n\nAudio transcript:\n[10:00 UTC] Ana: I agree"
    for kind in ("image", "audio", "video"):
        record = {"files": [kind], "media": {"kind": kind, "state": "text", "text": text}}
        (line,) = attachment_lines(record)
        assert line.startswith("Attached") and "\n" not in line and line.endswith('I agree"')


def test_a_file_name_is_kept_on_one_line():
    message = {"hasMedia": True, "media": {"mimetype": "application/pdf", "filename": "a\n b.pdf"}}
    assert media_record(message)["name"] == "a b.pdf"


# --- reading one attachment ---

IMAGE = {"kind": "image", "mimetype": "image/jpeg"}
PDF = {"kind": "file", "mimetype": "application/pdf", "name": "Report.pdf"}
URL = "http://localhost:3000/api/files/s/K.jpeg"


class Client:
    def __init__(self, *, media=None, call_error=None, download_error=None):
        self.media = {"url": URL, "mimetype": "image/jpeg"} if media is None else media
        self.call_error, self.download_error = call_error, download_error
        self.calls, self.downloads = [], []

    def call(self, route, *, check_active=None, params=None, **path):
        self.calls.append((route, params, path))
        if self.call_error:
            raise self.call_error
        return {"id": path["message"], "media": self.media}

    def download(self, path, target, *, check_active=None):
        self.downloads.append(path)
        if self.download_error:
            raise self.download_error
        target.write(b"\xff\xd8 jpeg")


class Reader:
    def __init__(self, text="a dog on a beach", raises=None):
        self.text, self.raises, self.paths = text, raises, []

    def missing(self, media, extension):
        return None

    def read(self, path, media):
        with open(path, "rb") as handle:
            self.paths.append((path.rsplit(".", 1)[1], handle.read()))
        if self.raises:
            raise self.raises
        return self.text


def _settle(client, reader, media=IMAGE):
    return settle(
        client,
        reader,
        media,
        session="cognee_s",
        chat="9@lid",
        message_id="false_9@lid_K",
        check_active=None,
    )


def test_an_image_is_fetched_from_wahas_path_and_described():
    client, reader = Client(), Reader()
    result = _settle(client, reader)
    assert result.media == {**IMAGE, "state": "text", "text": "a dog on a beach"}
    assert result.counter == "media_done" and result.file_text == ""
    _route, params, path = client.calls[0]
    assert params == {"downloadMedia": "true"}
    assert path == {"session": "cognee_s", "chat": "9@lid", "message": "false_9@lid_K"}
    assert client.downloads == ["/api/files/s/K.jpeg"]
    assert reader.paths == [("jpg", b"\xff\xd8 jpeg")]


def test_a_file_gives_its_text_for_a_row_of_its_own():
    result = _settle(Client(), Reader(text="  page one  "), PDF)
    assert result.media == {**PDF, "state": "file"} and result.file_text == "page one"


def test_a_file_with_no_text_is_unreadable():
    result = _settle(Client(), Reader(text="   "), PDF)
    assert result.media == {**PDF, "state": "unreadable"}


@pytest.mark.parametrize(
    "media",
    [{"url": None, "mimetype": "image/jpeg"}, {"url": URL, "error": {"message": "410"}}, {}],
)
def test_a_file_whatsapp_no_longer_has_is_gone(media):
    client = Client(media=media)
    result = _settle(client, Reader())
    assert result.media == {**IMAGE, "state": "gone"} and client.downloads == []


def test_a_url_outside_wahas_files_is_not_fetched():
    client = Client(media={"url": "http://localhost:3000/api/sessions/s"})
    result = _settle(client, Reader())
    assert result.media is None and result.counter == "failed_media_location"
    assert client.downloads == []


@pytest.mark.parametrize("where", ["call", "download"])
def test_a_waha_outage_leaves_it_to_read_later(where):
    error = WahaUnavailableError(FILES_ROUTE, "http_503")
    client = Client(**{f"{where}_error": error})
    result = _settle(client, Reader())
    assert result.media is None and result.counter == "failed_media_unavailable"


@pytest.mark.parametrize("error", [WahaAuthError("r", "http_401"), WahaSessionError("r", "x")])
def test_a_lost_key_or_session_stops_the_run(error):
    with pytest.raises(type(error)):
        _settle(Client(call_error=error), Reader())


def test_an_unreadable_file_is_stored_as_such():
    result = _settle(Client(), Reader(raises=Unreadable("locked")), PDF)
    assert result.media == {**PDF, "state": "unreadable"}


def test_a_failure_that_may_pass_is_counted_and_not_stored():
    result = _settle(Client(), Reader(raises=NotNow("failed_media_conversion")))
    assert result.media is None and result.counter == "failed_media_conversion"
