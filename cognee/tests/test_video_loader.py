import hashlib
import json
import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from cognee.infrastructure.loaders.core.video_loader import (
    VideoLoader,
    _build_timestamped_text,
    _format_timestamp,
)

FIXTURE_PATH = os.path.join(os.path.dirname(__file__), "test_data", "sample_video.mp4")

# A verbose-transcription payload as litellm returns it: segments carrying
# start times and text. Object- and dict-shaped segments are both exercised.
SEGMENTS = [
    {"start": 0.0, "end": 3.0, "text": " Welcome to the demo."},
    {"start": 3.0, "end": 7.5, "text": " This part covers setup."},
    {"start": 83.0, "end": 88.0, "text": " And this wraps up."},
]
EXPECTED_TRANSCRIPT = (
    "[00:00:00] Welcome to the demo.\n"
    "[00:00:03] This part covers setup.\n"
    "[00:01:23] And this wraps up."
)


class _FakePayload:
    def __init__(self, segments):
        self.segments = segments


class _FakeTranscript:
    def __init__(self, text, segments=None):
        self.text = text
        self.payload = _FakePayload(segments) if segments is not None else object()


class _RemoveSpy:
    """Context manager recording paths passed to os.remove while still deleting them."""

    def __init__(self):
        self.paths = []

    def __enter__(self):
        real_remove = os.remove

        def _record(path):
            self.paths.append(path)
            real_remove(path)

        self._patcher = patch(
            "cognee.infrastructure.loaders.core.video_loader.os.remove", side_effect=_record
        )
        self._patcher.start()
        return self

    def __exit__(self, *exc):
        self._patcher.stop()
        return False


@pytest.fixture
def loader():
    return VideoLoader()


# ---------------------------------------------------------------------------
# can_handle
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "extension, mime_type, expected",
    [
        ("mp4", "video/mp4", True),
        ("m4v", "video/x-m4v", True),
        ("mov", "video/quicktime", True),
        ("webm", "video/webm", True),
        ("mkv", "video/x-matroska", True),
        ("avi", "video/x-msvideo", True),
        # Audio must not be captured by the video loader.
        ("mp3", "audio/mpeg", False),
        # Extension right, MIME wrong (and vice versa) must not match.
        ("mp4", "text/plain", False),
        ("txt", "video/mp4", False),
    ],
)
def test_can_handle(loader, extension, mime_type, expected):
    assert loader.can_handle(extension, mime_type) == expected


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def test_format_timestamp():
    assert _format_timestamp(0) == "00:00:00"
    assert _format_timestamp(83) == "00:01:23"
    assert _format_timestamp(3661.9) == "01:01:01"


def test_build_timestamped_text_dicts():
    assert _build_timestamped_text(SEGMENTS) == EXPECTED_TRANSCRIPT


def test_build_timestamped_text_objects():
    class Seg:
        def __init__(self, start, text):
            self.start = start
            self.text = text

    segments = [Seg(0.0, " Hello"), Seg(5.0, " World")]
    assert _build_timestamped_text(segments) == "[00:00:00] Hello\n[00:00:05] World"


def test_build_timestamped_text_skips_blank_segments():
    assert _build_timestamped_text([{"start": 1.0, "text": "   "}]) == ""


# ---------------------------------------------------------------------------
# load()
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@patch("cognee.infrastructure.loaders.core.video_loader.get_file_storage")
@patch("cognee.infrastructure.loaders.core.video_loader.get_storage_config")
@patch(
    "cognee.infrastructure.loaders.core.video_loader.LLMGateway.create_transcript",
    new_callable=AsyncMock,
)
@patch.object(VideoLoader, "_extract_audio", new_callable=AsyncMock)
@patch("cognee.infrastructure.loaders.core.video_loader._resolve_ffmpeg")
@patch(
    "cognee.infrastructure.loaders.core.video_loader.get_file_metadata",
    new_callable=AsyncMock,
)
async def test_load_persists_timestamped_transcript(
    mock_metadata,
    mock_ffmpeg,
    mock_extract,
    mock_transcript,
    mock_storage_config,
    mock_get_storage,
    loader,
):
    """ffmpeg present: extract audio, transcribe with segments, store transcript."""
    mock_metadata.return_value = {"content_hash": "hash123", "extension": "mp4"}
    mock_ffmpeg.return_value = "/usr/bin/ffmpeg"
    mock_extract.return_value = "/tmp/extracted.wav"
    mock_transcript.return_value = _FakeTranscript("plain", segments=SEGMENTS)

    mock_storage_config.return_value = {"data_root_directory": "/fake/root"}
    storage_instance = MagicMock()
    storage_instance.store = AsyncMock(return_value="/fake/root/text_hash123.txt")
    mock_get_storage.return_value = storage_instance

    with patch("cognee.infrastructure.loaders.core.video_loader.os.remove"):
        result = await loader.load(FIXTURE_PATH)

    assert result.file_path == "/fake/root/text_hash123.txt"
    # The loader describes the text it wrote so ingestion need not read it back.
    assert (
        result.file_metadata["content_hash"]
        == hashlib.md5(EXPECTED_TRANSCRIPT.encode("utf-8")).hexdigest()
    )
    mock_extract.assert_awaited_once()
    storage_instance.store.assert_awaited_once_with("text_hash123.txt", EXPECTED_TRANSCRIPT)


@pytest.mark.asyncio
@patch(
    "cognee.infrastructure.loaders.core.video_loader.LLMGateway.create_transcript",
    new_callable=AsyncMock,
)
@patch.object(VideoLoader, "_extract_audio", new_callable=AsyncMock)
@patch("cognee.infrastructure.loaders.core.video_loader._resolve_ffmpeg")
@patch(
    "cognee.infrastructure.loaders.core.video_loader.get_file_metadata",
    new_callable=AsyncMock,
)
async def test_load_persist_false_returns_text(
    mock_metadata, mock_ffmpeg, mock_extract, mock_transcript, loader
):
    """persist=False returns the raw timestamped transcript instead of a path."""
    mock_metadata.return_value = {"content_hash": "hash123", "extension": "mp4"}
    mock_ffmpeg.return_value = "/usr/bin/ffmpeg"
    mock_extract.return_value = "/tmp/extracted.wav"
    mock_transcript.return_value = _FakeTranscript("plain", segments=SEGMENTS)

    with patch("cognee.infrastructure.loaders.core.video_loader.os.remove"):
        result = await loader.load(FIXTURE_PATH, persist=False)

    assert result == EXPECTED_TRANSCRIPT


@pytest.mark.asyncio
@patch(
    "cognee.infrastructure.loaders.core.video_loader.LLMGateway.create_transcript",
    new_callable=AsyncMock,
)
@patch.object(VideoLoader, "_extract_audio", new_callable=AsyncMock)
@patch("cognee.infrastructure.loaders.core.video_loader._resolve_ffmpeg")
@patch(
    "cognee.infrastructure.loaders.core.video_loader.get_file_metadata",
    new_callable=AsyncMock,
)
async def test_load_without_ffmpeg_transcribes_mp4_directly(
    mock_metadata, mock_ffmpeg, mock_extract, mock_transcript, loader
):
    """No ffmpeg: mp4 goes straight to transcription, no extraction attempted."""
    mock_metadata.return_value = {"content_hash": "hash123", "extension": "mp4"}
    mock_ffmpeg.return_value = None
    mock_transcript.return_value = _FakeTranscript("plain", segments=SEGMENTS)

    result = await loader.load(FIXTURE_PATH, persist=False)

    assert result == EXPECTED_TRANSCRIPT
    mock_extract.assert_not_awaited()
    # The original container path is what gets transcribed.
    assert mock_transcript.call_args.args[0] == FIXTURE_PATH


@pytest.mark.asyncio
@pytest.mark.parametrize("extension", ["mov", "mkv", "avi", "m4v"])
@patch("cognee.infrastructure.loaders.core.video_loader._resolve_ffmpeg")
@patch(
    "cognee.infrastructure.loaders.core.video_loader.get_file_metadata",
    new_callable=AsyncMock,
)
async def test_load_without_ffmpeg_rejects_non_direct_containers(
    mock_metadata, mock_ffmpeg, loader, extension
):
    """No ffmpeg: every container outside {mp4, webm} raises an actionable error."""
    mock_metadata.return_value = {"content_hash": "hash123", "extension": extension}
    mock_ffmpeg.return_value = None

    with pytest.raises(RuntimeError, match="ffmpeg"):
        await loader.load(FIXTURE_PATH, persist=False)


@pytest.mark.asyncio
@patch(
    "cognee.infrastructure.loaders.core.video_loader.LLMGateway.create_transcript",
    new_callable=AsyncMock,
)
@patch.object(VideoLoader, "_extract_audio", new_callable=AsyncMock)
@patch("cognee.infrastructure.loaders.core.video_loader._resolve_ffmpeg")
@patch(
    "cognee.infrastructure.loaders.core.video_loader.get_file_metadata",
    new_callable=AsyncMock,
)
async def test_load_falls_back_to_plain_transcript(
    mock_metadata, mock_ffmpeg, mock_extract, mock_transcript, loader
):
    """When segmented transcription is unsupported, fall back to plain text."""
    mock_metadata.return_value = {"content_hash": "hash123", "extension": "mp4"}
    mock_ffmpeg.return_value = "/usr/bin/ffmpeg"
    mock_extract.return_value = "/tmp/extracted.wav"
    # First (verbose) call raises; second (plain) call returns text without segments.
    mock_transcript.side_effect = [
        RuntimeError("verbose_json not supported"),
        _FakeTranscript("plain transcript text"),
    ]

    with patch("cognee.infrastructure.loaders.core.video_loader.os.remove"):
        result = await loader.load(FIXTURE_PATH, persist=False)

    assert result == "plain transcript text"
    assert mock_transcript.await_count == 2


@pytest.mark.asyncio
async def test_load_missing_file_raises(loader):
    with pytest.raises(FileNotFoundError):
        await loader.load("/nonexistent/video.mp4")


# ---------------------------------------------------------------------------
# _transcribe fall-through
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@patch(
    "cognee.infrastructure.loaders.core.video_loader.LLMGateway.create_transcript",
    new_callable=AsyncMock,
)
async def test_transcribe_returns_plain_text_when_no_segments(mock_transcript, loader):
    """Verbose succeeds but yields no segments -> return the plain transcript text."""
    mock_transcript.return_value = _FakeTranscript("plain text only", segments=None)

    result = await loader._transcribe("/tmp/audio.wav")

    assert result == "plain text only"
    # No redundant second call when the verbose attempt itself succeeded.
    assert mock_transcript.await_count == 1


@pytest.mark.asyncio
@patch(
    "cognee.infrastructure.loaders.core.video_loader.LLMGateway.create_transcript",
    new_callable=AsyncMock,
)
async def test_transcribe_returns_plain_text_when_segments_blank(mock_transcript, loader):
    """All-blank segments must not clobber an otherwise-usable plain transcript."""
    blank_segments = [{"start": 0.0, "text": "   "}, {"start": 1.0, "text": ""}]
    mock_transcript.return_value = _FakeTranscript("full plain transcript", segments=blank_segments)

    result = await loader._transcribe("/tmp/audio.wav")

    assert result == "full plain transcript"


@pytest.mark.asyncio
@patch(
    "cognee.infrastructure.loaders.core.video_loader.LLMGateway.create_transcript",
    new_callable=AsyncMock,
)
async def test_transcribe_empty_when_nothing_transcribed(mock_transcript, loader):
    """No segments and no text -> empty string, not an error."""
    mock_transcript.return_value = _FakeTranscript("", segments=None)

    assert await loader._transcribe("/tmp/audio.wav") == ""


# ---------------------------------------------------------------------------
# _extract_audio failure handling (real method, mocked subprocess)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@patch("cognee.infrastructure.loaders.core.video_loader.subprocess.run")
async def test_extract_audio_nonzero_exit_raises_and_cleans_up(mock_run, loader):
    """A non-zero ffmpeg exit raises with stderr and removes the temp WAV."""
    mock_run.return_value = MagicMock(returncode=1, stderr=b"Invalid data found")

    with (
        _RemoveSpy() as removed,
        pytest.raises(RuntimeError, match="ffmpeg failed to extract audio"),
    ):
        await loader._extract_audio("/usr/bin/ffmpeg", "/videos/clip.mkv")

    assert removed.paths and removed.paths[0].endswith(".wav")
    assert not os.path.exists(removed.paths[0])


@pytest.mark.asyncio
@patch(
    "cognee.infrastructure.loaders.core.video_loader.subprocess.run",
    side_effect=OSError("ffmpeg is not executable"),
)
async def test_extract_audio_invocation_error_cleans_up(mock_run, loader):
    """If the ffmpeg invocation itself raises, the temp WAV is still removed."""
    with _RemoveSpy() as removed, pytest.raises(OSError):
        await loader._extract_audio("/usr/bin/ffmpeg", "/videos/clip.mkv")

    assert removed.paths and not os.path.exists(removed.paths[0])


# ---------------------------------------------------------------------------
# describe_frame: the middle frame described and the audio track transcribed
# ---------------------------------------------------------------------------

from cognee.infrastructure.loaders.core import video_loader as video_module  # noqa: E402
from cognee.infrastructure.loaders.core.video_loader import (  # noqa: E402
    VideoProbe,
    parse_probe,
)
from cognee.infrastructure.loaders.exceptions import UnreadableFileContentError  # noqa: E402

_METADATA = {"content_hash": "hash123", "extension": "mp4"}


def _probe_json(duration="15.0", kinds=("video", "audio")):
    streams = [{"codec_type": kind} for kind in kinds]
    return json.dumps({"streams": streams, "format": {"duration": duration}})


def test_parse_probe_reads_the_length_and_the_streams():
    assert parse_probe(_probe_json(), "v.mp4") == VideoProbe(15.0, True, True)
    assert parse_probe(_probe_json(kinds=("video",)), "v.mp4") == VideoProbe(15.0, True, False)
    assert parse_probe(_probe_json(kinds=("audio",)), "v.mp4") == VideoProbe(15.0, False, True)


@pytest.mark.parametrize(
    "output",
    [
        "",
        "not json",
        _probe_json(kinds=()),
        '{"streams": [{"codec_type": "video"}], "format": {}}',
        _probe_json(duration="0"),
        _probe_json(duration="N/A"),
    ],
)
def test_parse_probe_refuses_what_is_not_a_readable_video(output):
    with pytest.raises(UnreadableFileContentError):
        parse_probe(output, "v.mp4")


class _Tools:
    """Patches for one describe_frame load: the two programs, the probe, the frame, the
    image description and the transcript."""

    def __init__(self, probe, *, description="A dog runs on a beach.", transcript=None):
        self.probe = probe
        self.description = description
        self.transcript = transcript or _FakeTranscript("Hello there.", segments=None)
        self.frames = []

    def __enter__(self):
        frames = self.frames

        async def extract_frame(_self, ffmpeg, path, seconds):
            frames.append(seconds)
            fd, frame = video_module.tempfile.mkstemp(suffix=".jpg")
            os.write(fd, b"jpeg")
            os.close(fd)
            self.frame_path = frame
            return frame

        self._patches = [
            patch.object(video_module, "_resolve_ffmpeg", return_value="/usr/bin/ffmpeg"),
            patch.object(video_module, "_resolve_ffprobe", return_value="/usr/bin/ffprobe"),
            patch.object(VideoLoader, "_probe", new=AsyncMock(return_value=self.probe)),
            patch.object(VideoLoader, "_extract_frame", new=extract_frame),
            patch.object(VideoLoader, "_extract_audio", new=AsyncMock(return_value="/tmp/x.wav")),
            patch.object(video_module, "get_file_metadata", new=AsyncMock(return_value=_METADATA)),
            patch(
                "cognee.infrastructure.loaders.core.image_loader.ImageLoader.load",
                new=AsyncMock(return_value=self.description),
            ),
            patch.object(
                video_module.LLMGateway,
                "create_transcript",
                new=AsyncMock(return_value=self.transcript),
            ),
        ]
        self.mocks = [p.start() for p in self._patches]
        return self

    def __exit__(self, *exc):
        for p in self._patches:
            p.stop()
        return False

    @property
    def image_load(self):
        return self.mocks[6]

    @property
    def transcribe(self):
        return self.mocks[7]


@pytest.mark.asyncio
async def test_describe_frame_gives_the_middle_frame_then_the_transcript(loader):
    with _Tools(VideoProbe(15.0, True, True)) as tools:
        text = await loader.load(FIXTURE_PATH, persist=False, describe_frame=True)
    assert text == (
        "Middle frame (00:00:07): A dog runs on a beach.\n\nAudio transcript:\nHello there."
    )
    assert tools.frames == [7.5]
    tools.image_load.assert_awaited_once()
    assert tools.image_load.await_args.kwargs == {"persist": False}
    assert not os.path.exists(tools.frame_path)  # the temporary frame is removed


@pytest.mark.asyncio
async def test_a_clip_without_sound_gives_its_frame_alone(loader):
    """A WhatsApp GIF is an mp4 with no audio stream: the plain loader raises on it."""
    with _Tools(VideoProbe(8.5, True, False)) as tools:
        text = await loader.load(FIXTURE_PATH, persist=False, describe_frame=True)
    assert text == "Middle frame (00:00:04): A dog runs on a beach."
    tools.transcribe.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_file_with_only_sound_gives_its_transcript_alone(loader):
    with _Tools(VideoProbe(30.0, False, True)) as tools:
        text = await loader.load(FIXTURE_PATH, persist=False, describe_frame=True)
    assert text == "Audio transcript:\nHello there."
    tools.image_load.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_part_with_no_text_is_left_out(loader):
    silent = _FakeTranscript("", segments=None)
    with _Tools(VideoProbe(4.0, True, True), transcript=silent):
        text = await loader.load(FIXTURE_PATH, persist=False, describe_frame=True)
    assert text == "Middle frame (00:00:02): A dog runs on a beach."


@pytest.mark.asyncio
async def test_the_frame_is_removed_when_describing_it_fails(loader):
    with _Tools(VideoProbe(15.0, True, True)) as tools:
        tools.image_load.side_effect = RuntimeError("vision model failed")
        with pytest.raises(RuntimeError, match="vision model failed"):
            await loader.load(FIXTURE_PATH, persist=False, describe_frame=True)
        assert not os.path.exists(tools.frame_path)


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", ["_resolve_ffmpeg", "_resolve_ffprobe"])
async def test_describe_frame_needs_ffmpeg_and_ffprobe(loader, missing):
    with (
        _Tools(VideoProbe(15.0, True, True)),
        patch.object(video_module, missing, return_value=None),
        pytest.raises(RuntimeError, match="needs ffmpeg and ffprobe"),
    ):
        await loader.load(FIXTURE_PATH, persist=False, describe_frame=True)


@pytest.mark.asyncio
async def test_without_the_option_nothing_is_probed_or_described(loader):
    """Off by default: the plain transcript, as before."""
    with _Tools(VideoProbe(15.0, True, True)) as tools:
        tools.transcribe.return_value = _FakeTranscript("plain", segments=SEGMENTS)
        with patch("cognee.infrastructure.loaders.core.video_loader.os.remove"):
            text = await loader.load(FIXTURE_PATH, persist=False)
    assert text == EXPECTED_TRANSCRIPT
    tools.mocks[2].assert_not_awaited()  # _probe
    tools.image_load.assert_not_awaited()


@pytest.mark.asyncio
@patch("cognee.infrastructure.loaders.core.video_loader.subprocess.run")
async def test_a_probe_that_fails_is_an_unreadable_file(mock_run, loader):
    mock_run.return_value = MagicMock(returncode=1, stdout=b"", stderr=b"moov atom not found")
    with pytest.raises(UnreadableFileContentError):
        await loader._probe("/usr/bin/ffprobe", "/videos/broken.mp4")


@pytest.mark.asyncio
@patch("cognee.infrastructure.loaders.core.video_loader.subprocess.run")
async def test_a_frame_ffmpeg_cannot_write_raises_and_cleans_up(mock_run, loader):
    mock_run.return_value = MagicMock(returncode=1, stderr=b"Invalid data found")
    with (
        _RemoveSpy() as removed,
        pytest.raises(RuntimeError, match="failed to extract a frame"),
    ):
        await loader._extract_frame("/usr/bin/ffmpeg", "/videos/clip.mp4", 2.0)
    assert removed.paths and removed.paths[0].endswith(".jpg")
    assert not os.path.exists(removed.paths[0])


_NEEDS_TOOLS = pytest.mark.skipif(
    not (video_module._resolve_ffmpeg() and video_module._resolve_ffprobe()),
    reason="needs ffmpeg and ffprobe",
)


def _make_clip(path, *, with_audio):
    """A one-second test clip made by ffmpeg itself, with or without a sound track."""
    import subprocess

    command = [video_module._resolve_ffmpeg(), "-v", "error", "-y", "-f", "lavfi"]
    command += ["-i", "testsrc=size=64x64:rate=10:duration=1"]
    if with_audio:
        command += ["-f", "lavfi", "-i", "sine=frequency=440:duration=1", "-shortest"]
    command += ["-pix_fmt", "yuv420p", str(path)]
    subprocess.run(command, check=True, capture_output=True)
    return str(path)


@pytest.mark.asyncio
@_NEEDS_TOOLS
@pytest.mark.parametrize("with_audio", [True, False])
async def test_real_ffprobe_sees_the_streams_and_ffmpeg_writes_the_frame(
    loader, tmp_path, with_audio
):
    clip = _make_clip(tmp_path / "clip.mp4", with_audio=with_audio)
    probe = await loader._probe(video_module._resolve_ffprobe(), clip)
    assert probe.has_video and probe.has_audio is with_audio
    assert 0.5 < probe.duration < 1.5
    frame = await loader._extract_frame(video_module._resolve_ffmpeg(), clip, probe.duration / 2)
    try:
        with open(frame, "rb") as handle:
            assert handle.read(2) == b"\xff\xd8"  # a JPEG
    finally:
        os.remove(frame)


@pytest.mark.asyncio
@_NEEDS_TOOLS
async def test_real_ffprobe_finds_the_stub_sample_unreadable(loader):
    """The repo's sample_video.mp4 is a 24-byte header with no streams."""
    with pytest.raises(UnreadableFileContentError):
        await loader._probe(video_module._resolve_ffprobe(), FIXTURE_PATH)
