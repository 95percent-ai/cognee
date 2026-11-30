"""``file_text``: a downloaded file to text through the loader engine, and PDFs with pypdf."""

import importlib
import io

import pytest
from pypdf import PdfWriter

from cognee.tasks.ingestion.connectors import file_text
from cognee.tasks.ingestion.connectors.file_text import (
    LoaderUnavailableError,
    UnreadableFileError,
    load_with_loader_engine,
    loader_registered,
    read_pdf,
)

# The package re-exports the function under the module's name, so import the module itself.
engine_module = importlib.import_module("cognee.infrastructure.loaders.get_loader_engine")
A_LOADER = object()


class FakeEngine:
    def __init__(self, *, loader=A_LOADER, text="converted", raises=None):
        self.loader = loader
        self.text = text
        self.raises = raises
        self.calls = []

    def get_loader(self, path, preferred_loaders):
        self.calls.append(("get_loader", path, preferred_loaders))
        return self.loader

    async def load_file(self, path, preferred_loaders=None, **kwargs):
        self.calls.append(("load_file", path, preferred_loaders, kwargs))
        if self.raises:
            raise self.raises
        return self.text

    def get_available_loaders(self):
        return ["video_loader", "audio_loader"]

    def get_loader_info(self, name):
        return {"extensions": {"video_loader": ["mp4", ".MOV"], "audio_loader": ["ogg"]}[name]}


@pytest.fixture
def engine(monkeypatch):
    fake = FakeEngine()
    monkeypatch.setattr(engine_module, "get_loader_engine", lambda: fake)
    return fake


def test_the_engine_converts_with_the_loader_options_passed_through(engine):
    options = {"video_loader": {"describe_frame": True}}
    assert load_with_loader_engine("/tmp/clip.mp4", options) == "converted"
    assert engine.calls == [
        ("get_loader", "/tmp/clip.mp4", options),
        ("load_file", "/tmp/clip.mp4", options, {"persist": False}),
    ]


def test_without_options_the_engine_gets_none(engine):
    load_with_loader_engine("/tmp/a.docx")
    assert engine.calls[1] == ("load_file", "/tmp/a.docx", None, {"persist": False})


def test_no_loader_is_a_loader_unavailable_error(engine):
    engine.loader = None
    with pytest.raises(LoaderUnavailableError, match="'.odt'"):
        load_with_loader_engine("/tmp/a.odt")


def test_a_missing_package_is_a_loader_unavailable_error(engine):
    engine.raises = ImportError("No module named 'docling_core'")
    with pytest.raises(LoaderUnavailableError, match="docling_core"):
        load_with_loader_engine("/tmp/a.docx")


def test_other_loader_errors_pass_through(engine):
    engine.raises = RuntimeError("provider failed")
    with pytest.raises(RuntimeError, match="provider failed"):
        load_with_loader_engine("/tmp/a.mp4")


def test_loader_registered_matches_any_listed_extension(engine):
    assert loader_registered(".mp4") and loader_registered("mov") and loader_registered(".OGG")
    # What the registry does not list is known before anything is downloaded: WAHA stores
    # a voice note as .oga, which no loader lists.
    assert not loader_registered(".oga")


def _pdf(text_pages: int = 1, password: str | None = None) -> io.BytesIO:
    writer = PdfWriter()
    for _ in range(text_pages):
        writer.add_blank_page(width=72, height=72)
    if password:
        writer.encrypt(password)
    buffer = io.BytesIO()
    writer.write(buffer)
    buffer.seek(0)
    return buffer


def test_read_pdf_reads_a_pdf():
    assert read_pdf(_pdf(text_pages=2)) == "\n"  # two blank pages, no text


def test_a_locked_pdf_is_unreadable():
    with pytest.raises(UnreadableFileError):
        read_pdf(_pdf(password="secret"))


@pytest.mark.parametrize("error", [MemoryError(), OSError("disk full")])
def test_environment_failures_are_not_unreadable(monkeypatch, error):
    def fails(_stream):
        raise error

    monkeypatch.setattr(file_text, "extract_pdf_text", fails)
    with pytest.raises(type(error)):
        read_pdf(io.BytesIO(b"%PDF-1.7"))
