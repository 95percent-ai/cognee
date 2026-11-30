"""Turn a downloaded file into text, for connectors that download files (Google Drive,
WhatsApp).

The loader engine ``add()`` uses does the converting, so a connector reads a format exactly
as ``add()`` would; PDFs are read with pypdf directly, whose failures say whether a rerun can
cure them. Connectors run on dlt's worker thread, which has no event loop, so the engine's
coroutine is run here with ``asyncio.run``.
"""

import asyncio
import os
from typing import Any


class LoaderUnavailableError(Exception):
    """The format's loader or a system dependency of it (LibreOffice) is not installed."""


class UnreadableFileError(Exception):
    """pypdf could not read the downloaded PDF (password protected, corrupt, or a feature it lacks).

    The same bytes give the same answer, so a rerun cannot cure it until the file changes.
    """


def extract_pdf_text(stream) -> str:
    from pypdf import PdfReader

    reader = PdfReader(stream, strict=False)
    return "\n".join(page.extract_text() or "" for page in reader.pages)


def read_pdf(media) -> str:
    """pypdf works on bytes already downloaded, with no network and no state between calls, so
    what it raises it raises again. What may pass is the environment: memory, the disk under the
    spool, and ``cryptography`` for an AES file (pypdf's ``DependencyError``)."""
    from pypdf.errors import DependencyError

    try:
        return extract_pdf_text(media)
    except (MemoryError, OSError, DependencyError):
        raise
    except Exception as exc:
        raise UnreadableFileError(f"{type(exc).__name__}: {exc}") from exc


def no_loader_error(extension: str) -> LoaderUnavailableError:
    return LoaderUnavailableError(
        f"No cognee loader for '{extension}' files; they need the docling "
        'or unstructured extra (pip install "cognee[docling]").'
    )


def loader_registered(extension: str) -> bool:
    """Whether a registered loader lists ``extension``, known before downloading the file."""
    from cognee.infrastructure.loaders.get_loader_engine import get_loader_engine

    engine = get_loader_engine()
    wanted = extension.lstrip(".").lower()
    return any(
        wanted in (ext.lstrip(".").lower() for ext in engine.get_loader_info(name)["extensions"])
        for name in engine.get_available_loaders()
    )


def load_with_loader_engine(
    path: str, preferred_loaders: dict[str, dict[str, Any]] | None = None
) -> str:
    """Convert a downloaded file to text with the loader ``add()`` would use.

    ``preferred_loaders`` is the engine's own argument: the loaders to try first, each with
    its options (for example ``{"video_loader": {"describe_frame": True}}``).
    """
    from cognee.infrastructure.loaders.get_loader_engine import get_loader_engine

    engine = get_loader_engine()
    if engine.get_loader(path, preferred_loaders) is None:
        raise no_loader_error(os.path.splitext(path)[1])
    # dlt extracts on a worker thread, which has no event loop; a loop already running here
    # (the inline path called from async code) fails the file as a transient error.
    coroutine = engine.load_file(path, preferred_loaders=preferred_loaders, persist=False)
    try:
        return asyncio.run(coroutine)
    except ImportError as exc:
        raise LoaderUnavailableError(str(exc)) from exc
    finally:
        coroutine.close()  # a loop already running on this thread leaves it unawaited
