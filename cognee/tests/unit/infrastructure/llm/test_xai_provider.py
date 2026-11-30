"""xAI (Grok) as an LLM provider: config, the default path, the legacy adapter, preflight.

xAI's chat API is OpenAI-compatible and litellm routes ``xai/<model>``; what needs cognee's
help is a bare model name, the speech model (litellm routes ``whisper-1`` to OpenAI whatever
the key) and the segments the video loader asks for, which xAI's speech endpoint lacks.
LiteLLM is mocked; nothing here reaches xAI.
"""

import importlib
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

import cognee.infrastructure.llm.structured_output_framework.litellm_instructor.llm.get_llm_client as factory
from cognee.infrastructure.llm.config import KNOWN_LLM_PROVIDERS, LLMConfig
from cognee.infrastructure.llm.exceptions import LLMAPIKeyNotSetError
from cognee.infrastructure.llm.structured_output_framework.litellm_instructor.llm.get_llm_client import (
    LLMProvider,
    _raise_for_missing_api_key,
)
from cognee.infrastructure.llm.structured_output_framework.litellm_instructor.llm.xai import (
    adapter as xai_module,
)
from cognee.infrastructure.llm.structured_output_framework.litellm_instructor.llm.xai.adapter import (
    XAIAdapter,
)
from cognee.infrastructure.llm.structured_output_framework.litellm_native.get_native_client import (
    _qualify_model,
)

native_factory = importlib.import_module(
    "cognee.infrastructure.llm.structured_output_framework.litellm_native.get_native_client"
)
native_adapter_module = importlib.import_module(
    "cognee.infrastructure.llm.structured_output_framework.litellm_native.native_adapter"
)

SPEECH = "xai/grok-voice-transcribe-2.0"


def _config(**overrides) -> LLMConfig:
    values = {"llm_provider": "xai", "llm_model": "grok-4.7", "llm_api_key": "xai-test-key"}
    return LLMConfig(**{**values, **overrides})


# --- config ---


def test_xai_is_a_known_provider_and_an_xai_model_names_it():
    assert "xai" in KNOWN_LLM_PROVIDERS
    assert LLMConfig(llm_model="xai/grok-4.7").llm_provider == "xai"


def test_the_speech_model_of_xai_is_its_own_when_none_is_set():
    assert _config().resolved_transcription_model() == SPEECH


def test_an_explicit_speech_model_always_wins():
    assert _config(transcription_model="whisper-1").resolved_transcription_model() == "whisper-1"
    config = _config()
    config.transcription_model = "xai/some-later-model"  # set after construction
    assert config.resolved_transcription_model() == "xai/some-later-model"


def test_other_providers_keep_whisper_1():
    for provider, model in [("openai", "gpt-4o"), ("custom", "openrouter/x-ai/grok-4.3")]:
        config = LLMConfig(llm_provider=provider, llm_model=model, llm_api_key="k")
        assert config.resolved_transcription_model() == "whisper-1"


def test_a_provider_changed_after_construction_gets_its_speech_model():
    """``cognee.config.set_llm_provider`` and the settings API assign the provider later."""
    config = LLMConfig(llm_provider="openai", llm_model="gpt-4o", llm_api_key="k")
    config.llm_provider = "xai"
    assert config.resolved_transcription_model() == SPEECH
    config.llm_provider = "openai"
    assert config.resolved_transcription_model() == "whisper-1"


# --- model names ---


def test_bare_xai_names_are_qualified_and_whisper_is_not():
    assert _qualify_model("grok-4.7", "xai") == "xai/grok-4.7"
    assert _qualify_model("grok-voice-transcribe-2.0", "xai") == SPEECH
    assert _qualify_model("xai/grok-4.7", "xai") == "xai/grok-4.7"
    # litellm resolves whisper-1 to OpenAI by itself, so qualifying cannot save it:
    # that is why xAI needs a speech model of its own.
    assert _qualify_model("whisper-1", "xai") == "whisper-1"


# --- the default path ---


def test_the_native_client_gets_qualified_xai_models_and_the_xai_key():
    with patch.object(native_factory, "get_llm_context_config", return_value=_config()):
        client = native_factory.get_native_client()
    assert client.model == "xai/grok-4.7"
    assert client.transcription_model == SPEECH
    assert client.api_key == "xai-test-key"


def test_the_native_client_needs_a_key_for_xai():
    with (
        patch.object(
            native_factory, "get_llm_context_config", return_value=_config(llm_api_key="")
        ),
        pytest.raises(LLMAPIKeyNotSetError),
    ):
        native_factory.get_native_client()


@pytest.mark.asyncio
async def test_native_transcription_drops_parameters_the_provider_lacks(tmp_path):
    """The video loader asks for segments first; xAI has none, so litellm must drop the
    request for them instead of refusing it locally (a refusal is retried with waits)."""
    audio = tmp_path / "voice.ogg"
    audio.write_bytes(b"OggS fake")
    fake = AsyncMock(return_value=SimpleNamespace(text="1 2 3 4"))
    with patch.object(native_factory, "get_llm_context_config", return_value=_config()):
        client = native_factory.get_native_client()
    with patch.object(native_adapter_module.litellm, "atranscription", fake):
        result = await client.create_transcript(
            str(audio), response_format="verbose_json", timestamp_granularities=["segment"]
        )
    assert result.text == "1 2 3 4"
    kwargs = fake.await_args.kwargs
    assert kwargs["model"] == SPEECH and kwargs["drop_params"] is True
    assert kwargs["response_format"] == "verbose_json"  # still asked; litellm drops it


# --- the legacy adapter ---


def _legacy(config: LLMConfig):
    factory._get_llm_client_cached.cache_clear()
    with patch.object(factory, "get_llm_context_config", return_value=config):
        return factory.get_llm_client()


def test_the_legacy_factory_builds_the_xai_adapter_with_qualified_models():
    adapter = _legacy(_config(image_transcribe_model="grok-4.3"))
    assert isinstance(adapter, XAIAdapter) and adapter.name == "xAI"
    assert adapter.model == "xai/grok-4.7"
    assert adapter.transcription_model == SPEECH
    assert adapter.image_transcribe_model == "xai/grok-4.3"
    assert adapter.supports_answer_streaming is True


def test_the_legacy_factory_needs_a_key_for_xai():
    with pytest.raises(LLMAPIKeyNotSetError):
        _raise_for_missing_api_key(LLMProvider.XAI, "", raise_api_key_error=True)


@pytest.mark.asyncio
async def test_the_xai_adapter_transcribes_through_the_speech_endpoint(tmp_path):
    """Not the generic adapter's chat-with-a-file call: xAI's speech API is /v1/stt."""
    audio = tmp_path / "voice.ogg"
    audio.write_bytes(b"OggS fake")
    transcription = AsyncMock(return_value=SimpleNamespace(text="hello"))
    chat = AsyncMock(side_effect=AssertionError("a chat completion was sent"))
    adapter = _legacy(_config())
    with (
        patch.object(xai_module.litellm, "atranscription", transcription),
        patch.object(xai_module.litellm, "acompletion", chat),
    ):
        result = await adapter.create_transcript(str(audio), response_format="verbose_json")
    assert result.text == "hello"
    kwargs = transcription.await_args.kwargs
    assert kwargs["model"] == SPEECH
    assert kwargs["api_key"] == "xai-test-key"
    assert kwargs["drop_params"] is True
    chat.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_transcription_without_text_is_an_error(tmp_path):
    audio = tmp_path / "voice.ogg"
    audio.write_bytes(b"OggS fake")
    adapter = _legacy(_config())
    empty = AsyncMock(return_value=SimpleNamespace())
    with (
        patch.object(xai_module.litellm, "atranscription", empty),
        pytest.raises(ValueError, match="No text returned"),
    ):
        await adapter.create_transcript(str(audio))


# --- preflight ---


def test_preflight_refuses_xai_without_its_own_embedding_settings():
    """xAI has no embeddings: without EMBEDDING_* the xAI key would go to OpenAI's
    embedding endpoint, which the existing provider check refuses."""
    from cognee.infrastructure.databases.vector.embeddings import config as embedding_config
    from cognee.modules.preflight.config_preflight import check_provider_config

    with patch.object(embedding_config, "embedding_settings_configured", return_value=False):
        problems = check_provider_config(_config(), embedding_config=object(), needs_llm=True)
    assert len(problems) == 1
    assert "LLM_PROVIDER='xai'" in problems[0] and "(a 'xai' key)" in problems[0]

    with patch.object(embedding_config, "embedding_settings_configured", return_value=True):
        assert check_provider_config(_config(), embedding_config=object(), needs_llm=True) == []
