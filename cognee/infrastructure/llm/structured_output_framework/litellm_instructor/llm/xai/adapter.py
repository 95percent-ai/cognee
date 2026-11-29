"""Adapter for xAI (Grok) on the legacy instructor path.

xAI's chat API is OpenAI-compatible and litellm routes ``xai/<model>`` to it, so
structured output, image description and answer streaming are the generic adapter's.
Speech is the exception: xAI transcribes at its own ``/v1/stt`` endpoint, which litellm
reaches through ``atranscription``; the generic adapter would send the audio as a chat
message instead. On the default ``litellm_native`` path there is no per-provider class:
``NativeLiteLLMAdapter`` already transcribes through ``atranscription``.
"""

import logging
from typing import Any

import litellm
from tenacity import before_sleep_log, retry, stop_after_attempt, wait_exponential_jitter

from cognee.infrastructure.files.utils.open_data_file import open_data_file
from cognee.infrastructure.llm.retry_config import llm_retry_condition
from cognee.infrastructure.llm.structured_output_framework.litellm_instructor.llm.generic_llm_api.adapter import (
    GenericAPIAdapter,
)
from cognee.infrastructure.llm.structured_output_framework.litellm_instructor.llm.types import (
    TranscriptionReturnType,
)
from cognee.modules.observability.get_observe import get_observe
from cognee.shared.logging_utils import get_logger

logger = get_logger()
observe = get_observe()


class XAIAdapter(GenericAPIAdapter):
    """xAI: the generic adapter, with transcription through xAI's speech endpoint.

    Model names may be bare (``grok-4.7``): they are qualified for litellm the way the
    default path qualifies them.
    """

    def __init__(self, *, model: str, **kwargs: Any) -> None:
        from cognee.infrastructure.llm.structured_output_framework.litellm_native.get_native_client import (
            _qualify_model,
        )

        for name in ("transcription_model", "image_transcribe_model", "fallback_model"):
            if kwargs.get(name):
                kwargs[name] = _qualify_model(kwargs[name], "xai")
        super().__init__(model=_qualify_model(model, "xai"), **kwargs)

    @observe(as_type="transcription")
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential_jitter(2, 128),
        retry=llm_retry_condition,
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )
    async def create_transcript(self, input: str, **kwargs: Any) -> TranscriptionReturnType:
        """Transcribe the audio file at ``input`` with ``self.transcription_model``.

        A parameter xAI does not take (the segments the video loader asks for) is dropped
        rather than refused, so the caller gets the plain transcript in one request.
        """
        async with open_data_file(input, mode="rb") as audio_file:
            transcription = await litellm.atranscription(
                model=self.transcription_model,
                file=audio_file,
                api_key=self.api_key,
                api_base=self.endpoint,
                max_retries=self.MAX_RETRIES,
                drop_params=True,
                **kwargs,
            )
        text = getattr(transcription, "text", None)
        if text is None:
            raise ValueError("Transcription failed. No text returned.")
        return TranscriptionReturnType(text, transcription)
