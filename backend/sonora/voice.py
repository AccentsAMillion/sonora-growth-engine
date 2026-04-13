"""
sonora/voice.py — Sonora Voice Layer
=====================================
Handles all speech I/O for Sonora's voice channel.

  SonoraVoice.synthesize(text)      → audio bytes (MP3) via TTS
  SonoraVoice.transcribe(audio)     → transcript text via Whisper

Two backend strategies are supported:
  1. OpenAI TTS / Whisper  — used when OPENAI_API_KEY is set (primary)
  2. Platform LLM API      — uses pplx.python.sdks.llm_api for environments
                              where the platform proxy is available

Graceful degradation: if no API key or quota is available, synthesize()
returns None and transcribe() returns None — the app continues in text mode
without raising exceptions.

Audio temp files are written to AUDIO_TEMP_DIR and cleaned up automatically
after AUDIO_MAX_AGE_SECONDS.
"""

import asyncio
import hashlib
import logging
import os
import time
from pathlib import Path
from typing import Optional

import config

logger = logging.getLogger(__name__)

# ─────────────────────────────────────────────
# Temp directory setup
# ─────────────────────────────────────────────

_AUDIO_DIR = Path(config.AUDIO_TEMP_DIR)
_AUDIO_DIR.mkdir(parents=True, exist_ok=True)


def _audio_path(key: str, ext: str = "mp3") -> Path:
    """Return a stable temp path for a given key (hash of text or job id)."""
    safe = hashlib.md5(key.encode()).hexdigest()
    return _AUDIO_DIR / f"sonora_{safe}.{ext}"


def _cleanup_old_files() -> None:
    """Remove audio files older than AUDIO_MAX_AGE_SECONDS."""
    cutoff = time.time() - config.AUDIO_MAX_AGE_SECONDS
    removed = 0
    for f in _AUDIO_DIR.glob("sonora_*"):
        try:
            if f.stat().st_mtime < cutoff:
                f.unlink()
                removed += 1
        except OSError:
            pass
    if removed:
        logger.debug(f"Cleaned up {removed} stale audio file(s) from {_AUDIO_DIR}")


# ─────────────────────────────────────────────
# OpenAI backend helpers
# ─────────────────────────────────────────────

def _openai_synthesize(text: str) -> Optional[bytes]:
    """
    Call OpenAI TTS API (model: tts-1, voice: nova).
    Returns MP3 bytes or None on failure.
    nova voice: warm, smooth, articulate — closest match to Sonora's character.
    """
    try:
        from openai import OpenAI
        client = OpenAI(api_key=config.OPENAI_API_KEY)
        response = client.audio.speech.create(
            model=config.OPENAI_TTS_MODEL,   # tts-1
            voice=config.OPENAI_TTS_VOICE,   # nova
            input=text,
            response_format="mp3",
        )
        return response.content
    except Exception as e:
        logger.warning(f"OpenAI TTS failed: {e}")
        return None


def _openai_transcribe(audio_bytes: bytes, media_type: str = "audio/mpeg") -> Optional[str]:
    """
    Call OpenAI Whisper API.
    Returns transcript text or None on failure.
    """
    try:
        import io
        from openai import OpenAI
        client = OpenAI(api_key=config.OPENAI_API_KEY)

        # Determine file extension from media type
        ext_map = {
            "audio/mpeg": "mp3",
            "audio/mp3": "mp3",
            "audio/wav": "wav",
            "audio/webm": "webm",
            "audio/ogg": "ogg",
            "audio/flac": "flac",
            "audio/mp4": "mp4",
        }
        ext = ext_map.get(media_type, "mp3")

        audio_file = io.BytesIO(audio_bytes)
        audio_file.name = f"audio.{ext}"

        transcript = client.audio.transcriptions.create(
            model=config.OPENAI_WHISPER_MODEL,
            file=audio_file,
        )
        return transcript.text
    except Exception as e:
        logger.warning(f"OpenAI Whisper transcription failed: {e}")
        return None


# ─────────────────────────────────────────────
# Platform LLM API backend helpers
# ─────────────────────────────────────────────

def _platform_synthesize(text: str) -> Optional[bytes]:
    """
    Use the pplx platform TTS API (gemini_2_5_pro_tts, voice: kore).
    Fallback when OpenAI is not available but platform proxy is.
    'kore' is the closest platform voice to Sonora's clear, professional character.
    """
    try:
        from pplx.python.sdks.llm_api import (
            AudioGenParams,
            Client,
            Conversation,
            Identity,
            LLMAPIClient,
            MediaGenParams,
            SamplingParams,
        )
        import base64

        async def _run():
            client = LLMAPIClient()
            convo = Conversation()
            convo.set_single_audio_prompt(text)
            result = await client.messages.create(
                model="gemini_2_5_pro_tts",
                convo=convo,
                identity=Identity(client=Client.ASI, use_case="webserver_audio_gen"),
                sampling_params=SamplingParams(max_tokens=1),
                media_gen_params=MediaGenParams(
                    audio=AudioGenParams(voice="kore", output_format="mp3_44100_128"),
                ),
            )
            if not result.audios:
                return None
            return base64.b64decode(result.audios[0].b64_data)

        # Run async in its own event loop (Flask context is sync)
        return asyncio.run(_run())
    except Exception as e:
        logger.warning(f"Platform TTS failed: {e}")
        return None


def _platform_transcribe(audio_bytes: bytes, media_type: str = "audio/mpeg") -> Optional[str]:
    """
    Use the pplx platform transcription API (elevenlabs_scribe_v2).
    Fallback when OpenAI Whisper is not available.
    """
    try:
        from pplx.python.sdks.llm_api import (
            AudioBlock,
            AudioSource,
            Client,
            Conversation,
            Identity,
            LLMAPIClient,
            MediaGenParams,
            SamplingParams,
            SpeechToTextParams,
        )
        import base64

        async def _run():
            client = LLMAPIClient()
            b64 = base64.b64encode(audio_bytes).decode()
            convo = Conversation()
            convo.add_user(AudioBlock(source=AudioSource(media_type=media_type, data=b64)))
            result = await client.messages.create(
                model="elevenlabs_scribe_v2",
                convo=convo,
                identity=Identity(client=Client.ASI, use_case="webserver_transcription"),
                sampling_params=SamplingParams(max_tokens=1),
                media_gen_params=MediaGenParams(
                    speech_to_text=SpeechToTextParams(diarize=False),
                ),
            )
            if not result.transcriptions:
                return None
            return result.transcriptions[0].text

        return asyncio.run(_run())
    except Exception as e:
        logger.warning(f"Platform transcription failed: {e}")
        return None


# ─────────────────────────────────────────────
# SonoraVoice  — public interface
# ─────────────────────────────────────────────

class SonoraVoice:
    """
    Voice layer for Sonora.

    Routing strategy:
      1. OpenAI TTS/Whisper (if OPENAI_API_KEY set)
      2. Platform LLM API (if pplx SDK available)
      3. None → text-mode fallback (app continues without audio)
    """

    def synthesize(self, text: str) -> Optional[bytes]:
        """
        Convert text to speech audio (MP3 bytes).

        Returns:
            bytes: MP3 audio data
            None:  if no TTS backend is available (text mode)
        """
        if not text or not text.strip():
            return None

        # Cleanup old temp files opportunistically
        _cleanup_old_files()

        # Try cache first (avoid re-synthesizing identical responses)
        cache_path = _audio_path(text)
        if cache_path.exists():
            logger.debug(f"TTS cache hit: {cache_path.name}")
            return cache_path.read_bytes()

        # ── OpenAI TTS ────────────────────────────────────────────
        if config.OPENAI_API_KEY:
            audio_bytes = _openai_synthesize(text)
            if audio_bytes:
                try:
                    cache_path.write_bytes(audio_bytes)
                except OSError:
                    pass  # Cache write failure is non-fatal
                return audio_bytes

        # ── Platform TTS (fallback) ───────────────────────────────
        audio_bytes = _platform_synthesize(text)
        if audio_bytes:
            try:
                cache_path.write_bytes(audio_bytes)
            except OSError:
                pass
            return audio_bytes

        logger.info("No TTS backend available — returning None (text mode)")
        return None

    def transcribe(
        self,
        audio_bytes: bytes,
        media_type: str = "audio/mpeg",
    ) -> Optional[str]:
        """
        Transcribe audio to text.

        Args:
            audio_bytes: Raw audio file bytes
            media_type:  MIME type (audio/mpeg, audio/wav, audio/webm, etc.)

        Returns:
            str:  Transcript text
            None: if no transcription backend is available
        """
        if not audio_bytes:
            return None

        # ── OpenAI Whisper ────────────────────────────────────────
        if config.OPENAI_API_KEY:
            transcript = _openai_transcribe(audio_bytes, media_type)
            if transcript:
                return transcript.strip()

        # ── Platform transcription (fallback) ────────────────────
        transcript = _platform_transcribe(audio_bytes, media_type)
        if transcript:
            return transcript.strip()

        logger.info("No transcription backend available — returning None")
        return None

    def synthesize_to_file(self, text: str) -> Optional[str]:
        """
        Synthesize TTS and return the file path (for streaming via Flask).
        Returns None if TTS is unavailable.
        """
        audio_bytes = self.synthesize(text)
        if not audio_bytes:
            return None
        path = _audio_path(text)
        if not path.exists():
            path.write_bytes(audio_bytes)
        return str(path)

    @staticmethod
    def is_available() -> bool:
        """Return True if at least one TTS backend is likely available."""
        if config.OPENAI_API_KEY:
            return True
        try:
            import pplx.python.sdks.llm_api  # noqa: F401
            return True
        except ImportError:
            return False
