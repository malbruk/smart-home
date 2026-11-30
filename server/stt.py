"""Speech-to-text through an OpenAI-compatible transcription endpoint.

Default: Whisper large-v3 on Groq (free tier, fast). To use another provider with the
same API shape (e.g. OpenAI), change STT_URL / STT_MODEL / STT_API_KEY.
"""

import os

import httpx

STT_URL = os.environ.get("STT_URL", "https://api.groq.com/openai/v1/audio/transcriptions")
STT_MODEL = os.environ.get("STT_MODEL", "whisper-large-v3")
STT_API_KEY = os.environ["STT_API_KEY"]

# Words the caller is likely to say; helps Whisper spell them correctly.
VOCAB_HINT = "מזגן, הדלק, כבה, מעלות, קירור, חימום, ייבוש, מאוורר, אוטומטי, תנודה, מהירות"


def transcribe(wav: bytes) -> str:
    r = httpx.post(
        STT_URL,
        headers={"Authorization": f"Bearer {STT_API_KEY}"},
        files={"file": ("recording.wav", wav, "audio/wav")},
        data={"model": STT_MODEL, "language": "he", "prompt": VOCAB_HINT, "response_format": "json"},
        timeout=20,
    )
    r.raise_for_status()
    return r.json()["text"].strip()
