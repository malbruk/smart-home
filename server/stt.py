"""Speech-to-text.

STT_PROVIDER picks the service:
  elevenlabs (default) - ElevenLabs Scribe, strong on Hebrew. Key: ELEVENLABS_API_KEY.
  openai               - any OpenAI-compatible transcription endpoint (default: Whisper on
                         Groq). Key: STT_API_KEY; STT_URL / STT_MODEL to change provider.
"""

import os

import httpx

STT_PROVIDER = os.environ.get("STT_PROVIDER", "elevenlabs")

# Words the caller is likely to say; helps the model spell them correctly.
VOCAB = ["מזגן", "הדלק", "כבה", "מעלות", "קירור", "חימום", "ייבוש", "מאוורר", "אוטומטי",
         "תנודה", "מהירות"]

if STT_PROVIDER == "elevenlabs":
    ELEVENLABS_API_KEY = os.environ["ELEVENLABS_API_KEY"]
    ELEVENLABS_MODEL = os.environ.get("ELEVENLABS_MODEL", "scribe_v3")
elif STT_PROVIDER == "openai":
    STT_URL = os.environ.get("STT_URL", "https://api.groq.com/openai/v1/audio/transcriptions")
    STT_MODEL = os.environ.get("STT_MODEL", "whisper-large-v3")
    STT_API_KEY = os.environ["STT_API_KEY"]
else:
    raise RuntimeError(f"Unknown STT_PROVIDER: {STT_PROVIDER!r} (use elevenlabs or openai)")


def _post(url: str, headers: dict, data: dict, audio: bytes, filename: str) -> dict:
    r = httpx.post(url, headers=headers, files={"file": (filename, audio)}, data=data, timeout=20)
    if r.is_error:
        raise RuntimeError(f"STT failed ({r.status_code}) for {filename} ({len(audio)} bytes): {r.text[:500]}")
    return r.json()


def transcribe(audio: bytes, filename: str = "recording.wav") -> str:
    """The file extension tells the provider the format (wav, webm, ogg, mp4, ...)."""
    if STT_PROVIDER == "elevenlabs":
        # A list value is sent as a repeated form field, as the API expects for keyterms.
        data = {"model_id": ELEVENLABS_MODEL, "language_code": "he", "numbers_format": "digits",
                "tag_audio_events": "false", "keyterms": VOCAB}
        body = _post("https://api.elevenlabs.io/v1/speech-to-text",
                     {"xi-api-key": ELEVENLABS_API_KEY}, data, audio, filename)
        if "text" not in body and body.get("transcripts"):  # multichannel response shape
            return " ".join(t["text"] for t in body["transcripts"]).strip()
        return body["text"].strip()

    body = _post(STT_URL, {"Authorization": f"Bearer {STT_API_KEY}"},
                 {"model": STT_MODEL, "language": "he", "prompt": ", ".join(VOCAB),
                  "response_format": "json"}, audio, filename)
    return body["text"].strip()
