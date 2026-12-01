"""Yemot HaMashiach -> speech-to-text -> Claude -> MQTT -> ESP32 air-conditioner bridge.

Call flow (Yemot extension of type=api calls /yemot on every step):
  1. First request (no "rec1" param) -> we ask Yemot to record the caller into
     <YEMOT_REC_DIR>/<call id>_1.wav.
  2. Yemot calls back with rec1 set -> we download the recording through the Yemot API,
     transcribe it, have Claude turn it into an AC command, publish it over MQTT,
     wait briefly for the ESP32 ack, and speak the result.
     If the request was not understood we record once more (rec2).
  3. On hangup Yemot sends hangup=yes -> we answer with nothing.

Allowed callers are managed at /admin (no restart needed).
"""

import json
import logging
import os
import re
import secrets
import ssl
import threading
import uuid
from pathlib import Path
from typing import Literal

import anthropic
import httpx
import paho.mqtt.client as mqtt
from dotenv import load_dotenv

load_dotenv()  # before importing modules that read env vars

from fastapi import Depends, FastAPI, Form, HTTPException, Request, UploadFile  # noqa: E402
from fastapi.responses import (  # noqa: E402
    HTMLResponse, JSONResponse, PlainTextResponse, RedirectResponse,
)
from fastapi.security import HTTPBasic, HTTPBasicCredentials  # noqa: E402
from pydantic import BaseModel, ValidationError  # noqa: E402
from starlette.concurrency import run_in_threadpool  # noqa: E402

import stt  # noqa: E402
from phones import PhoneStore  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("ac-server")

YEMOT_KEY = os.environ["YEMOT_KEY"]  # shared secret, sent by Yemot via api_add_0=key=...
# For downloading recordings: a Yemot API key, or "<system number>:<password>"
YEMOT_TOKEN = os.environ.get("YEMOT_API_KEY") or os.environ["YEMOT_TOKEN"]
YEMOT_REC_DIR = os.environ.get("YEMOT_REC_DIR", "/9")  # Yemot folder for recordings
ADMIN_PASSWORD = os.environ["ADMIN_PASSWORD"]
DATA_DIR = Path(os.environ.get("DATA_DIR", "data"))
MQTT_HOST = os.environ["MQTT_HOST"]
# "websockets" (port 8084 on EMQX) passes through filtering proxies such as NetFree,
# which hold up plain MQTT on 8883.
MQTT_TRANSPORT = os.environ.get("MQTT_TRANSPORT", "tcp")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "8084" if MQTT_TRANSPORT == "websockets" else "8883"))
MQTT_WS_PATH = os.environ.get("MQTT_WS_PATH", "/mqtt")
MQTT_USER = os.environ["MQTT_USER"]
MQTT_PASSWORD = os.environ["MQTT_PASSWORD"]
DEVICE_ID = os.environ.get("DEVICE_ID", "livingroom")
ACK_TIMEOUT_S = float(os.environ.get("ACK_TIMEOUT_S", "5"))
MAX_ATTEMPTS = 2
MAX_RECORD_S = 15

TOPIC_CMD = f"ac/{DEVICE_ID}/cmd"
TOPIC_STATUS = f"ac/{DEVICE_ID}/status"
TOPIC_ONLINE = f"ac/{DEVICE_ID}/online"

phones = PhoneStore(DATA_DIR / "phones.json", seed=os.environ.get("ALLOWED_PHONES", ""))


# ---------------------------------------------------------------- AC command parsing (Claude)

class AcCommand(BaseModel):
    understood: bool
    power: Literal["on", "off"]
    mode: Literal["cool", "heat", "dry", "fan", "auto"]
    temp: int
    fan: Literal["auto", "low", "medium", "high"]
    swing: bool


AC_COMMAND_SCHEMA = {
    "type": "object",
    "properties": {
        "understood": {"type": "boolean"},
        "power": {"type": "string", "enum": ["on", "off"]},
        "mode": {"type": "string", "enum": ["cool", "heat", "dry", "fan", "auto"]},
        "temp": {"type": "integer"},
        "fan": {"type": "string", "enum": ["auto", "low", "medium", "high"]},
        "swing": {"type": "boolean"},
    },
    "required": ["understood", "power", "mode", "temp", "fan", "swing"],
    "additionalProperties": False,
}

SYSTEM_PROMPT = """\
You convert a spoken Hebrew request (transcribed automatically from a phone recording, \
so it may contain transcription errors) into a command for a home air conditioner.

Rules:
- understood=false if the text is not a request about the air conditioner, or is too \
garbled to act on. Fill the other fields with defaults in that case.
- power: "off" only when the user asks to turn the AC off; otherwise "on".
- mode: cool for קור/קירור, heat for חום/חימום, dry for ייבוש, fan for מאוורר בלבד, \
auto for אוטומטי. Default: cool.
- temp: Celsius, 16-30. Numbers may be written as words (שבע עשרה = 17). Default: 24.
- fan: מהירות נמוכה=low, בינונית=medium, גבוהה/חזקה=high. Default: auto.
- swing: true only if the user asks for the louvers to move (תנודה/סווינג). Default: false.
Relative requests ("two degrees lower") can't be done: the current state is unknown. \
Set understood=false for them."""

claude = anthropic.Anthropic()


def parse_command(text: str) -> AcCommand | None:
    """Returns the parsed command, or None if Claude refused or the output was invalid."""
    response = claude.beta.messages.create(
        model="claude-opus-5-5",
        max_tokens=1024,
        system=SYSTEM_PROMPT,
        messages=[{"role": "user", "content": text}],
        output_config={
            "effort": "low",  # simple extraction; keeps phone-call latency low
            "format": {"type": "json_schema", "schema": AC_COMMAND_SCHEMA},
        },
        betas=["server-side-fallback-2026-07-01"],
        fallbacks="default",
    )
    if response.stop_reason != "end_turn":
        log.warning("Claude stop_reason=%s", response.stop_reason)
        return None
    raw = next(b.text for b in response.content if b.type == "text")
    try:
        cmd = AcCommand.model_validate_json(raw)
    except ValidationError:
        log.exception("Invalid command JSON: %s", raw)
        return None
    cmd.temp = max(16, min(30, cmd.temp))
    return cmd


# ---------------------------------------------------------------- Yemot recordings

def download_recording(path: str) -> bytes:
    r = httpx.get(
        "https://www.call2all.co.il/ym/api/DownloadFile",
        params={"token": YEMOT_TOKEN, "path": f"ivr2:{path}"},
        timeout=15,
    )
    r.raise_for_status()
    if not r.content.startswith(b"RIFF"):  # errors come back as JSON instead of audio
        raise RuntimeError(f"Yemot DownloadFile failed: {r.text[:300]}")
    return r.content


def recording_to_text(path: str) -> str:
    return stt.transcribe(download_recording(path))


# ---------------------------------------------------------------- MQTT

class Mqtt:
    """Publishes commands and waits for the ESP32 ack on the status topic."""

    def __init__(self):
        self._pending: dict[str, tuple[threading.Event, dict]] = {}
        self._lock = threading.Lock()
        self.device_online = False
        self.connected = False  # to the broker; distinct from the device being online
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"ac-server-{uuid.uuid4().hex[:8]}",
                        transport=MQTT_TRANSPORT)
        if MQTT_TRANSPORT == "websockets":
            c.ws_set_options(path=MQTT_WS_PATH)
        c.username_pw_set(MQTT_USER, MQTT_PASSWORD)
        c.tls_set(cert_reqs=ssl.CERT_REQUIRED)
        c.on_connect = self._on_connect
        c.on_disconnect = self._on_disconnect
        c.on_message = self._on_message
        c.connect_async(MQTT_HOST, MQTT_PORT, keepalive=30)
        c.loop_start()
        self._client = c

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        log.info("MQTT connected: %s", reason_code)
        if reason_code.is_failure:
            return
        self.connected = True
        client.subscribe([(TOPIC_STATUS, 1), (TOPIC_ONLINE, 1)])

    def _on_disconnect(self, client, userdata, flags, reason_code, properties):
        log.warning("MQTT disconnected: %s", reason_code)
        self.connected = False

    def _on_message(self, client, userdata, msg):
        payload = msg.payload.decode("utf-8", "replace")
        if msg.topic == TOPIC_ONLINE:
            self.device_online = payload == "1"
            log.info("Device online=%s", self.device_online)
            return
        try:
            ack = json.loads(payload)
        except json.JSONDecodeError:
            return
        with self._lock:
            entry = self._pending.get(str(ack.get("id")))
        if entry:
            entry[1].update(ack)
            entry[0].set()

    def send(self, command: dict) -> dict | None:
        """Publishes a command and returns the ack, or None on timeout."""
        cmd_id = uuid.uuid4().hex[:8]
        event, ack = threading.Event(), {}
        with self._lock:
            self._pending[cmd_id] = (event, ack)
        try:
            self._client.publish(TOPIC_CMD, json.dumps({"id": cmd_id, **command}), qos=1)
            return ack if event.wait(ACK_TIMEOUT_S) else None
        finally:
            with self._lock:
                self._pending.pop(cmd_id, None)


bus = Mqtt()


# ---------------------------------------------------------------- Yemot responses

MODE_HE = {"cool": "קירור", "heat": "חימום", "dry": "ייבוש", "fan": "מאוורר", "auto": "אוטומטי"}


def say(text: str) -> str:
    # Yemot uses . , - = & as separators inside commands; keep them out of spoken text.
    return "t-" + re.sub(r"[.,\-=&\"]", " ", text)


def record_file_name(call_id: str, attempt: int) -> str:
    return f"{re.sub(r'[^A-Za-z0-9]', '', call_id) or 'call'}_{attempt}"


def ask_recording(call_id: str, attempt: int, prompt: str) -> PlainTextResponse:
    # record fields: name, reuse, record, folder, file name, confirm menu, save on hangup,
    #                append, min seconds, max seconds
    fields = [f"rec{attempt}", "no", "record", YEMOT_REC_DIR, record_file_name(call_id, attempt),
              "no", "no", "no", "1", str(MAX_RECORD_S)]
    return PlainTextResponse(f"read={say(prompt + '. בסיום הקישו סולמית')}={','.join(fields)}")


def end(text: str) -> PlainTextResponse:
    return PlainTextResponse(f"id_list_message={say(text)}&go_to_folder=hangup")


def describe(cmd: AcCommand) -> str:
    if cmd.power == "off":
        return "המזגן כובה"
    return f"המזגן הודלק על {cmd.temp} מעלות במצב {MODE_HE[cmd.mode]}"


def execute(text: str) -> tuple[AcCommand | None, str | None]:
    """Parses the transcribed request and sends it to the device.

    Returns (parsed command, reply to speak). The reply is None if the request was not
    understood, so the caller can ask again.
    """
    cmd = parse_command(text) if text else None
    if cmd is None or not cmd.understood:
        return cmd, None
    command = cmd.model_dump(exclude={"understood"})
    log.info("Command: %s", command)
    if not bus.connected:
        log.warning("Not connected to the MQTT broker; command not sent")
        return cmd, "השרת לא מחובר לשרת ההודעות. הפקודה לא נשלחה"
    ack = bus.send(command)
    if ack is None:
        return cmd, "המזגן לא הגיב. בדקו שהבקר מחובר"
    if not ack.get("ok"):
        log.warning("Device error: %s", ack)
        return cmd, "הייתה שגיאה בשליחת הפקודה למזגן"
    return cmd, describe(cmd)


# ---------------------------------------------------------------- HTTP: Yemot

app = FastAPI()


@app.get("/health")
def health():
    return {"ok": True, "mqtt_connected": bus.connected, "device_online": bus.device_online}


@app.api_route("/yemot", methods=["GET", "POST"])
async def yemot(request: Request):
    params = dict(request.query_params)
    if request.method == "POST":
        params.update((await request.form()).items())

    if not secrets.compare_digest(params.get("key", ""), YEMOT_KEY):
        log.warning("Bad key from %s", request.client)
        return PlainTextResponse("forbidden", status_code=403)
    if params.get("hangup") == "yes":
        return PlainTextResponse("")

    phone = params.get("ApiPhone", "")
    if not phones.is_allowed(phone):
        log.warning("Phone not allowed: %s", phone)
        return end("אין הרשאה")

    call_id = params.get("ApiCallId", "")
    # The latest recording is the highest recN Yemot has sent so far.
    attempt = max((n for n in range(1, MAX_ATTEMPTS + 1) if f"rec{n}" in params), default=0)
    if attempt == 0:
        return ask_recording(call_id, 1, "היי, כאן המזגן החכם שלכם. חם לכם או קר לכם, תגידו לי מה בא לכם. "
                             "למשל, תדליק על עשרים ושלוש בקירור, או פשוט, תכבה. "
                             "ואני כבר אדאג לכל השאר. דברו אחרי הצליל")

    path = f"{YEMOT_REC_DIR}/{record_file_name(call_id, attempt)}.wav"
    log.info("Call %s from %s: rec%d=%r, downloading %s",
             call_id, phone, attempt, params[f"rec{attempt}"], path)
    try:
        text = await run_in_threadpool(recording_to_text, path)
    except Exception:
        log.exception("Download/transcription failed")
        return end("הייתה שגיאה בעיבוד ההקלטה")
    log.info("Transcribed: %s", text)

    try:
        _, reply = await run_in_threadpool(execute, text)
    except Exception:
        log.exception("Command processing failed")
        return end("הייתה שגיאה בעיבוד הבקשה")
    if reply is None:
        if attempt < MAX_ATTEMPTS:
            return ask_recording(call_id, attempt + 1, "אופס, לא הצלחתי להבין. נסו שוב, ותגידו לי מה לעשות עם המזגן")
        return end("לא הבנתי את הבקשה")
    return end(reply)


# ---------------------------------------------------------------- HTTP: admin page

basic = HTTPBasic()


def admin_auth(creds: HTTPBasicCredentials = Depends(basic)):
    if not secrets.compare_digest(creds.password.encode(), ADMIN_PASSWORD.encode()):
        raise HTTPException(401, headers={"WWW-Authenticate": "Basic"})


ADMIN_PAGE = """<!doctype html>
<html lang="he" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>מספרים מורשים</title>
<style>
 body {{ font-family: system-ui, sans-serif; max-width: 480px; margin: 2rem auto; padding: 0 1rem; }}
 li {{ display: flex; justify-content: space-between; align-items: center; padding: .3rem 0;
      border-bottom: 1px solid #ddd; font-variant-numeric: tabular-nums; }}
 ul {{ list-style: none; padding: 0; }} form {{ display: inline; }}
 input {{ font-size: 1rem; padding: .3rem; }} button {{ font-size: .9rem; }}
 .muted {{ color: #777; }}
</style></head><body>
<h1>מספרים מורשים</h1>
<form method="post" action="admin/add">
 <input name="phone" placeholder="0501234567" inputmode="tel" required>
 <button>הוספה</button>
</form>
{error}
<ul>{allowed}</ul>
<h2>התקשרו לאחרונה ונדחו</h2>
<ul>{rejected}</ul>
<p class="muted">מצב הבקר: {online}</p>
{test}
</body></html>"""

# Kept out of ADMIN_PAGE so its braces don't need escaping for str.format.
TEST_SECTION = f"""
<h2>בדיקה בלי טלפון</h2>
<p class="muted">מקליטים הוראה, והיא עוברת את אותו תהליך כמו הקלטה מהקו:
 תמלול, Claude ושליחה למזגן. עד {MAX_RECORD_S} שניות.</p>
<button id="rec" type="button">התחלת הקלטה</button>
<dl id="out"></dl>
<style>
 #rec {{ font-size: 1rem; padding: .5rem 1rem; }}
 #rec.on {{ background: #c00; color: #fff; }}
 dt {{ font-weight: bold; margin-top: .6rem; }} dd {{ margin: 0; }}
</style>
<script>
const btn = document.getElementById('rec'), out = document.getElementById('out');
let recorder = null, timer = null;

function show(rows) {{
  out.replaceChildren();
  for (const [k, v] of rows) {{
    const dt = document.createElement('dt'), dd = document.createElement('dd');
    dt.textContent = k; dd.textContent = v;
    out.append(dt, dd);
  }}
}}

async function send(blob) {{
  const ext = blob.type.includes('ogg') ? 'ogg' : blob.type.includes('mp4') ? 'mp4' : 'webm';
  const body = new FormData();
  body.append('audio', blob, 'recording.' + ext);
  show([['', 'מעבד...']]);
  try {{
    const r = await fetch('admin/test', {{method: 'POST', body}});
    const raw = await r.text();
    let j;
    try {{ j = JSON.parse(raw); }} catch {{ j = {{error: `${{r.status}}: ${{raw.slice(0, 200)}}`}}; }}
    if (!r.ok) {{
      const rows = [['שגיאה', j.error || r.status]];
      if (j.text) rows.unshift(['תמלול', j.text]);
      return show(rows);
    }}
    show([
      ['תמלול', j.text || '(ריק)'],
      ['פקודה', j.command ? JSON.stringify(j.command) : '(אין)'],
      ['תשובה למתקשר', j.reply],
    ]);
  }} catch (e) {{
    show([['שגיאה', e.message]]);
  }}
}}

btn.onclick = async () => {{
  if (recorder) return recorder.stop();
  let stream;
  try {{
    stream = await navigator.mediaDevices.getUserMedia({{audio: true}});
  }} catch (e) {{
    return show([['אין גישה למיקרופון', e.message]]);
  }}
  const chunks = [];
  recorder = new MediaRecorder(stream);
  recorder.ondataavailable = e => chunks.push(e.data);
  recorder.onstop = async () => {{
    clearTimeout(timer);
    stream.getTracks().forEach(t => t.stop());
    const type = recorder.mimeType || 'audio/webm';
    recorder = null;
    btn.textContent = 'התחלת הקלטה'; btn.classList.remove('on'); btn.disabled = true;
    await send(new Blob(chunks, {{type}}));
    btn.disabled = false;
  }};
  recorder.start();
  timer = setTimeout(() => recorder && recorder.stop(), {MAX_RECORD_S * 1000});
  btn.textContent = 'סיום הקלטה'; btn.classList.add('on');
  show([['', 'מקליט...']]);
}};
</script>"""


def _row(phone: str, action: str, label: str) -> str:
    return (f'<li><span dir="ltr">{phone}</span><form method="post" action="admin/{action}">'
            f'<input type="hidden" name="phone" value="{phone}"><button>{label}</button></form></li>')


@app.get("/admin", response_class=HTMLResponse, dependencies=[Depends(admin_auth)])
def admin(error: str = ""):
    allowed = "".join(_row(p, "remove", "הסרה") for p in phones.list())
    rejected = "".join(_row(p, "add", "אישור") for p in phones.recent_rejected)
    return ADMIN_PAGE.format(
        allowed=allowed or '<li class="muted">אין מספרים</li>',
        rejected=rejected or '<li class="muted">אין</li>',
        error='<p style="color:#b00">מספר לא תקין</p>' if error else "",
        online=("מחובר" if bus.device_online else "לא מחובר") if bus.connected
               else "לא ידוע: השרת לא מחובר לשרת ה־MQTT",
        test=TEST_SECTION,
    )


@app.post("/admin/test", dependencies=[Depends(admin_auth)])
async def admin_test(audio: UploadFile):
    """Runs a browser recording through the same pipeline as a call recording."""
    data = await audio.read()
    try:
        text = await run_in_threadpool(stt.transcribe, data, audio.filename or "recording.webm")
    except Exception:
        log.exception("Admin test: transcription failed")
        return JSONResponse({"error": "התמלול נכשל, פרטים בלוג של השרת"}, status_code=502)
    log.info("Admin test transcribed: %s", text)
    try:
        cmd, reply = await run_in_threadpool(execute, text)
    except Exception as e:
        log.exception("Admin test: command processing failed")
        if isinstance(e, anthropic.APIStatusError):  # e.g. no credits, bad key, overloaded
            detail = e.body.get("error", {}).get("message") if isinstance(e.body, dict) else None
            msg = f"Claude נכשל ({e.status_code}): {detail or e.message}"
        else:
            msg = "עיבוד הבקשה נכשל, פרטים בלוג של השרת"
        return JSONResponse({"error": msg, "text": text}, status_code=502)
    return {
        "text": text,
        "command": cmd.model_dump() if cmd else None,
        "reply": reply or "לא הבנתי את הבקשה",
    }


@app.post("/admin/add", dependencies=[Depends(admin_auth)])
def admin_add(phone: str = Form(...)):
    ok = phones.add(phone)
    return RedirectResponse("/admin" + ("" if ok else "?error=1"), status_code=303)


@app.post("/admin/remove", dependencies=[Depends(admin_auth)])
def admin_remove(phone: str = Form(...)):
    phones.remove(phone)
    return RedirectResponse("/admin", status_code=303)
