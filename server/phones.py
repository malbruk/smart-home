"""Allowed caller numbers, stored in a JSON file and editable at runtime from /admin."""

import json
import re
import threading
from collections import deque
from pathlib import Path


def normalize(phone: str) -> str:
    """'+972-50-123 4567', '972501234567' and '0501234567' all become '0501234567'."""
    digits = re.sub(r"\D", "", phone)
    if digits.startswith("972"):
        digits = "0" + digits[3:]
    return digits


class PhoneStore:
    def __init__(self, path: Path, seed: str = ""):
        self._path = path
        self._lock = threading.Lock()
        self.recent_rejected: deque[str] = deque(maxlen=10)
        if path.exists():
            self._phones = set(json.loads(path.read_text(encoding="utf-8")))
        else:
            # First run: start from the ALLOWED_PHONES env var, if given.
            self._phones = {normalize(p) for p in seed.split(",") if normalize(p)}
            self._save()

    def _save(self):
        self._path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._path.with_suffix(".tmp")
        tmp.write_text(json.dumps(sorted(self._phones), indent=2), encoding="utf-8")
        tmp.replace(self._path)

    def list(self) -> list[str]:
        with self._lock:
            return sorted(self._phones)

    def is_allowed(self, phone: str) -> bool:
        n = normalize(phone)
        with self._lock:
            ok = n in self._phones
        if not ok and n and n not in self.recent_rejected:
            self.recent_rejected.appendleft(n)
        return ok

    def add(self, phone: str) -> str | None:
        """Adds a number; returns the normalized number, or None if it isn't valid."""
        n = normalize(phone)
        if not 9 <= len(n) <= 10:
            return None
        with self._lock:
            self._phones.add(n)
            self._save()
        if n in self.recent_rejected:
            self.recent_rejected.remove(n)
        return n

    def remove(self, phone: str):
        with self._lock:
            self._phones.discard(normalize(phone))
            self._save()
