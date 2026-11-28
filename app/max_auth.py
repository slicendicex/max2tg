"""Persistent local record of a token rejected by MAX."""

import hashlib
import os
from pathlib import Path

AUTH_REQUIRED_EXIT_CODE = 78


def _marker(token: str) -> Path:
    digest = hashlib.sha256(token.encode()).hexdigest()
    return Path(os.environ.get("LOG_DIR", "logs")) / "max-auth" / digest


def is_rejected(token: str) -> bool:
    return _marker(token).is_file()


def remember_rejected(token: str) -> None:
    marker = _marker(token)
    marker.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    marker.touch(mode=0o600)
