"""Prevent duplicate Linux CLI instances of this checkout."""

import socket
import sys
from pathlib import Path


def acquire():
    if sys.platform != "linux":
        return None

    checkout = Path(__file__).resolve().parents[1].stat()
    address = f"\0max2tg-{checkout.st_dev}-{checkout.st_ino}"
    lock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        lock.bind(address)
    except OSError:
        lock.close()
        raise SystemExit("Cannot acquire the max2tg instance lock.") from None
    return lock
