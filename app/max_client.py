import asyncio
import json
import logging
import math
import os
import random
import re
import struct
import time
from collections import Counter
from contextlib import aclosing
from dataclasses import dataclass, field
from enum import IntEnum
from http import HTTPStatus
from typing import Any
from urllib.parse import parse_qs, urlsplit

import aiohttp
import lz4.block
import msgpack
from aiohttp_socks import ProxyConnector

log = logging.getLogger(__name__)
auth_snapshot_log = log.getChild("auth_snapshot")
chats_list_log = log.getChild("chats_list")

_SNAPSHOT_MARKERS = ("chatMarker", "marker", "nextMarker")
_SNAPSHOT_FIELDS = (*_SNAPSHOT_MARKERS, "hasMore", "chatsSync", "chatsCount")
_SNAPSHOT_CHAT_FIELDS = ("id", "type", "status", "title", "participants")
_SNAPSHOT_CHAT_TYPES = frozenset({"DIALOG", "CHAT", "GROUP_CHAT", "CHANNEL", "UNKNOWN"})
_SNAPSHOT_CHAT_STATUSES = frozenset({"ACTIVE", "LEFT", "REMOVING", "REMOVED", "CLOSED", "HIDDEN"})
_SNAPSHOT_VALUE_TYPES = {
    type(None): "null", bool: "boolean", int: "integer", float: "float",
    str: "string", dict: "map", list: "array", bytes: "binary", msgpack.ExtType: "extension",
}

DEBUG_DIR = "debug"
APP_VERSION = "26.11.9"

# 10-byte big-endian header: proto:uint8, cmd:uint8, seq:int16,
# opcode:int16, LZ4 compression coefficient:uint8, length:uint24.
FRAME_HEADER_SIZE = 10
FRAME_PROTO = 10
FRAME_LZ4_THRESHOLD = 32


def normalize_max_id(value: Any) -> int | None:
    """Return a nonzero signed 64-bit identifier, or None for invalid input."""
    if isinstance(value, str) and re.fullmatch(r"-?[0-9]{1,19}", value):
        value = int(value)
    if type(value) is int and value != 0 and -(1 << 63) <= value < (1 << 63):
        return value
    return None


def _msgpack_default(value: Any) -> msgpack.ExtType:
    """Encode integers outside MsgPack's native range as ext type 1."""
    if isinstance(value, int):
        return msgpack.ExtType(1, msgpack.packb(value, use_bin_type=True))
    raise TypeError(f"cannot MsgPack-encode {type(value).__name__}")


def _msgpack_ext_hook(code: int, data: bytes) -> Any:
    if code != 1:
        return msgpack.ExtType(code, data)
    try:
        return msgpack.unpackb(
            data,
            raw=False,
            strict_map_key=False,
            ext_hook=_msgpack_ext_hook,
        )
    except (msgpack.ExtraData, msgpack.FormatError, msgpack.StackError, ValueError) as exc:
        raise ValueError("invalid MAX bigint MsgPack extension") from exc


def _stringify_map_keys(value: Any) -> Any:
    """Keep the dictionary shape exposed by the former JSON transport."""
    if isinstance(value, dict):
        return {str(key): _stringify_map_keys(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_stringify_map_keys(item) for item in value]
    return value


def _pack_uint24(value: int) -> bytes:
    if not 0 <= value <= 0xFFFFFF:
        raise ValueError("MAX frame body length must fit in 24 bits")
    return value.to_bytes(3, "big")


def encode_frame(cmd: int, seq: int, opcode: int, payload: dict) -> bytes:
    """Encode one MAX binary WebSocket frame."""
    body = msgpack.packb(payload, default=_msgpack_default, use_bin_type=True, strict_types=True)
    compression = 0
    if len(body) > FRAME_LZ4_THRESHOLD:
        compressed = lz4.block.compress(body, store_size=False)
        if len(compressed) < len(body):
            compression = min(math.ceil(len(body) / len(compressed)), 0xFF)
            body = compressed
    header = struct.pack(">BBhhB", FRAME_PROTO, cmd, seq, int(opcode), compression) + _pack_uint24(len(body))
    return header + body


def decode_frame(frame: bytes) -> dict:
    """Decode one MAX binary WebSocket frame into the legacy event envelope."""
    try:
        if len(frame) < FRAME_HEADER_SIZE:
            raise ValueError("MAX frame is shorter than its header")
        proto, cmd, seq, opcode, compression = struct.unpack(">BBhhB", frame[:7])
        if proto != FRAME_PROTO:
            raise ValueError(f"unsupported MAX frame proto {proto}")
        body_length = int.from_bytes(frame[7:10], "big")
        body = frame[FRAME_HEADER_SIZE:]
        if len(body) != body_length:
            raise ValueError("MAX frame body length does not match header")
        if compression:
            body = lz4.block.decompress(body, uncompressed_size=body_length * compression)
        if not body:
            # Header-only frames (heartbeats, empty responses) carry no payload.
            payload = {}
        else:
            payload = msgpack.unpackb(
                body,
                raw=False,
                strict_map_key=False,
                ext_hook=_msgpack_ext_hook,
            )
            if payload is None:
                payload = {}
        if not isinstance(payload, dict):
            raise ValueError("MAX frame payload must be a map")
        payload = _stringify_map_keys(payload)
        return {"cmd": cmd, "seq": seq, "opcode": opcode, "payload": payload}
    except (ValueError, msgpack.UnpackException, lz4.block.LZ4BlockError) as exc:
        if len(frame) >= FRAME_HEADER_SIZE:
            proto, cmd, seq, opcode, compression = struct.unpack(">BBhhB", frame[:7])
            body_length = int.from_bytes(frame[7:10], "big")
            log.error(
                "Skipping invalid MAX frame: "
                "frame_size=%d, header=%s, proto=%d, "
                "cmd=%d, seq=%d, opcode=%d, "
                "compression=%d, declared_body=%d, "
                "actual_body=%d, reason=%s",
                len(frame),
                frame[:FRAME_HEADER_SIZE].hex(),
                proto,
                cmd,
                seq,
                opcode,
                compression,
                body_length,
                len(frame) - FRAME_HEADER_SIZE,
                exc,
            )
        else:
            log.error(
                "Skipping short MAX frame: size=%d, data=%s, reason=%s",
                len(frame),
                frame.hex(),
                exc,
            )
        raise


def _json_default(value: Any) -> str:
    """Prevent diagnostic logging from leaking binary payload content."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return f"<{len(value)} bytes>"
    return f"<{type(value).__name__}>"


def _snapshot_field_type(record: dict, field: str) -> str:
    if field not in record:
        return "missing"
    return _SNAPSHOT_VALUE_TYPES.get(type(record[field]), "other")


def _snapshot_enum(record: dict, field: str, known_values: frozenset[str]) -> str:
    value_type = _snapshot_field_type(record, field)
    if value_type == "string":
        value = record[field]
        return value if value in known_values else "unknown"
    return value_type


def _chat_payload_summary(payload: dict) -> dict:
    """Summarize only fixed fields, known enums and counts from a chat response."""
    pagination = {field: {"type": _snapshot_field_type(payload, field)} for field in _SNAPSHOT_FIELDS}
    for field in _SNAPSHOT_MARKERS:
        if pagination[field]["type"] == "integer":
            marker = payload[field]
            pagination[field]["sign"] = "positive" if marker > 0 else "negative" if marker < 0 else "zero"

    chats_type = _snapshot_field_type(payload, "chats")
    chats = payload["chats"] if chats_type == "array" else []
    field_types = {field: Counter() for field in _SNAPSHOT_CHAT_FIELDS}
    type_status_counts: dict[str, Counter] = {}
    malformed_chats = 0
    for chat in chats:
        if not isinstance(chat, dict):
            malformed_chats += 1
            continue
        for field, counts in field_types.items():
            counts[_snapshot_field_type(chat, field)] += 1
        chat_type = _snapshot_enum(chat, "type", _SNAPSHOT_CHAT_TYPES)
        status = _snapshot_enum(chat, "status", _SNAPSHOT_CHAT_STATUSES)
        type_status_counts.setdefault(chat_type, Counter())[status] += 1

    return {
        "pagination": pagination,
        "chats_type": chats_type,
        "chat_count": len(chats) if chats_type == "array" else None,
        "malformed_chat_count": malformed_chats,
        "chat_field_types": field_types,
        "chat_type_status_counts": type_status_counts,
    }


def _chat_ids(chats: list) -> list[int]:
    return [
        chat_id for chat in chats
        if isinstance(chat, dict) and (chat_id := normalize_max_id(chat.get("id"))) is not None
    ]


def _invalid_chat_id_reasons(chats: list) -> Counter:
    reasons: Counter = Counter()
    for chat in chats:
        if not isinstance(chat, dict):
            continue
        value = chat.get("id")
        if normalize_max_id(value) is not None:
            continue
        kind = _snapshot_field_type(chat, "id")
        if kind == "integer":
            kind = "zero_integer" if value == 0 else "integer_outside_signed_64_bit"
        elif kind == "string":
            kind = "rejected_decimal_string" if re.fullmatch(r"-?[0-9]+", value) else "non_decimal_string"
        reasons[kind] += 1
    return reasons


def _chats_list_summary(payload: dict, requested_marker: int, snapshot_ids: set[int] | None) -> dict:
    summary = _chat_payload_summary(payload)
    marker = payload.get("marker")
    if type(marker) is not int:
        pagination_status = "unknown"
    elif marker <= 0:
        pagination_status = "end"
    elif marker == requested_marker:
        pagination_status = "repeated_marker"
    else:
        pagination_status = "more"
    summary["pagination_status"] = pagination_status
    has_more = payload.get("hasMore")
    if type(has_more) is bool:
        summary["has_more_flag"] = has_more

    chats = payload.get("chats")
    if not isinstance(chats, list):
        return summary
    chat_ids = _chat_ids(chats)
    unique_ids = set(chat_ids)
    summary["unique_chat_count"] = len(unique_ids)
    summary["duplicate_chat_count"] = len(chat_ids) - len(unique_ids)
    summary["invalid_chat_id_count"] = len(chats) - summary["malformed_chat_count"] - len(chat_ids)
    summary["invalid_chat_id_reasons"] = _invalid_chat_id_reasons(chats)
    summary["snapshot_overlap_count"] = len(unique_ids & snapshot_ids) if snapshot_ids is not None else None
    return summary


def _log_task_exception(task: "asyncio.Task") -> None:
    """Done-callback that logs any exception raised by a fire-and-forget task."""
    if not task.cancelled() and task.exception() is not None:
        log.exception("Unhandled exception in background task", exc_info=task.exception())


def safe_url(url: Any) -> str:
    """Strip the query string so a URL can be logged.

    Max signs its file and video links with a capability token in the query:
    whoever reads the log must not get access to the file itself, so only
    scheme://host/path is kept.

    This does NOT sanitize a secret embedded in the path - a Telegram file URL
    (https://api.telegram.org/file/bot<TOKEN>/...) stays readable, so such URLs
    must never be logged at all, sanitized or not.
    """
    if not url:
        return str(url)
    try:
        parts = urlsplit(str(url))
    except ValueError:
        return "<unparsable url>"
    if not parts.scheme and not parts.netloc:
        return "<non-url>"
    shown = f"{parts.scheme}://{parts.netloc}{parts.path}"
    return f"{shown}?…" if parts.query else shown

# The client presents itself as a regular web.max.ru browser session. The
# values below mirror what Chrome sends in its own hello packet; the HTTP
# headers and the hello payload are both built from them, so keep them
# consistent (user agent, Chrome version, OS) and bump APP_VERSION if Max
# starts rejecting it.
_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/152.0.0.0 Safari/537.36"
)
_DEVICE_NAME = "Google Chrome 152.0"
_OS_VERSION = "Linux"
_SCREEN = "1920x1080 1.0x"
_TIMEZONE = "Europe/Moscow"

_BROWSER_HEADERS = {
    "User-Agent": _USER_AGENT,
    "Accept-Language": "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7",
    "sec-ch-ua": '"Chromium";v="152", "Google Chrome";v="152", "Not?A_Brand";v="99"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Linux"',
}

_WS_HEADERS = {
    **_BROWSER_HEADERS,
    "Origin": "https://web.max.ru",
    "Cache-Control": "no-cache",
    "Pragma": "no-cache",
}

_HTTP_HEADERS = {
    **_BROWSER_HEADERS,
    "Origin": "https://web.max.ru",
    "Referer": "https://web.max.ru/",
    "Accept": "*/*",
    "Sec-Fetch-Dest": "empty",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Site": "cross-site",
}

# OK's video CDN rejects requests carrying the Origin header Max's own CDN expects,
# so video downloads use this variant instead of _HTTP_HEADERS.
_HTTP_HEADERS_NO_ORIGIN = {k: v for k, v in _HTTP_HEADERS.items() if k != "Origin"}


def _photo_upload_header(headers, name: str, known: set[str]) -> str:
    """Log recognised HTTP header values without parameters or arbitrary text."""
    value = headers.get(name) if headers is not None else None
    if not isinstance(value, str) or not value:
        return "unknown"
    value = value.partition(";")[0].strip().lower()
    return value if value in known else "other"


def _photo_upload_error_detail(error: Exception) -> str:
    # aiohttp's exception text can include a signed URL, a header or part of a response.
    message = getattr(error, "message", "")
    if isinstance(message, str):
        if message.startswith("Can not decode content-encoding: brotli (br)"):
            return "Brotli (br) response decoding is unavailable"
        if message.startswith("Can not decode content-encoding: zstandard (zstd)"):
            return "Zstandard (zstd) response decoding is unavailable"
    if isinstance(error, aiohttp.TooManyRedirects):
        return "HTTP redirect limit exceeded"
    if isinstance(error, aiohttp.ClientHttpProxyError):
        return "HTTP proxy rejected CONNECT"
    if isinstance(error, aiohttp.ContentTypeError):
        return "unexpected response content type"
    if isinstance(error, aiohttp.ClientResponseError):
        if isinstance(error.__cause__, aiohttp.http_exceptions.HttpProcessingError):
            return "HTTP response parser rejected the response"
        return "HTTP response rejected"
    if isinstance(error, TimeoutError):
        return "HTTP upload timed out"
    if isinstance(error, aiohttp.ClientPayloadError):
        return "HTTP response body could not be read or decoded"
    if isinstance(error, aiohttp.ClientConnectionError):
        return "HTTP connection failed"
    if isinstance(error, ValueError):
        return "invalid HTTP upload data or response"
    return "HTTP upload failed"


class OpCode(IntEnum):
    HEARTBEAT_PING = 1
    HANDSHAKE = 6
    AUTH_SNAPSHOT = 19
    LOGOUT = 20
    STICKER_STORE = 27
    ASSET_GET = 28
    FAVORITE_STICKER = 29
    CONTACT_GET = 32
    CONTACT_PRESENCE = 35
    CHAT_GET = 48
    GET_MESSAGES = 49
    CHATS_LIST = 53
    SEND_MESSAGE = 64
    EDIT_MESSAGE = 67
    PHOTO_UPLOAD = 80
    GET_VIDEO_URL = 83
    FILE_UPLOAD = 87
    GET_FILE_URL = 88
    DISPATCH = 128
    NOTIF_ATTACH = 136


@dataclass
class MaxMessage:
    chat_id: Any = None
    sender_id: Any = None
    text: str = ""
    timestamp: Any = None
    message_id: str = ""
    is_self: bool = False
    attaches: list = field(default_factory=list)
    link: dict = field(default_factory=dict)
    raw: dict = field(default_factory=dict)
    update_time: Any = None


class MaxLoginError(Exception):
    """Login stopped and requires operator attention."""


class MaxAuthorizationError(MaxLoginError):
    """The server ended the MAX session or rejected its login token."""


class MaxTokenRejectedError(MaxAuthorizationError):
    """A LOGIN error code explicitly rejected the configured token."""


@dataclass(frozen=True)
class ChatPickerSnapshot:
    own_id: int | None
    chats: tuple[dict, ...]
    marker: int | None


class MaxClient:
    WS_URL = "wss://api.oneme.ru/websocket"
    HEARTBEAT_SEC = 30
    RECONNECT_SEC = 5
    LOGIN_TIMEOUT_SEC = 15
    # An uploaded file is not attachable until the server reports it processed
    # (NOTIF_ATTACH). Sending earlier fails with "attachment.not.ready".
    ATTACH_READY_TIMEOUT_SEC = 60

    def __init__(self, token: str, device_id: str, chat_ids: str | None = None, debug: bool = False,
                 proxy_url: str | None = None, exclude_chat_ids: str | None = None,
                 *, chats_list_diagnostic: bool = False):
        self.token = token
        self.device_id = device_id
        self.debug = debug
        self._chats_list_diagnostic_pending = chats_list_diagnostic
        self.proxy_url = proxy_url
        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self._seq = 0
        self._my_id = None
        self.chat_picker_snapshot: ChatPickerSnapshot | None = None
        self._on_ready_cb = None
        self._on_message_cb = None
        self._callback_tasks: set[asyncio.Task] = set()
        self._heartbeat_task: asyncio.Task | None = None
        self._session: aiohttp.ClientSession | None = None
        self._dispatch_counter = 0
        self._pending: dict[tuple[int, int], asyncio.Future[tuple[int, dict] | None]] = {}
        # fileId (as str) → future resolved when NOTIF_ATTACH says it is processed
        self._attach_waiters: dict[str, asyncio.Future] = {}
        # Sent in the hello packet; the web client generates one per page load.
        self._client_session_id = int(time.time() * 1000)
        self._on_disconnect_cb = None
        self.chat_ids: list[int] = []
        if chat_ids:
            self.chat_ids.extend(map(int, map(str.strip, chat_ids.split(','))))
        self.exclude_chat_ids: list[int] = []
        if exclude_chat_ids:
            self.exclude_chat_ids.extend(map(int, map(str.strip, exclude_chat_ids.split(','))))

    # ── decorator API ──────────────────────────────────────────────

    def on_ready(self, func):
        self._on_ready_cb = func
        return func

    def on_message(self, func):
        self._on_message_cb = func
        return func

    def on_disconnect(self, func):
        self._on_disconnect_cb = func
        return func

    # ── transport ──────────────────────────────────────────────────

    @property
    def ready_session(self) -> object | None:
        """Identity of the authorized connection, while it can accept work."""
        if self._my_id is not None and self._ws is not None and not self._ws.closed:
            return self._ws
        return None

    def _next_seq(self) -> int:
        seq = self._seq
        self._seq = -32768 if seq == 32767 else seq + 1
        return seq

    async def _send_frame(self, ws, opcode: int, payload: dict, seq: int) -> None:
        if opcode == OpCode.SEND_MESSAGE:
            attaches = payload.get("message", {}).get("attaches") or []
            if sum(attach.get("_type") == "FILE" for attach in attaches) > 1:
                raise ValueError("MAX accepts at most one FILE attachment per message")
        frame = encode_frame(cmd=0, seq=seq, opcode=opcode, payload=payload)
        if opcode != OpCode.CHATS_LIST:
            payload_preview = json.dumps(payload, ensure_ascii=False, default=_json_default)
            log.debug(">>> SEND op=%d seq=%d | %s", opcode, seq, self._mask_sensitive(payload_preview)[:800])
        await ws.send_bytes(frame)

    async def _send(self, opcode: int, payload: dict) -> int:
        ws = self._ws
        if ws is None or ws.closed:
            raise ConnectionError("MAX WebSocket is closed")
        seq = self._next_seq()
        await self._send_frame(ws, opcode, payload, seq)
        return seq

    async def cmd(self, opcode: int, payload: dict, timeout: float = 10) -> dict:
        """Send a request and wait for the response (cmd=1 with same seq)."""
        outcome, response = await self._request(opcode, payload, timeout)
        return response if outcome == "ok" else {}

    async def _request(self, opcode: int, payload: dict, timeout: float = 10) -> tuple[str, dict]:
        ws = self._ws
        if ws is None or self.ready_session is None:
            return "disconnected", {}
        seq = self._next_seq()
        key = (opcode, seq)
        if key in self._pending:
            log.warning("MAX request sequence is still in use: op=%d seq=%d", opcode, seq)
            return "sequence_unavailable", {}
        fut = asyncio.get_running_loop().create_future()
        self._pending[key] = fut
        try:
            async with asyncio.timeout(timeout):
                await self._send_frame(ws, opcode, payload, seq)
                result = await fut
            if result is None or self.ready_session is not ws:
                return "disconnected", {}
            command, response = result
            return ("ok", response) if command == 1 else ("rejected", {})
        except asyncio.TimeoutError:
            log.warning("cmd timeout: op=%d seq=%d", opcode, seq)
            return "timeout", {}
        finally:
            if self._pending.get(key) is fut:
                del self._pending[key]

    async def _heartbeat_loop(self, ws):
        while self.ready_session is ws:
            await asyncio.sleep(self.HEARTBEAT_SEC)
            try:
                if self.ready_session is ws:
                    await self._send(OpCode.HEARTBEAT_PING, {"interactive": False})
                else:
                    break
            except Exception:
                log.exception("Heartbeat error, closing MAX WebSocket")
                await ws.close()
                break

    def _make_connector(self) -> ProxyConnector | None:
        """Build a SOCKS5/SOCKS4/HTTP proxy connector for self.proxy_url, or None."""
        if not self.proxy_url:
            return None
        return ProxyConnector.from_url(self.proxy_url)

    # ── main loop ──────────────────────────────────────────────────

    async def run(self):
        if self.debug:
            os.makedirs(DEBUG_DIR, exist_ok=True)

        async with aiohttp.ClientSession(headers=_BROWSER_HEADERS, connector=self._make_connector()) as session:
            self._session = session
            while True:
                try:
                    log.info("Connecting to %s ...", self.WS_URL)
                    async with session.ws_connect(
                        self.WS_URL, headers=_WS_HEADERS
                    ) as ws:
                        self._ws = ws
                        self._seq = 0
                        try:
                            async with aclosing(self._frames(ws)) as frames:
                                snapshot = await self._authorize(frames)
                                self._accept_snapshot(snapshot)
                                self._heartbeat_task = asyncio.create_task(self._heartbeat_loop(ws))
                                async for data in frames:
                                    await self._handle(data)
                        finally:
                            await self._end_connection()

                except MaxLoginError:
                    raise
                except Exception:
                    log.exception("Connection error", extra={"diagnostic_event": "max-connection-failed"})

                if self._on_disconnect_cb:
                    try:
                        await self._on_disconnect_cb()
                    except Exception:
                        log.exception("on_disconnect callback error")

                log.info(
                    "Reconnecting in %ds...", self.RECONNECT_SEC,
                    extra={"diagnostic_event": "max-reconnecting"},
                )
                await asyncio.sleep(self.RECONNECT_SEC)

    async def _frames(self, ws):
        while True:
            msg = await ws.receive()
            if msg.type == aiohttp.WSMsgType.BINARY:
                try:
                    data = decode_frame(msg.data)
                except Exception:
                    continue
                yield data
            elif msg.type == aiohttp.WSMsgType.TEXT:
                log.warning("Ignoring legacy text WebSocket frame")
            elif msg.type == aiohttp.WSMsgType.CLOSE:
                log.warning("MAX peer sent a WebSocket CLOSE frame (code=%s)", msg.data)
                return
            elif msg.type in (aiohttp.WSMsgType.CLOSING, aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                error = type(msg.data).__name__ if msg.type == aiohttp.WSMsgType.ERROR else None
                log.warning("MAX WebSocket receive ended (%s, code=%s, error=%s)", msg.type.name, ws.close_code, error)
                return

    async def _authorize(self, frames) -> dict:
        log.info("Connected. Sending handshake...")
        await self._login_request(frames, OpCode.HANDSHAKE, self._hello_payload())
        log.info("Handshake OK → sending auth token...")
        return await self._login_request(frames, OpCode.AUTH_SNAPSHOT, {
            "chatsCount": 10,
            "interactive": True,
            "token": self.token,
        })

    async def _login_request(self, frames, opcode: OpCode, payload: dict) -> dict:
        stage = "SESSION_INIT" if opcode == OpCode.HANDSHAKE else "LOGIN"
        deadline = asyncio.timeout(self.LOGIN_TIMEOUT_SEC)
        try:
            async with deadline:
                seq = await self._send(opcode, payload)
                async for data in frames:
                    self._check_logout(data["opcode"])
                    if data["opcode"] == OpCode.HEARTBEAT_PING:
                        await self._handle(data)
                    if data["opcode"] != opcode or data["seq"] != seq:
                        continue
                    if data["cmd"] == 1:
                        return data["payload"]
                    if data["cmd"] == 3:
                        raise self._login_error(stage, data["payload"])
        except TimeoutError as error:
            if not deadline.expired():
                raise
            raise MaxLoginError(f"MAX {stage}: timeout waiting for a response") from error
        raise ConnectionError(f"MAX WebSocket closed during {stage}")

    def _login_error(self, stage: str, payload: dict) -> MaxLoginError:
        codes = [payload.get(key) for key in ("error", "code", "errorCode")]
        if stage == "LOGIN":
            token_errors = {"login.token", "fail_login_token", "auth.token.invalid"}
            for value in codes:
                if isinstance(value, str) and value.casefold() in token_errors:
                    return MaxTokenRejectedError(f"MAX {stage}: {value.casefold()}")
            for value in codes:
                if isinstance(value, str) and value.casefold() in {"login.blocked", "login.flood"}:
                    return MaxLoginError(f"MAX {stage}: {value.casefold()}")
        for value in codes:
            if isinstance(value, str) and re.fullmatch(r"[\w.-]{1,64}", value, re.ASCII) and self.token not in value:
                return MaxLoginError(f"MAX {stage}: {value}")
        return MaxLoginError(f"MAX {stage}: server rejected the request")

    def _accept_snapshot(self, payload: dict) -> None:
        profile = payload.get("profile")
        contact = profile.get("contact") if isinstance(profile, dict) else None
        my_id = contact.get("id") if isinstance(contact, dict) else None
        if type(my_id) not in (int, str) or not my_id:
            raise MaxLoginError("MAX LOGIN: response is missing the account ID")
        self._my_id = my_id
        marker = payload.get("chatMarker")
        if type(marker) is not int or not 0 < marker < (1 << 63):
            marker = None
        chats = payload.get("chats")
        self.chat_picker_snapshot = ChatPickerSnapshot(
            normalize_max_id(my_id),
            tuple({key: chat[key] for key in _SNAPSHOT_CHAT_FIELDS if key in chat}
                  for chat in chats if isinstance(chat, dict)) if isinstance(chats, list) else (),
            marker,
        )
        log.info("Authorized!", extra={"diagnostic_event": "max-authorized"})
        auth_snapshot_log.info("MAX AUTH_SNAPSHOT: %s", json.dumps(_chat_payload_summary(payload), sort_keys=True))
        if self._chats_list_diagnostic_pending:
            self._chats_list_diagnostic_pending = False
            if marker is not None:
                snapshot_ids = set(_chat_ids(chats)) if isinstance(chats, list) else None
                self._start_callback(self._diagnose_chats_list(marker, snapshot_ids))
            else:
                chats_list_log.info('MAX CHATS_LIST: {"outcome": "skipped_invalid_chat_marker"}')
        if self.debug:
            self._dump_json("snapshot.json", payload)
        if self._on_ready_cb:
            self._start_callback(self._on_ready_cb(payload))

    async def _diagnose_chats_list(self, marker: int, snapshot_ids: set[int] | None) -> None:
        try:
            outcome, response = await self._request(OpCode.CHATS_LIST, {"marker": marker, "count": 10})
        except asyncio.CancelledError:
            chats_list_log.info('MAX CHATS_LIST: {"outcome": "disconnected"}')
            raise
        except (aiohttp.ClientError, OSError, RuntimeError):
            outcome, response = "transport_error", {}
        summary = _chats_list_summary(response, marker, snapshot_ids) if outcome == "ok" else {}
        summary["outcome"] = outcome
        chats_list_log.info("MAX CHATS_LIST: %s", json.dumps(summary, sort_keys=True))

    async def fetch_chats_page(self, marker: int) -> dict:
        response = await self.cmd(OpCode.CHATS_LIST, {"marker": marker, "count": 10})
        chats = response.get("chats")
        if isinstance(chats, list) and (reasons := _invalid_chat_id_reasons(chats)):
            chats_list_log.info("MAX CHATS_LIST invalid chat IDs: %s", json.dumps(reasons, sort_keys=True))
        return response

    async def _end_connection(self) -> None:
        self._ws = None
        self._my_id = None
        self.chat_picker_snapshot = None
        tasks = list(self._callback_tasks)
        if self._heartbeat_task is not None:
            tasks.append(self._heartbeat_task)
            self._heartbeat_task = None
        for task in tasks:
            task.cancel()
        for fut in self._pending.values():
            if not fut.done():
                fut.set_result(None)
        self._pending.clear()
        for fut in self._attach_waiters.values():
            if not fut.done():
                fut.set_result(False)
        self._attach_waiters.clear()
        await asyncio.gather(*tasks, return_exceptions=True)

    def _hello_payload(self) -> dict:
        """First packet (opcode 6), laid out like the web client's own."""
        return {
            "deviceId": self.device_id,
            "userAgent": {
                "deviceType": "WEB",
                "pushDeviceType": "WEBPUSH",
                "locale": "ru",
                "deviceLocale": "ru",
                "osVersion": _OS_VERSION,
                "deviceName": _DEVICE_NAME,
                "headerUserAgent": _USER_AGENT,
                "isPwa": False,
                "appVersion": APP_VERSION,
                "screen": _SCREEN,
                "timezone": _TIMEZONE,
            },
            "clientSessionId": self._client_session_id,
        }

    # ── event dispatcher ───────────────────────────────────────────

    @staticmethod
    def _check_logout(opcode: int) -> None:
        if opcode == OpCode.LOGOUT:
            raise MaxAuthorizationError("MAX ended the session")

    async def _handle(self, data: dict):
        op = data.get("opcode")
        cmd = data.get("cmd")
        seq = data.get("seq")
        payload = data.get("payload", {})

        self._check_logout(op)

        if cmd in (1, 3):
            fut = self._pending.get((op, seq))
            if fut is not None and not fut.done():
                fut.set_result((cmd, payload if cmd == 1 else {}))
            if op == OpCode.CHATS_LIST:
                return
            if cmd == 3:
                if op == OpCode.PHOTO_UPLOAD:
                    log.warning("MAX rejected the photo upload slot request (op=%s seq=%s)", op, seq)
                    return
                preview = json.dumps(payload, ensure_ascii=False, default=_json_default)
                log.warning("<<< ERROR op=%-4s seq=%s | %s", op, seq, self._mask_sensitive(preview)[:500])
                return
            if op == OpCode.HEARTBEAT_PING:
                log.debug("<<< HEARTBEAT RESPONSE seq=%s", seq)
                return
            if fut is not None:
                if op != OpCode.GET_MESSAGES:
                    log.debug("<<< RESP  op=%-4s seq=%s", op, seq)
                return

        if op == OpCode.DISPATCH:
            self._dispatch_counter += 1
            if self.debug and self._dispatch_counter <= 20:
                self._dump_json(f"dispatch_{self._dispatch_counter:04d}.json", payload)
            self.process_message(payload)
        elif op == OpCode.HEARTBEAT_PING and cmd == 0:
            log.debug("<<< HEARTBEAT PING — sending ACK")
            await self._send(OpCode.HEARTBEAT_PING, {"interactive": True})
        elif op == OpCode.NOTIF_ATTACH:
            self._resolve_attach_waiter(payload.get("fileId"), error=payload.get("error"))
        elif cmd != 1 and op != OpCode.CHATS_LIST:
            preview = json.dumps(payload, ensure_ascii=False, default=_json_default)
            log.info("<<< EVENT op=%-4s cmd=%-3s | %s", op, cmd, self._mask_sensitive(preview)[:500])

    def _resolve_attach_waiter(self, file_id, *, error=None) -> None:
        """Resolve the matching upload waiter with the server's processing outcome."""
        if file_id is None:
            return
        if error:
            log.warning("MAX failed to process attachment: fileId=%s", file_id)
        else:
            log.info("Attachment ready: fileId=%s", file_id)
        fut = self._attach_waiters.get(str(file_id))
        if fut is not None and not fut.done():
            fut.set_result(not error)

    def process_message(self, payload):
        if self._on_message_cb:
            msg = self._parse_message(payload)
            if (msg is not None
                and ((not self.chat_ids) or (msg.chat_id in self.chat_ids))
                and msg.chat_id not in self.exclude_chat_ids
                and msg.update_time is None):
                self._start_callback(self._on_message_cb(msg))

    def _start_callback(self, coroutine):
        task = asyncio.create_task(coroutine)
        self._callback_tasks.add(task)
        task.add_done_callback(self._callback_tasks.discard)
        task.add_done_callback(_log_task_exception)

    # ── WebSocket RPC: fetch contacts ──────────────────────────────

    async def fetch_contacts(self, contact_ids: list[Any]) -> dict:
        """Fetch contact info via WS opcode 32 for valid contact IDs."""
        ids = [contact_id for value in contact_ids if (contact_id := normalize_max_id(value)) is not None]
        if not ids:
            return {}
        resp = await self.cmd(OpCode.CONTACT_GET, {"contactIds": ids})
        if self.debug:
            self._dump_json("contacts_response.json", resp)
        log.info("fetch_contacts(%s) → keys: %s", ids, list(resp.keys()))
        return resp

    async def send_message(self, chat_id, text: str, elements=None, attaches=None) -> dict:
        """Send a message to a Max chat. Returns the server response.

        attaches: list of prepared MAX attachments.
        """
        if elements is None:
            elements = []
        cid = int(time.time() * 1000) * 1000 + random.randint(0, 999)
        message: dict[str, Any] = {"text": text, "cid": cid, "elements": elements}
        if attaches:
            message["attaches"] = attaches
        resp = await self.cmd(
            OpCode.SEND_MESSAGE,
            {
                "chatId": chat_id,
                "message": message,
                "notify": True,
            },
        )
        log.info("send_message(chat=%s, attaches=%d) → %s",
                 chat_id, len(attaches or []), "OK" if resp else "FAIL")
        return resp

    async def upload_photo(self, data: bytes) -> dict | None:
        """Prepare a native PHOTO attachment from a Telegram photo."""
        host = status = status_source = headers = redirected = None

        def failure(stage: str, detail: str, error: Exception | None = None) -> None:
            try:
                reason = HTTPStatus(status).phrase
            except ValueError:
                reason = "unknown"
            log.warning(
                "MAX photo upload failed: stage=%s host=%s status=%s status_source=%s reason=%s "
                "request_content_type=multipart/form-data file_content_type=image/jpeg "
                "response_content_type=%s response_content_encoding=%s bytes=%d redirected=%s "
                "error=%s detail=%s",
                stage, host or "unknown", status or "unknown", status_source or "unknown", reason,
                _photo_upload_header(headers, "Content-Type", {
                    "application/json", "application/problem+json", "application/xml",
                    "application/octet-stream", "text/plain", "text/html", "text/xml",
                }),
                _photo_upload_header(headers, "Content-Encoding", {"br", "zstd", "gzip", "deflate", "identity"}),
                len(data), "unknown" if redirected is None else "yes" if redirected else "no",
                type(error).__name__ if error is not None else "none", detail,
            )

        ws = self.ready_session
        if ws is None:
            return None
        slot = await self.cmd(OpCode.PHOTO_UPLOAD, {"count": 1, "profile": False})
        url = slot.get("url")
        if self.ready_session is not ws:
            failure("slot", "MAX connection changed")
            return None
        if not isinstance(url, str) or not url:
            failure("slot", "upload URL is missing")
            return None
        try:
            parsed = urlsplit(url)
            if parsed.scheme not in ("http", "https") or not parsed.hostname:
                failure("slot", "invalid HTTP upload URL")
                return None
            if re.fullmatch(r"[A-Za-z0-9.:-]{1,253}", parsed.hostname):
                host = parsed.hostname
            query = parse_qs(parsed.query, keep_blank_values=True)
        except ValueError as error:
            failure("slot", "invalid HTTP upload URL", error)
            return None
        photo_ids = set(query.get("photos", []) + query.get("photoIds", []))
        if len(photo_ids) > 1 or "" in photo_ids:
            failure("slot", "upload slot does not identify a single photo")
            return None
        photo_id = next(iter(photo_ids), None)

        session = self._session
        close_after = session is None or session.closed
        if close_after:
            session = aiohttp.ClientSession(headers=_BROWSER_HEADERS, connector=self._make_connector())
        stage = "http_request"
        try:
            form = aiohttp.FormData()
            form.add_field("file", data, filename="photo.jpg", content_type="image/jpeg")
            async with session.post(
                url, data=form, headers=_HTTP_HEADERS, timeout=aiohttp.ClientTimeout(total=300),
            ) as resp:
                status, status_source = resp.status, "response"
                headers = resp.headers
                redirected = bool(resp.history)
                if status != 200:
                    failure("http_status", "unexpected upload HTTP status")
                    return None
                stage = "http_json"
                result = await resp.json(content_type=None)
        except (aiohttp.ClientError, OSError, ValueError) as error:
            if isinstance(error, aiohttp.ClientResponseError):
                if status is None and error.status:
                    status, status_source = error.status, "exception"
                if headers is None:
                    headers = error.headers
                if error.history:
                    redirected = True
                    if status is None:
                        status, status_source = error.history[-1].status, "redirect"
                    if headers is None:
                        headers = error.history[-1].headers
            failure(stage, _photo_upload_error_detail(error), error)
            return None
        finally:
            if close_after:
                await session.close()

        if self.ready_session is not ws:
            failure("http_result", "MAX connection changed")
            return None
        if not isinstance(result, dict) or "error_msg" in result:
            failure("http_result", "invalid or rejected photo upload result")
            return None
        photos = result.get("photos")
        if not isinstance(photos, dict):
            failure("http_result", "photos mapping is missing")
            return None
        if photo_id is None:
            if len(photos) != 1:
                failure("http_result", "photo upload result is ambiguous")
                return None
            photo_id = next(iter(photos))
        photo = photos.get(photo_id)
        token = photo.get("token") if isinstance(photo, dict) else None
        if not isinstance(token, str) or not token.strip():
            failure("http_result", "expected photo token is missing")
            return None
        return {"_type": "PHOTO", "photoToken": token}

    async def upload_file(self, data: bytes, filename: str) -> dict | None:
        """Upload a file to Max and return an attach dict ready for send_message().

        Three steps: ask the server for an upload slot (opcode 87), POST the bytes
        there as multipart/form-data, then wait until the server reports the file
        processed (NOTIF_ATTACH) — attaching it any earlier is rejected with
        "attachment.not.ready". Returns None if any step fails.
        """
        ws = self._ws
        ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else ""
        resp = await self.cmd(
            OpCode.FILE_UPLOAD,
            {"name": filename, "size": len(data), "ext": ext, "count": 1},
        )
        info = (resp or {}).get("info") or []
        if not info or not isinstance(info[0], dict):
            log.warning("FILE_UPLOAD gave no upload info for %s: %s", filename, resp)
            return None

        slot = info[0]
        url = slot.get("url")
        file_id = slot.get("fileId")
        token = slot.get("token")
        if not (url and file_id and token):
            log.warning("FILE_UPLOAD info incomplete for %s: %s", filename, slot)
            return None

        # Register the waiter before uploading: the notification can arrive
        # before the POST call even returns.
        loop = asyncio.get_running_loop()
        ready: asyncio.Future[bool] = loop.create_future()
        file_key = str(file_id)
        self._attach_waiters[file_key] = ready
        try:
            if not await self._post_file(url, data, filename):
                return None
            try:
                if not await asyncio.wait_for(ready, timeout=self.ATTACH_READY_TIMEOUT_SEC):
                    return None
            except asyncio.TimeoutError:
                # Best effort: try attaching anyway, the server will say if it is early.
                log.warning("No NOTIF_ATTACH for %s (fileId=%s) in %ds — attaching anyway",
                            filename, file_id, self.ATTACH_READY_TIMEOUT_SEC)
            except asyncio.CancelledError:
                log.warning("Wait for attachment %s cancelled (connection lost?)", file_id)
                return None
        finally:
            if self._attach_waiters.get(file_key) is ready:
                del self._attach_waiters[file_key]

        if self._ws is not ws:
            return None

        return {
            "_type": "FILE",
            "fileId": file_id,
            "token": token,
            "name": slot.get("name") or filename,
            "size": len(data),
        }

    async def _post_file(self, url: str, data: bytes, filename: str) -> bool:
        """POST raw bytes to a Max upload URL as multipart/form-data."""
        session = getattr(self, "_session", None)
        close_after = False
        if session is None or session.closed:
            session = aiohttp.ClientSession(headers=_BROWSER_HEADERS, connector=self._make_connector())
            close_after = True
        try:
            form = aiohttp.FormData()
            form.add_field("file", data, filename=filename)
            async with session.post(
                url, data=form, headers=_HTTP_HEADERS,
                timeout=aiohttp.ClientTimeout(total=300),
            ) as resp:
                if resp.status == 200:
                    log.info("Uploaded %s (%d bytes) to Max", filename, len(data))
                    return True
                log.warning("Upload of %s failed — HTTP %d", filename, resp.status)
        except Exception:
            log.exception("Upload error for %s", filename)
        finally:
            if close_after:
                await session.close()
        return False

    async def download_file(self, url: str, omit_origin: bool = False) -> bytes | None:
        """Download a file by URL, returning raw bytes or None on failure.

        omit_origin: drop the Origin header for CDNs (e.g. OK's video CDN)
        that reject requests carrying the one Max's own CDN expects.
        """
        session = getattr(self, "_session", None)
        close_after = False
        if session is None or session.closed:
            session = aiohttp.ClientSession(headers=_BROWSER_HEADERS, connector=self._make_connector())
            close_after = True
        headers = _HTTP_HEADERS_NO_ORIGIN if omit_origin else _HTTP_HEADERS
        try:
            async with session.get(
                url, headers=headers,
                timeout=aiohttp.ClientTimeout(total=120),
            ) as resp:
                if resp.status == 200:
                    data = await resp.read()
                    log.info("Downloaded %s (%d bytes)", safe_url(url), len(data))
                    return data
                log.warning("Download failed %s — HTTP %d", safe_url(url), resp.status)
        except Exception:
            log.exception("Download error: %s", safe_url(url))
        finally:
            if close_after:
                await session.close()
        return None


    @staticmethod
    def _mask_sensitive(text: str) -> str:
        """Best-effort masking for secrets in logs."""
        masked = re.sub(r'("(?:token|photoToken)"\s*:\s*")[^"]+(")', r'\1***\2', text, flags=re.IGNORECASE)
        masked = re.sub(r'(MAX_TOKEN=)[^\s]+', r'\1***', masked, flags=re.IGNORECASE)
        return masked

    # ── message parsing ────────────────────────────────────────────

    def _parse_message(self, payload: dict) -> MaxMessage | None:
        msg_body = payload.get("message")
        if not msg_body or not isinstance(msg_body, dict):
            return None

        msg = MaxMessage(
            chat_id=payload.get("chatId"),
            sender_id=msg_body.get("sender"),
            text=msg_body.get("text", ""),
            timestamp=msg_body.get("time"),
            message_id=str(msg_body.get("id", "")),
            attaches=msg_body.get("attaches") or [],
            link=msg_body.get("link") or {},
            raw=payload,
            update_time=msg_body.get("updateTime"),
        )

        if self._my_id and msg.sender_id == self._my_id:
            msg.is_self = True

        return msg

    # ── debug helpers ──────────────────────────────────────────────

    @staticmethod
    def _dump_json(filename: str, data: dict) -> None:
        path = os.path.join(DEBUG_DIR, filename)
        try:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2, default=_json_default)
            log.info("Dumped %s (%d bytes)", path, os.path.getsize(path))
        except Exception:
            log.exception("Failed to dump %s", path)
