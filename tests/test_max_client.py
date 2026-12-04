"""Tests for app/max_client.py — OpCode enum and _parse_message."""

import asyncio
import gzip
import json
import logging
import math
import struct
from types import SimpleNamespace

import aiohttp
import lz4.block
import msgpack
import pytest
from unittest.mock import AsyncMock, Mock, patch

from app.max_client import (
    APP_VERSION,
    MaxAuthorizationError,
    MaxLoginError,
    MaxTokenRejectedError,
    MaxClient,
    MaxMessage,
    OpCode,
    _BROWSER_HEADERS,
    _USER_AGENT,
    decode_frame,
    encode_frame,
    safe_url,
)


class _FakeWebSocket:
    def __init__(self, messages):
        self.messages = messages
        self.index = 0
        self.closed = False
        self.close_code = None
        self.sent = []

    async def receive(self):
        try:
            return await self.__anext__()
        except StopAsyncIteration:
            return SimpleNamespace(type=aiohttp.WSMsgType.CLOSED, data=None)

    async def __anext__(self):
        if self.index >= len(self.messages):
            raise StopAsyncIteration
        message = self.messages[self.index]
        self.index += 1
        return message

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_value, traceback):
        self.closed = True
        return False

    async def send_bytes(self, frame):
        self.sent.append(frame)


class _FakeClientSession:
    def __init__(self, ws):
        self.ws = ws
        self.ws_connect_calls = 0

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_value, traceback):
        return False

    def ws_connect(self, *args, **kwargs):
        self.ws_connect_calls += 1
        return self.ws


# ---------------------------------------------------------------------------
# Binary WebSocket frame codec
# ---------------------------------------------------------------------------

class TestBinaryFrameCodec:
    def test_round_trip_preserves_header_and_payload(self):
        frame = encode_frame(
            cmd=0,
            seq=42,
            opcode=OpCode.SEND_MESSAGE,
            payload={"chatId": 7, "message": {"text": "hello"}},
        )

        assert len(frame[:10]) == 10
        assert decode_frame(frame) == {
            "cmd": 0,
            "seq": 42,
            "opcode": OpCode.SEND_MESSAGE,
            "payload": {"chatId": 7, "message": {"text": "hello"}},
        }

    def test_large_payload_is_lz4_compressed(self):
        payload = {"text": "x" * 200}
        frame = encode_frame(cmd=1, seq=3, opcode=OpCode.DISPATCH, payload=payload)

        plain_body = msgpack.packb(payload, use_bin_type=True, strict_types=True)
        compressed_body = frame[10:]
        expected_cof = math.ceil(len(plain_body) / len(compressed_body))

        assert frame[6] == expected_cof
        assert lz4.block.decompress(
            compressed_body,
            uncompressed_size=len(compressed_body) * expected_cof,
        ) == plain_body
        assert decode_frame(frame)["payload"] == payload

    def test_msgpack_bigint_extension_round_trips_id(self):
        big_id = 2**60 + 99
        body = msgpack.packb(
            {"id": msgpack.ExtType(1, msgpack.packb(big_id, use_bin_type=True))},
            use_bin_type=True,
        )
        frame = struct.pack(">BBhhB", 10, 0, 1, OpCode.SEND_MESSAGE, 0) + len(body).to_bytes(3, "big") + body

        assert decode_frame(frame)["payload"] == {"id": big_id}

    def test_header_uses_signed_sequence_and_opcode_fields(self):
        frame = encode_frame(cmd=3, seq=-1, opcode=300, payload={"error": "x"})

        assert frame[:7] == struct.pack(">BBhhB", 10, 3, -1, 300, 0)
        assert decode_frame(frame)["seq"] == -1

    async def test_send_uses_a_binary_websocket_frame(self):
        client = _make_client()
        client._ws = Mock(closed=False)
        client._ws.send_bytes = AsyncMock()

        await client._send(OpCode.HEARTBEAT_PING, {"interactive": False})

        frame = client._ws.send_bytes.await_args.args[0]
        assert decode_frame(frame)["opcode"] == OpCode.HEARTBEAT_PING

    async def test_send_wraps_sequence_after_signed_int16_maximum(self):
        client = _make_client()
        client._ws = Mock(closed=False)
        client._ws.send_bytes = AsyncMock()
        client._seq = 32767

        await client._send(OpCode.HEARTBEAT_PING, {"interactive": False})
        await client._send(OpCode.HEARTBEAT_PING, {"interactive": False})

        first, second = [call.args[0] for call in client._ws.send_bytes.await_args_list]
        assert decode_frame(first)["seq"] == 32767
        assert decode_frame(second)["seq"] == -32768

    def test_header_only_heartbeat_has_empty_payload(self):
        frame = (
            struct.pack(">BBhhB", 10, 0, 7, OpCode.HEARTBEAT_PING, 0)
            + b"\x00\x00\x00"
        )

        assert decode_frame(frame)["payload"] == {}

    def test_header_only_frame_of_any_opcode_has_empty_payload(self):
        """An empty response must decode, not stall the caller until timeout."""
        frame = (
            struct.pack(">BBhhB", 10, 1, 7, OpCode.GET_MESSAGES, 0)
            + b"\x00\x00\x00"
        )

        assert decode_frame(frame)["payload"] == {}

    def test_msgpack_nil_has_empty_payload(self):
        body = msgpack.packb(None)
        frame = (
            struct.pack(">BBhhB", 10, 1, 7, OpCode.HEARTBEAT_PING, 0)
            + len(body).to_bytes(3, "big")
            + body
        )

        assert decode_frame(frame)["payload"] == {}

    @pytest.mark.asyncio
    async def test_server_heartbeat_ping_sends_ack(self):
        client = _make_client()
        client._ws = Mock(closed=False)
        client._ws.send_bytes = AsyncMock()

        await client._handle({
            "opcode": OpCode.HEARTBEAT_PING,
            "cmd": 0,
            "seq": 7,
            "payload": {},
        })

        sent = decode_frame(client._ws.send_bytes.await_args.args[0])
        assert sent["opcode"] == OpCode.HEARTBEAT_PING
        assert sent["payload"] == {"interactive": True}

    @pytest.mark.asyncio
    async def test_run_skips_invalid_frame_without_reconnecting(self, caplog):
        client = _make_client()
        ws = _FakeWebSocket([
            SimpleNamespace(type=aiohttp.WSMsgType.BINARY, data=b"\x00"),
            SimpleNamespace(
                type=aiohttp.WSMsgType.BINARY,
                data=encode_frame(
                    cmd=1,
                    seq=7,
                    opcode=OpCode.HEARTBEAT_PING,
                    payload={},
                ),
            ),
            SimpleNamespace(type=aiohttp.WSMsgType.CLOSED, data=None),
        ])
        session = _FakeClientSession(ws)
        client._on_disconnect_cb = AsyncMock(side_effect=asyncio.CancelledError)

        with (
            patch("app.max_client.aiohttp.ClientSession", return_value=session),
            patch.object(client, "_handle", wraps=client._handle) as handle,
            caplog.at_level(logging.ERROR, logger="app.max_client"),
            pytest.raises(asyncio.CancelledError),
        ):
            await client.run()

        assert session.ws_connect_calls == 1
        assert handle.await_count == 1
        assert "Skipping short MAX frame" in caplog.text

    @pytest.mark.asyncio
    async def test_run_survives_unexpected_decoder_error(self):
        """A decoder failure outside the known exception types must not
        tear down the connection either."""
        client = _make_client()
        ws = _FakeWebSocket([
            SimpleNamespace(type=aiohttp.WSMsgType.BINARY, data=b"payload"),
            SimpleNamespace(
                type=aiohttp.WSMsgType.BINARY,
                data=encode_frame(
                    cmd=1,
                    seq=7,
                    opcode=OpCode.HEARTBEAT_PING,
                    payload={},
                ),
            ),
            SimpleNamespace(type=aiohttp.WSMsgType.CLOSED, data=None),
        ])
        session = _FakeClientSession(ws)
        client._on_disconnect_cb = AsyncMock(side_effect=asyncio.CancelledError)

        real_decode = decode_frame
        calls = 0

        def flaky_decode(frame):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise TypeError("decoder bug")
            return real_decode(frame)

        with (
            patch("app.max_client.aiohttp.ClientSession", return_value=session),
            patch("app.max_client.decode_frame", side_effect=flaky_decode),
            patch.object(client, "_handle", wraps=client._handle) as handle,
            pytest.raises(asyncio.CancelledError),
        ):
            await client.run()

        assert session.ws_connect_calls == 1
        assert handle.await_count == 1


class TestBinaryPayloadLogging:
    async def test_auth_snapshot_with_binary_field_reaches_ready_callback(self):
        client = _make_client()
        received = []

        @client.on_ready
        async def ready(snapshot):
            received.append(snapshot)

        payload = {"profile": {"contact": {"id": 9}}, "binary": b"\x00\xff"}
        client._accept_snapshot(payload)
        await asyncio.sleep(0)

        assert received == [payload]


def test_auth_snapshot_logs_pagination_and_chat_metadata_without_values(caplog):
    client = _make_client()
    payload = {
        "profile": {"contact": {"id": "private-account", "name": "private-name"}},
        "token": "private-token",
        "chatMarker": 123456789,
        "marker": -987654321,
        "nextMarker": 0,
        "hasMore": True,
        "chatsSync": "private-sync-value",
        "chatsCount": 10,
        "private-field-name": "private-field-value",
        "chats": [
            {"id": 123123123, "type": "DIALOG", "status": "ACTIVE",
             "participants": {"private-peer": 1}, "lastMessage": {"text": "private-message"}},
            {"id": "private-chat-id", "type": "GROUP_CHAT", "status": "ACTIVE", "title": "private-title"},
            {"type": "CHANNEL", "status": "LEFT", "participants": []},
            {"type": "private-chat-type", "status": "private-status", "title": None},
            {"status": 9},
            "private-malformed-chat",
        ],
    }
    with caplog.at_level(logging.INFO, logger="app.max_client"), patch.object(client, "_dump_json") as dump:
        client._accept_snapshot(payload)

    dump.assert_not_called()
    assert "private-" not in caplog.text
    for value in ("123456789", "987654321", "123123123"):
        assert value not in caplog.text
    entries = [record.getMessage() for record in caplog.records if record.name == "app.max_client.auth_snapshot"]
    assert len(entries) == 1
    assert json.loads(entries[0].removeprefix("MAX AUTH_SNAPSHOT: ")) == {
        "pagination": {
            "chatMarker": {"type": "integer", "sign": "positive"},
            "marker": {"type": "integer", "sign": "negative"},
            "nextMarker": {"type": "integer", "sign": "zero"},
            "hasMore": {"type": "boolean"},
            "chatsSync": {"type": "string"},
            "chatsCount": {"type": "integer"},
        },
        "chats_type": "array",
        "chat_count": 6,
        "malformed_chat_count": 1,
        "chat_field_types": {
            "id": {"integer": 1, "string": 1, "missing": 3},
            "type": {"string": 4, "missing": 1},
            "status": {"string": 4, "integer": 1},
            "title": {"string": 1, "null": 1, "missing": 3},
            "participants": {"map": 1, "array": 1, "missing": 3},
        },
        "chat_type_status_counts": {
            "DIALOG": {"ACTIVE": 1}, "GROUP_CHAT": {"ACTIVE": 1}, "CHANNEL": {"LEFT": 1},
            "unknown": {"unknown": 1}, "missing": {"integer": 1},
        },
    }


@pytest.mark.parametrize(("chat_fields", "chats_type", "chat_count"), [
    ({}, "missing", None),
    ({"chats": None}, "null", None),
    ({"chats": {"private-key": "private-value"}}, "map", None),
    ({"chats": []}, "array", 0),
])
def test_auth_snapshot_distinguishes_empty_chat_list_from_unavailable_count(
    caplog, chat_fields, chats_type, chat_count,
):
    client = _make_client()
    with caplog.at_level(logging.INFO, logger="app.max_client.auth_snapshot"):
        client._accept_snapshot({
            "profile": {"contact": {"id": 9}}, "chatMarker": None, "marker": False, **chat_fields,
        })

    summary = json.loads(caplog.records[0].getMessage().removeprefix("MAX AUTH_SNAPSHOT: "))
    assert summary["chats_type"] == chats_type
    assert summary["chat_count"] == chat_count
    assert summary["pagination"]["chatMarker"] == {"type": "null"}
    assert summary["pagination"]["marker"] == {"type": "boolean"}
    assert summary["pagination"]["nextMarker"] == {"type": "missing"}


def _chats_list_logs(caplog):
    prefix = "MAX CHATS_LIST: "
    return [
        json.loads(record.getMessage().removeprefix(prefix))
        for record in caplog.records if record.name == "app.max_client.chats_list"
    ]


async def test_chats_list_diagnostic_uses_one_wire_request_and_logs_only_metadata(caplog):
    client = MaxClient("private-token", "device", chats_list_diagnostic=True)
    request_marker = 123456789
    reply_marker = 987654321
    login = {
        "profile": {"contact": {"id": "private-account"}},
        "chatMarker": request_marker,
        "chats": [{"id": "192837465"}],
    }
    page = {
        "marker": reply_marker,
        "hasMore": True,
        "chats": [
            {"id": 192837465, "type": "DIALOG", "status": "ACTIVE", "title": "private-title"},
            {"id": "192837465", "type": "DIALOG", "status": "ACTIVE"},
            {"id": -222333444, "type": "CHANNEL", "status": "LEFT"},
            {"id": "private-invalid-id", "type": "private-type", "status": "private-status"},
            None,
        ],
        "private-field": {"message": {"text": "private-message"}},
    }

    class ReplyingSocket(_FakeWebSocket):
        async def send_bytes(self, frame):
            await super().send_bytes(frame)
            seq = decode_frame(frame)["seq"]
            await client._handle(decode_frame(_reply(OpCode.CHATS_LIST, seq, page).data))

    ws = ReplyingSocket([])
    client._ws = ws
    with caplog.at_level(logging.DEBUG, logger="app.max_client"):
        client._accept_snapshot(login)
        await asyncio.gather(*client._callback_tasks)
        await client._end_connection()
        next_ws = ReplyingSocket([])
        client._ws = next_ws
        client._accept_snapshot({**login, "chatMarker": reply_marker})
        await asyncio.sleep(0)

    assert [decode_frame(frame) for frame in ws.sent] == [
        {"cmd": 0, "seq": 0, "opcode": 53, "payload": {"marker": request_marker, "count": 10}},
    ]
    assert not next_ws.sent
    assert not client._pending
    [summary] = _chats_list_logs(caplog)
    assert summary["outcome"] == "ok"
    assert summary["pagination_status"] == "more"
    assert summary["has_more_flag"] is True
    assert summary["pagination"]["marker"] == {"type": "integer", "sign": "positive"}
    assert summary["chat_count"] == 5
    assert summary["malformed_chat_count"] == 1
    assert summary["unique_chat_count"] == 2
    assert summary["duplicate_chat_count"] == 1
    assert summary["invalid_chat_id_count"] == 1
    assert summary["snapshot_overlap_count"] == 1
    assert summary["chat_type_status_counts"] == {
        "DIALOG": {"ACTIVE": 2}, "CHANNEL": {"LEFT": 1}, "unknown": {"unknown": 1},
    }
    for value in ("private-", str(request_marker), str(reply_marker), "192837465", "222333444"):
        assert value not in caplog.text


@pytest.mark.parametrize(("enabled", "marker", "expected"), [
    (False, 17, []),
    (True, None, [{"outcome": "skipped_invalid_chat_marker"}]),
    (True, True, [{"outcome": "skipped_invalid_chat_marker"}]),
    (True, "17", [{"outcome": "skipped_invalid_chat_marker"}]),
    (True, 0, [{"outcome": "skipped_invalid_chat_marker"}]),
    (True, -17, [{"outcome": "skipped_invalid_chat_marker"}]),
    (True, 1 << 63, [{"outcome": "skipped_invalid_chat_marker"}]),
])
async def test_chats_list_diagnostic_skips_without_opt_in_or_valid_first_marker(caplog, enabled, marker, expected):
    client = MaxClient("token", "device", chats_list_diagnostic=enabled)
    ws = _FakeWebSocket([])
    client._ws = ws
    login = {"profile": {"contact": {"id": 9}}}
    with caplog.at_level(logging.INFO, logger="app.max_client.chats_list"):
        client._accept_snapshot({**login, "chatMarker": marker})
        client._accept_snapshot({**login, "chatMarker": 23})
        await asyncio.sleep(0)
    assert not ws.sent
    assert _chats_list_logs(caplog) == expected


@pytest.mark.parametrize(("reply", "status"), [
    ({"marker": 0, "chats": []}, "end"),
    ({"marker": -1, "chats": []}, "end"),
    ({"marker": 17, "chats": []}, "repeated_marker"),
    ({"marker": "private-marker", "chats": []}, "unknown"),
    ({}, "unknown"),
])
async def test_chats_list_diagnostic_reports_pagination_status_for_one_response(caplog, reply, status):
    client = _make_client()
    with (
        caplog.at_level(logging.INFO, logger="app.max_client.chats_list"),
        patch.object(client, "_request", AsyncMock(return_value=("ok", reply))) as request,
    ):
        await client._diagnose_chats_list(17, None)

    request.assert_awaited_once_with(OpCode.CHATS_LIST, {"marker": 17, "count": 10})
    [summary] = _chats_list_logs(caplog)
    assert summary["outcome"] == "ok"
    assert summary["pagination_status"] == status
    assert summary["chat_count"] == (0 if "chats" in reply else None)
    assert "private-marker" not in caplog.text


async def test_chats_list_diagnostic_distinguishes_rejection_from_empty_success(caplog):
    client = MaxClient("private-token", "device", chats_list_diagnostic=True)

    class RejectingSocket(_FakeWebSocket):
        async def send_bytes(self, frame):
            await super().send_bytes(frame)
            seq = decode_frame(frame)["seq"]
            payload = {"error": "private-error", "chats": [{"id": "private-id"}]}
            await client._handle(decode_frame(_reply(OpCode.CHATS_LIST, seq, payload, cmd=3).data))

    ws = RejectingSocket([])
    client._ws = ws
    with caplog.at_level(logging.DEBUG, logger="app.max_client"):
        client._accept_snapshot({"profile": {"contact": {"id": 9}}, "chatMarker": 17})
        await asyncio.gather(*client._callback_tasks)

    assert len(ws.sent) == 1
    assert not client._pending
    assert _chats_list_logs(caplog) == [{"outcome": "rejected"}]
    assert "private-" not in caplog.text


async def test_chats_list_diagnostic_times_out_without_retry(caplog):
    client = MaxClient("token", "device", chats_list_diagnostic=True)
    ws = _FakeWebSocket([])
    client._ws = ws
    request = client._request

    async def request_with_short_timeout(opcode, payload):
        return await request(opcode, payload, timeout=0.001)

    with (
        caplog.at_level(logging.INFO, logger="app.max_client.chats_list"),
        patch.object(client, "_request", request_with_short_timeout),
    ):
        client._accept_snapshot({"profile": {"contact": {"id": 9}}, "chatMarker": 17})
        await asyncio.gather(*client._callback_tasks)

    assert _chats_list_logs(caplog) == [{"outcome": "timeout"}]
    assert len(ws.sent) == 1
    assert not client._pending


async def test_chats_list_diagnostic_does_not_retry_after_disconnect(caplog):
    client = MaxClient("token", "device", chats_list_diagnostic=True)
    first_ws = _FakeWebSocket([])
    client._ws = first_ws
    login = {"profile": {"contact": {"id": 9}}, "chatMarker": 17}
    with caplog.at_level(logging.INFO, logger="app.max_client.chats_list"):
        client._accept_snapshot(login)
        await asyncio.sleep(0)
        await client._end_connection()
        next_ws = _FakeWebSocket([])
        client._ws = next_ws
        client._accept_snapshot(login)
        await asyncio.sleep(0)

    assert _chats_list_logs(caplog) == [{"outcome": "disconnected"}]
    assert len(first_ws.sent) == 1
    assert not next_ws.sent
    assert not client._pending


class TestHelloPayload:
    """Handshake packet must look like the web client's own hello."""

    def test_repeats_the_web_client_field_set(self):
        client = _make_client()
        hello = client._hello_payload()

        assert hello["deviceId"] == "dev"
        assert hello["clientSessionId"] == client._client_session_id
        assert hello["userAgent"] == {
            "deviceType": "WEB",
            "pushDeviceType": "WEBPUSH",
            "locale": "ru",
            "deviceLocale": "ru",
            "osVersion": "Linux",
            "deviceName": "Google Chrome 152.0",
            "headerUserAgent": _USER_AGENT,
            "isPwa": False,
            "appVersion": APP_VERSION,
            "screen": "1920x1080 1.0x",
            "timezone": "Europe/Moscow",
        }

    def test_user_agent_matches_http_headers(self):
        """hello and the HTTP headers must present the same browser."""
        client = _make_client()
        ua = client._hello_payload()["userAgent"]

        assert ua["headerUserAgent"] == _BROWSER_HEADERS["User-Agent"]
        assert '"152"' in _BROWSER_HEADERS["sec-ch-ua"]
        assert _BROWSER_HEADERS["sec-ch-ua-platform"] == '"Linux"'

    def test_client_session_id_captured_once_at_init(self):
        with patch("app.max_client.time.time", return_value=1_700_000_000.5):
            client = MaxClient(token="tok", device_id="dev")
        assert client._client_session_id == 1_700_000_000_500

    def test_hello_survives_a_wire_round_trip(self):
        client = _make_client()
        frame = encode_frame(cmd=0, seq=0, opcode=OpCode.HANDSHAKE, payload=client._hello_payload())
        assert decode_frame(frame)["payload"] == client._hello_payload()


@pytest.mark.parametrize(
    ("opcode", "cmd", "payload"),
    [
        (OpCode.LOGOUT, 0, {}),
        (OpCode.AUTH_SNAPSHOT, 3, {"error": "FAIL_LOGIN_TOKEN"}),
        (OpCode.AUTH_SNAPSHOT, 3, {"error": "auth.token.invalid"}),
        (OpCode.AUTH_SNAPSHOT, 3, {"code": "FAIL_LOGIN_TOKEN"}),
        (OpCode.AUTH_SNAPSHOT, 3, {"error": "login.token"}),
    ],
)
async def test_terminal_auth_event_closes_connection_without_reconnect(opcode, cmd, payload):
    client = _make_client()
    ws = _FakeWebSocket([
        SimpleNamespace(
            type=aiohttp.WSMsgType.BINARY,
            data=encode_frame(cmd=1, seq=0, opcode=OpCode.HANDSHAKE, payload={}),
        ),
        SimpleNamespace(
            type=aiohttp.WSMsgType.BINARY,
            data=encode_frame(cmd=1, seq=1, opcode=OpCode.AUTH_SNAPSHOT,
                              payload={"profile": {"contact": {"id": 9}}}),
        ),
        SimpleNamespace(
            type=aiohttp.WSMsgType.BINARY,
            data=encode_frame(cmd=cmd, seq=1, opcode=opcode, payload=payload),
        ),
    ])
    if opcode == OpCode.AUTH_SNAPSHOT:
        # The server rejected the first login request.
        ws.messages.pop(1)
    session = _FakeClientSession(ws)
    disconnect = client.on_disconnect(AsyncMock())
    ready = client.on_ready(AsyncMock())

    with patch("app.max_client.aiohttp.ClientSession", return_value=session):
        with pytest.raises(MaxAuthorizationError) as failure:
            await asyncio.wait_for(client.run(), timeout=1)

    assert isinstance(failure.value, MaxTokenRejectedError) is (opcode == OpCode.AUTH_SNAPSHOT)
    assert session.ws_connect_calls == 1
    assert ws.closed and client.ready_session is None
    assert [decode_frame(frame)["opcode"] for frame in ws.sent] == [
        OpCode.HANDSHAKE, OpCode.AUTH_SNAPSHOT,
    ]
    disconnect.assert_not_awaited()
    ready.assert_not_awaited()
    assert not client._callback_tasks


def _reply(opcode, seq, payload=None, cmd=1):
    return SimpleNamespace(type=aiohttp.WSMsgType.BINARY,
                           data=encode_frame(cmd, seq, opcode, payload or {}))


@pytest.mark.parametrize("code", ["login.blocked", "login.flood", "session.state", "proto.state", "other.error"])
async def test_login_error_stops_without_rejecting_the_token(code):
    client = _make_client()
    ws = _FakeWebSocket([_reply(OpCode.HANDSHAKE, 0), _reply(OpCode.AUTH_SNAPSHOT, 1, {"error": code}, cmd=3)])
    session = _FakeClientSession(ws)
    with patch("app.max_client.aiohttp.ClientSession", return_value=session):
        with pytest.raises(MaxLoginError, match=code) as failure:
            await client.run()
    assert not isinstance(failure.value, MaxAuthorizationError)
    assert session.ws_connect_calls == 1
    assert ws.closed and client.ready_session is None


async def test_token_error_in_message_alone_does_not_confirm_rejection():
    client = _make_client()
    ws = _FakeWebSocket([
        _reply(OpCode.HANDSHAKE, 0),
        _reply(OpCode.AUTH_SNAPSHOT, 1, {"message": "FAIL_LOGIN_TOKEN"}, cmd=3),
    ])
    with patch("app.max_client.aiohttp.ClientSession", return_value=_FakeClientSession(ws)):
        with pytest.raises(MaxLoginError) as failure:
            await client.run()
    assert not isinstance(failure.value, MaxTokenRejectedError)
    assert ws.closed


async def test_handshake_error_stops_before_sending_login():
    client = _make_client()
    ws = _FakeWebSocket([_reply(OpCode.HANDSHAKE, 0, {"error": "proto.state"}, cmd=3)])
    with patch("app.max_client.aiohttp.ClientSession", return_value=_FakeClientSession(ws)):
        with pytest.raises(MaxLoginError, match="SESSION_INIT.*proto.state"):
            await client.run()
    assert [decode_frame(frame)["opcode"] for frame in ws.sent] == [OpCode.HANDSHAKE]
    assert ws.closed


async def test_empty_login_snapshot_does_not_make_client_ready(caplog):
    client = _make_client()
    ready = client.on_ready(AsyncMock())
    ws = _FakeWebSocket([_reply(OpCode.HANDSHAKE, 0), _reply(OpCode.AUTH_SNAPSHOT, 1)])
    with (
        patch("app.max_client.aiohttp.ClientSession", return_value=_FakeClientSession(ws)),
        caplog.at_level(logging.INFO, logger="app.max_client"),
    ):
        with pytest.raises(MaxLoginError, match="missing the account ID"):
            await client.run()
    ready.assert_not_called()
    assert ws.closed and client.ready_session is None
    assert not any(record.name == "app.max_client.auth_snapshot" for record in caplog.records)


async def test_login_timeout_ignores_unmatched_and_duplicate_responses():
    class WaitingSocket(_FakeWebSocket):
        async def __anext__(self):
            if self.index == len(self.messages):
                await asyncio.Future()
            return await super().__anext__()

    client = _make_client()
    client.LOGIN_TIMEOUT_SEC = 0.02
    ws = WaitingSocket([
        _reply(OpCode.HANDSHAKE, 0),
        _reply(OpCode.HANDSHAKE, 0),
        _reply(OpCode.AUTH_SNAPSHOT, 9, {"error": "login.token"}, cmd=3),
    ])
    session = _FakeClientSession(ws)
    with patch("app.max_client.aiohttp.ClientSession", return_value=session):
        with pytest.raises(MaxLoginError, match="LOGIN: timeout"):
            await asyncio.wait_for(client.run(), timeout=1)
    assert [decode_frame(frame)["opcode"] for frame in ws.sent] == [OpCode.HANDSHAKE, OpCode.AUTH_SNAPSHOT]
    assert session.ws_connect_calls == 1
    assert ws.closed and client.ready_session is None


async def test_disconnect_releases_old_work_and_authorizes_again():
    client = _make_client()
    client.RECONNECT_SEC = 0
    old_callback_started = asyncio.Event()
    old_callback_finished = asyncio.Event()
    pending_started = asyncio.Event()

    class DisconnectingSocket(_FakeWebSocket):
        async def __anext__(self):
            if self.index == len(self.messages):
                await old_callback_started.wait()
                await pending_started.wait()
            return await super().__anext__()

        async def send_bytes(self, frame):
            await super().send_bytes(frame)
            if decode_frame(frame)["opcode"] == OpCode.CONTACT_GET:
                pending_started.set()

    snapshot = {"profile": {"contact": {"id": 9}}}
    login = [_reply(OpCode.HANDSHAKE, 0), _reply(OpCode.AUTH_SNAPSHOT, 1, snapshot)]
    first_ws = DisconnectingSocket(login)
    second_ws = _FakeWebSocket([*login, _reply(OpCode.LOGOUT, 0, cmd=0)])
    session = _FakeClientSession(first_ws)
    rpc = None

    @client.on_ready
    async def ready(payload):
        try:
            assert client.ready_session is first_ws
            old_callback_started.set()
            await asyncio.Future()
        finally:
            old_callback_finished.set()

    @client.on_disconnect
    async def disconnected():
        assert client.ready_session is None
        assert old_callback_finished.is_set()
        assert await rpc == {}
        session.ws = second_ws

    async def pending_rpc():
        await old_callback_started.wait()
        return await client.cmd(OpCode.CONTACT_GET, {})

    rpc = asyncio.create_task(pending_rpc())
    with patch("app.max_client.aiohttp.ClientSession", return_value=session):
        with pytest.raises(MaxAuthorizationError):
            await asyncio.wait_for(client.run(), timeout=1)
    assert session.ws_connect_calls == 2
    assert [decode_frame(frame)["opcode"] for frame in second_ws.sent] == [OpCode.HANDSHAKE, OpCode.AUTH_SNAPSHOT]
    assert not client._pending and client.ready_session is None


async def test_auth_error_for_another_opcode_is_not_terminal():
    client = _make_client()
    await client._handle({
        "opcode": OpCode.SEND_MESSAGE, "cmd": 3, "seq": 7,
        "payload": {"error": "FAIL_LOGIN_TOKEN"},
    })


async def test_rpc_registers_before_sending_and_matches_opcode():
    client = _make_client()
    ws = _FakeWebSocket([])
    client._ws = ws
    client._my_id = 9

    async def send(frame):
        seq = decode_frame(frame)["seq"]
        await client._handle({"opcode": OpCode.CHAT_GET, "cmd": 1, "seq": seq, "payload": {"wrong": True}})
        await client._handle({"opcode": OpCode.CONTACT_GET, "cmd": 1, "seq": seq, "payload": {"ok": True}})

    ws.send_bytes = send
    assert await client.cmd(OpCode.CONTACT_GET, {}, timeout=0.1) == {"ok": True}
    assert not client._pending


class TestUnclaimedErrorResponse:
    """An error reply nobody waits for (hello, auth) must not vanish silently."""

    @pytest.mark.asyncio
    async def test_cmd3_without_pending_future_is_logged(self, caplog):
        client = _make_client()
        with caplog.at_level(logging.WARNING, logger="app.max_client"):
            await client._handle({
                "opcode": OpCode.AUTH_SNAPSHOT,
                "cmd": 3,
                "seq": 7,
                "payload": {"error": "auth.temporarily.unavailable"},
            })

        errors = [r for r in caplog.records
                  if r.levelno == logging.WARNING and "<<< ERROR" in r.message]
        assert errors, "unclaimed cmd=3 response must reach the log"
        assert "auth.temporarily.unavailable" in errors[0].message

    @pytest.mark.asyncio
    async def test_event_is_not_mistaken_for_error(self, caplog):
        client = _make_client()
        with caplog.at_level(logging.WARNING, logger="app.max_client"):
            await client._handle({
                "opcode": OpCode.DISPATCH,
                "cmd": 0,
                "seq": 0,
                "payload": {"chatId": 1, "message": {"id": 1}},
            })

        assert not [r for r in caplog.records if "<<< ERROR" in r.message]


def test_current_max_app_version():
    assert APP_VERSION == "26.11.9"


# ---------------------------------------------------------------------------
# OpCode enum
# ---------------------------------------------------------------------------

class TestOpCode:
    """Validate that all expected opcodes exist with their correct integer values."""

    def test_heartbeat_ping(self):
        assert OpCode.HEARTBEAT_PING == 1

    def test_handshake(self):
        assert OpCode.HANDSHAKE == 6

    def test_auth_snapshot(self):
        assert OpCode.AUTH_SNAPSHOT == 19

    def test_logout(self):
        assert OpCode.LOGOUT == 20

    def test_sticker_store(self):
        assert OpCode.STICKER_STORE == 27

    def test_asset_get(self):
        assert OpCode.ASSET_GET == 28

    def test_favorite_sticker(self):
        assert OpCode.FAVORITE_STICKER == 29

    def test_contact_get(self):
        assert OpCode.CONTACT_GET == 32

    def test_contact_presence(self):
        assert OpCode.CONTACT_PRESENCE == 35

    def test_chat_get(self):
        assert OpCode.CHAT_GET == 48

    def test_send_message(self):
        assert OpCode.SEND_MESSAGE == 64

    def test_edit_message(self):
        assert OpCode.EDIT_MESSAGE == 67

    def test_dispatch(self):
        assert OpCode.DISPATCH == 128

    def test_all_values_are_ints(self):
        for member in OpCode:
            assert isinstance(member.value, int), f"{member.name} is not an int"

    def test_no_duplicate_values(self):
        values = [m.value for m in OpCode]
        assert len(values) == len(set(values)), "Duplicate opcode values found"

    def test_can_be_used_as_int(self):
        # IntEnum should compare equal to a plain int
        assert OpCode.HANDSHAKE == 6
        assert 6 == OpCode.HANDSHAKE


# ---------------------------------------------------------------------------
# MaxMessage dataclass defaults
# ---------------------------------------------------------------------------

class TestMaxMessageDefaults:
    def test_default_text_is_empty_string(self):
        msg = MaxMessage()
        assert msg.text == ""

    def test_default_is_self_is_false(self):
        msg = MaxMessage()
        assert msg.is_self is False

    def test_default_attaches_is_empty_list(self):
        msg = MaxMessage()
        assert msg.attaches == []

    def test_default_link_is_empty_dict(self):
        msg = MaxMessage()
        assert msg.link == {}

    def test_default_raw_is_empty_dict(self):
        msg = MaxMessage()
        assert msg.raw == {}

    def test_attaches_are_independent_instances(self):
        # mutable default via field(default_factory=...) must not be shared
        m1 = MaxMessage()
        m2 = MaxMessage()
        m1.attaches.append("x")
        assert m2.attaches == []


# ---------------------------------------------------------------------------
# MaxClient._parse_message
# ---------------------------------------------------------------------------

def _make_client() -> MaxClient:
    return MaxClient(token="tok", device_id="dev")


class TestParseMessage:
    """Tests for _parse_message — the only complex pure-ish method."""

    def test_returns_none_when_no_message_key(self):
        client = _make_client()
        assert client._parse_message({}) is None

    def test_returns_none_when_message_is_not_dict(self):
        client = _make_client()
        assert client._parse_message({"message": "oops"}) is None
        assert client._parse_message({"message": 42}) is None
        assert client._parse_message({"message": None}) is None

    def test_basic_text_message(self):
        client = _make_client()
        payload = {
            "chatId": 100,
            "message": {
                "sender": 7,
                "text": "Hello",
                "time": 1700000000000,
                "id": "abc123",
            },
        }
        msg = client._parse_message(payload)
        assert msg is not None
        assert msg.chat_id == 100
        assert msg.sender_id == 7
        assert msg.text == "Hello"
        assert msg.timestamp == 1700000000000
        assert msg.message_id == "abc123"

    def test_message_id_is_always_string(self):
        client = _make_client()
        payload = {"chatId": 1, "message": {"id": 99999}}
        msg = client._parse_message(payload)
        assert isinstance(msg.message_id, str)
        assert msg.message_id == "99999"

    def test_missing_text_defaults_to_empty_string(self):
        client = _make_client()
        payload = {"chatId": 1, "message": {"sender": 1}}
        msg = client._parse_message(payload)
        assert msg.text == ""

    def test_attaches_populated(self):
        client = _make_client()
        attaches = [{"_type": "PHOTO", "url": "http://example.com/img.jpg"}]
        payload = {"chatId": 1, "message": {"attaches": attaches}}
        msg = client._parse_message(payload)
        assert msg.attaches == attaches

    def test_attaches_none_becomes_empty_list(self):
        client = _make_client()
        payload = {"chatId": 1, "message": {"attaches": None}}
        msg = client._parse_message(payload)
        assert msg.attaches == []

    def test_link_populated(self):
        client = _make_client()
        link = {"type": "FORWARD", "message": {"text": "original"}}
        payload = {"chatId": 1, "message": {"link": link}}
        msg = client._parse_message(payload)
        assert msg.link == link

    def test_link_none_becomes_empty_dict(self):
        client = _make_client()
        payload = {"chatId": 1, "message": {"link": None}}
        msg = client._parse_message(payload)
        assert msg.link == {}

    def test_raw_is_full_payload(self):
        client = _make_client()
        payload = {"chatId": 1, "message": {"text": "hi"}, "extra": "data"}
        msg = client._parse_message(payload)
        assert msg.raw is payload

    def test_is_self_false_when_my_id_not_set(self):
        client = _make_client()
        payload = {"chatId": 1, "message": {"sender": 42}}
        msg = client._parse_message(payload)
        assert msg.is_self is False

    def test_is_self_false_when_sender_differs(self):
        client = _make_client()
        client._my_id = 1
        payload = {"chatId": 1, "message": {"sender": 99}}
        msg = client._parse_message(payload)
        assert msg.is_self is False

    def test_is_self_true_when_sender_matches_my_id(self):
        client = _make_client()
        client._my_id = 42
        payload = {"chatId": 1, "message": {"sender": 42}}
        msg = client._parse_message(payload)
        assert msg.is_self is True

    def test_chat_id_none_when_absent(self):
        client = _make_client()
        payload = {"message": {"text": "no chat id"}}
        msg = client._parse_message(payload)
        assert msg.chat_id is None

    def test_empty_message_dict_returns_none(self):
        # Empty dict is falsy in Python, so _parse_message treats it as absent
        client = _make_client()
        payload = {"chatId": 5, "message": {}}
        msg = client._parse_message(payload)
        assert msg is None


# ---------------------------------------------------------------------------
# MaxClient constructor / basic state
# ---------------------------------------------------------------------------

class TestMaxClientInit:
    def test_token_stored(self):
        c = MaxClient(token="my_token", device_id="dev1")
        assert c.token == "my_token"

    def test_device_id_stored(self):
        c = MaxClient(token="tok", device_id="mydev")
        assert c.device_id == "mydev"

    def test_debug_default_false(self):
        c = MaxClient(token="tok", device_id="dev")
        assert c.debug is False

    def test_debug_explicit_true(self):
        c = MaxClient(token="tok", device_id="dev", debug=True)
        assert c.debug is True

    def test_initial_seq_is_zero(self):
        c = MaxClient(token="tok", device_id="dev")
        assert c._seq == 0

    def test_initial_my_id_is_none(self):
        c = MaxClient(token="tok", device_id="dev")
        assert c._my_id is None

    def test_ws_url_constant(self):
        assert MaxClient.WS_URL == "wss://api.oneme.ru/websocket"

    def test_heartbeat_sec_constant(self):
        assert MaxClient.HEARTBEAT_SEC == 30

    def test_reconnect_sec_constant(self):
        assert MaxClient.RECONNECT_SEC == 5

    def test_on_disconnect_cb_initial_none(self):
        c = MaxClient(token="tok", device_id="dev")
        assert c._on_disconnect_cb is None

    def test_on_disconnect_decorator_registers_callback(self):
        c = MaxClient(token="tok", device_id="dev")

        @c.on_disconnect
        async def my_handler():
            pass

        assert c._on_disconnect_cb is my_handler

    def test_on_disconnect_returns_function(self):
        c = MaxClient(token="tok", device_id="dev")

        async def my_handler():
            pass

        result = c.on_disconnect(my_handler)
        assert result is my_handler


    def test_chat_ids_are_not_shared_between_instances(self):
        c1 = MaxClient(token="tok", device_id="dev", chat_ids="1,2")
        c2 = MaxClient(token="tok", device_id="dev")
        assert c1.chat_ids == [1, 2]
        assert c2.chat_ids == []

    def test_proxy_url_default_none(self):
        c = MaxClient(token="tok", device_id="dev")
        assert c.proxy_url is None

    def test_proxy_url_stored(self):
        c = MaxClient(token="tok", device_id="dev", proxy_url="socks5://127.0.0.1:1080")
        assert c.proxy_url == "socks5://127.0.0.1:1080"

    def test_exclude_chat_ids_default_empty(self):
        c = MaxClient(token="tok", device_id="dev")
        assert c.exclude_chat_ids == []

    def test_exclude_chat_ids_parsed(self):
        c = MaxClient(token="tok", device_id="dev", exclude_chat_ids="-789,-012")
        assert c.exclude_chat_ids == [-789, -12]

    def test_exclude_chat_ids_are_not_shared_between_instances(self):
        c1 = MaxClient(token="tok", device_id="dev", exclude_chat_ids="1,2")
        c2 = MaxClient(token="tok", device_id="dev")
        assert c1.exclude_chat_ids == [1, 2]
        assert c2.exclude_chat_ids == []


# ---------------------------------------------------------------------------
# MaxClient.process_message — chat_ids / exclude_chat_ids filtering
# ---------------------------------------------------------------------------

def _payload(chat_id, message_id="1"):
    return {"chatId": chat_id, "message": {"id": message_id, "text": "hi"}}


class TestProcessMessageFiltering:
    async def _received(self, client: MaxClient, *payloads) -> list:
        received = []

        @client.on_message
        async def handler(msg):
            received.append(msg)

        for payload in payloads:
            client.process_message(payload)
        await asyncio.sleep(0)
        return received

    @pytest.mark.asyncio
    async def test_excluded_chat_is_skipped(self):
        client = MaxClient(token="tok", device_id="dev", exclude_chat_ids="42")
        received = await self._received(client, _payload(42))
        assert received == []

    @pytest.mark.asyncio
    async def test_non_excluded_chat_is_delivered(self):
        client = MaxClient(token="tok", device_id="dev", exclude_chat_ids="42")
        received = await self._received(client, _payload(99))
        assert [m.chat_id for m in received] == [99]

    @pytest.mark.asyncio
    async def test_exclude_wins_over_chat_ids_allowlist(self):
        client = MaxClient(token="tok", device_id="dev", chat_ids="42,99", exclude_chat_ids="42")
        received = await self._received(client, _payload(42), _payload(99))
        assert [m.chat_id for m in received] == [99]

    @pytest.mark.asyncio
    async def test_no_exclude_list_forwards_everything(self):
        client = MaxClient(token="tok", device_id="dev")
        received = await self._received(client, _payload(1), _payload(2))
        assert [m.chat_id for m in received] == [1, 2]


class TestMakeConnector:
    """Tests for MaxClient._make_connector."""

    def test_returns_none_without_proxy(self):
        c = MaxClient(token="tok", device_id="dev")
        assert c._make_connector() is None

    def test_builds_proxy_connector_from_url(self):
        c = MaxClient(token="tok", device_id="dev", proxy_url="socks5://user:pass@127.0.0.1:1080")

        with patch("app.max_client.ProxyConnector") as proxy_connector_cls:
            connector = c._make_connector()

        proxy_connector_cls.from_url.assert_called_once_with("socks5://user:pass@127.0.0.1:1080")
        assert connector is proxy_connector_cls.from_url.return_value


class TestMaskSensitive:
    def test_masks_token_field_in_json(self):
        text = '{"token":"secret-value","x":1}'
        masked = MaxClient._mask_sensitive(text)
        assert 'secret-value' not in masked
        assert '***' in masked

    def test_masks_max_token_env_like_string(self):
        text = 'MAX_TOKEN=my-secret-token DEBUG=true'
        masked = MaxClient._mask_sensitive(text)
        assert 'my-secret-token' not in masked
        assert 'MAX_TOKEN=***' in masked


# ---------------------------------------------------------------------------
# MaxClient.upload_file / send_message with attaches
# ---------------------------------------------------------------------------

_UPLOAD_INFO = {
    "info": [{
        "url": "https://file-ms.oneme.ru/upload/abc",
        "fileId": "file-uuid",
        "token": "tok-123",
        "name": "photo.jpg",
    }]
}


def _upload_client(cmd_response, post_ok=True):
    client = MaxClient(token="tok", device_id="dev")
    # These tests cover the upload slot and attach shape, not the wait for
    # NOTIF_ATTACH — no notification arrives, so keep that wait out of the way.
    client.ATTACH_READY_TIMEOUT_SEC = 0.01
    client.cmd = AsyncMock(return_value=cmd_response)
    client._post_file = AsyncMock(return_value=post_ok)
    return client


class TestUploadFile:
    @pytest.mark.asyncio
    async def test_returns_attach_on_success(self):
        client = _upload_client(_UPLOAD_INFO)

        attach = await client.upload_file(b"12345", "photo.jpg")

        assert attach == {
            "_type": "FILE",
            "fileId": "file-uuid",
            "token": "tok-123",
            "name": "photo.jpg",
            "size": 5,
        }

    @pytest.mark.asyncio
    async def test_requests_upload_slot_with_name_size_ext(self):
        client = _upload_client(_UPLOAD_INFO)

        await client.upload_file(b"12345", "report.PDF")

        payload = client.cmd.await_args.args[1]
        assert payload["name"] == "report.PDF"
        assert payload["size"] == 5
        assert payload["ext"] == "pdf"  # lowercased, no dot
        assert payload["count"] == 1

    @pytest.mark.asyncio
    async def test_uses_file_upload_opcode(self):
        client = _upload_client(_UPLOAD_INFO)

        await client.upload_file(b"x", "a.txt")

        assert client.cmd.await_args.args[0] == OpCode.FILE_UPLOAD

    @pytest.mark.asyncio
    async def test_filename_without_extension_sends_empty_ext(self):
        client = _upload_client(_UPLOAD_INFO)

        await client.upload_file(b"x", "README")

        assert client.cmd.await_args.args[1]["ext"] == ""

    @pytest.mark.asyncio
    async def test_returns_none_on_empty_response(self):
        client = _upload_client({})
        assert await client.upload_file(b"x", "a.txt") is None

    @pytest.mark.asyncio
    async def test_returns_none_when_info_missing_fields(self):
        client = _upload_client({"info": [{"url": "https://u", "fileId": "f"}]})  # no token
        assert await client.upload_file(b"x", "a.txt") is None

    @pytest.mark.asyncio
    async def test_returns_none_when_http_post_fails(self):
        client = _upload_client(_UPLOAD_INFO, post_ok=False)
        assert await client.upload_file(b"x", "a.txt") is None

    @pytest.mark.asyncio
    async def test_does_not_post_when_no_upload_slot(self):
        client = _upload_client({})

        await client.upload_file(b"x", "a.txt")

        client._post_file.assert_not_called()


@pytest.mark.parametrize("body", [
    {"photos": {}},
    {"photos": {"1": {"token": ""}}},
    {"photos": {"1": {"token": "x"}, "2": {"token": "y"}}},
    {"error_msg": "fixture upload error"},
])
async def test_upload_photo_rejects_missing_or_ambiguous_tokens(body):
    client = _make_client()
    client._ws = Mock(closed=False)
    client._my_id = 1
    client.cmd = AsyncMock(return_value={"url": "https://example.invalid/upload"})
    response = AsyncMock(status=200, headers={}, history=())
    response.json.return_value = body
    client._session = Mock(closed=False)
    client._session.post.return_value = AsyncMock()
    client._session.post.return_value.__aenter__.return_value = response

    assert await client.upload_photo(b"fixture") is None


@pytest.mark.parametrize("query, photos, expected, posts", [
    ("photos=9007199254740993", {"9007199254740993": {"token": "matched"}}, "matched", 1),
    ("photoIds=42", {"1": {"token": "other"}, "42": {"token": "matched"}}, "matched", 1),
    ("photoIds=42", {"43": {"token": "wrong-photo"}}, None, 1),
    ("photos=41&photoIds=42", {"42": {"token": "matched"}}, None, 0),
    ("photoIds=", {"42": {"token": "matched"}}, None, 0),
])
async def test_upload_photo_matches_the_slot_photo_id(query, photos, expected, posts):
    client = _make_client()
    client._ws = Mock(closed=False)
    client._my_id = 1
    client.cmd = AsyncMock(return_value={"url": f"https://example.invalid/upload?{query}"})
    response = AsyncMock(status=200, headers={}, history=())
    response.json.return_value = {"photos": photos}
    client._session = Mock(closed=False)
    client._session.post.return_value = AsyncMock()
    client._session.post.return_value.__aenter__.return_value = response

    result = await client.upload_photo(b"fixture")

    assert result == ({"_type": "PHOTO", "photoToken": expected} if expected is not None else None)
    assert client._session.post.call_count == posts


@pytest.mark.parametrize("shared_session", [False, True])
async def test_attachment_http_uses_supported_response_encodings(monkeypatch, shared_session):
    from aiohttp import web
    from aiohttp.test_utils import TestServer

    # Model an aiohttp installation without optional Brotli or Zstandard support.
    monkeypatch.setitem(aiohttp.ClientRequest.DEFAULT_HEADERS, "Accept-Encoding", "gzip, deflate")
    client = _make_client()
    client._ws = Mock(closed=False)
    client._my_id = 1
    requests = []

    async def attachment(request):
        encodings = {value.strip() for value in request.headers.get("Accept-Encoding", "").split(",")}
        requests.append((request.method, request.path, encodings, request.headers.get("Origin")))
        if encodings - {"gzip", "deflate"} or "gzip" not in encodings:
            return web.Response(status=406)

        if request.path == "/photo":
            body = b'{"photos":{"42":{"token":"fixture-photo-token"}}}'
            content_type = "application/json"
        else:
            body = b"fixture-attachment"
            content_type = "application/octet-stream"
        return web.Response(body=gzip.compress(body), content_type=content_type,
                            headers={"Content-Encoding": "gzip"})

    app = web.Application()
    app.router.add_post("/photo", attachment)
    app.router.add_post("/file", attachment)
    app.router.add_get("/download", attachment)

    async with TestServer(app) as server, aiohttp.ClientSession(headers=_BROWSER_HEADERS) as session:
        if shared_session:
            client._session = session
        client.cmd = AsyncMock(return_value={"url": str(server.make_url("/photo?photos=42"))})
        photo = await client.upload_photo(b"fixture-photo")
        file_uploaded = await client._post_file(str(server.make_url("/file")), b"fixture-file", "a.txt")
        download_url = str(server.make_url("/download"))
        download = await client.download_file(download_url)
        download_no_origin = await client.download_file(download_url, omit_origin=True)

    encodings = {"gzip", "deflate"}
    origin = "https://web.max.ru"
    assert requests == [
        ("POST", "/photo", encodings, origin),
        ("POST", "/file", encodings, origin),
        ("GET", "/download", encodings, origin),
        ("GET", "/download", encodings, None),
    ]
    assert photo == {"_type": "PHOTO", "photoToken": "fixture-photo-token"}
    assert file_uploaded is True
    assert download == download_no_origin == b"fixture-attachment"


async def test_photo_http_exception_logs_safe_encoding_detail(caplog):
    from aiohttp import RequestInfo
    from aiohttp.http_exceptions import HttpProcessingError
    from multidict import CIMultiDict
    from yarl import URL

    client = _make_client()
    client._ws = Mock(closed=False)
    client._my_id = 1
    slot_url = "https://upload.example.invalid/private-path?signature=private-signature"
    client.cmd = AsyncMock(return_value={"url": slot_url})
    error = aiohttp.ClientResponseError(
        RequestInfo(URL(slot_url), "POST", CIMultiDict({"Authorization": "private-token"})),
        (),
        status=400,
        message="Can not decode content-encoding: zstandard (zstd). private-exception",
        headers=CIMultiDict({
            "Content-Type": "text/html; token=private-content-type",
            "Content-Encoding": "zstd",
            "Location": "https://redirect.example.invalid/private-redirect",
        }),
    )
    error.__cause__ = HttpProcessingError(code=400, message="private-parser-error")
    client._session = Mock(closed=False)
    client._session.post.return_value = AsyncMock()
    client._session.post.return_value.__aenter__.side_effect = error

    assert await client.upload_photo(b"private-photo-body") is None

    assert "stage=http_request host=upload.example.invalid status=400 status_source=exception" in caplog.text
    assert "response_content_type=text/html response_content_encoding=zstd bytes=18 redirected=unknown" in caplog.text
    assert "error=ClientResponseError detail=Zstandard (zstd) response decoding is unavailable" in caplog.text
    assert "private-" not in caplog.text
    assert "https://" not in caplog.text


async def test_photo_http_status_after_redirect_logs_no_url_headers_or_body(caplog):
    from aiohttp import web
    from aiohttp.test_utils import TestServer

    client = _make_client()
    client._ws = Mock(closed=False)
    client._my_id = 1
    requests = []

    async def redirect(request):
        requests.append(request.method)
        raise web.HTTPFound(location="/end?sig=private-redirect-token")

    async def reject(request):
        requests.append(request.method)
        return web.Response(status=403, body=b"private-response", headers={
            "Content-Type": "text/html; token=private-content-type",
            "Set-Cookie": "session=private-cookie",
        })

    app = web.Application()
    app.router.add_post("/upload", redirect)
    app.router.add_get("/end", reject)
    async with TestServer(app) as server, aiohttp.ClientSession() as session:
        client.cmd = AsyncMock(return_value={
            "url": str(server.make_url("/upload").with_query(sig="private-slot-token")),
        })
        client._session = session
        assert await client.upload_photo(b"private-photo-body") is None

    assert requests == ["POST", "GET"]
    assert "stage=http_status host=127.0.0.1 status=403 status_source=response reason=Forbidden" in caplog.text
    assert "response_content_type=text/html response_content_encoding=unknown bytes=18 redirected=yes" in caplog.text
    assert "private-" not in caplog.text


async def test_photo_json_failure_logs_only_known_metadata(caplog):
    from json import JSONDecodeError

    client = _make_client()
    client._ws = Mock(closed=False)
    client._my_id = 1
    client.cmd = AsyncMock(return_value={"url": "https://upload.example.invalid/?token=private-slot"})
    response = AsyncMock(status=200, history=(), headers={"Content-Type": "application/private-secret"})
    response.json.side_effect = JSONDecodeError("private-error", "private-response", 0)
    client._session = Mock(closed=False)
    client._session.post.return_value = AsyncMock()
    client._session.post.return_value.__aenter__.return_value = response

    assert await client.upload_photo(b"fixture") is None

    assert "stage=http_json host=upload.example.invalid status=200 status_source=response" in caplog.text
    assert "response_content_type=other" in caplog.text
    assert "redirected=no error=JSONDecodeError" in caplog.text
    assert "private-" not in caplog.text


async def test_photo_slot_rejection_does_not_log_server_payload(caplog):
    client = _make_client()
    await client._handle({
        "cmd": 3, "seq": 1, "opcode": OpCode.PHOTO_UPLOAD,
        "payload": {"url": "https://upload.example.invalid/?token=private-slot", "message": "private-error"},
    })

    assert "rejected the photo upload slot" in caplog.text
    assert "private-" not in caplog.text


class TestSendMessageAttaches:
    @pytest.mark.parametrize("use_rpc_directly", [False, True])
    async def test_rejects_two_file_attachments_before_sending(self, use_rpc_directly):
        client = _make_client()
        client._ws = Mock(closed=False, send_bytes=AsyncMock())
        client._my_id = 1
        attaches = [{"_type": "FILE", "fileId": 1}, {"_type": "FILE", "fileId": 2}]
        with pytest.raises(ValueError, match="at most one FILE"):
            if use_rpc_directly:
                await client.cmd(OpCode.SEND_MESSAGE, {"message": {"attaches": attaches}})
            else:
                await client.send_message(42, "fixture", attaches=attaches)

        client._ws.send_bytes.assert_not_awaited()
        assert not client._pending

    @pytest.mark.asyncio
    async def test_attaches_included_when_given(self):
        client = MaxClient(token="tok", device_id="dev")
        client.cmd = AsyncMock(return_value={"ok": True})
        attach = {"_type": "FILE", "fileId": "f", "token": "t", "name": "a.txt", "size": 1}

        await client.send_message(42, "hi", attaches=[attach])

        message = client.cmd.await_args.args[1]["message"]
        assert message["attaches"] == [attach]

    @pytest.mark.asyncio
    async def test_attaches_key_absent_for_plain_text(self):
        client = MaxClient(token="tok", device_id="dev")
        client.cmd = AsyncMock(return_value={"ok": True})

        await client.send_message(42, "hi")

        assert "attaches" not in client.cmd.await_args.args[1]["message"]


# ---------------------------------------------------------------------------
# NOTIF_ATTACH — upload waits until the server reports the file processed
# ---------------------------------------------------------------------------

async def _wait_registered(client, timeout: float = 1.0) -> None:
    """Block until upload_file has registered its NOTIF_ATTACH waiter."""
    deadline = asyncio.get_running_loop().time() + timeout
    while not client._attach_waiters:
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("upload_file never registered an attach waiter")
        await asyncio.sleep(0.001)


async def _notify(client, file_id) -> None:
    await client._handle({"opcode": OpCode.NOTIF_ATTACH, "cmd": 0,
                          "payload": {"fileId": file_id}})


class TestAttachReadyWait:
    def _client(self, file_id=5187728943):
        """Client whose upload slot returns the given fileId and whose POST succeeds."""
        client = MaxClient(token="tok", device_id="dev")
        client.ATTACH_READY_TIMEOUT_SEC = 0.2  # keep the suite fast
        client.cmd = AsyncMock(return_value={
            "info": [{"url": "https://u", "fileId": file_id, "token": "t", "name": "photo.jpg"}]
        })
        client._post_file = AsyncMock(return_value=True)
        return client

    @pytest.mark.asyncio
    async def test_upload_waits_for_notif_attach(self):
        client = self._client()
        task = asyncio.create_task(client.upload_file(b"x", "photo.jpg"))
        await _wait_registered(client)

        assert not task.done(), "upload_file must wait for NOTIF_ATTACH"

        await _notify(client, 5187728943)
        attach = await asyncio.wait_for(task, timeout=1)
        assert attach["fileId"] == 5187728943

    @pytest.mark.asyncio
    async def test_notification_for_other_file_does_not_release(self):
        client = self._client()
        task = asyncio.create_task(client.upload_file(b"x", "photo.jpg"))
        await _wait_registered(client)

        await _notify(client, 999)
        assert not task.done(), "a different fileId must not release this upload"

        await _notify(client, 5187728943)
        await asyncio.wait_for(task, timeout=1)

    @pytest.mark.asyncio
    async def test_string_and_int_file_ids_match(self):
        """The upload slot and the notification may disagree on int vs str."""
        client = self._client(file_id="5187728943")
        task = asyncio.create_task(client.upload_file(b"x", "photo.jpg"))
        await _wait_registered(client)

        await _notify(client, 5187728943)
        assert await asyncio.wait_for(task, timeout=1) is not None

    @pytest.mark.asyncio
    async def test_attaches_anyway_after_timeout(self):
        """A missed notification must not silently lose the file."""
        client = self._client()
        client.ATTACH_READY_TIMEOUT_SEC = 0.01

        assert await client.upload_file(b"x", "photo.jpg") is not None

    async def test_attachment_notification_reports_processing_error(self):
        client = self._client()
        task = asyncio.create_task(client.upload_file(b"x", "photo.jpg"))
        await _wait_registered(client)

        await client._handle({"opcode": OpCode.NOTIF_ATTACH, "cmd": 0, "payload": {
            "fileId": 5187728943, "error": "fixture.processing.failed",
        }})

        assert await asyncio.wait_for(task, timeout=1) is None
        assert client._attach_waiters == {}

    @pytest.mark.asyncio
    async def test_waiter_cleaned_up_after_upload(self):
        client = self._client()
        task = asyncio.create_task(client.upload_file(b"x", "photo.jpg"))
        await _wait_registered(client)
        await _notify(client, 5187728943)
        await asyncio.wait_for(task, timeout=1)

        assert client._attach_waiters == {}

    @pytest.mark.asyncio
    async def test_no_waiter_left_when_post_fails(self):
        client = self._client()
        client._post_file = AsyncMock(return_value=False)

        assert await client.upload_file(b"x", "photo.jpg") is None
        assert client._attach_waiters == {}

    @pytest.mark.asyncio
    async def test_cancelled_wait_gives_up_instead_of_attaching(self):
        """A dropped connection cancels waiters; the file must not be attached blindly."""
        client = self._client()
        client.ATTACH_READY_TIMEOUT_SEC = 30  # must lose to the cancellation, not the timeout
        task = asyncio.create_task(client.upload_file(b"x", "photo.jpg"))
        await _wait_registered(client)

        for fut in client._attach_waiters.values():
            fut.cancel()

        assert await asyncio.wait_for(task, timeout=1) is None

    @pytest.mark.asyncio
    async def test_notification_without_waiter_is_harmless(self):
        client = MaxClient(token="tok", device_id="dev")
        await _notify(client, 123)


# ---------------------------------------------------------------------------
# safe_url — signed URLs must not reach the logs
# ---------------------------------------------------------------------------

class TestSafeUrl:
    def test_drops_query_string(self):
        url = "https://file-ms.oneme.ru/download/abc?token=SIGNED_SECRET&exp=123"
        assert safe_url(url) == "https://file-ms.oneme.ru/download/abc?…"

    def test_signed_token_is_gone(self):
        assert "SIGNED_SECRET" not in safe_url(
            "https://cdn.oneme.ru/f/1?sig=SIGNED_SECRET"
        )

    def test_keeps_url_without_query_intact(self):
        url = "https://cdn.oneme.ru/video/720.mp4"
        assert safe_url(url) == url

    def test_keeps_host_and_path_for_diagnostics(self):
        shown = safe_url("https://cdn.oneme.ru/video/720.mp4?sig=x")
        assert "cdn.oneme.ru" in shown
        assert "/video/720.mp4" in shown

    def test_none_and_empty(self):
        assert safe_url(None) == "None"
        assert safe_url("") == ""

    def test_non_url_string(self):
        assert safe_url("not a url") == "<non-url>"

    def test_does_not_sanitize_a_secret_in_the_path(self):
        """Documented limitation: only the query is stripped, never the path.

        A Telegram file URL carries the bot token in its path, so safe_url is no
        protection there — such URLs must not be logged at all. Asserting the
        current behaviour here keeps that limitation visible instead of implied.
        """
        shown = safe_url("https://api.telegram.org/file/bot123:SECRET/photos/f.jpg")
        assert "SECRET" in shown
