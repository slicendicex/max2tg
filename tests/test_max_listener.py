"""Tests for app/max_listener.py — pure helper functions."""

import asyncio
import struct
from unittest.mock import AsyncMock, MagicMock

import lz4.block
import msgpack
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from app.max_client import OpCode, encode_frame
from app.max_listener import _human_size, _guess_media_kind, _send_attach, create_max_client


# ---------------------------------------------------------------------------
# _human_size
# ---------------------------------------------------------------------------

class TestHumanSize:
    """Tests for the _human_size byte-formatter."""

    # Byte range (< 1024)
    def test_zero_bytes(self):
        assert _human_size(0) == "0 Б"

    def test_single_byte(self):
        assert _human_size(1) == "1 Б"

    def test_max_bytes(self):
        assert _human_size(1023) == "1023 Б"

    # Kilobyte range (1024 – 1024²-1)
    def test_exact_one_kb(self):
        assert _human_size(1024) == "1.0 КБ"

    def test_fractional_kb(self):
        assert _human_size(1536) == "1.5 КБ"

    def test_large_kb(self):
        assert _human_size(1023 * 1024) == "1023.0 КБ"

    # Megabyte range
    def test_exact_one_mb(self):
        assert _human_size(1024 ** 2) == "1.0 МБ"

    def test_fractional_mb(self):
        assert _human_size(int(2.5 * 1024 ** 2)) == "2.5 МБ"

    def test_large_mb(self):
        assert _human_size(500 * 1024 ** 2) == "500.0 МБ"

    # Gigabyte range
    def test_exact_one_gb(self):
        assert _human_size(1024 ** 3) == "1.0 ГБ"

    def test_fractional_gb(self):
        assert _human_size(int(1.5 * 1024 ** 3)) == "1.5 ГБ"

    # Terabyte range (overflow past ГБ loop)
    def test_terabyte(self):
        result = _human_size(1024 ** 4)
        assert "ТБ" in result

    def test_large_terabyte(self):
        result = _human_size(5 * 1024 ** 4)
        assert result.startswith("5")
        assert "ТБ" in result

    # Return type
    def test_returns_string(self):
        assert isinstance(_human_size(42), str)


# ---------------------------------------------------------------------------
# _guess_media_kind
# ---------------------------------------------------------------------------

class TestGuessMediaKind:
    """Tests for the filename-to-media-kind classifier."""

    # Photo extensions
    def test_jpg_is_photo(self):
        assert _guess_media_kind("image.jpg") == "photo"

    def test_jpeg_is_photo(self):
        assert _guess_media_kind("photo.jpeg") == "photo"

    def test_png_is_photo(self):
        assert _guess_media_kind("screenshot.png") == "photo"

    def test_gif_is_photo(self):
        assert _guess_media_kind("anim.gif") == "photo"

    def test_webp_is_photo(self):
        assert _guess_media_kind("sticker.webp") == "photo"

    def test_bmp_is_photo(self):
        assert _guess_media_kind("old.bmp") == "photo"

    # Video extensions
    def test_mp4_is_video(self):
        assert _guess_media_kind("clip.mp4") == "video"

    def test_mov_is_video(self):
        assert _guess_media_kind("recording.mov") == "video"

    def test_avi_is_video(self):
        assert _guess_media_kind("video.avi") == "video"

    def test_mkv_is_video(self):
        assert _guess_media_kind("movie.mkv") == "video"

    def test_webm_is_video(self):
        assert _guess_media_kind("stream.webm") == "video"

    # Document / unknown extensions
    def test_pdf_is_document(self):
        assert _guess_media_kind("report.pdf") == "document"

    def test_zip_is_document(self):
        assert _guess_media_kind("archive.zip") == "document"

    def test_docx_is_document(self):
        assert _guess_media_kind("contract.docx") == "document"

    def test_txt_is_document(self):
        assert _guess_media_kind("notes.txt") == "document"

    def test_no_extension_is_document(self):
        assert _guess_media_kind("README") == "document"

    def test_empty_string_is_document(self):
        assert _guess_media_kind("") == "document"

    # Case-insensitivity
    def test_uppercase_jpg_is_photo(self):
        assert _guess_media_kind("PHOTO.JPG") == "photo"

    def test_mixed_case_mp4_is_video(self):
        assert _guess_media_kind("Video.MP4") == "video"

    def test_mixed_case_png_is_photo(self):
        assert _guess_media_kind("Image.PNG") == "photo"

    # Paths with directories
    def test_full_path_jpg(self):
        assert _guess_media_kind("/tmp/uploads/img.jpg") == "photo"

    def test_full_path_mp4(self):
        assert _guess_media_kind("/home/user/videos/clip.mp4") == "video"

    # Extension appearing in the middle of filename should not trigger false match
    def test_mp4_in_name_not_extension_is_document(self):
        assert _guess_media_kind("mp4_notes.txt") == "document"


# ---------------------------------------------------------------------------
# _send_attach — POLL handling
# ---------------------------------------------------------------------------

class TestSendAttachPoll:
    """Tests for the POLL branch of _send_attach."""

    def _make_sender(self):
        sender = MagicMock()
        sender.send_poll = AsyncMock()
        sender.send = AsyncMock()
        return sender

    @pytest.mark.asyncio
    async def test_poll_with_enough_options_is_forwarded_as_poll(self):
        sender = self._make_sender()
        attach = {
            "_type": "POLL",
            "title": "Любимый цвет?",
            "answers": [{"text": "Красный"}, {"text": "Синий"}],
        }

        result = await _send_attach(attach, client=MagicMock(), sender=sender, header_text="hdr", chat_id=1, message_id=1)

        assert result is True
        sender.send_poll.assert_awaited_once()
        sender.send.assert_not_called()
        _, options = sender.send_poll.await_args.args[:2]
        assert options == ["Красный", "Синий"]

    @pytest.mark.asyncio
    async def test_poll_with_less_than_two_options_falls_back_to_text(self):
        sender = self._make_sender()
        attach = {"_type": "POLL", "title": "Опрос", "answers": [{"text": "Единственный"}]}

        result = await _send_attach(attach, client=MagicMock(), sender=sender, header_text="hdr", chat_id=1, message_id=1)

        assert result is True
        sender.send_poll.assert_not_called()
        sender.send.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_poll_with_no_answers_key_falls_back_to_text(self):
        sender = self._make_sender()
        attach = {"_type": "POLL", "title": "Опрос"}

        result = await _send_attach(attach, client=MagicMock(), sender=sender, header_text="hdr", chat_id=1, message_id=1)

        assert result is True
        sender.send_poll.assert_not_called()
        sender.send.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_poll_ignores_answers_without_text(self):
        sender = self._make_sender()
        attach = {
            "_type": "POLL",
            "title": "Опрос",
            "answers": [{"text": "Да"}, {}, {"text": "Нет"}, {"text": ""}],
        }

        await _send_attach(attach, client=MagicMock(), sender=sender, header_text="hdr", chat_id=1, message_id=1)

        _, options = sender.send_poll.await_args.args[:2]
        assert options == ["Да", "Нет"]


# ---------------------------------------------------------------------------
# _send_attach — VIDEO handling
# ---------------------------------------------------------------------------

class TestSendAttachVideo:
    """Tests for the VIDEO branch of _send_attach."""

    def _make_client(self, cmd_response=None):
        client = MagicMock()
        client.cmd = AsyncMock(return_value=cmd_response or {})
        client.download_file = AsyncMock(return_value=b"video-bytes")
        return client

    def _make_sender(self, send_video_ok=True):
        sender = MagicMock()
        sender.send_video = AsyncMock(return_value=send_video_ok)
        sender.send_photo = AsyncMock()
        sender.send = AsyncMock()
        return sender

    @pytest.mark.asyncio
    async def test_video_downloaded_and_sent_successfully(self):
        client = self._make_client({"MP4_720": "https://ok.ru/video720.mp4"})
        sender = self._make_sender(send_video_ok=True)
        attach = {"_type": "VIDEO", "videoId": "31", "token": "tok"}

        result = await _send_attach(attach, client=client, sender=sender, header_text="hdr", chat_id=1, message_id=2)

        assert result is True
        sender.send_video.assert_awaited_once()
        sender.send_photo.assert_not_called()
        sender.send.assert_not_called()

    @pytest.mark.asyncio
    async def test_download_uses_omit_origin(self):
        client = self._make_client({"MP4_720": "https://ok.ru/video720.mp4"})
        sender = self._make_sender()
        attach = {"_type": "VIDEO", "videoId": "31"}

        await _send_attach(attach, client=client, sender=sender, header_text="hdr", chat_id=1, message_id=2)

        client.download_file.assert_awaited_once_with("https://ok.ru/video720.mp4", omit_origin=True)

    @pytest.mark.asyncio
    async def test_prefers_highest_available_resolution(self):
        client = self._make_client({
            "MP4_144": "https://ok.ru/144.mp4",
            "MP4_1080": "https://ok.ru/1080.mp4",
            "MP4_480": "https://ok.ru/480.mp4",
        })
        sender = self._make_sender()
        attach = {"_type": "VIDEO", "videoId": "31"}

        await _send_attach(attach, client=client, sender=sender, header_text="hdr", chat_id=1, message_id=2)

        client.download_file.assert_awaited_once_with("https://ok.ru/1080.mp4", omit_origin=True)

    @pytest.mark.asyncio
    async def test_falls_back_to_thumbnail_when_telegram_upload_fails(self):
        client = self._make_client({"MP4_720": "https://ok.ru/video720.mp4"})
        sender = self._make_sender(send_video_ok=False)
        attach = {"_type": "VIDEO", "videoId": "31", "thumbnail": "https://max.ru/thumb.jpg"}

        result = await _send_attach(attach, client=client, sender=sender, header_text="hdr", chat_id=1, message_id=2)

        assert result is True
        sender.send_video.assert_awaited_once()
        sender.send_photo.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_falls_back_to_thumbnail_when_download_fails(self):
        client = self._make_client({"MP4_720": "https://ok.ru/video720.mp4"})

        async def download_file(url, omit_origin=False):
            return None if omit_origin else b"thumb-bytes"

        client.download_file = AsyncMock(side_effect=download_file)
        sender = self._make_sender()
        attach = {"_type": "VIDEO", "videoId": "31", "thumbnail": "https://max.ru/thumb.jpg"}

        result = await _send_attach(attach, client=client, sender=sender, header_text="hdr", chat_id=1, message_id=2)

        assert result is True
        sender.send_video.assert_not_called()
        sender.send_photo.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_falls_back_to_thumbnail_when_no_url_in_response(self):
        client = self._make_client({})
        sender = self._make_sender()
        attach = {"_type": "VIDEO", "videoId": "31", "thumbnail": "https://max.ru/thumb.jpg"}

        result = await _send_attach(attach, client=client, sender=sender, header_text="hdr", chat_id=1, message_id=2)

        assert result is True
        sender.send_video.assert_not_called()
        sender.send_photo.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_skips_video_url_lookup_without_video_id(self):
        client = self._make_client({"MP4_720": "https://ok.ru/video720.mp4"})
        sender = self._make_sender()
        attach = {"_type": "VIDEO", "thumbnail": "https://max.ru/thumb.jpg"}

        result = await _send_attach(attach, client=client, sender=sender, header_text="hdr", chat_id=1, message_id=2)

        assert result is True
        client.cmd.assert_not_called()
        sender.send_photo.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_no_thumbnail_and_no_video_falls_back_to_text(self):
        client = self._make_client({})
        client.download_file = AsyncMock(return_value=None)
        sender = self._make_sender()
        attach = {"_type": "VIDEO", "videoId": "31"}

        result = await _send_attach(attach, client=client, sender=sender, header_text="hdr", chat_id=1, message_id=2)

        assert result is True
        sender.send_video.assert_not_called()
        sender.send_photo.assert_not_called()
        sender.send.assert_awaited_once()


@pytest.mark.parametrize("kind, id_key", [("VIDEO", "videoId"), ("FILE", "fileId")])
@pytest.mark.parametrize("invalid_id", ["unknown", 0, True, 1.5, 1 << 63, -(1 << 63) - 1])
async def test_invalid_attachment_id_uses_fallback_without_rpc(kind, id_key, invalid_id):
    client = AsyncMock()
    sender = AsyncMock()
    assert await _send_attach({"_type": kind, id_key: invalid_id}, client, sender, "hdr", 1, "2")
    client.cmd.assert_not_awaited()
    sender.send.assert_awaited_once()


@pytest.mark.parametrize(
    "kind, id_key, media_opcode, video_token, reject_first",
    [
        ("VIDEO", "videoId", OpCode.GET_VIDEO_URL, "fixture-token", False),
        ("FILE", "fileId", OpCode.GET_FILE_URL, None, False),
        ("VIDEO", "videoId", OpCode.GET_VIDEO_URL, None, True),
    ],
)
async def test_media_rpc_wire_types_and_connection(kind, id_key, media_opcode, video_token, reject_first, caplog):
    chat_id = -(1 << 63)
    media_id = (1 << 53) + 1
    first_message_id = (1 << 63) - 2
    media_url = "https://example.invalid/fixture-media"
    requests = []
    media_delivered = asyncio.Event()
    close_connection = asyncio.Event()
    disconnected = asyncio.Event()

    async def websocket(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)

        async def reply(opcode, seq, payload, cmd=1):
            await ws.send_bytes(encode_frame(cmd, seq, opcode, payload))

        async def dispatch(offset):
            attach = {"_type": kind, id_key: media_id if kind == "VIDEO" else str(media_id)}
            if video_token is not None:
                attach["token"] = video_token
            await reply(OpCode.DISPATCH, 100 + offset, {
                "chatId": chat_id if kind == "VIDEO" else str(chat_id),
                "message": {"id": first_message_id + offset, "sender": 2, "attaches": [attach]},
            }, cmd=0)

        async for frame in ws:
            opcode, seq, payload = _decode_client_frame(frame.data)

            if opcode == OpCode.HANDSHAKE:
                await reply(opcode, seq, {})
            elif opcode == OpCode.AUTH_SNAPSHOT:
                await reply(opcode, seq, {"profile": {"contact": {"id": 1}}})
                await dispatch(0)
            elif opcode == OpCode.CONTACT_GET:
                await reply(opcode, seq, {"contacts": []})
            elif opcode == media_opcode:
                requests.append(payload)
                numeric_ids = all(type(payload[key]) is int for key in ("chatId", id_key, "messageId"))
                if not numeric_ids or (reject_first and len(requests) == 1):
                    await reply(opcode, seq, {"error": "proto.payload", "message": "Expected number at 41"}, cmd=3)
                    if reject_first and len(requests) == 1:
                        await dispatch(1)
                else:
                    url_key = "MP4_720" if kind == "VIDEO" else "url"
                    await reply(opcode, seq, {url_key: media_url})
                if len(requests) == (2 if reject_first else 1):
                    await close_connection.wait()
                    await ws.close(code=1008, message=b"fixture close")
        return ws

    async def deliver(*args, **kwargs):
        media_delivered.set()
        return True

    async def on_disconnect():
        disconnected.set()

    sender = AsyncMock()
    sender.send_video.side_effect = deliver
    sender.send_document.side_effect = deliver
    client = create_max_client("dummy-token", "fixture-device", sender, forward_channels=True)
    client.download_file = AsyncMock(return_value=b"fixture data")
    client.on_disconnect(on_disconnect)
    client.RECONNECT_SEC = 60
    app = web.Application()
    app.router.add_get("/ws", websocket)

    async with TestServer(app) as server:
        client.WS_URL = str(server.make_url("/ws"))
        task = asyncio.create_task(client.run())
        try:
            await asyncio.wait_for(media_delivered.wait(), timeout=2)
            expected = {"chatId": chat_id, id_key: media_id, "messageId": first_message_id}
            if video_token is not None:
                expected["token"] = video_token
            if reject_first:
                assert requests == [expected, {**expected, "messageId": first_message_id + 1}]
                assert "proto.payload" in caplog.text
            else:
                assert requests == [expected]
            assert client.ready_session is not None
            assert not disconnected.is_set()

            close_connection.set()
            await asyncio.wait_for(disconnected.wait(), timeout=2)
            assert "MAX peer sent a WebSocket CLOSE frame (code=1008)" in caplog.text
            assert client.ready_session is None
        finally:
            close_connection.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


# ---------------------------------------------------------------------------
# create_max_client — proxy_url wiring
# ---------------------------------------------------------------------------

class TestCreateMaxClientProxy:
    def test_proxy_url_passed_to_max_client(self):
        client = create_max_client(
            "tok", "dev", sender=MagicMock(), proxy_url="socks5://127.0.0.1:1080"
        )
        assert client.proxy_url == "socks5://127.0.0.1:1080"

    def test_proxy_url_defaults_to_none(self):
        client = create_max_client("tok", "dev", sender=MagicMock())
        assert client.proxy_url is None

    def test_exclude_chat_ids_passed_to_max_client(self):
        client = create_max_client("tok", "dev", sender=MagicMock(), exclude_chat_ids="1,2")
        assert client.exclude_chat_ids == [1, 2]

    def test_exclude_chat_ids_defaults_to_empty(self):
        client = create_max_client("tok", "dev", sender=MagicMock())
        assert client.exclude_chat_ids == []


@pytest.mark.parametrize("chat_title, chat_filter, sender_id, with_reply, expected_header", [
    ("Канал <новости>", "-8", None, False, "💬 <b>Канал &lt;новости&gt;</b>"),
    (None, None, None, False, "💬 <b>-8</b>"),
    ("Группа", None, 2, False, "💬 <b>Группа</b> | Алиса"),
    (None, None, "2", True, "✉ <b>Алиса</b>\n↩ <b>Ответ на Борис</b>"),
])
async def test_incoming_contact_lookup_preserves_message(
    chat_title, chat_filter, sender_id, with_reply, expected_header,
):
    sender = AsyncMock()
    client = create_max_client("dummy-token", "fixture-device", sender, max_chat_ids=chat_filter)
    client.download_file = AsyncMock(return_value=b"fixture photo")
    contact_requests = []
    contact_names = {2: "Алиса", 3: "Борис"}

    async def send_frame(frame):
        opcode, seq, payload = _decode_client_frame(frame)
        assert opcode == OpCode.CONTACT_GET
        contact_requests.append(payload)
        ids = payload["contactIds"]
        if any(type(contact_id) is not int for contact_id in ids):
            await client._handle({
                "opcode": opcode, "seq": seq, "cmd": 3, "payload": {"error": "proto.payload"},
            })
            return
        await client._handle({
            "opcode": opcode, "seq": seq, "cmd": 1,
            "payload": {"contacts": [{"id": str(contact_id), "name": contact_names[contact_id]}
                                     for contact_id in ids]},
        })

    client._ws = MagicMock(closed=False, send_bytes=AsyncMock(side_effect=send_frame))
    client._my_id = 1
    chat = {"id": -8, "type": "DIALOG" if with_reply else "CHAT"}
    if chat_title:
        chat["title"] = chat_title
    await client._on_ready_cb({"chats": [chat]})
    message = {
        "id": 10,
        "text": "текст <сообщения>",
        "attaches": [{"_type": "PHOTO", "url": "https://example.invalid/photo"}],
    }
    if sender_id is not None:
        message["sender"] = sender_id
    if with_reply:
        message["link"] = {"type": "REPLY", "message": {"sender": 3, "text": "цитата <текст>"}}

    client.process_message({"chatId": -8, "message": message})
    assert client._callback_tasks
    await asyncio.gather(*client._callback_tasks)

    expected_requests = [] if sender_id is None else [{"contactIds": [2]}]
    if with_reply:
        expected_requests.append({"contactIds": [3]})
    assert contact_requests == expected_requests
    quote = "<blockquote>цитата &lt;текст&gt;\n</blockquote>" if with_reply else ""
    sender.send_photo.assert_awaited_once_with(
        b"fixture photo", caption=f"{expected_header}\n{quote}текст &lt;сообщения&gt;",
        reply_markup=None,
    )


async def test_contact_lookup_mixed_batch_and_empty_batch_on_wire():
    large_id = (1 << 53) + 1
    invalid = [None, True, False, 1.5, "", "1e3", " 2", "0", 0, [], {}, 1 << 63, -(1 << 63) - 1]
    client = create_max_client("dummy-token", "fixture-device", AsyncMock())
    requests = []

    async def send_frame(frame):
        opcode, seq, payload = _decode_client_frame(frame)
        requests.append((opcode, payload))
        await client._handle({"opcode": opcode, "seq": seq, "cmd": 1, "payload": {"contacts": []}})

    client._ws = MagicMock(closed=False, send_bytes=AsyncMock(side_effect=send_frame))
    client._my_id = 1
    await client.fetch_contacts([None, str(large_id), *invalid, (1 << 63) - 1, -(1 << 63)])
    assert await client.fetch_contacts(invalid) == {}
    assert await client.fetch_contacts([]) == {}

    assert requests == [(OpCode.CONTACT_GET, {"contactIds": [large_id, (1 << 63) - 1, -(1 << 63)]})]
    assert all(type(contact_id) is int for contact_id in requests[0][1]["contactIds"])

    requests.clear()
    await client._on_ready_cb({
        "chats": [{"id": -8, "participants": {str(large_id): 0, "0": 0, "invalid": 0, str(1 << 63): 0}}],
    })
    assert requests == [(OpCode.CONTACT_GET, {"contactIds": [large_id]})]


async def test_reply_without_senders_keeps_text_and_quote():
    sender = AsyncMock()
    client = create_max_client("dummy-token", "fixture-device", sender)
    client._ws = MagicMock(closed=False, send_bytes=AsyncMock())
    client._my_id = 1
    await client._on_ready_cb({"chats": [{"id": -8, "type": "CHAT", "title": "Чат"}]})
    sender.send.reset_mock()

    client.process_message({"chatId": -8, "message": {
        "id": 10, "sender": None, "text": "текст",
        "link": {
            "type": "REPLY", "chatName": "Другой <канал>",
            "message": {"sender": None, "text": "цитата"},
        },
    }})
    assert client._callback_tasks
    await asyncio.gather(*client._callback_tasks)

    client._ws.send_bytes.assert_not_awaited()
    sender.send.assert_awaited_once_with(
        "💬 <b>Чат</b>\n↩ <b>Ответ на Другой &lt;канал&gt;</b>\n<blockquote>цитата\n</blockquote>текст",
        reply_markup=None,
    )


def _decode_client_frame(frame):
    _, _, seq, opcode, compression = struct.unpack(">BBhhB", frame[:7])
    body = frame[10:]
    if compression:
        body = lz4.block.decompress(body, uncompressed_size=len(body) * compression)
    return opcode, seq, msgpack.unpackb(body, raw=False)


@pytest.mark.parametrize("source", ["snapshot", "dispatch", "chat_info_list", "chat_info_single"])
async def test_channel_post_is_filtered_before_contact_and_media(source):
    sender = AsyncMock()
    client = create_max_client("dummy-token", "fixture-device", sender, max_chat_ids="123")
    client.download_file = AsyncMock()
    requests = []
    channel = {"id": 123, "type": "CHANNEL", "title": "Канал", "participants": {"7": 0}}
    from_rpc = source.startswith("chat_info")

    async def send_frame(frame):
        opcode, seq, payload = _decode_client_frame(frame)
        requests.append((opcode, payload))
        assert opcode == OpCode.CHAT_GET
        # Let the other publication arrive while this lookup is still in flight.
        await asyncio.sleep(0)
        info = {"chat": channel} if source == "chat_info_single" else {"chats": [channel]}
        await client._handle({"opcode": opcode, "seq": seq, "cmd": 1, "payload": info})

    client._ws = MagicMock(closed=False, send_bytes=AsyncMock(side_effect=send_frame))
    client._my_id = 1
    await client._on_ready_cb({"chats": [channel] if source == "snapshot" else []})
    sender.send.reset_mock()
    for message_id in (10, 11):
        payload = {"chatId": 123, "message": {
            "id": message_id, "sender": 7, "text": "публикация",
            "attaches": [{"_type": "PHOTO", "url": "https://example.invalid/photo"}],
        }}
        if source == "dispatch":
            payload["chat"] = channel
        client.process_message(payload)
    await asyncio.gather(*client._callback_tasks)

    assert requests == ([(OpCode.CHAT_GET, {"chatIds": [123]})] if from_rpc else [])
    sender.send.assert_not_awaited()
    sender.send_photo.assert_not_awaited()
    client.download_file.assert_not_awaited()


async def test_forwarded_channel_post_uses_receiving_dialog():
    sender = AsyncMock()
    client = create_max_client("dummy-token", "fixture-device", sender)
    client.cmd = AsyncMock()
    client.download_file = AsyncMock(return_value=b"photo")
    await client._on_ready_cb({
        "chats": [{"id": 123, "type": "CHANNEL"}, {"id": -8, "type": "DIALOG"}],
    })
    client.process_message({"chatId": -8, "message": {
        "id": 10, "text": "смотри", "link": {
            "type": "FORWARD", "chatId": 123, "chatName": "Канал",
            "message": {"text": "новость", "attaches": [
                {"_type": "PHOTO", "url": "https://example.invalid/photo"},
            ]},
        },
    }})
    await asyncio.gather(*client._callback_tasks)

    client.cmd.assert_not_awaited()
    sender.send_photo.assert_awaited_once()
    assert "Переслано от Канал" in sender.send_photo.await_args.kwargs["caption"]
    assert "новость" in sender.send_photo.await_args.kwargs["caption"]
    assert "смотри" in sender.send.await_args.args[0]


@pytest.mark.parametrize("forward_channels, allowed, excluded, delivered", [
    (True, None, None, True),
    (True, "-8", "-8", False),
    (True, "123", None, False),
    (False, "-8", None, False),
])
async def test_channel_setting_respects_chat_id_filters(forward_channels, allowed, excluded, delivered):
    sender = AsyncMock()
    client = create_max_client(
        "dummy-token", "fixture-device", sender, max_chat_ids=allowed,
        exclude_chat_ids=excluded, forward_channels=forward_channels,
    )
    client.cmd = AsyncMock()
    await client._on_ready_cb({"chats": [{"id": -8, "type": "CHANNEL", "title": "Канал"}]})
    sender.reset_mock()
    client.process_message({"chatId": -8, "message": {"id": 10, "text": "новость"}})
    await asyncio.gather(*client._callback_tasks)
    client.cmd.assert_not_awaited()
    assert sender.send.await_count == int(delivered)


async def test_chat_lookup_retries_before_delivering_first_group_message():
    sender = AsyncMock()
    client = create_max_client("dummy-token", "fixture-device", sender)
    client.cmd = AsyncMock(side_effect=[
        {"chats": [{"id": 123, "type": "CHAT"}]},
        {"chats": [{"id": -8, "type": "GROUP_CHAT", "title": "Группа"}]},
    ])
    await client._on_ready_cb({})
    sender.reset_mock()
    for message_id, text in [(10, "первое сообщение"), (11, "служебное сообщение"), (12, "привет")]:
        client.process_message({"chatId": -8, "message": {"id": message_id, "text": text}})
        await asyncio.gather(*client._callback_tasks)

    assert [call.args for call in client.cmd.await_args_list] == [
        (OpCode.CHAT_GET, {"chatIds": [-8]}),
        (OpCode.CHAT_GET, {"chatIds": [-8]}),
    ]
    assert [call.args[0] for call in sender.send.await_args_list] == [
        "💬 <b>Группа</b>\nпервое сообщение",
        "💬 <b>Группа</b>\nслужебное сообщение",
        "💬 <b>Группа</b>\nпривет",
    ]


@pytest.mark.parametrize("chat_id", [(1 << 53) + 1, (1 << 63) - 1, -(1 << 63)])
async def test_unknown_chat_messages_share_two_numeric_lookups_and_are_forwarded(chat_id, caplog):
    sender = AsyncMock()
    client = create_max_client("dummy-token", "fixture-device", sender)
    client.download_file = AsyncMock(return_value=b"photo")
    requests = []
    lookup_started = asyncio.Event()
    release_lookup = asyncio.Event()

    async def send_frame(frame):
        opcode, seq, payload = _decode_client_frame(frame)
        requests.append((opcode, payload))
        if len(requests) == 1:
            lookup_started.set()
            await release_lookup.wait()
            reply = {"cmd": 3, "payload": {"error": "fixture.chat.unavailable"}}
        else:
            reply = {"cmd": 1, "payload": {"chats": [{"id": chat_id, "type": "UNKNOWN"}]}}
        await client._handle({"opcode": opcode, "seq": seq, **reply})

    client._ws = MagicMock(closed=False, send_bytes=AsyncMock(side_effect=send_frame))
    client._my_id = 1

    for message_id, wire_chat_id in [(10, str(chat_id)), (11, chat_id)]:
        client.process_message({"chatId": wire_chat_id, "message": {
            "id": message_id, "text": f"сообщение {message_id}",
            "attaches": [{"_type": "PHOTO", "url": "https://example.invalid/photo"}],
        }})
    await asyncio.wait_for(lookup_started.wait(), timeout=1)
    assert requests == [(OpCode.CHAT_GET, {"chatIds": [chat_id]})]
    release_lookup.set()
    await asyncio.wait_for(asyncio.gather(*client._callback_tasks), timeout=1)

    assert requests == [(OpCode.CHAT_GET, {"chatIds": [chat_id]})] * 2
    assert all(type(payload["chatIds"][0]) is int for _, payload in requests)
    assert sorted(call.kwargs["caption"] for call in sender.send_photo.await_args_list) == [
        f"💬 <b>{chat_id}</b>\nсообщение 10",
        f"💬 <b>{chat_id}</b>\nсообщение 11",
    ]
    warnings = [record for record in caplog.records
                if getattr(record, "diagnostic_event", None) == "max-chat-type-unavailable"]
    assert len(warnings) == 2
    assert all("сообщение" not in record.getMessage() for record in warnings)


@pytest.mark.parametrize("forward_channels", [False, True])
async def test_reconnect_history_applies_channel_filter_and_delivers_personal_message(forward_channels):
    sender = AsyncMock()
    client = create_max_client(
        "dummy-token", "fixture-device", sender, max_chat_ids="123,-8",
        forward_channels=forward_channels,
    )
    client.download_file = AsyncMock(return_value=b"photo")
    snapshot = {"chats": [{"id": -8, "type": "DIALOG"}]}
    channel = {"id": 123, "type": "CHANNEL", "title": "Канал"}

    async def cmd(opcode, payload, **kwargs):
        if opcode == OpCode.GET_MESSAGES:
            if payload["chatId"] == 123:
                return {"messages": [{"id": 10, "text": "публикация", "sender": 7, "attaches": [
                    {"_type": "PHOTO", "url": "https://example.invalid/photo"},
                ]}]}
            return {"messages": [{"id": 11, "text": "личное сообщение", "sender": 2}]}
        if opcode == OpCode.CHAT_GET:
            assert payload == {"chatIds": [123]}
            return {"chats": [channel]}
        assert opcode == OpCode.CONTACT_GET
        user_id, = payload["contactIds"]
        return {"contacts": [{"id": user_id, "name": "Алиса" if user_id == 2 else "Канал"}]}

    client.cmd = AsyncMock(side_effect=cmd)
    await client._on_ready_cb(snapshot)
    sender.reset_mock()
    await client._on_ready_cb(snapshot)
    await asyncio.gather(*client._callback_tasks)

    texts = [call.args[0] for call in sender.send.await_args_list]
    assert texts == ["✅ <b>Max:</b> соединение восстановлено", "✉ <b>Алиса</b>\nличное сообщение"]
    contact_ids = [call.args[1]["contactIds"] for call in client.cmd.await_args_list
                   if call.args[0] == OpCode.CONTACT_GET]
    assert sorted(contact_ids) == ([[2], [7]] if forward_channels else [[2]])
    assert sender.send_photo.await_count == int(forward_channels)
    assert client.download_file.await_count == int(forward_channels)
