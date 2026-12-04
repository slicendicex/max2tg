"""Tests for app/main.py — polling error logging."""

import asyncio
import logging
from unittest.mock import AsyncMock, Mock

import pytest
from telegram import BotCommand
from telegram.error import BadRequest, Forbidden, InvalidToken, NetworkError, TimedOut

from app import main as entrypoint
from app.config import Settings
from app.main import _log_polling_error
from app.max_auth import AUTH_REQUIRED_EXIT_CODE, is_rejected
from app.max_client import MaxAuthorizationError, MaxClient, MaxLoginError, MaxTokenRejectedError


@pytest.mark.parametrize("already_registered", [False, True])
async def test_chat_picker_menu_preserves_existing_commands(already_registered):
    commands = (BotCommand("start", "Начать"), BotCommand("cancel", "Отменить"))
    if already_registered:
        commands += (BotCommand("chats", "Существующее описание"),)
    bot = Mock(get_my_commands=AsyncMock(return_value=commands), set_my_commands=AsyncMock(return_value=True))
    await entrypoint._register_chat_picker_command(bot)
    if already_registered:
        bot.set_my_commands.assert_not_awaited()
    else:
        bot.set_my_commands.assert_awaited_once_with([*commands, BotCommand("chats", "Выбрать чат MAX")])


@pytest.mark.parametrize("failure", ["read", "write", "unconfirmed"])
async def test_chat_picker_menu_failures_are_nonfatal(failure, caplog):
    bot = Mock(get_my_commands=AsyncMock(return_value=()), set_my_commands=AsyncMock(return_value=False))
    if failure == "read":
        bot.get_my_commands.side_effect = TimedOut()
    elif failure == "write":
        bot.set_my_commands.side_effect = BadRequest("private server detail")
    await entrypoint._register_chat_picker_command(bot)
    assert "/chats" in caplog.text
    assert "private server detail" not in caplog.text
    if failure == "read":
        bot.set_my_commands.assert_not_awaited()


def _records(caplog, level):
    return [r for r in caplog.records if r.levelno == level]


class TestLogPollingError:
    """Transient network trouble should be quiet; real errors should be loud."""

    @pytest.mark.parametrize("error", [
        NetworkError("httpx.ProxyError: Proxy Server could not connect: TTL expired."),
        TimedOut(),
    ])
    def test_transient_errors_logged_as_single_warning(self, caplog, error):
        with caplog.at_level(logging.WARNING, logger="max2tg"):
            _log_polling_error(error)

        warnings = _records(caplog, logging.WARNING)
        assert len(warnings) == 1
        assert not _records(caplog, logging.ERROR)
        # One line, no traceback attached at WARNING level.
        assert warnings[0].exc_info is None

    def test_transient_warning_names_the_error(self, caplog):
        with caplog.at_level(logging.WARNING, logger="max2tg"):
            _log_polling_error(NetworkError("Proxy Server could not connect: TTL expired."))

        message = _records(caplog, logging.WARNING)[0].getMessage()
        assert "NetworkError" in message
        assert "TTL expired" in message

    def test_traceback_available_at_debug_level(self, caplog):
        with caplog.at_level(logging.DEBUG, logger="max2tg"):
            _log_polling_error(NetworkError("boom"))

        debugs = _records(caplog, logging.DEBUG)
        assert len(debugs) == 1
        assert debugs[0].exc_info is not None

    @pytest.mark.parametrize("error", [
        # BadRequest subclasses NetworkError but is never transient.
        BadRequest("chat not found"),
        InvalidToken(),
        Forbidden("bot was blocked by the user"),
        RuntimeError("something unexpected"),
    ])
    def test_real_errors_keep_error_level_and_traceback(self, caplog, error):
        with caplog.at_level(logging.DEBUG, logger="max2tg"):
            _log_polling_error(error)

        errors = _records(caplog, logging.ERROR)
        assert len(errors) == 1
        assert errors[0].exc_info is not None
        assert not _records(caplog, logging.WARNING)


@pytest.mark.parametrize("notification_fails", [False, True])
@pytest.mark.parametrize(
    ("error", "token_rejected", "notice_text"),
    [
        (MaxTokenRejectedError("MAX LOGIN: login.token"), True, "Повторно войдите"),
        (MaxAuthorizationError("MAX ended the session"), False, "сессия завершена"),
        (MaxLoginError("MAX LOGIN: login.flood"), False, "login.flood"),
    ],
)
async def test_login_failure_notifies_and_persists_only_a_rejected_token(
    monkeypatch, tmp_path, notification_fails, error, token_rejected, notice_text,
):
    monkeypatch.setenv("LOG_DIR", str(tmp_path))
    monkeypatch.setenv("MAX2TG_PRIVATE_LOGS", "1")
    monkeypatch.setattr(logging, "basicConfig", Mock())
    sender = AsyncMock()
    if notification_fails:
        sender.send.side_effect = OSError("Telegram unavailable")
        sender.stop.side_effect = OSError("Telegram shutdown failed")
    sender_factory = Mock(return_value=sender)
    monkeypatch.setattr(entrypoint, "TelegramSender", sender_factory)
    max_client = AsyncMock()
    max_client.run.side_effect = error
    client_factory = Mock(return_value=max_client)
    monkeypatch.setattr(entrypoint, "create_max_client", client_factory)
    settings = Settings(
        max_token="dummy-rejected-token", max_device_id="device",
        tg_bot_token="dummy-telegram-token", tg_chat_id="1",
    )
    monkeypatch.setattr(entrypoint, "load_settings", lambda: settings)

    assert await entrypoint.main() == AUTH_REQUIRED_EXIT_CODE
    assert is_rejected(settings.max_token) is token_rejected
    assert not is_rejected("fresh-token")
    if token_rejected:
        assert await entrypoint.main() == AUTH_REQUIRED_EXIT_CODE

    client_factory.assert_called_once()
    sender_factory.assert_called_once()
    sender.send.assert_awaited_once()
    assert notice_text in sender.send.await_args.args[0]
    assert ("обновите MAX_TOKEN" in sender.send.await_args.args[0]) is token_rejected
    assert settings.max_token not in sender.send.await_args.args[0]
    sender.stop.assert_awaited_once()
    markers = list((tmp_path / "max-auth").glob("*"))
    assert len(markers) == int(token_rejected)
    if token_rejected:
        assert settings.max_token not in markers[0].name
        assert markers[0].read_bytes() == b""


def test_private_diagnostics_do_not_render_message_arguments_or_exception(capsys):
    logger = logging.Logger("test-private-diagnostics")
    logger.addHandler(entrypoint.PrivateDiagnostics())
    try:
        raise RuntimeError("exception-sensitive-value")
    except RuntimeError:
        logger.exception(
            "Request payload: %s", "payload-sensitive-value",
            extra={"diagnostic_event": "telegram-send-failed"},
        )
    logger.error("unlisted-sensitive-value")
    logger.error("message", extra={"diagnostic_event": "unknown-sensitive-value"})
    assert capsys.readouterr().out == "diagnostic telegram-send-failed\n"


async def test_private_logging_saves_only_sanitized_chat_diagnostics(tmp_path, capsys, caplog):
    root = logging.getLogger()
    handlers = entrypoint._private_log_handlers(str(tmp_path))
    for handler in handlers:
        root.addHandler(handler)
    try:
        assert not list(tmp_path.iterdir())
        with caplog.at_level(logging.INFO):
            entrypoint.log.warning("private-unrelated-log")
            client = MaxClient(token="private-token", device_id="device", chats_list_diagnostic=True)
            client._request = AsyncMock(return_value=("ok", {
                "marker": 0, "chats": [{"type": "GROUP_CHAT", "status": "ACTIVE", "title": "private-page-title"}],
            }))
            client._accept_snapshot({
                "profile": {"contact": {"id": "private-account"}},
                "chatMarker": 123456789,
                "chats": [{"type": "CHAT", "status": "ACTIVE", "title": "private-title"}],
            })
            await asyncio.gather(*client._callback_tasks)
    finally:
        for handler in handlers:
            root.removeHandler(handler)
            handler.close()

    lines = (tmp_path / "max-auth-snapshot.log").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    assert "MAX AUTH_SNAPSHOT:" in lines[0]
    assert '"CHAT": {"ACTIVE": 1}' in lines[0]
    assert "MAX CHATS_LIST:" in lines[1]
    assert '"GROUP_CHAT": {"ACTIVE": 1}' in lines[1]
    assert all('"chat_count": 1' in line and "private-" not in line and "123456789" not in line for line in lines)
    assert capsys.readouterr().out == "diagnostic max-authorized\n"
