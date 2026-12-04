import asyncio
import concurrent.futures
import html
import logging
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from logging.handlers import RotatingFileHandler

from telegram import Bot, BotCommand, Update
from telegram.error import BadRequest, NetworkError, TelegramError

from app.config import load_settings
from app.max_auth import AUTH_REQUIRED_EXIT_CODE, is_rejected, remember_rejected
from app.max_client import (
    MaxAuthorizationError, MaxLoginError, MaxTokenRejectedError, auth_snapshot_log, chats_list_log,
)
from app.max_listener import create_max_client
from app.process_lock import acquire
from app.tg_handler import build_tg_app, stop_media_groups
from app.tg_sender import TelegramSender

threading.stack_size(524288)

log = logging.getLogger("max2tg")

_PRIVATE_EVENTS = frozenset({
    "max-authorized",
    "max-chat-type-unavailable",
    "max-connection-failed",
    "max-reconnecting",
    "telegram-polling-error",
    "telegram-rate-limited",
    "telegram-send-failed",
    "telegram-send-timeout",
})


class PrivateDiagnostics(logging.Handler):
    def emit(self, record):
        event = getattr(record, "diagnostic_event", None)
        if isinstance(event, str) and event in _PRIVATE_EVENTS:
            print(f"diagnostic {event}", flush=True)


def _private_log_handlers(log_dir: str) -> list[logging.Handler]:
    handlers: list[logging.Handler] = [PrivateDiagnostics()]
    try:
        os.makedirs(log_dir, exist_ok=True)
    except OSError:
        return handlers
    snapshot_handler = RotatingFileHandler(
        os.path.join(log_dir, "max-auth-snapshot.log"),
        maxBytes=1024 * 1024, backupCount=2, encoding="utf-8", delay=True,
    )
    diagnostic_loggers = {auth_snapshot_log.name, chats_list_log.name}
    snapshot_handler.addFilter(lambda record: record.name in diagnostic_loggers)
    snapshot_handler.setFormatter(logging.Formatter("%(asctime)s %(message)s"))
    handlers.append(snapshot_handler)
    return handlers


async def _register_chat_picker_command(bot: Bot) -> None:
    try:
        async with asyncio.timeout(5):
            commands = await bot.get_my_commands()
            if any(command.command == "chats" for command in commands):
                return
            if not await bot.set_my_commands([*commands, BotCommand("chats", "Выбрать чат MAX")]):
                log.warning("Telegram did not confirm /chats command registration")
    except (TelegramError, TimeoutError) as error:
        log.warning("Could not register /chats in Telegram (%s)", type(error).__name__)


def _log_polling_error(error: Exception) -> None:
    """Report a polling failure.

    A flaky proxy or network drop is routine - python-telegram-bot retries on its
    own - so those get one WARNING line, with the traceback kept for DEBUG. Anything
    else is a real bug and keeps its full trace at ERROR.

    NB: BadRequest subclasses NetworkError but is never transient, hence excluded.
    """
    if isinstance(error, NetworkError) and not isinstance(error, BadRequest):
        log.warning(
            "Telegram polling error: %s: %s", type(error).__name__, error,
            extra={"diagnostic_event": "telegram-polling-error"},
        )
        log.debug("Telegram polling error detail", exc_info=error)
    else:
        log.error(
            "Telegram polling error! %s", error, exc_info=error,
            extra={"diagnostic_event": "telegram-polling-error"},
        )


class _SyncExecutor(ThreadPoolExecutor):
    """ThreadPoolExecutor that runs callables synchronously without spawning threads.

    Python 3.12 requires set_default_executor() to receive a ThreadPoolExecutor,
    so we subclass it and override submit() to bypass _adjust_thread_count().
    Used on low-resource servers where the OS cannot create new threads.
    DNS resolution (getaddrinfo) will block the event loop for a few ms,
    which is acceptable for a single-user forwarding bot.
    """

    def submit(self, fn, /, *args, **kwargs):
        f: concurrent.futures.Future = concurrent.futures.Future()
        try:
            f.set_result(fn(*args, **kwargs))
        except Exception as exc:
            f.set_exception(exc)
        return f


async def main() -> int:
    loop = asyncio.get_running_loop()
    loop.set_default_executor(_SyncExecutor())

    settings = load_settings()

    log_dir = os.environ.get("LOG_DIR", "logs")
    if os.environ.get("MAX2TG_PRIVATE_LOGS") == "1":
        logging.basicConfig(level=logging.INFO, handlers=_private_log_handlers(log_dir), force=True)
    else:
        level = logging.DEBUG if settings.debug else logging.INFO
        fmt = logging.Formatter("%(asctime)s [%(name)s] %(levelname)s: %(message)s")

        console_handler = logging.StreamHandler()
        console_handler.setFormatter(fmt)

        os.makedirs(log_dir, exist_ok=True)
        file_handler = RotatingFileHandler(
            filename=os.path.join(log_dir, "max2tg.log"),
            maxBytes=10 * 1024 * 1024,  # 10 MB
            backupCount=5,
            encoding="utf-8",
        )
        file_handler.setFormatter(fmt)

        logging.basicConfig(level=level, handlers=[console_handler, file_handler], force=True)
    logging.getLogger("aiohttp").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("telegram").setLevel(logging.WARNING if not settings.debug else logging.DEBUG)

    if is_rejected(settings.max_token):
        log.error("MAX requires a fresh login token. Update MAX_TOKEN and restart.")
        return AUTH_REQUIRED_EXIT_CODE

    log.info("Debug mode: %s", "ON" if settings.debug else "OFF")

    if settings.tg_proxy:
        log.info("Using Telegram proxy: %s", settings.tg_proxy.split("@")[-1])
    if settings.tg_base_url:
        log.info("Using Telegram base url: %s", settings.tg_base_url)
    if settings.max_proxy:
        log.info("Using Max proxy: %s", settings.max_proxy.split("@")[-1])
    if settings.max_exclude_chat_ids:
        log.info("Excluding Max chats: %s", settings.max_exclude_chat_ids)

    sender = TelegramSender(
        settings.tg_bot_token,
        settings.tg_chat_id,
        proxy_url=settings.tg_proxy,
        read_timeout=settings.tg_read_timeout,
        write_timeout=settings.tg_write_timeout,
        media_write_timeout=settings.tg_media_write_timeout,
        base_url=settings.tg_base_url,
    )
    await sender.start()

    client = create_max_client(
        settings.max_token, settings.max_device_id, sender, settings.max_chat_ids,
        debug=settings.debug, reply_enabled=settings.reply_enabled, proxy_url=settings.max_proxy,
        exclude_chat_ids=settings.max_exclude_chat_ids,
        forward_channels=settings.max_forward_channels,
        chats_list_diagnostic=settings.max_chats_list_diagnostic,
    )

    tg_app = None
    if settings.reply_enabled:
        tg_app = build_tg_app(settings.tg_bot_token, client, settings.tg_chat_id,
                              proxy_url=settings.tg_proxy, read_timeout=settings.tg_read_timeout, write_timeout=settings.tg_write_timeout,
                              base_url=settings.tg_base_url)
        await tg_app.initialize()
        await _register_chat_picker_command(tg_app.bot)
        await tg_app.start()
        await tg_app.updater.start_polling(
            drop_pending_updates=True,
            allowed_updates=Update.ALL_TYPES,
            error_callback=_log_polling_error
        )
        log.info("Telegram polling started (reply → Max enabled)")
    else:
        log.info("Reply to Max disabled (REPLY_ENABLED=false)")

    log.info("Starting Max listener...")
    auth_required = False
    try:
        await client.run()
    except MaxLoginError as error:
        auth_required = True
        log.error("MAX login stopped: %s", error)
        if isinstance(error, MaxTokenRejectedError):
            try:
                remember_rejected(settings.max_token)
            except OSError:
                log.error("Could not save the MAX authorization state.")
            notice = (
                "⚠️ <b>MAX:</b> сервер отклонил токен. "
                "Повторно войдите в MAX, обновите MAX_TOKEN и перезапустите max2tg."
            )
        elif isinstance(error, MaxAuthorizationError):
            notice = "⚠️ <b>MAX:</b> сессия завершена. Проверьте вход в MAX перед перезапуском max2tg."
        else:
            notice = f"⚠️ <b>MAX:</b> вход остановлен. {html.escape(str(error))}"
        try:
            async with asyncio.timeout(30):
                await sender.send(notice)
        except Exception:
            log.warning("Could not send the MAX authorization notification.")
    finally:
        log.info("Shutting down...")
        try:
            try:
                if tg_app:
                    try:
                        await tg_app.updater.stop()
                        await tg_app.stop()
                    finally:
                        await stop_media_groups(tg_app)
                    await tg_app.shutdown()
            finally:
                await sender.stop()
        except Exception:
            if not auth_required:
                raise
            log.warning("Could not shut down Telegram cleanly after MAX authorization ended.")
    return AUTH_REQUIRED_EXIT_CODE if auth_required else 0


if __name__ == "__main__":
    instance_lock = acquire()
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        exit_code = loop.run_until_complete(main())
        if exit_code == AUTH_REQUIRED_EXIT_CODE and os.environ.get("MAX2TG_HOLD_ON_AUTH_FAILURE") == "1":
            # Keep Docker's restart policy without running MAX or Telegram after rejection.
            loop.run_until_complete(asyncio.Event().wait())
        raise SystemExit(exit_code)
    except KeyboardInterrupt:
        log.info("Stopped.")
    finally:
        try:
            loop.run_until_complete(loop.shutdown_asyncgens())
        except Exception:
            pass
        loop.close()
