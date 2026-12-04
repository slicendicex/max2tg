import asyncio
import html
import logging
import secrets
import time
from dataclasses import dataclass, field

from telegram import ForceReply, InlineKeyboardButton, InlineKeyboardMarkup, Message, Update
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)
import telegram.constants

from app.chat_directory import PAGE_SIZE, ChatDirectory
from app.max_client import MaxClient, normalize_max_id

log = logging.getLogger(__name__)

PENDING_REPLY_KEY = "pending_reply_chat_id"
PENDING_REPLY_LABEL_KEY = "pending_reply_label"
_MAX_UNAVAILABLE = "⚠️ Max клиент не подключён."

_ALLOWED_CHAT_ID_KEY = "allowed_chat_id"
_MEDIA_GROUPS_KEY = "tg_media_groups"
_PENDING_REPLY_CHAT_KEY = "pending_reply_telegram_chat_id"
_PENDING_REPLY_UPDATE_KEY = "pending_reply_telegram_update_id"
_PICKER_REPLY_KEY = "pending_chat_picker_reply"
_PICKER_KEY = "chat_picker_menu"
_PICKER_TTL = 300
_PICKER_PROMPT = "ответьте на это сообщение, чтобы отправить в MAX → "
_PICKER_PROMPT_FOOTER = "Для отмены используйте /cancel."
_PICKER_EXPIRED = "Этот список устарел. Откройте /chats ещё раз."
_PICKER_SNAPSHOT_ONLY = "Показаны чаты из начальной загрузки MAX."
_ALBUM_IDLE_SECONDS = 1.5
_ALBUM_MAX_WAIT_SECONDS = 8
_ALBUM_MAX_ITEMS = 10
_ALBUM_MAX_ACTIVE = 8
_ALBUM_PARALLEL_UPLOADS = 2
_ALBUM_HISTORY_SECONDS = 24 * 60 * 60

_AlbumKey = tuple[int, int, str]


@dataclass
class _ChatPicker:
    directory: ChatDirectory
    owner_id: int
    chat_id: int
    expires_at: float
    message_id: int | None = None
    nonce: str = ""
    offset: int = 0
    choices: list[tuple[int, str]] = field(default_factory=list)


@dataclass(frozen=True)
class _PickerReply:
    session: object
    owner_id: int
    message_id: int
    expires_at: float


@dataclass
class _Album:
    client: MaxClient
    session: object
    target: int
    label: str | None
    started_at: float
    last_item_at: float
    items: dict[int, Message] = field(default_factory=dict)
    seen: set[int] = field(default_factory=set)
    collecting: bool = True
    sending: bool = False
    cancelled: bool = False
    task: asyncio.Task[None] = field(init=False)


@dataclass
class _ClosedAlbum:
    expires_at: float
    seen: set[int]
    warn_late: bool


class _MediaGroups:
    def __init__(self):
        self.active: dict[_AlbumKey, _Album] = {}
        self.closed: dict[_AlbumKey, _ClosedAlbum] = {}
        self.upload_slots = asyncio.Semaphore(_ALBUM_PARALLEL_UPLOADS)

    def prune(self, now: float) -> None:
        # Completed groups are inserted in expiry order.
        while self.closed:
            key = next(iter(self.closed))
            if self.closed[key].expires_at > now:
                break
            del self.closed[key]

    def remember(self, key: _AlbumKey, seen: set[int], *, warn_late: bool) -> None:
        now = asyncio.get_running_loop().time()
        self.closed[key] = _ClosedAlbum(now + _ALBUM_HISTORY_SECONDS, seen, warn_late)

    def finished(self, key: _AlbumKey, album: _Album, task: asyncio.Task) -> None:
        del self.active[key]
        self.remember(key, album.seen, warn_late=not album.cancelled)
        if not task.cancelled() and (error := task.exception()) is not None:
            log.error("Telegram album task failed", exc_info=error)

    def cancel_for(self, chat_id: int, user_id: int) -> tuple[bool, bool]:
        cancelled = sending = False
        for key, album in self.active.items():
            if key[:2] != (chat_id, user_id) or album.cancelled or album.task.done():
                continue
            if album.sending:
                sending = True
            else:
                album.cancelled = True
                album.task.cancel()
                cancelled = True
        return cancelled, sending


async def stop_media_groups(app: Application) -> None:
    groups = app.bot_data.get(_MEDIA_GROUPS_KEY)
    if groups is None:
        return
    tasks = []
    for album in groups.active.values():
        album.cancelled = True
        album.task.cancel()
        tasks.append(album.task)
    await asyncio.gather(*tasks, return_exceptions=True)


def _take_reply(user_data) -> tuple[int | str | None, str | None]:
    user_data.pop(_PENDING_REPLY_CHAT_KEY, None)
    user_data.pop(_PENDING_REPLY_UPDATE_KEY, None)
    user_data.pop(_PICKER_REPLY_KEY, None)
    return user_data.pop(PENDING_REPLY_KEY, None), user_data.pop(PENDING_REPLY_LABEL_KEY, None)


def _set_reply(update: Update, context: ContextTypes.DEFAULT_TYPE, target: int | str, label: str,
               picker_reply: _PickerReply | None = None) -> None:
    user_data = context.user_data
    user_data.pop(_PICKER_REPLY_KEY, None)
    if picker_reply is not None:
        user_data[_PICKER_REPLY_KEY] = picker_reply
    user_data[PENDING_REPLY_KEY] = target
    user_data[PENDING_REPLY_LABEL_KEY] = label
    user_data[_PENDING_REPLY_CHAT_KEY] = update.effective_chat.id
    user_data[_PENDING_REPLY_UPDATE_KEY] = update.update_id


def _matches_reply_anchor(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    pending = context.user_data.get(_PICKER_REPLY_KEY)
    message = update.message
    original = message.reply_to_message if message is not None else None
    if pending is None:
        # A reply to an old picker prompt must never consume a legacy selection.
        text = getattr(original, "text", None)
        sender = getattr(original, "from_user", None)
        return not (isinstance(text, str) and _PICKER_PROMPT.lower() in text.lower()
                    and text.endswith("\n" + _PICKER_PROMPT_FOOTER)
                    and sender is not None and sender.id == context.bot.id)
    client = context.bot_data.get("max_client")
    if client is None or client.ready_session is not pending.session or time.monotonic() >= pending.expires_at:
        _take_reply(context.user_data)
        return False
    return (original is not None and original.message_id == pending.message_id
            and message.chat_id == context.user_data[_PENDING_REPLY_CHAT_KEY]
            and message.from_user is not None and message.from_user.id == pending.owner_id
            and update.update_id > context.user_data[_PENDING_REPLY_UPDATE_KEY])


def _new_directory(client: MaxClient | None) -> ChatDirectory | None:
    if client is not None and (session := client.ready_session) is not None:
        if (snapshot := client.chat_picker_snapshot) is not None:
            return ChatDirectory(client, session, snapshot)
    return None


async def _picker_view(menu: _ChatPicker, notice: str | None = None) -> tuple[str, InlineKeyboardMarkup]:
    menu.choices = await menu.directory.page(menu.offset)
    menu.nonce = secrets.token_hex(8)
    prefix = f"chats:{menu.nonce}:"
    rows = [[InlineKeyboardButton(label, callback_data=f"{prefix}pick{index}")]
            for index, (_, label) in enumerate(menu.choices)]
    navigation = []
    if menu.offset:
        navigation.append(InlineKeyboardButton("Назад", callback_data=f"{prefix}prev"))
    if menu.offset + PAGE_SIZE < len(menu.directory.recipients) or menu.directory.marker is not None:
        navigation.append(InlineKeyboardButton("Дальше", callback_data=f"{prefix}next"))
    if navigation:
        rows.append(navigation)
    rows.append([
        InlineKeyboardButton("Обновить", callback_data=f"{prefix}refresh"),
        InlineKeyboardButton("Отмена", callback_data=f"{prefix}cancel"),
    ])
    text = "Кому отправить сообщение в MAX?" if menu.choices else "На этой странице нет доступных диалогов и групп."
    if notice:
        text += f"\n{notice}"
    return text, InlineKeyboardMarkup(rows)


async def _on_chats(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message, user = update.message, update.effective_user
    if message is None or user is None or message.chat_id != context.bot_data.get(_ALLOWED_CHAT_ID_KEY):
        return
    _take_reply(context.user_data)
    context.user_data.pop(_PICKER_KEY, None)
    directory = _new_directory(context.bot_data.get("max_client"))
    if directory is None:
        await message.reply_text(_MAX_UNAVAILABLE, disable_notification=True)
        return
    menu = _ChatPicker(directory, user.id, message.chat_id, time.monotonic() + _PICKER_TTL)
    context.user_data[_PICKER_KEY] = menu
    text, markup = await _picker_view(menu, _PICKER_SNAPSHOT_ONLY if directory.marker is None else None)
    if context.user_data.get(_PICKER_KEY) is menu and directory.is_current:
        sent = await message.reply_text(text, reply_markup=markup, disable_notification=True)
        menu.message_id = sent.message_id


async def _on_chat_picker_button(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    message, user = query.message, update.effective_user
    menu = context.user_data.get(_PICKER_KEY)
    _, nonce, action = query.data.split(":", 2)
    if (menu is None or not isinstance(message, Message) or user is None
            or user.id != menu.owner_id or message.chat_id != menu.chat_id
            or message.chat_id != context.bot_data.get(_ALLOWED_CHAT_ID_KEY)
            or message.message_id != menu.message_id or not nonce or nonce != menu.nonce
            or time.monotonic() >= menu.expires_at or not menu.directory.is_current
            or context.bot_data.get("max_client") is not menu.directory.client):
        await query.answer(_PICKER_EXPIRED)
        return

    choice = int(action[4:]) if action.startswith("pick") else None
    if choice is not None and choice >= len(menu.choices):
        await query.answer(_PICKER_EXPIRED)
        return
    menu.nonce = ""
    await query.answer()
    if context.user_data.get(_PICKER_KEY) is not menu:
        return
    if not menu.directory.is_current:
        await query.edit_message_text(_PICKER_EXPIRED)
        return
    if action == "cancel":
        del context.user_data[_PICKER_KEY]
        await query.edit_message_text("Выбор чата отменён.")
        return
    if choice is not None:
        await _select_chat(update, context, menu, menu.choices[choice])
        return

    notice = None
    if action == "refresh":
        directory = _new_directory(menu.directory.client)
        if directory is None or directory.session is not menu.directory.session:
            await query.edit_message_text(_PICKER_EXPIRED)
            return
        menu.directory = directory
        menu.offset = 0
        menu.expires_at = time.monotonic() + _PICKER_TTL
        notice = _PICKER_SNAPSHOT_ONLY if directory.marker is None else await directory.load_more()
    elif action == "prev":
        menu.offset = max(0, menu.offset - PAGE_SIZE)
    elif action == "next":
        next_offset = menu.offset + PAGE_SIZE
        page_was_full = next_offset <= len(menu.directory.recipients)
        if next_offset >= len(menu.directory.recipients):
            notice = await menu.directory.load_more()
        if page_was_full and next_offset < len(menu.directory.recipients):
            menu.offset = next_offset

    text, markup = await _picker_view(menu, notice)
    if context.user_data.get(_PICKER_KEY) is menu:
        if menu.directory.is_current:
            await query.edit_message_text(text, reply_markup=markup)
        else:
            await query.edit_message_text(_PICKER_EXPIRED)


async def _select_chat(update: Update, context: ContextTypes.DEFAULT_TYPE, menu: _ChatPicker,
                       recipient: tuple[int, str]) -> None:
    query = update.callback_query
    target, label = recipient
    user = update.effective_user
    is_group = query.message.chat.type in (telegram.constants.ChatType.GROUP, telegram.constants.ChatType.SUPERGROUP)
    addressee = f'<a href="tg://user?id={user.id}">{html.escape(user.full_name)}</a>, ' if is_group else ""
    instruction = _PICKER_PROMPT if is_group else _PICKER_PROMPT[0].upper() + _PICKER_PROMPT[1:]
    prompt = await query.message.reply_text(
        f"{addressee}{instruction}<b>{html.escape(label)}</b>.\n{_PICKER_PROMPT_FOOTER}",
        parse_mode="HTML", reply_markup=ForceReply(selective=is_group), disable_notification=True,
    )
    if context.user_data.get(_PICKER_KEY) is not menu or not menu.directory.is_current:
        return
    del context.user_data[_PICKER_KEY]
    _set_reply(
        update, context, target, label,
        _PickerReply(menu.directory.session, menu.owner_id, prompt.message_id, time.monotonic() + _PICKER_TTL),
    )
    await query.edit_message_reply_markup(reply_markup=None)


async def _on_reply_button(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle inline 'Reply' button press."""
    query = update.callback_query

    allowed_chat_id = context.bot_data.get(_ALLOWED_CHAT_ID_KEY)
    if allowed_chat_id is not None and (
        update.effective_chat.id != allowed_chat_id
        and update.effective_user.id != allowed_chat_id
    ):
        await query.answer()
        return

    await query.answer()

    data = query.data or ""
    if not data.startswith("reply:"):
        return

    chat_id_str = data[len("reply:"):]
    try:
        max_chat_id = int(chat_id_str)
    except ValueError:
        max_chat_id = chat_id_str

    source_text = query.message.text or query.message.caption or (query.message.poll.question if query.message.poll else "") or ""
    label = source_text.split("\n")[0] if source_text else str(max_chat_id)
    context.user_data.pop(_PICKER_KEY, None)
    _set_reply(update, context, max_chat_id, label)
    addressee = ""
    if query.message.chat.type in (telegram.constants.ChatType.GROUP, telegram.constants.ChatType.SUPERGROUP):
        addressee = f" {html.escape(query.from_user.full_name)},"
    await query.message.reply_text(
        f"✏️{addressee} напишите ответ для <b>{html.escape(label)}</b> (ответом на оригинальное сообщение):\n"
        "<i>(или /cancel для отмены)</i>",
        parse_mode="HTML",
        disable_notification=True,
    )


async def _on_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Cancel pending reply."""
    target, _ = _take_reply(context.user_data)
    picker_cancelled = context.user_data.pop(_PICKER_KEY, None) is not None
    groups = context.bot_data.get(_MEDIA_GROUPS_KEY)
    cancelled, sending = (False, False)
    if groups is not None and update.effective_chat is not None and update.effective_user is not None:
        cancelled, sending = groups.cancel_for(update.effective_chat.id, update.effective_user.id)

    if target is not None or cancelled:
        text = "❌ Ответ отменён."
        if sending:
            text += " Уже начатую отправку другого альбома остановить нельзя."
    elif picker_cancelled:
        text = "❌ Выбор чата отменён."
        if sending:
            text += " Уже начатую отправку альбома остановить нельзя."
    elif sending:
        text = "⚠️ Альбом уже отправляется. Остановить отправку нельзя."
    else:
        text = "Нет активного ответа для отмены."
    await update.message.reply_text(text, disable_notification=True)


def _with_sender_prefix(message, text: str) -> tuple[str, list]:
    """In a group, prefix the text with who wrote it and mark the name bold for Max."""
    if message.chat.type not in [telegram.constants.ChatType.GROUP, telegram.constants.ChatType.SUPERGROUP]:
        return text, []
    name = message.from_user.full_name
    return f"💬 {name}:\n{text}", [{"type": "STRONG", "length": len(name) + 1, "from": 2}]


def _extract_media(message) -> tuple[object, str] | None:
    """Pick the attachment to forward from a Telegram message, with a filename for Max."""
    if message.photo:
        return message.photo[-1], "photo.jpg"
    if message.document:
        return message.document, message.document.file_name or "file"
    if message.video:
        return message.video, message.video.file_name or "video.mp4"
    if message.voice:
        return message.voice, "voice.ogg"
    if message.audio:
        return message.audio, message.audio.file_name or "audio.m4a"
    if message.animation:
        return message.animation, message.animation.file_name or "animation.mp4"
    return None


async def _on_text_reply(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Forward user's text as a reply to Max."""
    if not _matches_reply_anchor(update, context):
        return
    max_chat_id, label = _take_reply(context.user_data)
    if max_chat_id is None:
        return

    max_client: MaxClient | None = context.bot_data.get("max_client")
    if max_client is None or max_client.ready_session is None:
        await update.message.reply_text(_MAX_UNAVAILABLE, disable_notification=True)
        return

    text, elements = _with_sender_prefix(update.message, update.message.text)
    try:
        resp = await max_client.send_message(max_chat_id, text, elements)
        if resp:
            safe_target = html.escape(str(label or max_chat_id))
            await update.message.reply_text(f"✅ Отправлено → <b>{safe_target}</b>", parse_mode="HTML", disable_notification=True)
        else:
            await update.message.reply_text("⚠️ Не удалось отправить сообщение в Max.", disable_notification=True)
    except Exception:
        log.exception("Failed to send reply to Max chat %s", max_chat_id)
        await update.message.reply_text("⚠️ Ошибка при отправке в Max.", disable_notification=True)


async def _on_media_reply(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Forward media as a reply to Max."""
    if update.message is None:
        return
    if update.message.media_group_id is not None:
        await _collect_media_group(update, context)
        return
    if not _matches_reply_anchor(update, context):
        return
    max_chat_id, label = _take_reply(context.user_data)
    if max_chat_id is None:
        return

    max_client: MaxClient | None = context.bot_data.get("max_client")
    session = max_client.ready_session if max_client is not None else None
    if session is None:
        await update.message.reply_text(_MAX_UNAVAILABLE, disable_notification=True)
        return

    media = _extract_media(update.message)
    if media is None:
        await update.message.reply_text("⚠️ Этот тип вложения не поддерживается.", disable_notification=True)
        return
    text, elements = _with_sender_prefix(update.message, update.message.caption or "")
    try:
        obj, filename = media
        data = await _download_media(obj)
        attach = await max_client.upload_file(data, filename) if max_client.ready_session is session else None
        if max_client.ready_session is not session:
            await update.message.reply_text(_MAX_UNAVAILABLE, disable_notification=True)
            return
        if not attach:
            await update.message.reply_text("⚠️ Не удалось загрузить файл в Max.", disable_notification=True)
            return

        resp = await max_client.send_message(max_chat_id, text, elements, attaches=[attach])
        if resp:
            safe_target = html.escape(str(label or max_chat_id))
            await update.message.reply_text(f"✅ Отправлено → <b>{safe_target}</b>", parse_mode="HTML", disable_notification=True)
        else:
            await update.message.reply_text("⚠️ Не удалось отправить сообщение в Max.", disable_notification=True)
    except Exception:
        log.exception("Failed to send file reply to Max chat %s", max_chat_id)
        await update.message.reply_text("⚠️ Ошибка при отправке файла в Max.", disable_notification=True)


async def _send_album(album: _Album, groups: _MediaGroups) -> None:
    loop = asyncio.get_running_loop()
    while len(album.items) < _ALBUM_MAX_ITEMS:
        deadline = min(album.last_item_at + _ALBUM_IDLE_SECONDS, album.started_at + _ALBUM_MAX_WAIT_SECONDS)
        remaining = deadline - loop.time()
        if remaining <= 0:
            break
        await asyncio.sleep(remaining)

    album.collecting = False
    messages = [album.items[key] for key in sorted(album.items)]
    first = messages[0]
    if len(messages) < 2:
        await first.reply_text("⚠️ Получен только один элемент альбома. Отправьте альбом заново.",
                               disable_notification=True)
        return

    if any(not message.photo for message in messages):
        await first.reply_text(
            "⚠️ В Max пока пересылаются только альбомы из фотографий. "
            "Отправьте остальные вложения отдельными сообщениями.",
            disable_notification=True,
        )
        return

    async with groups.upload_slots:
        await _upload_album(album, messages)


async def _upload_album(album: _Album, messages: list[Message]) -> None:
    first = messages[0]
    text, elements = _with_sender_prefix(first, "\n\n".join(msg.caption for msg in messages if msg.caption))
    attaches = []
    for index, message in enumerate(messages, 1):
        if album.cancelled:
            return
        if album.client.ready_session is not album.session:
            await first.reply_text(f"{_MAX_UNAVAILABLE} Альбом не отправлен.", disable_notification=True)
            return
        try:
            data = await _download_media(message.photo[-1])
            attach = await album.client.upload_photo(data) if album.client.ready_session is album.session else None
        except Exception:
            log.exception("Failed to upload Telegram album item %d", index)
            attach = None
        if album.cancelled:
            return
        if album.client.ready_session is not album.session:
            await first.reply_text(f"{_MAX_UNAVAILABLE} Альбом не отправлен.", disable_notification=True)
            return
        if not attach:
            await first.reply_text(
                f"⚠️ Не удалось загрузить вложение {index} из {len(messages)}. Альбом не отправлен.",
                disable_notification=True,
            )
            return
        attaches.append(attach)

    album.sending = True
    try:
        response = await album.client.send_message(album.target, text, elements, attaches=attaches)
    except Exception:
        log.exception("Failed to send Telegram album to Max")
        response = None
    if response and album.client.ready_session is album.session:
        target = html.escape(str(album.label or album.target))
        await first.reply_text(
            f"✅ Альбом отправлен ({len(attaches)} влож.) → <b>{target}</b>",
            parse_mode="HTML", disable_notification=True,
        )
    else:
        await first.reply_text("⚠️ MAX не подтвердил отправку альбома. Проверьте чат в MAX.",
                               disable_notification=True)


async def _collect_media_group(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.message
    chat = update.effective_chat
    user = update.effective_user
    if chat is None or user is None:
        return
    allowed_chat = context.bot_data.get(_ALLOWED_CHAT_ID_KEY)
    if allowed_chat is not None and chat.id != allowed_chat:
        return

    key = (chat.id, user.id, message.media_group_id)
    groups = context.bot_data.get(_MEDIA_GROUPS_KEY)
    if groups is None:
        groups = context.bot_data[_MEDIA_GROUPS_KEY] = _MediaGroups()
    now = asyncio.get_running_loop().time()
    groups.prune(now)

    if record := groups.closed.get(key):
        if message.message_id not in record.seen:
            record.seen.add(message.message_id)
            if record.warn_late:
                await _report_late_album_item(message)
        return

    if album := groups.active.get(key):
        if message.message_id in album.seen:
            return
        album.seen.add(message.message_id)
        if album.cancelled:
            return
        if not album.collecting or len(album.items) >= _ALBUM_MAX_ITEMS:
            await _report_late_album_item(message)
            return
        album.items[message.message_id] = message
        album.last_item_at = now
        return

    user_data = context.user_data
    reply_chat = user_data.get(_PENDING_REPLY_CHAT_KEY, chat.id)
    selected_at = user_data.get(_PENDING_REPLY_UPDATE_KEY)
    if (not _matches_reply_anchor(update, context) or user_data.get(PENDING_REPLY_KEY) is None or reply_chat != chat.id
            or (selected_at is not None and update.update_id <= selected_at)):
        groups.remember(key, {message.message_id}, warn_late=False)
        return
    if len(groups.active) >= _ALBUM_MAX_ACTIVE:
        groups.remember(key, {message.message_id}, warn_late=False)
        await message.reply_text(
            "⚠️ Слишком много альбомов в обработке. Отправьте альбом ещё раз чуть позже.",
            disable_notification=True,
        )
        return
    target, label = _take_reply(user_data)
    max_chat_id = normalize_max_id(target)
    if max_chat_id is None:
        groups.remember(key, {message.message_id}, warn_late=False)
        await message.reply_text("⚠️ Не удалось определить получателя альбома в Max.",
                                 disable_notification=True)
        return

    client = context.bot_data.get("max_client")
    session = client.ready_session if client is not None else None
    if session is None:
        groups.remember(key, {message.message_id}, warn_late=False)
        await message.reply_text(f"{_MAX_UNAVAILABLE} Альбом не отправлен.", disable_notification=True)
        return

    album = _Album(client, session, max_chat_id, label, now, now,
                   items={message.message_id: message}, seen={message.message_id})
    album.task = asyncio.create_task(_send_album(album, groups))
    groups.active[key] = album
    album.task.add_done_callback(lambda task: groups.finished(key, album, task))


async def _report_late_album_item(message: Message) -> None:
    await message.reply_text(
        "⚠️ Вложение пришло после окончания сбора альбома и не отправлено. "
        "Выберите получателя и отправьте это вложение отдельно.",
        disable_notification=True,
    )


async def _download_media(obj) -> bytes:
    # download_as_bytearray keeps the file URL containing the bot token out of Max.
    tg_file = await obj.get_file()
    return bytes(await tg_file.download_as_bytearray())


def build_tg_app(token: str, max_client: MaxClient, allowed_chat_id: str,
                  proxy_url: str | None = None, read_timeout: int | None = None, write_timeout: int | None = None, base_url: str | None = None,) -> Application:
    """Build and configure the Telegram Application with handlers."""
    builder = Application.builder().token(token)
    if proxy_url:
        builder = builder.proxy(proxy_url).get_updates_proxy(proxy_url)
    if read_timeout:
        builder = builder.read_timeout(read_timeout)
    if write_timeout:
        builder = builder.write_timeout(write_timeout)
    if base_url:
        builder = builder.base_url(base_url + "/bot").base_file_url(base_url + "/file/bot")
    app = builder.build()
    app.bot_data["max_client"] = max_client
    app.bot_data[_ALLOWED_CHAT_ID_KEY] = int(allowed_chat_id)

    chat_filter = filters.Chat(chat_id=int(allowed_chat_id))

    media_filter = (
        filters.PHOTO | filters.Document.ALL | filters.VIDEO
        | filters.VOICE | filters.AUDIO | filters.ANIMATION
    )

    app.add_handler(CallbackQueryHandler(_on_reply_button, pattern=r"^reply:"))
    app.add_handler(CallbackQueryHandler(
        _on_chat_picker_button, pattern=r"^chats:[0-9a-f]{16}:(?:prev|next|refresh|cancel|pick[0-9]{1,2})\Z",
    ))
    app.add_handler(CommandHandler("chats", _on_chats, filters=chat_filter))
    app.add_handler(CommandHandler("cancel", _on_cancel, filters=chat_filter))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND & chat_filter, _on_text_reply))
    app.add_handler(MessageHandler(media_filter & chat_filter, _on_media_reply))

    return app
