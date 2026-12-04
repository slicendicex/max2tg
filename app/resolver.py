"""Resolve numeric Max IDs to human-readable names via WebSocket RPC."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from aiohttp import ClientError

from app.max_client import MaxClient, OpCode, normalize_max_id

log = logging.getLogger(__name__)

CHAT_INFO_ATTEMPTS = 2
CHAT_INFO_TIMEOUT = 3


class ContactResolver:
    def __init__(self, client: MaxClient | None = None):
        self.chats: dict[Any, str] = {}
        self.chat_types: dict[int, str] = {}
        self.users: dict[Any, str] = {}
        self._client = client
        self._fetch_failed: set = set()
        self._chat_type_requests: dict[int, asyncio.Future[str | None]] = {}
        self._my_id: Any = None

    def chat_name(self, chat_id: Any) -> str:
        return self.chats.get(chat_id, str(chat_id))

    def is_dm(self, chat_id: Any) -> bool:
        resolved_id = normalize_max_id(chat_id)
        return resolved_id is not None and self.chat_types.get(resolved_id) == "DIALOG"

    def _remember_chat_type(self, chat_id: int, chat: dict) -> None:
        chat_type = chat.get("type")
        if isinstance(chat_type, str) and chat_type and chat_type.upper() != "UNKNOWN":
            self.chat_types[chat_id] = chat_type.upper()

    async def resolve_chat_type(self, value: Any, chat: Any = None) -> str | None:
        chat_id = normalize_max_id(value)
        if chat_id is None:
            return None
        if isinstance(chat, dict) and normalize_max_id(chat.get("id")) == chat_id:
            self._remember_chat_type(chat_id, chat)
        if chat_id in self.chat_types or self._client is None:
            return self.chat_types.get(chat_id)
        if pending := self._chat_type_requests.get(chat_id):
            return await asyncio.shield(pending)

        pending = asyncio.get_running_loop().create_future()
        self._chat_type_requests[chat_id] = pending
        try:
            for _ in range(CHAT_INFO_ATTEMPTS):
                await self._fetch_chat_type(chat_id, value)
                if chat_id in self.chat_types:
                    break
        finally:
            self._chat_type_requests.pop(chat_id)
            pending.set_result(self.chat_types.get(chat_id))
        return self.chat_types.get(chat_id)

    async def _fetch_chat_type(self, chat_id: int, original_id: Any) -> None:
        try:
            info = await self._client.cmd(OpCode.CHAT_GET, {"chatIds": [chat_id]}, timeout=CHAT_INFO_TIMEOUT)
        except (ClientError, OSError):
            return

        chats = info.get("chats")
        records = chats if isinstance(chats, list) else []
        for record in [info.get("chat"), *records]:
            if isinstance(record, dict) and normalize_max_id(record.get("id")) == chat_id:
                self._remember_chat_type(chat_id, record)
                if chat_id in self.chat_types:
                    if title := record.get("title"):
                        self.chats[original_id] = title
                    break

    def user_name(self, user_id: Any) -> str:
        return self.users.get(user_id, str(user_id))

    async def resolve_user(self, value: Any) -> str | None:
        user_id = normalize_max_id(value)
        if user_id is None:
            return None
        if user_id in self.users:
            return self.users[user_id]
        if user_id in self._fetch_failed:
            return str(user_id)

        await self._ws_fetch_contacts([user_id])

        if user_id in self.users:
            return self.users[user_id]
        self._fetch_failed.add(user_id)
        return str(user_id)

    async def resolve_users_batch(self, user_ids: list) -> None:
        """Pre-fetch a batch of unknown user IDs in one WS call."""
        unknown = [
            uid for value in user_ids
            if (uid := normalize_max_id(value)) is not None
            and uid not in self.users and uid not in self._fetch_failed
        ]
        if unknown:
            await self._ws_fetch_contacts(unknown)

    # ── populate from AUTH_SNAPSHOT ────────────────────────────────

    def load_snapshot(self, snapshot: dict, *, include_channel_participants: bool = True) -> list:
        profile = snapshot.get("profile", {}).get("contact", {})
        self._my_id = normalize_max_id(profile.get("id"))
        names = profile.get("names", [])
        if names and self._my_id:
            n = names[0]
            first = n.get("firstName", "")
            last = n.get("lastName", "")
            self.users[self._my_id] = f"{first} {last}".strip() or n.get("name", "")

        all_participant_ids: set[int] = set()

        for chat in snapshot.get("chats", []):
            cid = chat.get("id")
            chat_id = normalize_max_id(cid)
            title = chat.get("title")

            if cid is None:
                continue

            if title:
                self.chats[cid] = title

            if chat_id is not None:
                self._remember_chat_type(chat_id, chat)
            ctype = self.chat_types.get(chat_id) if chat_id is not None else None
            if ctype == "CHANNEL" and not include_channel_participants:
                continue

            participants = [
                uid for value in chat.get("participants", {})
                if (uid := normalize_max_id(value)) is not None
            ]
            all_participant_ids.update(participants)

            if not title and ctype == "DIALOG" and self._my_id:
                peer_id = next((uid for uid in participants if uid != self._my_id), None)
                if peer_id is not None:
                    self.chats[cid] = f"DM:{peer_id}"

        log.info(
            "Snapshot parsed: %d chats, my_id=%s, %d participant IDs to resolve",
            len(self.chats), self._my_id, len(all_participant_ids),
        )
        return list(all_participant_ids)

    # ── WebSocket contact fetch ────────────────────────────────────

    async def _ws_fetch_contacts(self, user_ids: list) -> None:
        if not self._client:
            return
        try:
            resp = await self._client.fetch_contacts(user_ids)
            self._parse_contacts_response(resp)
        except Exception:
            log.exception("Failed to fetch contacts via WS")

    def _parse_contacts_response(self, resp: dict) -> None:
        """Parse the response from opcode 32 (CONTACT_GET)."""
        if not resp:
            return

        contacts = resp.get("contacts") or resp.get("users") or []
        if isinstance(contacts, dict):
            contacts = contacts.values()

        for c in contacts:
            if not isinstance(c, dict):
                continue
            uid = normalize_max_id(c.get("id")) or normalize_max_id(c.get("userId"))
            name = self._extract_name_from_contact(c)
            if uid is not None and name:
                self.users[uid] = name
                log.info("Resolved contact %s → %s", uid, name)

        # Maybe the response IS the contact (single user)
        if not contacts and resp.get("id"):
            uid = normalize_max_id(resp.get("id"))
            name = self._extract_name_from_contact(resp)
            if uid and name:
                self.users[uid] = name
                log.info("Resolved contact %s → %s", uid, name)

        # Walk the entire response for any name-bearing objects
        self._deep_extract(resp, depth=0)

    def _deep_extract(self, obj: Any, depth: int) -> None:
        if depth > 5:
            return
        if isinstance(obj, dict):
            uid = normalize_max_id(obj.get("id")) or normalize_max_id(obj.get("userId"))
            name = self._extract_name_from_contact(obj)
            if uid is not None and name and uid not in self.users:
                self.users[uid] = name
                log.info("Deep-resolved contact %s → %s", uid, name)
            for v in obj.values():
                self._deep_extract(v, depth + 1)
        elif isinstance(obj, list):
            for item in obj:
                self._deep_extract(item, depth + 1)

    @staticmethod
    def _extract_name_from_contact(c: dict) -> str:
        # Max stores names in a "names" array: [{firstName, lastName, name, type}]
        names_list = c.get("names")
        if isinstance(names_list, list) and names_list and isinstance(names_list[0], dict):
            n = names_list[0]
            first = n.get("firstName", "")
            last = n.get("lastName", "")
            if first or last:
                return f"{first} {last}".strip()
            if n.get("name"):
                return str(n["name"])

        first = c.get("firstName") or c.get("first_name") or ""
        last = c.get("lastName") or c.get("last_name") or ""
        if first or last:
            return f"{first} {last}".strip()

        return str(c.get("friendly") or c.get("displayName") or c.get("name") or "")
