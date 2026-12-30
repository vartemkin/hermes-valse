"""VALSE gateway adapter — JSON WebSocket + REST login (no VALSE SDK).

A VALSE bot is an ordinary user account (BOT_GUIDE §1): REST ``/auth/login`` -> JWT
-> one JSON WebSocket (protocol 2). A single receiver consumes every inbound frame;
outbound sends correlate by unique ``clientMsgId`` onto ``message.ack`` (§7). Media
travels as an upload-issued signed pair (§8) — the file object goes into
``metadata.media`` verbatim or the server refuses the message.

Environment variables:
    VALSE_API_URL           API base (e.g. https://web.valse.me/api/v1)
    VALSE_BOT_EMAIL         bot email (bot-<slug>@bot.local)
    VALSE_BOT_PASSWORD      bot password
    VALSE_CLIENT_ID         WS clientId label (default: the email's local part)
    VALSE_ALLOWED_USERS     Comma-separated VALSE user IDs
    VALSE_HOME_CHANNEL      Chat ID for cron/notification delivery
    VALSE_REACTIONS         👀/✅/❌ reactions on processed messages (default true;
                            false/0/no/off opts out)
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import uuid
from pathlib import Path
from typing import Any, Optional

from gateway.config import Platform, PlatformConfig
from gateway.platforms._shared import (
    env_is_connected as _env_is_connected,
    extra_or_secret as _extra_or_secret,
    send_error,
)
from gateway.platforms.base import (
    BasePlatformAdapter, SendResult,
    cache_audio_from_bytes_async, cache_document_from_bytes_async,
    cache_image_from_bytes_async, cache_video_from_bytes_async,
)
from gateway.platforms.event import MessageEvent, MessageType, clean_attachment_filename
from gateway.platforms.helpers import MessageDeduplicator, cancel_task

from . import valse_wire as wire
from .adapter_hint import PLATFORM_HINT, PLATFORM_HINT_TOOL_NOTES
from .valse_client import ValseClient, loads_frame

logger = logging.getLogger(__name__)

_Metadata = Optional[dict[str, Any]]

# First retry ~3 s like every reference bot (§11.1), exponential up to a minute.
_RECONNECT_BASE_DELAY, _RECONNECT_MAX_DELAY, _RECONNECT_JITTER = 3.0, 60.0, 0.2
_HANDSHAKE_TIMEOUT, _ACK_TIMEOUT, _CHATS_TIMEOUT = 15.0, 20.0, 10.0

# inbound WireMessage.messageType -> core MessageType (§6); "system" is dropped, not rendered.
_INBOUND_TYPE = {
    "text": MessageType.TEXT, "image": MessageType.PHOTO, "video": MessageType.VIDEO,
    "audio": MessageType.AUDIO, "voice": MessageType.VOICE, "file": MessageType.DOCUMENT,
    "sticker": MessageType.STICKER, "location": MessageType.LOCATION, "contact": MessageType.TEXT,
}
_CHAT_TYPE = {"direct": "dm", "group": "group", "channel": "channel"}
_FRAME_HANDLERS = {  # frame type -> adapter method (dispatch by table, not if-ladders)
    "message.new": "_on_message_new", "message.ack": "_on_message_ack",
    "session.error": "_on_session_error", "chats.list": "_on_chats_list",
    "message.reactions": "_on_message_reactions",
    "message.updated": "_on_message_updated", "message.deleted": "_on_message_deleted",
}

# Bounded per-message reaction snapshots (the server sends summaries, not deltas).
_REACTION_STATE_MAX = 512
# Agent-tool settle confirmation: edit/delete/reaction have no ack — the only receipt is
# the broadcast (protocol.ts:272-273), and it normally arrives well under a second.
_SETTLE_TIMEOUT_S = 10.0
# Cap for the message_id -> chat alias map (last_in/last_out are per-chat, naturally bounded).
_TRACK_MAX = 1024
_TRUTHY = ("true", "1", "yes", "on")  # boolean-ish tool args: models send "false" as strings


def _creds(config: PlatformConfig) -> tuple[str, str, str, str]:
    """(api_url, bot_email, bot_password, client_id): ``config.extra`` first (gateway_env
    fixed seeds), scoped env fallback; client_id defaults to the email's local part."""
    extra = config.extra if isinstance(config.extra, dict) else {}
    api_url = _extra_or_secret(extra, "api_url", "VALSE_API_URL", "").strip().rstrip("/")
    email = _extra_or_secret(extra, "bot_email", "VALSE_BOT_EMAIL", "").strip()
    password = _extra_or_secret(extra, "bot_password", "VALSE_BOT_PASSWORD", "")
    client_id = (_extra_or_secret(extra, "client_id", "VALSE_CLIENT_ID", "").strip()
                 or email.split("@", 1)[0] or "hermes-valse")
    return api_url, email, password, client_id


def check_requirements() -> bool:
    """The VALSE adapter runtime dependency (aiohttp, a core dep)."""
    try:
        import aiohttp
        return True
    except ImportError:
        logger.warning("VALSE: aiohttp not installed")
        return False


def validate_config(config: PlatformConfig) -> bool:
    """VALSE needs the whole triple — a bot is an account, not a token."""
    api_url, email, password, _ = _creds(config)
    return bool(api_url and email and password)


_is_connected = _env_is_connected("VALSE_API_URL", "VALSE_BOT_EMAIL", "VALSE_BOT_PASSWORD")

# The live adapter the agent tools (valse_react / valse_edit_message / valse_delete_message)
# drive: set on connect, cleared on disconnect — the tools are registered once per process.
_ACTIVE: Optional["ValseAdapter"] = None


class ValseAdapter(BasePlatformAdapter):
    """Gateway adapter for VALSE Messenger (bot = a regular user account)."""

    splits_long_messages = True  # send() chunks at the server's 10k text ceiling (§7)
    serial_receive_loop = True   # the receive loop awaits each event before reading the next

    # 👀 while a turn runs, ✅/❌ when it lands (core's processing-lifecycle hooks,
    # base.py:3259). VALSE stores one reaction per user per message, so the
    # complete-hook's remove-then-add swap is exact — no stacking cleanup needed.
    _ACK_EMOJI, _OK_EMOJI, _FAIL_EMOJI = "👀", "✅", "❌"

    def __init__(self, config: PlatformConfig):
        # Built here, not at import: as a user-installed plugin this module executes
        # before the registry knows "valse", so Platform() only resolves per instance.
        super().__init__(config, Platform("valse"))
        self._api_url, self._bot_email, self._bot_password, self._client_id = _creds(config)
        self._client: Optional[ValseClient] = None
        self._ws: Any = None
        self._ws_task: Optional[asyncio.Task] = None
        self._handshake: Optional[asyncio.Future] = None
        self._closing = False
        self._my_user_id = ""
        self._seq = 0
        self._pending_acks: dict[str, asyncio.Future] = {}
        self._pending_chats: Optional[asyncio.Future] = None
        self._chat_cache: dict[str, dict[str, str]] = {}
        self._dedup = MessageDeduplicator()
        # message_id -> {user_id: (emoji, kind)}: last message.reactions snapshot per message.
        self._reaction_state: dict[str, dict[str, tuple[str, str]]] = {}
        # Agent-tool support: message_id -> [(kind, future)] waiters for the broadcast that
        # confirms an edit/delete/reaction; plus alias bookkeeping for '' / last / last_out.
        self._settlers: dict[str, list[tuple[str, asyncio.Future]]] = {}
        self._last_in: dict[str, str] = {}
        self._last_out: dict[str, str] = {}
        self._msg_chat: dict[str, str] = {}
        self._active_chat = ""

    def _fail(self, code: str, message: str, *, retryable: bool) -> bool:
        self._set_fatal_error(code, message, retryable=retryable)
        return False

    # --- Lifecycle ---

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        global _ACTIVE
        if not (self._api_url and self._bot_email and self._bot_password):
            return self._fail("config_missing", "VALSE_API_URL, VALSE_BOT_EMAIL and "
                                                "VALSE_BOT_PASSWORD must all be set", retryable=False)
        if not self._acquire_platform_lock(
                "valse", f"{self._api_url}:{self._bot_email}", "VALSE bot identity"):
            return self._fail("identity_in_use",
                              "Another gateway is already connected as this VALSE bot", retryable=True)
        self._client = ValseClient(self._api_url, self._bot_email, self._bot_password, self._client_id)
        self._closing = False
        self._handshake = asyncio.get_running_loop().create_future()
        try:
            await self._client.login()
        except wire.ValseError as exc:
            await self._teardown_transport()
            self._release_platform_lock()
            return self._fail("auth_failed", f"VALSE login failed: {exc.message}", retryable=False)
        self._ws_task = asyncio.create_task(self._ws_loop())
        try:
            await asyncio.wait_for(self._handshake, _HANDSHAKE_TIMEOUT)
        except (TimeoutError, wire.ValseError) as exc:
            await self.disconnect()
            detail = exc.message if isinstance(exc, wire.ValseError) else \
                f"no session.ack within {_HANDSHAKE_TIMEOUT:.0f}s"
            return self._fail("handshake_failed", f"VALSE handshake failed: {detail}", retryable=True)
        self._mark_connected()
        self._wire_plugin_handlers(None)
        _ACTIVE = self  # from here the agent tools may drive this adapter
        logger.info("VALSE: connected as %s to %s", self._bot_email, self._api_url)
        return True

    async def disconnect(self) -> None:
        global _ACTIVE
        if _ACTIVE is self:
            _ACTIVE = None
        self._closing = True
        await cancel_task(self._ws_task)
        self._ws_task = None
        await self._teardown_transport()
        with contextlib.suppress(Exception):
            self._release_platform_lock()
        self._mark_disconnected()
        logger.info("VALSE: disconnected")

    async def _teardown_transport(self) -> None:
        if self._ws is not None:
            with contextlib.suppress(Exception):
                await self._ws.close()
            self._ws = None
        if self._client is not None:
            await self._client.aclose()
            self._client = None
        for fut in list(self._pending_acks.values()):
            if not fut.done():
                fut.cancel()
        self._pending_acks.clear()
        self._drop_waiters()

    def _drop_waiters(self) -> None:
        """Settle waiters can never be satisfied by a dead session — fail the tools fast."""
        for waiters in self._settlers.values():
            for _, fut in waiters:
                if not fut.done():
                    fut.cancel()
        self._settlers.clear()

    # --- WebSocket session (single receiver for ALL inbound frames) ---

    async def _ws_loop(self) -> None:
        """Keep one WS session alive; reconnect with backoff, re-login on auth loss (§11)."""
        import random
        delay = _RECONNECT_BASE_DELAY
        while not self._closing:
            try:
                await self._ws_session()
                delay = _RECONNECT_BASE_DELAY  # clean close — reset backoff
            except asyncio.CancelledError:
                return
            except wire.ValseError as exc:
                self._reject_handshake(exc)
                if exc.code in wire.FATAL_ERROR_CODES:
                    logger.error("VALSE: fatal session error %s — stopping reconnect", exc.code)
                    self._set_fatal_error(f"valse_{exc.code}",
                                          f"VALSE rejected the session: {exc.code}", retryable=False)
                    await self._notify_fatal_error()
                    return
                if self._client is not None:  # auth loss: the cached JWT is dead (§11.2)
                    self._client.drop_token()
                logger.warning("VALSE session error %s — reconnecting in %.0fs", exc.code, delay)
            except Exception as exc:
                self._reject_handshake(exc)
                logger.warning("VALSE WS error: %s — reconnecting in %.0fs", exc, delay)
            self._drop_waiters()  # broadcasts for in-flight tool ops died with this session
            if self._closing:
                return
            await asyncio.sleep(delay + delay * _RECONNECT_JITTER * random.random())
            delay = min(delay * 2, _RECONNECT_MAX_DELAY)

    async def _ws_session(self) -> None:
        import aiohttp
        client = self._client
        if client is None:
            return
        logger.info("VALSE: connecting to %s", wire.ws_url(client.api_url))
        ws = self._ws = await client.ws_connect()
        await ws.send_json({"type": "session.hello", "protocol": wire.PROTOCOL_VERSION,
                            "clientId": self._client_id, "token": client.token})
        while True:  # handshake phase: hello -> session.ack / session.error
            raw = await ws.receive()
            if raw.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSING,
                            aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                raise wire.ValseError("connect_closed", f"WebSocket closed before ack ({raw.type})")
            if raw.type != aiohttp.WSMsgType.TEXT:
                continue  # the protocol itself ignores binary frames (§4)
            frame = loads_frame(raw.data) or {}
            kind = frame.get("type")
            if kind == "session.ack":
                self._my_user_id = str(frame.get("userId") or "")
                if self._handshake is not None and not self._handshake.done():
                    self._handshake.set_result(True)
                break
            if kind == "session.error":
                raise wire.parse_error(frame) or wire.ValseError("invalid_payload", "handshake rejected")
        asyncio.create_task(self._refresh_chats())  # warm the chat-type cache; loop stays hot
        await self._listen(ws)

    async def _listen(self, ws: Any) -> None:
        import aiohttp
        async for raw in ws:
            if self._closing:
                return
            if raw.type == aiohttp.WSMsgType.TEXT:
                frame = loads_frame(raw.data)
                if frame:
                    await self._dispatch_frame(frame)
            elif raw.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSE,
                              aiohttp.WSMsgType.CLOSING, aiohttp.WSMsgType.CLOSED):
                logger.info("VALSE: WebSocket closed (%s)", raw.type)
                return

    def _reject_handshake(self, exc: BaseException) -> None:
        if self._handshake is not None and not self._handshake.done():
            self._handshake.set_exception(
                exc if isinstance(exc, wire.ValseError) else wire.ValseError("connect_failed", str(exc)))

    async def _dispatch_frame(self, frame: dict[str, Any]) -> None:
        method_name = _FRAME_HANDLERS.get(str(frame.get("type")))
        if method_name is None:
            logger.debug("VALSE: ignoring frame type %s", frame.get("type"))
            return
        await getattr(self, method_name)(frame)

    async def _on_message_ack(self, frame: dict[str, Any]) -> None:
        fut = self._pending_acks.get(str(frame.get("clientMsgId") or ""))
        if fut is not None and not fut.done():
            fut.set_result(frame)

    async def _on_session_error(self, frame: dict[str, Any]) -> None:
        err = wire.parse_error(frame)
        if err is None:
            return
        if err.code in wire.AUTH_ERROR_CODES or err.code in wire.FATAL_ERROR_CODES:
            raise err  # kills the session; _ws_loop chooses re-login vs stop
        target = self._pending_acks.get(str(frame.get("inReplyTo") or ""))
        if target is not None and not target.done():  # e.g. reply_not_found, not_found
            target.set_result({"ackError": err.code})
        elif err.code == "rate_limited":
            logger.warning("VALSE: rate limited")
        else:
            logger.debug("VALSE session error %s", err.code)

    async def _on_chats_list(self, frame: dict[str, Any]) -> None:
        for raw in frame.get("chats") or []:
            chat = wire.parse_chat(raw)
            if chat:
                self._chat_cache[chat["id"]] = {"name": chat["name"] or chat["id"], "type": chat["type"]}
        fut = self._pending_chats
        if fut is not None and not fut.done():
            fut.set_result(True)

    async def _on_message_new(self, frame: dict[str, Any]) -> None:
        msg = wire.parse_wire_message(frame.get("message"), str(frame.get("chatId") or ""))
        if msg is None or msg.message_type == "system":
            return
        if msg.sender_id == self._my_user_id or self._dedup.is_duplicate(msg.id):
            return  # self-filter (§6) + redelivery dedup
        cached = self._chat_cache.get(msg.chat_id)
        if cached is None:
            asyncio.create_task(self._refresh_chats())  # next message gets the real type
        chat_type = _CHAT_TYPE.get((cached or {}).get("type", ""), "dm")
        authorized = self._is_sender_authorized(msg.sender_id, chat_type, msg.chat_id)
        if authorized is True:
            # Aliases follow only chats we act on: an unapproved drop-in (stranger DM, group
            # noise) must not retarget the agent's '' / last / last_out defaults.
            self._remember_in(msg.chat_id, msg.id)
        media_urls, media_types = [], []
        # The fetch spends the bot's token and disk on a sender-chosen file: explicit True only (§8.2).
        if msg.media_url and authorized is True:
            media_urls, media_types = await self._fetch_attachment(msg)
        text = msg.content or ""
        if not text and not media_urls:
            return
        source = self.build_source(chat_id=msg.chat_id, chat_type=chat_type, user_id=msg.sender_id,
                                   user_name=msg.sender_id, message_id=msg.id)
        await self.handle_message(MessageEvent(
            text=text, message_type=_INBOUND_TYPE.get(msg.message_type, MessageType.TEXT),
            source=source, raw_message=frame.get("message") or frame, message_id=msg.id,
            media_urls=media_urls, media_types=media_types, reply_to_message_id=msg.reply_to_message_id))

    async def _on_message_reactions(self, frame: dict[str, Any]) -> None:
        """The server broadcasts full per-message summaries, not deltas — diff them against
        the previous snapshot so HookRegistry sees per-user reaction:added/removed (§13).
        The bot's own reactions are skipped: they would only echo its lifecycle emoji."""
        message_id = str(frame.get("messageId") or "")
        if not message_id:
            return
        current: dict[str, tuple[str, str]] = {}
        for summary in frame.get("reactions") or []:
            if not isinstance(summary, dict):
                continue
            emoji = str(summary.get("reaction") or "")
            for uid in summary.get("userIds") or []:
                current[str(uid)] = (emoji, str(summary.get("kind") or "emoji"))
        if len(self._reaction_state) >= _REACTION_STATE_MAX and message_id not in self._reaction_state:
            self._reaction_state.pop(next(iter(self._reaction_state)), None)  # drop the oldest entry
        previous, self._reaction_state[message_id] = self._reaction_state.get(message_id, {}), current
        bot = current.get(self._my_user_id)
        if bot is not None:
            self._resolve_settlers(f"react:{bot[0]}", message_id)  # only the requested emoji settles
        elif self._my_user_id in previous:
            self._resolve_settlers("unreact", message_id)          # present before, gone now
        handler = self._reaction_handler
        if handler is None:
            return
        for event_name, before, after in (("reaction:removed", previous, current),
                                          ("reaction:added", current, previous)):
            for uid, reaction in before.items():
                if uid == self._my_user_id or after.get(uid) == reaction:
                    continue
                try:
                    await handler({"platform": "valse", "event_name": event_name,
                                   "reaction": reaction[0], "user_id": uid, "item_user_id": None,
                                   "channel_id": str(frame.get("chatId") or ""),
                                   "message_ts": message_id, "event_ts": None, "raw_event": frame})
                except Exception as exc:  # a broken hook must never kill the receive loop
                    logger.debug("VALSE: reaction hook failed (%s)", type(exc).__name__)

    async def _on_message_updated(self, frame: dict[str, Any]) -> None:
        """Settle receipt for message.edit (protocol.ts:272) — no core event needed."""
        message_id = str((frame.get("message") or {}).get("id") or "")
        if message_id:
            chat_id = str(frame.get("chatId") or "")
            if chat_id:  # an empty chatId must not clobber a mapping we already got right
                self._remember_msg(message_id, chat_id)
            self._resolve_settlers("edit", message_id)

    async def _on_message_deleted(self, frame: dict[str, Any]) -> None:
        """Settle receipt for message.delete (protocol.ts:273)."""
        for message_id in frame.get("messageIds") or []:
            self._resolve_settlers("delete", str(message_id))

    async def _fetch_attachment(self, msg: wire.WireMessage) -> tuple[list[str], list[str]]:
        client = self._client
        if client is None:
            return [], []
        data = await client.download(msg.media_url)
        if data is None:
            return [], []
        media = msg.metadata.get("media")
        media = media if isinstance(media, dict) else {}
        mime = str(media.get("mimeType") or "")
        path = await _cache_inbound(str(media.get("kind") or ""), mime, str(media.get("name") or ""), data)
        return [path], [mime or "application/octet-stream"]

    async def _refresh_chats(self) -> None:
        """One ``chats.get`` -> ``chats.list`` refresh; single-flight, loop-resolved future."""
        if self._ws is None or self._pending_chats is not None:
            return
        self._pending_chats = fut = asyncio.get_running_loop().create_future()
        try:
            await self._ws.send_json({"type": "chats.get"})
            await asyncio.wait_for(fut, _CHATS_TIMEOUT)
        except Exception as exc:  # timeout or a dead WS: cache stays cold, retried on the next message
            logger.debug("VALSE chats.get failed: %s", exc)
        finally:
            if self._pending_chats is fut:
                self._pending_chats = None

    # --- Sending ---

    def _next_client_msg_id(self) -> str:
        self._seq += 1
        return f"{self._client_id}-{self._seq}"  # unique per session (§11.4)

    async def _send_and_ack(self, payload: dict[str, Any]) -> SendResult:
        """One ``message.send`` + await the correlated ``message.ack`` (§7). The receive loop
        resolves the future; a timeout is NOT resent (the server does not redeliver, and a
        new clientMsgId would duplicate a possibly-delivered message)."""
        import aiohttp
        if self._ws is None:
            return SendResult(success=False, error="Not connected")
        if not wire.fits_wire(payload):
            return SendResult(success=False, error="Message frame exceeds the 512 KB WS ceiling")
        client_msg_id = self._next_client_msg_id()
        fut = asyncio.get_running_loop().create_future()
        self._pending_acks[client_msg_id] = fut
        frame = {"type": "message.send", "clientMsgId": client_msg_id, **payload}
        try:
            await self._ws.send_json(frame)
            ack = await asyncio.wait_for(fut, _ACK_TIMEOUT)
        except (aiohttp.ClientError, ConnectionError) as exc:
            return SendResult(success=False, error=f"VALSE send failed: {exc}", retryable=True)
        except asyncio.TimeoutError:
            return SendResult(success=False, error=f"No message.ack within {_ACK_TIMEOUT:.0f}s",
                              retryable=True)
        finally:
            self._pending_acks.pop(client_msg_id, None)
        if ack.get("ackError"):
            code = str(ack["ackError"])
            return SendResult(success=False, error=f"VALSE refused the message: {code}",
                              retryable=code == "rate_limited")
        message_id = str(ack.get("messageId") or client_msg_id)
        self._remember_out(str(payload.get("chatId") or ""), message_id)
        return SendResult(success=True, message_id=message_id)

    async def send(self, chat_id: str, content: str, reply_to: Optional[str] = None,
                   metadata: _Metadata = None) -> SendResult:
        if not content:
            return SendResult(success=True)
        result = SendResult(success=True)
        for index, chunk in enumerate(self.truncate_message(self.format_message(content),
                                                            wire.MAX_TEXT_LEN)):
            payload: dict[str, Any] = {"chatId": chat_id, "text": chunk}
            if reply_to and index == 0:
                payload["replyToMessageId"] = reply_to
            result = await self._send_and_ack(payload)
            if not result.success:
                break
        return result

    async def _send_media_pair(self, chat_id: str, kind: str, data: bytes, filename: str,
                               caption: Optional[str], reply_to: Optional[str],
                               metadata: _Metadata) -> SendResult:
        """Upload (§8.1) then send the signed pair — ``metadata.media`` verbatim or the
        server drops the message entirely."""
        if self._client is None or self._ws is None:
            return SendResult(success=False, error="Not connected")
        attachment = await self._client.upload(data, filename)
        if attachment is None:
            return SendResult(success=False, error="VALSE file upload failed")
        meta = {k: v for k, v in (metadata or {}).items() if k != "media"}
        meta["media"] = attachment.media
        if len(json.dumps(meta, ensure_ascii=False).encode("utf-8")) > wire.MAX_METADATA_BYTES:
            meta = {"media": attachment.media}  # caller extras never outrank the signed pair
        payload: dict[str, Any] = {"chatId": chat_id, "messageType": kind,
                                   "mediaUrl": attachment.media_url, "metadata": meta}
        if caption:
            payload["text"] = caption[:wire.MAX_TEXT_LEN]
        if reply_to:
            payload["replyToMessageId"] = reply_to
        return await self._send_and_ack(payload)

    async def send_image(self, chat_id: str, image_url: str, caption: Optional[str] = None,
                         reply_to: Optional[str] = None, metadata: _Metadata = None) -> SendResult:
        client = self._client
        data = await client.fetch_remote(image_url) if client is not None else None
        if data is None:  # the URL as text is not the media, but keeps the link (#160210 class)
            sent = await self.send(chat_id, f"{caption or ''}\n{image_url}".strip(), reply_to, metadata)
            sent.link_fallback = True
            return sent
        name = image_url.rsplit("/", 1)[-1].split("?")[0] or "image.png"
        return await self._send_media_pair(chat_id, "image", data, name, caption, reply_to, metadata)

    async def send_image_file(self, chat_id: str, image_path: str, caption: Optional[str] = None,
                              reply_to: Optional[str] = None, metadata: _Metadata = None) -> SendResult:
        return await self._send_local(chat_id, image_path, "image", caption, reply_to, metadata)

    async def send_document(self, chat_id: str, file_path: str, caption: Optional[str] = None,
                            file_name: Optional[str] = None, reply_to: Optional[str] = None,
                            metadata: _Metadata = None) -> SendResult:
        return await self._send_local(chat_id, file_path, "file", caption, reply_to, metadata, file_name)

    async def send_voice(self, chat_id: str, audio_path: str, caption: Optional[str] = None,
                         reply_to: Optional[str] = None, metadata: _Metadata = None,
                         **kwargs: Any) -> SendResult:
        return await self._send_local(chat_id, audio_path, "voice", caption, reply_to, metadata)

    async def send_video(self, chat_id: str, video_path: str, caption: Optional[str] = None,
                         reply_to: Optional[str] = None, metadata: _Metadata = None) -> SendResult:
        return await self._send_local(chat_id, video_path, "video", caption, reply_to, metadata)

    async def _send_local(self, chat_id: str, file_path: str, kind: str, caption: Optional[str],
                          reply_to: Optional[str], metadata: _Metadata,
                          file_name: Optional[str] = None) -> SendResult:
        path = Path(file_path)
        if not path.exists():
            logger.warning("VALSE: local file not found, skipping: %s", file_path)
            return SendResult(success=True, message_id=None)
        data = await asyncio.to_thread(path.read_bytes)
        return await self._send_media_pair(chat_id, kind, data, file_name or path.name,
                                           caption, reply_to, metadata)

    # --- Optional overrides ---

    async def send_typing(self, chat_id: str, metadata: _Metadata = None) -> None:
        if self._ws is not None:  # best-effort (§7 chat.typing)
            with contextlib.suppress(Exception):
                await self._ws.send_json({"type": "chat.typing", "chatId": chat_id, "active": True})

    async def edit_message(self, chat_id: str, message_id: str, content: str,
                           *, finalize: bool = False) -> SendResult:
        if self._ws is None:
            return SendResult(success=False, error="Not connected")
        frame = {"type": "message.edit", "chatId": chat_id, "messageId": message_id,
                 "text": self.format_message(content)[:wire.MAX_TEXT_LEN]}
        if not wire.fits_wire(frame):
            return SendResult(success=False, error="Message frame exceeds the 512 KB WS ceiling")
        with contextlib.suppress(Exception):
            await self._ws.send_json(frame)  # confirmed via message.updated, not an ack
        return SendResult(success=True, message_id=message_id)

    async def delete_message(self, chat_id: str, message_id: str) -> bool:
        if self._ws is None:
            return False
        with contextlib.suppress(Exception):
            # protocol.ts:208 — delete takes a messageIds ARRAY; a singular "messageId" is
            # silently invalid_payload server-side (the old adapter got this right).
            await self._ws.send_json({"type": "message.delete", "chatId": chat_id,
                                      "messageIds": [message_id]})
        return True

    # --- Reactions (§13: reaction.set/remove; one per user per message) ---

    def _reactions_enabled(self) -> bool:
        return os.environ.get("VALSE_REACTIONS", "true").strip().lower() not in ("0", "false", "no", "off")

    async def _add_reaction(self, chat_id: str, message_id: str, emoji: str) -> None:
        if self._ws is None:
            return
        with contextlib.suppress(Exception):  # fire-and-forget: message.reactions is the confirmation
            await self._ws.send_json({"type": "reaction.set", "chatId": chat_id,
                                      "messageId": message_id, "reaction": emoji})

    async def _remove_reaction(self, chat_id: str, message_id: str) -> None:
        if self._ws is None:
            return
        with contextlib.suppress(Exception):
            await self._ws.send_json({"type": "reaction.remove", "chatId": chat_id,
                                      "messageId": message_id})

    async def on_processing_start(self, event: MessageEvent) -> None:
        """👀 on the triggering message while the turn runs; base's on_processing_complete
        hook swaps it for _OK_EMOJI/_FAIL_EMOJI (valuable on the slow turns, §10)."""
        if not self._reactions_enabled():
            return
        chat_id, message_id = getattr(event.source, "chat_id", None), getattr(event, "message_id", None)
        if chat_id and message_id:
            await self._add_reaction(str(chat_id), str(message_id), self._ACK_EMOJI)

    async def get_chat_info(self, chat_id: str) -> dict[str, Any]:
        if chat_id not in self._chat_cache:
            await self._refresh_chats()
        info = self._chat_cache.get(chat_id)
        if info is None:
            return {"name": chat_id, "type": "dm"}
        return {"name": info["name"] or chat_id, "type": _CHAT_TYPE.get(info["type"], "dm")}

    # --- Agent-tool support: alias bookkeeping + settled send (§7, §13) ---

    def _remember_in(self, chat_id: str, message_id: str) -> None:
        self._active_chat = chat_id
        self._last_in.pop(chat_id, None)  # pop+set keeps dict order = recency, not first-sight
        self._last_in[chat_id] = message_id
        self._remember_msg(message_id, chat_id)

    def _remember_out(self, chat_id: str, message_id: str) -> None:
        if chat_id and message_id:
            self._last_out.pop(chat_id, None)
            self._last_out[chat_id] = message_id
            self._remember_msg(message_id, chat_id)

    def _remember_msg(self, message_id: str, chat_id: str) -> None:
        if len(self._msg_chat) >= _TRACK_MAX and message_id not in self._msg_chat:
            self._msg_chat.pop(next(iter(self._msg_chat)), None)  # drop the oldest alias
        self._msg_chat[message_id] = chat_id

    def _resolve_msg(self, message_id: str, chat_id: str) -> tuple[Optional[str], Optional[str], str]:
        """Tool-argument resolution: ''/'last' = last inbound in the chat, 'last_out' = the
        bot's last acked send; empty chat_id falls back to the latest task's chat, and a
        message id the adapter has seen resolves its own chat."""
        message_id, chat_id = message_id.strip(), chat_id.strip()
        # dict order = insertion order: the fallback chats are the most recently seen ones
        # (cron-driven turns have no _active_chat but do have history to act on).
        if message_id in ("", "last", "last_in"):
            chat = chat_id or self._active_chat or next(reversed(self._last_in), "")
            mid = self._last_in.get(chat, "")
            if not mid:
                return None, None, f"no inbound messages in chat {chat or '?'}"
            return chat, mid, ""
        if message_id == "last_out":
            chat = chat_id or self._active_chat or next(reversed(self._last_out), "")
            mid = self._last_out.get(chat, "")
            if not mid:
                return None, None, f"the bot has not sent anything in chat {chat or '?'} yet"
            return chat, mid, ""
        # A literal id only resolves through the seen-messages map: guessing the latest chat
        # would silently act on some other chat's equally-named nothing.
        chat = chat_id or self._msg_chat.get(message_id, "")
        if not chat:
            return None, None, (f"unknown chat for message {message_id} — pass chat_id "
                                "(or use 'last' / 'last_out' for the current chat)")
        return chat, message_id, ""

    def _resolve_settlers(self, kind: str, message_id: str) -> None:
        for waiter_kind, fut in self._settlers.get(message_id, ()):
            if waiter_kind == kind and not fut.done():
                fut.set_result(True)

    async def _settle_send(self, frame: dict[str, Any], kind: str, message_id: str) -> bool:
        """Send a frame that has no ack and await the broadcast confirming it (protocol.ts:
        272-275). Only agent tools pay this round-trip — an unconfirmed "success" they would
        report to the user is a lie; core's streaming paths stay fire-and-forget."""
        if self._ws is None:
            return False
        fut = asyncio.get_running_loop().create_future()
        waiters = self._settlers.setdefault(message_id, [])
        waiters.append((kind, fut))
        try:
            await self._ws.send_json(frame)
            await asyncio.wait_for(fut, _SETTLE_TIMEOUT_S)
            return True
        except asyncio.CancelledError:
            # _drop_waiters/_teardown cancelled our waiter: that is an honest failure, not a
            # lie of success — but a cancellation of the CALLING task (turn stop) must keep
            # propagating, or we would silently swallow the agent's cancellation.
            task = asyncio.current_task()
            if task is None or task.cancelling():
                raise
            logger.debug("VALSE: %s of %s cancelled by session teardown", kind, message_id)
            return False
        except Exception as exc:  # timeout, or a dead WS refusing the send
            logger.debug("VALSE: %s of %s unconfirmed (%s)", kind, message_id, type(exc).__name__)
            return False
        finally:
            with contextlib.suppress(ValueError):
                waiters.remove((kind, fut))  # Future has no __eq__: this matches by identity
            if not waiters:
                self._settlers.pop(message_id, None)

    async def _edit_settled(self, chat_id: str, message_id: str, content: str) -> bool:
        frame = {"type": "message.edit", "chatId": chat_id, "messageId": message_id,
                 "text": self.format_message(content)}
        # No silent [:10k] truncation here: the agent asked for THIS text; if it does not
        # fit, that is an error it must hear about, not a mangled message it thinks landed.
        if len(frame["text"]) > wire.MAX_TEXT_LEN or not wire.fits_wire(frame):
            return False
        return await self._settle_send(frame, "edit", message_id)

    async def _delete_settled(self, chat_id: str, message_id: str) -> bool:
        return await self._settle_send({"type": "message.delete", "chatId": chat_id,
                                        "messageIds": [message_id]}, "delete", message_id)

    async def _react_settled(self, chat_id: str, message_id: str, emoji: str) -> bool:
        return await self._settle_send({"type": "reaction.set", "chatId": chat_id,
                                        "messageId": message_id, "reaction": emoji},
                                       f"react:{emoji}", message_id)

    async def _unreact_settled(self, chat_id: str, message_id: str) -> bool:
        return await self._settle_send({"type": "reaction.remove", "chatId": chat_id,
                                        "messageId": message_id}, "unreact", message_id)


async def _cache_inbound(kind: str, mime: str, name: str, data: bytes) -> str:
    """Route an inbound attachment's bytes into the core media cache (§8.2)."""
    suffix = name[name.rfind("."):] if "." in name else ""
    if kind == "image" or mime.startswith("image/"):
        return await cache_image_from_bytes_async(data, suffix or ".png")
    if kind in ("audio", "voice") or mime.startswith("audio/"):
        return await cache_audio_from_bytes_async(data, suffix or ".ogg")
    if kind == "video" or mime.startswith("video/"):
        return await cache_video_from_bytes_async(data, suffix or ".mp4")
    return await cache_document_from_bytes_async(data, clean_attachment_filename(name) or "valse_file")


# --- Plugin standalone-send (out-of-process cron delivery; VALSE has no REST send) ---

async def _standalone_send(pconfig, chat_id: str, message: str, *, thread_id: Optional[str] = None,
                           media_files: Optional[list] = None,
                           force_document: bool = False) -> dict[str, Any]:
    """Open a session, send, await the ack, close. ``thread_id`` anchors
    ``replyToMessageId``; ``media_files`` upload via REST then travel as signed pairs,
    linked by ``metadata.groupId`` (§8); ``force_document`` is signature parity only."""
    try:
        import aiohttp
    except ImportError:
        return send_error("aiohttp not installed. Run: pip install aiohttp")
    api_url, email, password, client_id = _creds(pconfig)
    if not (api_url and email and password):
        return send_error("VALSE standalone send: VALSE_API_URL, VALSE_BOT_EMAIL and "
                          "VALSE_BOT_PASSWORD must all be set", nothing_sent=True)
    client = ValseClient(api_url, email, password, client_id)
    try:
        ws = await client.ws_connect()
        await _sa_handshake(ws, client, client_id)
        attachments = await _sa_uploads(client, media_files or [])
        parts: list[dict[str, Any]] = []
        if message:
            parts.append({"text": message})
        parts.extend({"media": att} for att in attachments)
        if not parts:
            return send_error("VALSE standalone send: no text and no readable media files")
        group, sent_id = uuid.uuid4().hex[:12], ""
        for seq, part in enumerate(parts, start=1):
            payload: dict[str, Any] = {"chatId": chat_id, "clientMsgId": f"{client_id}-{seq}"}
            if thread_id:
                payload["replyToMessageId"] = thread_id
            if "text" in part:
                payload["text"] = part["text"]
            else:
                att = part["media"]
                payload.update(messageType=str(att.media.get("kind") or "file"),
                               mediaUrl=att.media_url,
                               metadata={"media": att.media, "groupId": group})
            ack = await _sa_await_ack(ws, payload)
            if ack is None:
                return send_error("VALSE standalone send: no message.ack "
                                  "(is the bot a member of this chat?)")
            sent_id = str(ack.get("messageId") or "")
        return {"success": True, "platform": "valse", "chat_id": chat_id, "message_id": sent_id}
    except wire.ValseError as exc:
        return send_error(f"VALSE standalone send failed: {exc.code}")
    except asyncio.TimeoutError:
        return send_error("VALSE standalone send: timed out waiting for the session/ack")
    except (aiohttp.ClientError, ConnectionError) as exc:
        return send_error(f"VALSE standalone send failed (network): {exc}")
    finally:
        await client.aclose()


async def _sa_handshake(ws: Any, client: ValseClient, client_id: str) -> None:
    import aiohttp
    await ws.send_json({"type": "session.hello", "protocol": wire.PROTOCOL_VERSION,
                        "clientId": client_id, "token": client.token})
    async with asyncio.timeout(_HANDSHAKE_TIMEOUT):
        while True:
            raw = await ws.receive()
            if raw.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSING,
                            aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                raise ConnectionError(f"VALSE WebSocket closed during handshake ({raw.type})")
            frame = loads_frame(raw.data) if raw.type == aiohttp.WSMsgType.TEXT else None
            if not frame:
                continue
            if frame.get("type") == "session.ack":
                return
            if frame.get("type") == "session.error":
                raise wire.parse_error(frame) or wire.ValseError("invalid_payload", "handshake rejected")


async def _sa_uploads(client: ValseClient, media_files: list) -> list[wire.MediaAttachment]:
    attachments = []
    for media in media_files:
        file_path = media.get("path") if isinstance(media, dict) else media
        if not file_path or not os.path.exists(file_path):
            continue
        data = await asyncio.to_thread(Path(file_path).read_bytes)
        att = await client.upload(data, os.path.basename(file_path))
        if att is not None:
            attachments.append(att)
    return attachments


async def _sa_await_ack(ws: Any, payload: dict[str, Any]) -> Optional[dict]:
    import aiohttp
    client_msg_id = str(payload["clientMsgId"])
    await ws.send_json({"type": "message.send", **payload})
    async with asyncio.timeout(_ACK_TIMEOUT):
        while True:
            raw = await ws.receive()
            if raw.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSING,
                            aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                raise ConnectionError(f"VALSE WebSocket closed while awaiting ack ({raw.type})")
            frame = loads_frame(raw.data) if raw.type == aiohttp.WSMsgType.TEXT else None
            if not frame:
                continue
            if frame.get("type") == "message.ack" and str(frame.get("clientMsgId") or "") == client_msg_id:
                return frame
            if frame.get("type") == "session.error" and str(frame.get("inReplyTo") or "") == client_msg_id:
                return None


# --- Interactive setup wizard ---

def interactive_setup() -> None:
    """Guide the user through VALSE bot setup (API + account, allowlist, home chat)."""
    from hermes_cli.config import remove_env_value, save_env_value
    from hermes_cli.cli_output import prompt, prompt_yes_no, print_header, print_info, print_success
    from hermes_cli.setup_platforms import declines_reconfigure

    print_header("VALSE Messenger")
    if declines_reconfigure("VALSE", "Reconfigure VALSE?", "VALSE_BOT_PASSWORD"):
        return
    print_info("A VALSE bot is a regular account. Create it once from your own account:",
               "   POST <api>/messenger/bot/create  {\"id\":\"mybot\",\"name\":\"My bot\",\"password\":\"...\"}",
               "   It logs in as bot-mybot@bot.local with that password.")
    print()
    api_url = prompt("VALSE API URL (e.g. https://web.valse.me/api/v1)").strip().rstrip("/")
    if api_url:
        save_env_value("VALSE_API_URL", api_url)
    email = prompt("VALSE bot email (bot-<slug>@bot.local)").strip()
    if email:
        save_env_value("VALSE_BOT_EMAIL", email)
    password = prompt("VALSE bot password", password=True)
    if not password:
        return
    save_env_value("VALSE_BOT_PASSWORD", password)
    print_success("VALSE account saved")
    print()
    print_info("🔒 Security: Restrict who can use your bot",
               "   VALSE user ids appear as senderId in messages your bot receives.",
               "   Open a chat with the bot to learn its own id.")
    print()
    allowed_users = prompt("Allowed user IDs (comma-separated, leave empty for open access)")
    if allowed_users:
        save_env_value("VALSE_ALLOWED_USERS", allowed_users.replace(" ", ""))
        print_success("VALSE allowlist configured")
    elif not prompt_yes_no("No allowlist - anyone who can message the bot can use it. Continue?", False):
        print_info("Set VALSE_ALLOWED_USERS later and restart the gateway.")
    print()
    print_info("📬 Home chat: where Hermes delivers cron job results and notifications.",
               "   Send the bot a message, or create a direct chat via chat.create, then use its chat id.",
               "   You can also set this later by typing /sethome in a VALSE chat.")
    home_channel = prompt("Home chat ID (leave empty to set later with /sethome)").strip()
    if home_channel:
        save_env_value("VALSE_HOME_CHANNEL", home_channel)
    elif remove_env_value("VALSE_HOME_CHANNEL"):
        print_info("Home chat cleared.")
    print_info("   Open config in your editor:  hermes config edit")


# --- Agent tools: react / edit / delete (toolset "valse", scoped to this platform) ---

def _valse_tools_available() -> bool:
    """check_fn: the tools exist only while an adapter is live (fail closed, like a2a)."""
    return bool(_ACTIVE and _ACTIVE.is_connected)


def _tool_args(args: Any) -> dict[str, Any]:
    return args if isinstance(args, dict) else {}


async def _tool_react(args: dict[str, Any], **_: Any) -> str:
    """valse_react: put the bot's emoji reaction on a VALSE message, or clear its own."""
    if _ACTIVE is None:
        return "Error: the VALSE adapter is not connected."
    a = _tool_args(args)
    chat, mid, err = _ACTIVE._resolve_msg(str(a.get("message_id") or ""), str(a.get("chat_id") or ""))
    if err:
        return f"Error: {err}"
    remove = a.get("remove")  # models emit "false" strings for booleans: truthiness would act
    if remove is True or str(remove).strip().lower() in _TRUTHY:
        if await _ACTIVE._unreact_settled(chat, mid):
            return f"Removed the bot's reaction on message {mid} (chat {chat})."
        return ("Error: removal not confirmed — the bot has no reaction there, or the "
                "confirmation broadcast did not arrive in time.")
    emoji = str(a.get("emoji") or "").strip()
    if not emoji:
        return "Error: 'emoji' is required to set a reaction (e.g. 👍); use remove=true to clear."
    if await _ACTIVE._react_settled(chat, mid, emoji):
        return f"Reaction {emoji} set on message {mid} (chat {chat})."
    return ("Error: reaction not confirmed — VALSE stores one reaction per user per message, "
            "and the target message may be gone.")


async def _tool_edit(args: dict[str, Any], **_: Any) -> str:
    """valse_edit_message: rewrite a message the bot sent earlier (own messages only)."""
    if _ACTIVE is None:
        return "Error: the VALSE adapter is not connected."
    a = _tool_args(args)
    text = str(a.get("text") or "")
    if not text.strip():
        return "Error: 'text' (the new full message text) is required."
    if len(text) > wire.MAX_TEXT_LEN:
        return (f"Error: VALSE caps one message at {wire.MAX_TEXT_LEN} characters — "
                f"this text is {len(text)} long. Shorten it or send a new message instead.")
    # '' defaults to the bot's own last send — the only message it may legally edit.
    mid_in = str(a.get("message_id") or "").strip() or "last_out"
    chat, mid, err = _ACTIVE._resolve_msg(mid_in, str(a.get("chat_id") or ""))
    if err:
        return f"Error: {err}"
    if await _ACTIVE._edit_settled(chat, mid, text):
        return f"Message {mid} edited."
    return (f"Error: edit of {mid} not confirmed — VALSE only lets the bot edit its own "
            "messages, and the message must still exist.")


async def _tool_delete(args: dict[str, Any], **_: Any) -> str:
    """valse_delete_message: delete a message the bot sent earlier (own messages only)."""
    if _ACTIVE is None:
        return "Error: the VALSE adapter is not connected."
    a = _tool_args(args)
    mid_in = str(a.get("message_id") or "").strip() or "last_out"  # '' = the bot's last send
    chat, mid, err = _ACTIVE._resolve_msg(mid_in, str(a.get("chat_id") or ""))
    if err:
        return f"Error: {err}"
    if await _ACTIVE._delete_settled(chat, mid):
        return f"Message {mid} deleted."
    return (f"Error: delete of {mid} not confirmed — the bot can only delete its own "
            "messages (or they are already gone).")


_VALSE_TOOLS = (
    ("valse_react",
     "Put the bot's emoji reaction on a VALSE message, or clear its own reaction "
     "(remove=true). VALSE stores one reaction per user per message.",
     {
         "message_id": {"type": "string", "description":
             "VALSE message id; '' / 'last' = the last inbound message in the chat, "
             "'last_out' = the bot's last sent message."},
         "emoji": {"type": "string",
                   "description": "Reaction emoji, e.g. '👍'. Not needed with remove=true."},
         "remove": {"type": "boolean",
                    "description": "true — clear the bot's reaction instead of setting one."},
         "chat_id": {"type": "string", "description":
             "Optional; resolved from message_id (or the latest chat) when omitted."},
     }, ["message_id"]),
    ("valse_edit_message",
     "Edit a message the bot previously sent in VALSE (own messages only).",
     {
         "message_id": {"type": "string", "description":
             "Message id; omit or 'last_out' = the bot's last reply."},
         "text": {"type": "string", "description": "The new full text of the message."},
         "chat_id": {"type": "string", "description":
             "Optional; resolved from message_id (or the latest chat) when omitted."},
     }, ["text"]),
    ("valse_delete_message",
     "Delete a message the bot previously sent in VALSE (own messages only).",
     {
         "message_id": {"type": "string", "description":
             "Message id; omit or 'last_out' = the bot's last reply."},
         "chat_id": {"type": "string", "description":
             "Optional; resolved from message_id (or the latest chat) when omitted."},
     }, []),
)

_TOOL_HANDLERS = {"valse_react": _tool_react, "valse_edit_message": _tool_edit,
                  "valse_delete_message": _tool_delete}


def register(ctx) -> None:
    """Plugin entry point — called by the Hermes plugin system."""
    from . import gateway_env  # env -> GatewayConfig bridge (gateway.config_env)
    for name, description, properties, required in _VALSE_TOOLS:
        parameters: dict[str, Any] = {"type": "object", "properties": properties}
        if required:
            parameters["required"] = required
        ctx.register_tool(
            name=name, toolset="valse",
            schema={"name": name, "description": description, "parameters": parameters},
            handler=_TOOL_HANDLERS[name], is_async=True, description=description, emoji="💬",
            check_fn=_valse_tools_available, default_platforms=("valse",))
    ctx.register_platform(
        name="valse", label="VALSE", adapter_factory=ValseAdapter,
        dashboard_description="Connect Hermes to VALSE Messenger chats and direct messages.",
        docs_url="https://web.valse.me",
        dashboard_env_vars=("VALSE_API_URL", "VALSE_BOT_EMAIL", "VALSE_ALLOWED_USERS"),
        check_fn=check_requirements, validate_config=validate_config, is_connected=_is_connected,
        required_env=["VALSE_API_URL", "VALSE_BOT_EMAIL", "VALSE_BOT_PASSWORD"],
        install_hint="pip install aiohttp", setup_fn=interactive_setup,
        cron_deliver_env_var="VALSE_HOME_CHANNEL",
        standalone_sender_fn=_standalone_send,  # out-of-process cron; without it `deliver=valse` fails
        max_message_length=wire.MAX_TEXT_LEN, emoji="🎼", allow_update_command=True, pii_safe=False,
        platform_hint=PLATFORM_HINT, platform_hint_tool_notes=PLATFORM_HINT_TOOL_NOTES,
        env_overrides=gateway_env.ENV_OVERRIDES,
        env_enable_credentials=gateway_env.ENV_ENABLE_CREDENTIALS, **gateway_env.AUTHZ,
    )
