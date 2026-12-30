"""VALSE gateway adapter: JSON WebSocket + REST login (no VALSE SDK).

A VALSE bot is an ordinary user account (BOT_GUIDE §1): REST ``/auth/login`` -> JWT ->
one JSON WebSocket (protocol 2). A single receiver consumes every inbound frame;
outbound sends correlate by ``clientMsgId`` onto ``message.ack`` (§7). Media travels as
an upload-issued signed pair (§8).

Environment variables:
    VALSE_API_URL           API base (e.g. https://web.valse.me/api/v1)
    VALSE_BOT_EMAIL         bot email (bot-<slug>@bot.local)
    VALSE_BOT_PASSWORD      bot password
    VALSE_CLIENT_ID         WS clientId label (default: the email's local part)
    VALSE_ALLOWED_USERS     Comma-separated VALSE user IDs
    VALSE_HOME_CHANNEL      Chat ID for cron/notification delivery
    VALSE_REACTIONS         👀/✅/❌ reactions on processed messages (default true)
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
from pathlib import Path
from typing import Any, Optional

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import BasePlatformAdapter, SendResult
from gateway.platforms.event import MessageEvent, MessageType
from gateway.platforms.helpers import MessageDeduplicator, cancel_task

from . import media, settings, tools, ws_session
from . import valse_wire as wire
from .chats import ChatDirectory
from .confirmations import BroadcastWaiters, PendingAcks
from .history import MessageHistory
from .reactions import ReactionChange, ReactionTracker
from .valse_client import ValseClient

logger = logging.getLogger(__name__)

_Metadata = Optional[dict[str, Any]]

# First retry ~3 s like every reference bot (§11.1), exponential up to a minute.
_RECONNECT_BASE_DELAY, _RECONNECT_MAX_DELAY, _RECONNECT_JITTER = 3.0, 60.0, 0.2
_HANDSHAKE_TIMEOUT, _ACK_TIMEOUT = 15.0, 20.0

# wire messageType -> core MessageType (§6); "system" is dropped before this lookup.
_INBOUND_TYPE = {
    "text": MessageType.TEXT, "image": MessageType.PHOTO, "video": MessageType.VIDEO,
    "audio": MessageType.AUDIO, "voice": MessageType.VOICE, "file": MessageType.DOCUMENT,
    "sticker": MessageType.STICKER, "location": MessageType.LOCATION, "contact": MessageType.TEXT,
}


class ValseAdapter(BasePlatformAdapter):
    """Gateway adapter for VALSE Messenger (bot = a regular user account)."""

    splits_long_messages = True  # send() chunks at the server's text ceiling (§7)
    serial_receive_loop = True   # each event is awaited before the next frame is read

    # Used by the processing-lifecycle hooks. VALSE stores one reaction per user per
    # message, so the base complete-hook's remove-then-add swap is exact.
    _ACK_EMOJI, _OK_EMOJI, _FAIL_EMOJI = "👀", "✅", "❌"

    def __init__(self, config: PlatformConfig):
        # Built per instance, not at import: the registry does not know "valse" until
        # this user plugin has registered it.
        super().__init__(config, Platform("valse"))
        self._credentials = settings.load_credentials(config)
        self._client: Optional[ValseClient] = None
        self._ws: Any = None
        self._ws_task: Optional[asyncio.Task] = None
        self._handshake: Optional[asyncio.Future] = None
        self._closing = False
        self._my_user_id = ""
        self._dedup = MessageDeduplicator()
        self._acks = PendingAcks(self._credentials.client_id)
        self._settlers = BroadcastWaiters()
        self._history = MessageHistory()
        self._reactions = ReactionTracker()
        self._chats = ChatDirectory()
        self._refresh_tasks: set[asyncio.Task] = set()
        self._frame_handlers = {
            "message.new": self._on_message_new,
            "message.ack": self._on_message_ack,
            "message.updated": self._on_message_updated,
            "message.deleted": self._on_message_deleted,
            "message.reactions": self._on_message_reactions,
            "chats.list": self._on_chats_list,
            "session.error": self._on_session_error,
        }

    # --- Lifecycle ---

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        creds = self._credentials
        if not creds.complete:
            return self._fail(
                "config_missing",
                "VALSE_API_URL, VALSE_BOT_EMAIL and VALSE_BOT_PASSWORD must all be set",
                retryable=False)
        if not self._acquire_platform_lock(
                "valse", f"{creds.api_url}:{creds.email}", "VALSE bot identity"):
            return self._fail(
                "identity_in_use", "Another gateway is already connected as this VALSE bot",
                retryable=True)
        self._client = ValseClient(*creds)
        self._closing = False
        self._handshake = asyncio.get_running_loop().create_future()
        try:
            await self._client.login()
        except wire.ValseError as exc:
            await self._teardown_transport()
            self._release_platform_lock()
            return self._fail(exc.code, f"VALSE login failed: {exc.message}",
                              retryable=exc.code == "connect_failed")
        self._ws_task = asyncio.create_task(self._ws_loop())
        try:
            await asyncio.wait_for(self._handshake, _HANDSHAKE_TIMEOUT)
        except (TimeoutError, wire.ValseError) as exc:
            await self.disconnect()
            if isinstance(exc, wire.ValseError) and exc.code in wire.FATAL_ERROR_CODES:
                return self._fail_rejected(exc.code)
            detail = (exc.message or exc.code if isinstance(exc, wire.ValseError)
                      else f"no session.ack within {_HANDSHAKE_TIMEOUT:.0f}s")
            return self._fail(
                "handshake_failed", f"VALSE handshake failed: {detail}", retryable=True)
        self._mark_connected()
        self._wire_plugin_handlers(None)
        tools.set_active(self)  # from here the agent tools may drive this adapter
        logger.info("VALSE: connected as %s to %s", creds.email, creds.api_url)
        return True

    async def disconnect(self) -> None:
        tools.clear_active(self)
        self._closing = True
        await cancel_task(self._ws_task)
        self._ws_task = None
        await self._teardown_transport()
        with contextlib.suppress(Exception):
            self._release_platform_lock()
        self._mark_disconnected()
        logger.info("VALSE: disconnected")

    def _fail(self, code: str, message: str, *, retryable: bool) -> bool:
        self._set_fatal_error(code, message, retryable=retryable)
        return False

    def _fail_rejected(self, code: str) -> bool:
        return self._fail(f"valse_{code}", f"VALSE rejected the session: {code}", retryable=False)

    async def _teardown_transport(self) -> None:
        if self._ws is not None:
            with contextlib.suppress(Exception):
                await self._ws.close()
            self._ws = None
        if self._client is not None:
            await self._client.aclose()
            self._client = None
        self._acks.cancel_all()
        self._drop_waiters()

    def _drop_waiters(self) -> None:
        self._settlers.cancel_all()

    # --- WebSocket session (single receiver for ALL inbound frames) ---

    async def _ws_loop(self) -> None:
        """Keep one WS session alive; reconnect with backoff, re-login on auth loss (§11)."""
        delay = _RECONNECT_BASE_DELAY
        while not self._closing:
            try:
                await self._run_session()
                delay = _RECONNECT_BASE_DELAY  # clean close resets the backoff
            except asyncio.CancelledError:
                return
            except wire.ValseError as exc:
                self._reject_handshake(exc)
                if exc.code in wire.FATAL_ERROR_CODES:
                    await self._stop_on_fatal(exc)
                    return
                if self._client is not None:  # auth loss: the cached JWT is dead (§11.2)
                    self._client.drop_token()
                logger.warning("VALSE session error %s — reconnecting in %.0fs", exc.code, delay)
            except Exception as exc:
                self._reject_handshake(exc)
                logger.warning("VALSE WS error: %s — reconnecting in %.0fs", exc, delay)
            self._drop_waiters()  # in-flight tool confirmations died with this session
            if self._closing:
                return
            await asyncio.sleep(delay + delay * _RECONNECT_JITTER * random.random())
            delay = min(delay * 2, _RECONNECT_MAX_DELAY)

    async def _stop_on_fatal(self, exc: wire.ValseError) -> None:
        logger.error("VALSE: fatal session error %s — stopping reconnect", exc.code)
        was_connected = self.is_connected
        self._fail_rejected(exc.code)
        if was_connected:  # during connect() the caller learns it from the return value
            await self._notify_fatal_error()

    async def _run_session(self) -> None:
        """One WS session: connect, handshake, then dispatch frames until it closes."""
        client = self._client
        if client is None:
            return
        logger.info("VALSE: connecting to %s", wire.ws_url(client.api_url))
        ws = self._ws = await client.ws_connect()
        try:
            self._my_user_id = await ws_session.handshake(
                ws, self._credentials.client_id, client.token)
        except ws_session.SocketClosed as exc:
            raise wire.ValseError(
                "connect_closed", f"WebSocket closed before ack ({exc.kind})") from exc
        if self._handshake is not None and not self._handshake.done():
            self._handshake.set_result(True)
        self._spawn_chat_refresh()  # warm the cache without blocking the receive loop
        await self._listen(ws)

    async def _listen(self, ws: Any) -> None:
        while not self._closing:
            try:
                frame = await ws_session.receive_frame(ws)
            except ws_session.SocketClosed as exc:
                logger.info("VALSE: WebSocket closed (%s)", exc.kind)
                return
            if self._closing:
                return
            await self._dispatch_frame(frame)

    def _reject_handshake(self, exc: BaseException) -> None:
        if self._handshake is not None and not self._handshake.done():
            self._handshake.set_exception(
                exc if isinstance(exc, wire.ValseError)
                else wire.ValseError("connect_failed", str(exc)))

    def _spawn_chat_refresh(self) -> None:
        task = asyncio.create_task(self._chats.refresh(self._ws))
        self._refresh_tasks.add(task)  # the loop holds only weak references to tasks
        task.add_done_callback(self._refresh_tasks.discard)

    # --- Inbound frames ---

    async def _dispatch_frame(self, frame: dict[str, Any]) -> None:
        handler = self._frame_handlers.get(str(frame.get("type")))
        if handler is None:
            logger.debug("VALSE: ignoring frame type %s", frame.get("type"))
            return
        await handler(frame)

    async def _on_message_ack(self, frame: dict[str, Any]) -> None:
        self._acks.resolve(str(frame.get("clientMsgId") or ""), frame)

    async def _on_session_error(self, frame: dict[str, Any]) -> None:
        err = wire.parse_error(frame)
        if err is None:
            return
        if err.code in wire.AUTH_ERROR_CODES or err.code in wire.FATAL_ERROR_CODES:
            raise err  # kills the session; _ws_loop chooses re-login vs stop
        if self._acks.resolve(str(frame.get("inReplyTo") or ""), {"ackError": err.code}):
            return  # a refused send, e.g. reply_not_found
        if err.code == "rate_limited":
            logger.warning("VALSE: rate limited")
        else:
            logger.debug("VALSE session error %s", err.code)

    async def _on_chats_list(self, frame: dict[str, Any]) -> None:
        self._chats.on_list(frame)

    async def _on_message_new(self, frame: dict[str, Any]) -> None:
        msg = wire.parse_wire_message(frame.get("message"), str(frame.get("chatId") or ""))
        if msg is None or msg.message_type == "system":
            return
        if msg.sender_id == self._my_user_id or self._dedup.is_duplicate(msg.id):
            return  # self-filter (§6) + redelivery dedup
        if msg.chat_id not in self._chats.cache:
            self._spawn_chat_refresh()  # the next message gets the real type
        chat_type = self._chats.chat_type(msg.chat_id)
        authorized = self._is_sender_authorized(msg.sender_id, chat_type, msg.chat_id) is True
        media_urls: list[str] = []
        media_types: list[str] = []
        if authorized:
            # Only authorized senders may retarget the tool aliases, or make the bot spend
            # its token and disk on a file they chose (§8.2).
            self._history.remember_in(msg.chat_id, msg.id)
            if msg.media_url and self._client is not None:
                media_urls, media_types = await media.fetch_inbound(self._client, msg)
        if not msg.content and not media_urls:
            return
        source = self.build_source(chat_id=msg.chat_id, chat_type=chat_type, user_id=msg.sender_id,
                                   user_name=msg.sender_id, message_id=msg.id)
        await self.handle_message(MessageEvent(
            text=msg.content,
            message_type=_INBOUND_TYPE.get(msg.message_type, MessageType.TEXT),
            source=source, raw_message=frame.get("message") or frame, message_id=msg.id,
            media_urls=media_urls, media_types=media_types,
            reply_to_message_id=msg.reply_to_message_id))

    async def _on_message_reactions(self, frame: dict[str, Any]) -> None:
        message_id = str(frame.get("messageId") or "")
        if not message_id:
            return
        update = self._reactions.apply(message_id, frame.get("reactions"), self._my_user_id)
        if update.confirmation:
            self._settlers.resolve(update.confirmation, message_id)
        for change in update.changes:
            await self._emit_reaction(change, message_id, frame)

    async def _emit_reaction(self, change: ReactionChange, message_id: str,
                             frame: dict[str, Any]) -> None:
        handler = self._reaction_handler
        if handler is None:
            return
        try:
            await handler({"platform": "valse", "event_name": change.event_name,
                           "reaction": change.emoji, "user_id": change.user_id,
                           "item_user_id": None, "channel_id": str(frame.get("chatId") or ""),
                           "message_ts": message_id, "event_ts": None, "raw_event": frame})
        except Exception as exc:  # a broken hook must never kill the receive loop
            logger.debug("VALSE: reaction hook failed (%s)", type(exc).__name__)

    async def _on_message_updated(self, frame: dict[str, Any]) -> None:
        message_id = str((frame.get("message") or {}).get("id") or "")
        if not message_id:
            return
        chat_id = str(frame.get("chatId") or "")
        if chat_id:  # an empty chatId must not clobber a known mapping
            self._history.remember(message_id, chat_id)
        self._settlers.resolve("edit", message_id)

    async def _on_message_deleted(self, frame: dict[str, Any]) -> None:
        for message_id in frame.get("messageIds") or []:
            self._settlers.resolve("delete", str(message_id))

    # --- Sending ---

    async def _send_and_ack(self, payload: dict[str, Any]) -> SendResult:
        """One ``message.send`` and its ``message.ack`` (§7). A timeout is NOT resent here:
        a new clientMsgId would duplicate a possibly delivered message."""
        import aiohttp
        if self._ws is None:
            return SendResult(success=False, error="Not connected")
        if not wire.fits_wire(payload):
            return SendResult(success=False, error="Message frame exceeds the 512 KB WS ceiling")
        client_msg_id, future = self._acks.open()
        try:
            await self._ws.send_json(wire.message_send(client_msg_id, payload))
            ack = await asyncio.wait_for(future, _ACK_TIMEOUT)
        except (aiohttp.ClientError, ConnectionError) as exc:
            return SendResult(success=False, error=f"VALSE send failed: {exc}", retryable=True)
        except asyncio.TimeoutError:
            return SendResult(success=False, error=f"No message.ack within {_ACK_TIMEOUT:.0f}s",
                              retryable=True)
        finally:
            self._acks.discard(client_msg_id)
        if ack.get("ackError"):
            code = str(ack["ackError"])
            return SendResult(success=False, error=f"VALSE refused the message: {code}",
                              retryable=code == "rate_limited")
        message_id = str(ack.get("messageId") or client_msg_id)
        self._history.remember_out(str(payload.get("chatId") or ""), message_id)
        return SendResult(success=True, message_id=message_id)

    async def send(self, chat_id: str, content: str, reply_to: Optional[str] = None,
                   metadata: _Metadata = None) -> SendResult:
        result = SendResult(success=True)
        if not content:
            return result
        chunks = self.truncate_message(self.format_message(content), wire.MAX_TEXT_LEN)
        for index, chunk in enumerate(chunks):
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
        """Upload (§8.1), then send the signed pair with ``metadata.media`` verbatim."""
        if self._client is None or self._ws is None:
            return SendResult(success=False, error="Not connected")
        attachment = await self._client.upload(data, filename)
        if attachment is None:
            return SendResult(success=False, error="VALSE file upload failed")
        meta = {key: value for key, value in (metadata or {}).items() if key != "media"}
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

    async def _send_local(self, chat_id: str, file_path: str, kind: str, caption: Optional[str],
                          reply_to: Optional[str], metadata: _Metadata,
                          file_name: Optional[str] = None) -> SendResult:
        path = Path(file_path)
        try:
            data = await asyncio.to_thread(path.read_bytes)
        except OSError as exc:
            logger.warning("VALSE: cannot read local file %s: %s", file_path, exc)
            return SendResult(success=False, error=f"Cannot read file: {path.name}")
        return await self._send_media_pair(chat_id, kind, data, file_name or path.name,
                                           caption, reply_to, metadata)

    async def send_image(self, chat_id: str, image_url: str, caption: Optional[str] = None,
                         reply_to: Optional[str] = None, metadata: _Metadata = None) -> SendResult:
        client = self._client
        data = await client.fetch_remote(image_url) if client is not None else None
        if data is None:  # the URL as text is not the media, but keeps the link
            sent = await self.send(chat_id, f"{caption or ''}\n{image_url}".strip(),
                                   reply_to, metadata)
            sent.link_fallback = True
            return sent
        name = image_url.rsplit("/", 1)[-1].split("?")[0] or "image.png"
        return await self._send_media_pair(
            chat_id, "image", data, name, caption, reply_to, metadata)

    async def send_image_file(self, chat_id: str, image_path: str, caption: Optional[str] = None,
                              reply_to: Optional[str] = None,
                              metadata: _Metadata = None) -> SendResult:
        return await self._send_local(chat_id, image_path, "image", caption, reply_to, metadata)

    async def send_document(self, chat_id: str, file_path: str, caption: Optional[str] = None,
                            file_name: Optional[str] = None, reply_to: Optional[str] = None,
                            metadata: _Metadata = None) -> SendResult:
        return await self._send_local(chat_id, file_path, "file", caption, reply_to, metadata,
                                      file_name)

    async def send_voice(self, chat_id: str, audio_path: str, caption: Optional[str] = None,
                         reply_to: Optional[str] = None, metadata: _Metadata = None,
                         **kwargs: Any) -> SendResult:
        return await self._send_local(chat_id, audio_path, "voice", caption, reply_to, metadata)

    async def send_video(self, chat_id: str, video_path: str, caption: Optional[str] = None,
                         reply_to: Optional[str] = None, metadata: _Metadata = None) -> SendResult:
        return await self._send_local(chat_id, video_path, "video", caption, reply_to, metadata)

    # --- Fire-and-forget operations (core streaming and lifecycle paths) ---

    async def _fire(self, frame: dict[str, Any]) -> bool:
        """Best-effort send; True if the frame was written (not that the server applied it)."""
        if self._ws is None:
            return False
        try:
            await self._ws.send_json(frame)
        except Exception as exc:
            logger.debug("VALSE: %s not sent (%s)", frame.get("type"), type(exc).__name__)
            return False
        return True

    async def send_typing(self, chat_id: str, metadata: _Metadata = None) -> None:
        await self._fire(wire.chat_typing(chat_id))

    async def edit_message(self, chat_id: str, message_id: str, content: str,
                           *, finalize: bool = False) -> SendResult:
        if self._ws is None:
            return SendResult(success=False, error="Not connected")
        text = self.format_message(content)[:wire.MAX_TEXT_LEN]
        frame = wire.message_edit(chat_id, message_id, text)
        if not wire.fits_wire(frame):
            return SendResult(success=False, error="Message frame exceeds the 512 KB WS ceiling")
        if not await self._fire(frame):
            return SendResult(success=False, error="VALSE edit was not sent", retryable=True)
        return SendResult(success=True, message_id=message_id)

    async def delete_message(self, chat_id: str, message_id: str) -> bool:
        return await self._fire(wire.message_delete(chat_id, message_id))

    async def _add_reaction(self, chat_id: str, message_id: str, emoji: str) -> None:
        await self._fire(wire.reaction_set(chat_id, message_id, emoji))

    async def _remove_reaction(self, chat_id: str, message_id: str) -> None:
        await self._fire(wire.reaction_remove(chat_id, message_id))

    async def on_processing_start(self, event: MessageEvent) -> None:
        """👀 while the turn runs; the base completion hook swaps it for ✅/❌."""
        if not self._reactions_enabled():
            return
        chat_id = getattr(event.source, "chat_id", None)
        message_id = getattr(event, "message_id", None)
        if chat_id and message_id:
            await self._add_reaction(str(chat_id), str(message_id), self._ACK_EMOJI)

    def _reactions_enabled(self) -> bool:  # also consulted by the base completion hook
        return settings.reactions_enabled()

    async def get_chat_info(self, chat_id: str) -> dict[str, Any]:
        if chat_id not in self._chats.cache:
            await self._chats.refresh(self._ws)
        info = self._chats.cache.get(chat_id)
        name = info["name"] if info else ""
        return {"name": name or chat_id, "type": self._chats.chat_type(chat_id)}

    # --- Confirmed operations (agent tools) ---
    # An unconfirmed "success" reported to the user would be a lie, so these wait for the
    # server broadcast; core's streaming paths above stay fire-and-forget.

    def resolve_message(self, message_id: str, chat_id: str) -> tuple[str, str]:
        return self._history.resolve(message_id, chat_id)

    async def _confirmed(self, frame: dict[str, Any], kind: str, message_id: str) -> bool:
        ws = self._ws
        if ws is None:
            return False
        return await self._settlers.send_and_wait(lambda: ws.send_json(frame), kind, message_id)

    async def edit_confirmed(self, chat_id: str, message_id: str, content: str) -> bool:
        frame = wire.message_edit(chat_id, message_id, self.format_message(content))
        # No silent truncation: the agent asked for THIS text and must hear it did not fit.
        if len(frame["text"]) > wire.MAX_TEXT_LEN or not wire.fits_wire(frame):
            return False
        return await self._confirmed(frame, "edit", message_id)

    async def delete_confirmed(self, chat_id: str, message_id: str) -> bool:
        return await self._confirmed(wire.message_delete(chat_id, message_id), "delete", message_id)

    async def react_confirmed(self, chat_id: str, message_id: str, emoji: str) -> bool:
        return await self._confirmed(wire.reaction_set(chat_id, message_id, emoji),
                                     f"react:{emoji}", message_id)

    async def unreact_confirmed(self, chat_id: str, message_id: str) -> bool:
        return await self._confirmed(wire.reaction_remove(chat_id, message_id),
                                     "unreact", message_id)
