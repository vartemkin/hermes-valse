"""VALSE wire protocol: inbound parsing and outbound frame builders (BOT_GUIDE §4-§8).

Parsers return ``None`` for shapes we cannot trust rather than raising, so one
malformed frame never kills the receive loop.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, Optional

PROTOCOL_VERSION = 2  # accepted range 1..2; we speak the newest

# Ceilings enforced by the server (config.ts:61-63, index.ts:63-65).
MAX_TEXT_LEN = 10_000
MAX_MEDIA_URL_LEN = 2_048
MAX_METADATA_BYTES = 32 * 1024
MAX_FRAME_BYTES = 512 * 1024

# session.error codes meaning "the cached JWT is dead" (§3, §11.2).
AUTH_ERROR_CODES = frozenset({"unauthenticated", "auth_failed"})
# Codes no retry can fix: the adapter must stop reconnecting and escalate.
FATAL_ERROR_CODES = frozenset({"protocol_unsupported"})

# mediaUrl is a storage-relative path pasted into a GET path, so anything naming
# another endpoint is rejected outright (dot segments are checked separately).
_MEDIA_PATH = re.compile(r"/[A-Za-z0-9_@.-]+(?:/[A-Za-z0-9_@.-]+)*")


class ValseError(Exception):
    """A ``session.error`` worth acting on: auth (re-login) or fatal (stop)."""

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"VALSE session error: {code}")
        self.code = code
        self.message = (message or "")[:200]


@dataclass(frozen=True)
class WireMessage:
    """``message.new``'s ``message`` object (protocol.ts:83-98)."""

    id: str
    chat_id: str
    sender_id: str
    message_type: str
    content: str
    media_url: Optional[str]
    metadata: dict
    reply_to_message_id: Optional[str]


@dataclass(frozen=True)
class MediaAttachment:
    """Upload response pair. The server-HMAC'd ``media`` object must travel VERBATIM into
    ``metadata.media``: any change fails ``sig`` verification (§8.1)."""

    media_url: str
    media: dict


# --- Inbound parsing ---

def loads_frame(raw: Any) -> Optional[dict]:
    """Decode one WS text payload; a non-object frame is unparseable, not fatal."""
    try:
        frame = json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return None
    return frame if isinstance(frame, dict) else None


def is_media_path(url: Any) -> bool:
    """A server-issued storage path safe to append to ``{API}/messenger/data``.

    The pattern allows dots (``9f2c9b.png``), so ``.``/``..`` segments are excluded
    separately: ``/media/../../etc/passwd`` would otherwise fullmatch."""
    return (isinstance(url, str) and len(url) <= MAX_MEDIA_URL_LEN
            and bool(_MEDIA_PATH.fullmatch(url))
            and not any(segment in (".", "..") for segment in url.split("/")))


def parse_wire_message(raw: Any, chat_id: str = "") -> Optional[WireMessage]:
    if not isinstance(raw, dict):
        return None
    message_id, sender_id = _text(raw.get("id")), _text(raw.get("senderId"))
    if not message_id or not sender_id:
        return None
    content, media_url, metadata = raw.get("content"), raw.get("mediaUrl"), raw.get("metadata")
    return WireMessage(
        id=message_id,
        chat_id=_text(raw.get("chatId")) or chat_id,
        sender_id=sender_id,
        message_type=_text(raw.get("messageType")) or "text",
        content=content if isinstance(content, str) else "",
        media_url=media_url if is_media_path(media_url) else None,
        metadata=metadata if isinstance(metadata, dict) else {},
        reply_to_message_id=_text(raw.get("replyToMessageId")) or None,
    )


def parse_upload_file(data: Any) -> Optional[MediaAttachment]:
    """Validate an upload response (§8.1 step 2) and keep the file object verbatim."""
    if not isinstance(data, dict) or not data.get("success"):
        return None
    file_obj = data.get("file")
    if not isinstance(file_obj, dict) or not is_media_path(file_obj.get("url")):
        return None
    return MediaAttachment(media_url=file_obj["url"], media=file_obj)


def parse_error(raw: Any) -> Optional[ValseError]:
    if not isinstance(raw, dict):
        return None
    code = _text(raw.get("code"))
    return ValseError(code, _text(raw.get("message"))) if code else None


def parse_chat(raw: Any) -> Optional[dict]:
    """A ``chats.list`` entry -> {"id", "name", "type"} (chatType wins over type)."""
    if not isinstance(raw, dict):
        return None
    chat_id = _text(raw.get("id"))
    if not chat_id:
        return None
    kind = _text(raw.get("chatType")) or _text(raw.get("type")) or "direct"
    full_name = " ".join(
        part for part in (_text(raw.get("firstName")), _text(raw.get("lastName"))) if part)
    return {"id": chat_id, "name": _text(raw.get("name")) or full_name, "type": kind}


def _text(value: Any) -> str:
    if isinstance(value, str):
        return value
    return "" if value is None else str(value)


# --- Outbound ---

def ws_url(api_url: str) -> str:
    """http(s) API base -> ws(s) + /messenger/ws (§4; /api/v1 is inside the base)."""
    return re.sub(r"^http", "ws", api_url, count=1) + "/messenger/ws"


def fits_wire(payload: dict) -> bool:
    """The frame must stay under the server's JSON ceiling."""
    return len(json.dumps(payload, ensure_ascii=False).encode("utf-8")) <= MAX_FRAME_BYTES


def session_hello(client_id: str, token: str) -> dict[str, Any]:
    return {"type": "session.hello", "protocol": PROTOCOL_VERSION,
            "clientId": client_id, "token": token}


def chats_get() -> dict[str, Any]:
    return {"type": "chats.get"}


def chat_typing(chat_id: str) -> dict[str, Any]:
    return {"type": "chat.typing", "chatId": chat_id, "active": True}


def message_send(client_msg_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    return {"type": "message.send", "clientMsgId": client_msg_id, **payload}


def message_edit(chat_id: str, message_id: str, text: str) -> dict[str, Any]:
    return {"type": "message.edit", "chatId": chat_id, "messageId": message_id, "text": text}


def message_delete(chat_id: str, message_id: str) -> dict[str, Any]:
    # protocol.ts:208: an ARRAY. A singular "messageId" is invalid_payload server-side.
    return {"type": "message.delete", "chatId": chat_id, "messageIds": [message_id]}


def reaction_set(chat_id: str, message_id: str, emoji: str) -> dict[str, Any]:
    return {"type": "reaction.set", "chatId": chat_id, "messageId": message_id, "reaction": emoji}


def reaction_remove(chat_id: str, message_id: str) -> dict[str, Any]:
    return {"type": "reaction.remove", "chatId": chat_id, "messageId": message_id}
