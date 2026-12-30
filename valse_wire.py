"""VALSE wire models: inbound JSON frames are parsed here, at the boundary.

The gateway speaks JSON over one WebSocket (BOT_GUIDE §4-§8): every inbound frame is
parsed into a frozen dataclass before the adapter sees it, so the adapter never
touches raw wire dicts. Parsers return ``None`` for shapes we cannot trust rather
than raising, so one malformed frame never kills the receive loop.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, Optional

PROTOCOL_VERSION = 2  # accepted range 1..2; we speak the newest

# Field ceilings enforced by the server (config.ts:61-63) — sending over them is refused.
MAX_TEXT_LEN = 10_000
MAX_MEDIA_URL_LEN = 2_048
MAX_METADATA_BYTES = 32 * 1024

# session.error codes whose only sane reaction is "the cached JWT is dead" (§3, §11.2).
AUTH_ERROR_CODES = frozenset({"unauthenticated", "auth_failed"})
# Codes no retry can fix: the adapter must stop reconnecting and escalate.
FATAL_ERROR_CODES = frozenset({"protocol_unsupported"})

# mediaUrl is a storage-relative path issued by the server (§8.2); it is pasted into a
# GET path, so dot segments or anything naming another endpoint are rejected outright.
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
    """Outbound pair (upload response -> ``message.send``): the server-HMAC'd ``file``
    object must travel VERBATIM into ``metadata.media`` — any change fails ``sig``
    verification and the message is not sent at all (§8.1)."""

    media_url: str
    media: dict


def is_media_path(url: Any) -> bool:
    """A server-issued storage path safe to append to ``{API}/messenger/data``.

    The class allows dots (``9f2c9b.png``), so ``.``/``..`` segments are excluded
    separately — ``/media/../../etc/passwd`` would otherwise fullmatch."""
    return (isinstance(url, str) and len(url) <= MAX_MEDIA_URL_LEN
            and bool(_MEDIA_PATH.fullmatch(url))
            and not any(seg in (".", "..") for seg in url.split("/")))


def parse_wire_message(raw: Any, chat_id: str = "") -> Optional[WireMessage]:
    if not isinstance(raw, dict):
        return None
    msg_id, sender_id = _text(raw.get("id")), _text(raw.get("senderId"))
    if not msg_id or not sender_id:
        return None
    media, meta = raw.get("mediaUrl"), raw.get("metadata")
    return WireMessage(
        id=msg_id,
        chat_id=_text(raw.get("chatId")) or chat_id,
        sender_id=sender_id,
        message_type=_text(raw.get("messageType")) or "text",
        content=raw["content"] if isinstance(raw.get("content"), str) else "",
        media_url=media if is_media_path(media) else None,
        metadata=meta if isinstance(meta, dict) else {},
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
    name = _text(raw.get("name")) or " ".join(
        p for p in (_text(raw.get("firstName")), _text(raw.get("lastName"))) if p)
    return {"id": chat_id, "name": name, "type": kind}


def ws_url(api_url: str) -> str:
    """http(s) API base -> ws(s) + /messenger/ws (BOT_GUIDE §4; /api/v1 is inside the base)."""
    return re.sub(r"^http", "ws", api_url, count=1) + "/messenger/ws"


def fits_wire(payload: dict) -> bool:
    """The frame must stay under the 512 KB JSON ceiling (index.ts:63-65)."""
    return len(json.dumps(payload, ensure_ascii=False).encode("utf-8")) <= 512 * 1024


def _text(value: Any) -> str:
    if isinstance(value, str):
        return value
    return "" if value is None else str(value)
