"""Chat name/type cache fed by ``chats.list``."""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Optional

from . import valse_wire as wire

logger = logging.getLogger(__name__)

_CHATS_TIMEOUT = 10.0
_CHAT_TYPE = {"direct": "dm", "group": "group", "channel": "channel"}  # wire -> core


class ChatDirectory:
    def __init__(self) -> None:
        self.cache: dict[str, dict[str, str]] = {}
        self._pending: Optional[asyncio.Future] = None

    def chat_type(self, chat_id: str) -> str:
        """Core chat type; unknown chats are treated as direct."""
        return _CHAT_TYPE.get(self.cache.get(chat_id, {}).get("type", ""), "dm")

    def on_list(self, frame: dict[str, Any]) -> None:
        for raw in frame.get("chats") or []:
            chat = wire.parse_chat(raw)
            if chat:
                self.cache[chat["id"]] = {"name": chat["name"] or chat["id"], "type": chat["type"]}
        if self._pending is not None and not self._pending.done():
            self._pending.set_result(True)

    async def refresh(self, ws: Any) -> None:
        """One single-flight ``chats.get`` -> ``chats.list`` round trip."""
        if ws is None or self._pending is not None:
            return
        self._pending = future = asyncio.get_running_loop().create_future()
        try:
            await ws.send_json(wire.chats_get())
            await asyncio.wait_for(future, _CHATS_TIMEOUT)
        except Exception as exc:  # cache stays cold, retried on the next message
            logger.debug("VALSE chats.get failed: %s", exc)
        finally:
            if self._pending is future:
                self._pending = None
