"""Frame reading and the hello/ack handshake, shared by the live adapter and standalone send."""

from __future__ import annotations

from typing import Any

from . import valse_wire as wire


class SocketClosed(ConnectionError):
    """The server or the transport ended the WebSocket."""

    def __init__(self, kind: Any, phase: str = "") -> None:
        super().__init__(f"VALSE WebSocket closed{phase} ({kind})")
        self.kind = kind


async def receive_frame(ws: Any) -> dict[str, Any]:
    """The next JSON object frame. Binary and unparseable frames are skipped (§4)."""
    import aiohttp
    closed = (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSING,
              aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR)
    while True:
        raw = await ws.receive()
        if raw.type in closed:
            raise SocketClosed(raw.type)
        if raw.type != aiohttp.WSMsgType.TEXT:
            continue
        frame = wire.loads_frame(raw.data)
        if frame:
            return frame


async def handshake(ws: Any, client_id: str, token: str) -> str:
    """``session.hello`` -> ``session.ack``; returns the bot's user id. No timeout of its own."""
    await ws.send_json(wire.session_hello(client_id, token))
    while True:
        try:
            frame = await receive_frame(ws)
        except SocketClosed as exc:
            raise SocketClosed(exc.kind, " during handshake") from None
        if frame.get("type") == "session.ack":
            return str(frame.get("userId") or "")
        if frame.get("type") == "session.error":
            raise (wire.parse_error(frame)
                   or wire.ValseError("invalid_payload", "handshake rejected"))
