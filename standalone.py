"""Out-of-process delivery (cron): open a session, send, await the acks, close.

VALSE has no REST send, so this needs its own short-lived WebSocket.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from pathlib import Path
from typing import Any, Optional

from gateway.platforms._shared import send_error

from . import valse_wire as wire
from . import ws_session
from .settings import load_credentials
from .valse_client import ValseClient

_HANDSHAKE_TIMEOUT, _ACK_TIMEOUT = 15.0, 20.0


async def standalone_send(pconfig, chat_id: str, message: str, *, thread_id: Optional[str] = None,
                          media_files: Optional[list] = None,
                          force_document: bool = False) -> dict[str, Any]:
    """``thread_id`` becomes ``replyToMessageId``; ``media_files`` travel as signed pairs
    linked by ``metadata.groupId`` (§8). ``force_document`` is signature parity only."""
    try:
        import aiohttp
    except ImportError:
        return send_error("aiohttp not installed. Run: pip install aiohttp")
    creds = load_credentials(pconfig)
    if not creds.complete:
        return send_error("VALSE standalone send: VALSE_API_URL, VALSE_BOT_EMAIL and "
                          "VALSE_BOT_PASSWORD must all be set", nothing_sent=True)
    client = ValseClient(*creds)
    try:
        ws = await client.ws_connect()
        async with asyncio.timeout(_HANDSHAKE_TIMEOUT):
            await ws_session.handshake(ws, creds.client_id, client.token)
        attachments, warnings = await _upload_all(client, media_files or [])
        payloads = _build_payloads(chat_id, message, thread_id, attachments)
        if not payloads:
            return send_error("VALSE standalone send: no text and no readable media files")
        sent_id = ""
        for seq, payload in enumerate(payloads, start=1):
            ack = await _send_and_await_ack(ws, f"{creds.client_id}-{seq}", payload)
            if ack is None:
                return send_error("VALSE standalone send: no message.ack "
                                  "(is the bot a member of this chat?)")
            sent_id = str(ack.get("messageId") or "")
        result = {"success": True, "platform": "valse", "chat_id": chat_id, "message_id": sent_id}
        if warnings:
            result["warnings"] = warnings  # cron records these as delivery errors
        return result
    except wire.ValseError as exc:
        return send_error(f"VALSE standalone send failed: {exc.code}")
    except asyncio.TimeoutError:
        return send_error("VALSE standalone send: timed out waiting for the session/ack")
    except (aiohttp.ClientError, ConnectionError) as exc:
        return send_error(f"VALSE standalone send failed (network): {exc}")
    finally:
        await client.aclose()


async def _upload_all(client: ValseClient,
                      media_files: list) -> tuple[list[wire.MediaAttachment], list[str]]:
    """``(attachments, warnings)``: one warning for each file that will not be delivered."""
    attachments, warnings = [], []
    for entry in media_files:
        file_path = _media_path(entry)
        name = os.path.basename(file_path)
        try:
            data = await asyncio.to_thread(Path(file_path).read_bytes)
        except OSError:
            warnings.append(f"cannot read file: {name or '(no path)'}")
            continue
        attachment = await client.upload(data, name)
        if attachment is None:
            warnings.append(f"upload failed: {name}")
        else:
            attachments.append(attachment)
    return attachments, warnings


def _media_path(entry: Any) -> str:
    """Core passes ``(path, is_voice)`` pairs; bare paths and ``{"path": ...}`` also work."""
    if isinstance(entry, (tuple, list)):
        entry = entry[0] if entry else ""
    elif isinstance(entry, dict):
        entry = entry.get("path")
    return str(entry or "")


def _build_payloads(chat_id: str, message: str, thread_id: Optional[str],
                    attachments: list[wire.MediaAttachment]) -> list[dict[str, Any]]:
    """The text first, then one message per attachment."""
    base: dict[str, Any] = {"chatId": chat_id}
    if thread_id:
        base["replyToMessageId"] = thread_id
    payloads = [{**base, "text": message}] if message else []
    group = uuid.uuid4().hex[:12]
    payloads.extend(
        {**base, "messageType": str(att.media.get("kind") or "file"), "mediaUrl": att.media_url,
         "metadata": {"media": att.media, "groupId": group}}
        for att in attachments)
    return payloads


async def _send_and_await_ack(ws: Any, client_msg_id: str,
                              payload: dict[str, Any]) -> Optional[dict]:
    """The matching ``message.ack``, or ``None`` if the server refused the send."""
    await ws.send_json(wire.message_send(client_msg_id, payload))
    async with asyncio.timeout(_ACK_TIMEOUT):
        while True:
            frame = await ws_session.receive_frame(ws)
            kind = frame.get("type")
            if kind == "message.ack" and str(frame.get("clientMsgId") or "") == client_msg_id:
                return frame
            if kind == "session.error" and str(frame.get("inReplyTo") or "") == client_msg_id:
                return None
