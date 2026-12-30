"""Inbound attachments: download and hand over to the core media cache (§8.2)."""

from __future__ import annotations

from gateway.platforms.base import (
    cache_audio_from_bytes_async, cache_document_from_bytes_async,
    cache_image_from_bytes_async, cache_video_from_bytes_async,
)
from gateway.platforms.event import clean_attachment_filename

from . import valse_wire as wire
from .valse_client import ValseClient


async def fetch_inbound(client: ValseClient, msg: wire.WireMessage) -> tuple[list[str], list[str]]:
    """``(media_urls, media_types)`` for the event; empty when the download fails."""
    data = await client.download(msg.media_url)
    if data is None:
        return [], []
    media = msg.metadata.get("media")
    media = media if isinstance(media, dict) else {}
    mime = str(media.get("mimeType") or "")
    path = await cache_inbound(
        str(media.get("kind") or ""), mime, str(media.get("name") or ""), data)
    return [path], [mime or "application/octet-stream"]


async def cache_inbound(kind: str, mime: str, name: str, data: bytes) -> str:
    """Route attachment bytes to the matching core cache."""
    suffix = name[name.rfind("."):] if "." in name else ""
    if kind == "image" or mime.startswith("image/"):
        return await cache_image_from_bytes_async(data, suffix or ".png")
    if kind in ("audio", "voice") or mime.startswith("audio/"):
        return await cache_audio_from_bytes_async(data, suffix or ".ogg")
    if kind == "video" or mime.startswith("video/"):
        return await cache_video_from_bytes_async(data, suffix or ".mp4")
    return await cache_document_from_bytes_async(
        data, clean_attachment_filename(name) or "valse_file")
