"""VALSE transport: one aiohttp session for REST (login/upload/download) and the WS.

The adapter owns the single-receiver reconnect loop (aiohttp forbids two concurrent
``ws.receive()`` consumers, so ``message.ack`` correlation lives there); this client
owns the HTTP session and the cached 90-day JWT (BOT_GUIDE §3) — ``drop_token()`` on
an auth failure makes the next ``login()`` fetch a fresh one.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Optional

from gateway.platforms.base import gateway_trust_env, read_httpx_body_with_limit

from . import valse_wire as wire

logger = logging.getLogger(__name__)

_UPLOAD_TIMEOUT_TOTAL = 120.0
_WS_CONNECT_TIMEOUT_TOTAL = 15.0
_WS_HEARTBEAT_SECS = 30.0  # the server pings every 30 s; aiohttp answers and mirrors them
_CHUNK = 65536


class ValseClient:
    """REST + WS primitives for one bot account. Construct once aiohttp is known present."""

    def __init__(self, api_url: str, email: str, password: str, client_id: str) -> None:
        import aiohttp
        self.api_url = api_url.rstrip("/")
        self.email, self.password, self.client_id = email, password, client_id
        self.token: str = ""
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=30), trust_env=gateway_trust_env())

    async def aclose(self) -> None:
        if not self._session.closed:
            await self._session.close()

    def drop_token(self) -> None:
        """Auth-error path (§11.2): the cached JWT is dead, re-login on next use."""
        self.token = ""

    async def login(self) -> str:
        """``POST {API}/auth/login`` (§3). The JWT lives 90 days; we reuse it until dropped."""
        if self.token:
            return self.token
        import aiohttp
        try:
            async with self._session.post(
                    f"{self.api_url}/auth/login",
                    json={"email": self.email, "password": self.password}) as resp:
                status = resp.status
                body = await resp.json(content_type=None) if status == 200 else {}
        except (aiohttp.ClientError, TimeoutError, ValueError) as exc:  # ValueError: not JSON
            raise wire.ValseError(
                "connect_failed", f"VALSE login network error: {_describe(exc)}") from exc
        token = body.get("token") if isinstance(body, dict) else None
        if status != 200 or not isinstance(token, str) or not token:
            # status only (HX017): an error body could echo the account name.
            transient = status == 429 or status >= 500
            raise wire.ValseError("connect_failed" if transient else "auth_failed",
                                  f"VALSE login failed (HTTP {status})")
        self.token = token
        return token

    async def ws_connect(self) -> Any:
        """Open the WS session (§4); the hello/ack handshake is the adapter's."""
        import aiohttp
        await self.login()
        return await self._session.ws_connect(
            wire.ws_url(self.api_url), heartbeat=_WS_HEARTBEAT_SECS,
            timeout=aiohttp.ClientTimeout(total=_WS_CONNECT_TIMEOUT_TOTAL))

    async def upload(self, data: bytes, filename: str) -> Optional[wire.MediaAttachment]:
        """``POST {API}/messenger/upload`` multipart field ``file`` (§8.1). The returned object
        carries the server HMAC ``sig`` and must travel verbatim as ``metadata.media``."""
        import aiohttp
        await self.login()
        form = aiohttp.FormData()
        form.add_field("file", data, filename=filename or "file")
        try:
            async with self._session.post(
                    f"{self.api_url}/messenger/upload", data=form, headers=self._bearer(),
                    timeout=aiohttp.ClientTimeout(total=_UPLOAD_TIMEOUT_TOTAL)) as resp:
                status = resp.status
                body = await resp.json(content_type=None) if status < 400 else {}
        except (aiohttp.ClientError, TimeoutError, ValueError) as exc:
            logger.warning("VALSE upload of %s failed: %s", filename[:80], _describe(exc))
            return None
        if status >= 400:
            logger.warning("VALSE upload %s -> HTTP %s", filename[:80], status)  # no body: HX017
            return None
        return wire.parse_upload_file(body)

    async def download(self, media_url: str) -> Optional[bytes]:
        """``GET {API}/messenger/data + mediaUrl`` (§8.2) — static content guarded by an
        unguessable uuid, so the full URL never goes into a log."""
        import aiohttp
        if not wire.is_media_path(media_url):
            logger.warning("VALSE: refused media download with a malformed path")
            return None
        try:
            async with self._session.get(f"{self.api_url}/messenger/data{media_url}") as resp:
                return await _read_attachment(resp, "media download")
        except (aiohttp.ClientError, TimeoutError, ValueError) as exc:  # ValueError: over the cap
            logger.warning("VALSE media download failed: %s", _describe(exc))
            return None

    async def fetch_remote(self, url: str) -> Optional[bytes]:
        """Pull an outbound media URL into bytes for upload (§8.1); every redirect hop is
        SSRF-checked. The session's 30 s total covers the whole redirect chain."""
        import aiohttp
        from gateway.platforms.helpers import ssrf_checked_aiohttp_get
        from utils.url_safety import is_safe_url
        if not await asyncio.to_thread(is_safe_url, url):
            logger.warning("VALSE: blocked unsafe media URL (SSRF protection)")
            return None
        try:
            async with ssrf_checked_aiohttp_get(self._session, url) as resp:
                return await _read_attachment(resp, "remote media fetch")
        except (aiohttp.ClientError, ConnectionError, RuntimeError,
                TimeoutError, ValueError) as exc:
            # RuntimeError: disconnect raced this send and closed the session mid-fetch.
            logger.warning("VALSE remote media fetch failed: %s", _describe(exc))
            return None

    def _bearer(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.token}"}


def _describe(exc: BaseException) -> str:
    return str(exc) or type(exc).__name__  # a bare TimeoutError has no message


async def _read_attachment(resp: Any, operation: str) -> Optional[bytes]:
    """The response body under the core media cap, or ``None`` on an HTTP error status."""
    if resp.status >= 400:
        logger.warning("VALSE %s -> HTTP %s", operation, resp.status)
        return None
    return await read_httpx_body_with_limit(
        resp, media_type="attachment", body=resp.content.iter_chunked(_CHUNK))
