"""Credentials, feature switches and requirement checks."""

from __future__ import annotations

import logging
import os
from typing import NamedTuple

from gateway.config import PlatformConfig
from gateway.platforms._shared import env_is_connected, extra_or_secret

logger = logging.getLogger(__name__)

_FALSY = ("0", "false", "no", "off")


class Credentials(NamedTuple):
    api_url: str
    email: str
    password: str
    client_id: str

    @property
    def complete(self) -> bool:
        """A bot is an account, not a token: the whole triple is required."""
        return bool(self.api_url and self.email and self.password)


def load_credentials(config: PlatformConfig) -> Credentials:
    """``config.extra`` first (gateway_env seeds it), scoped env fallback;
    ``client_id`` defaults to the email's local part."""
    extra = config.extra if isinstance(config.extra, dict) else {}

    def read(key: str, env: str) -> str:
        return extra_or_secret(extra, key, env, "")

    email = read("bot_email", "VALSE_BOT_EMAIL").strip()
    return Credentials(
        api_url=read("api_url", "VALSE_API_URL").strip().rstrip("/"),
        email=email,
        password=read("bot_password", "VALSE_BOT_PASSWORD"),
        client_id=(read("client_id", "VALSE_CLIENT_ID").strip()
                   or email.split("@", 1)[0] or "hermes-valse"),
    )


def reactions_enabled() -> bool:
    return os.environ.get("VALSE_REACTIONS", "true").strip().lower() not in _FALSY


def check_requirements() -> bool:
    """The adapter's runtime dependency (aiohttp, a core dep)."""
    try:
        import aiohttp  # noqa: F401
    except ImportError:
        logger.warning("VALSE: aiohttp not installed")
        return False
    return True


def validate_config(config: PlatformConfig) -> bool:
    return load_credentials(config).complete


is_connected = env_is_connected("VALSE_API_URL", "VALSE_BOT_EMAIL", "VALSE_BOT_PASSWORD")
