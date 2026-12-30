"""Plugin entry point: registers the agent tools and the ``valse`` platform."""

from __future__ import annotations

from . import gateway_env, settings, tools
from . import valse_wire as wire
from .adapter import ValseAdapter
from .adapter_hint import PLATFORM_HINT, PLATFORM_HINT_TOOL_NOTES
from .setup_wizard import interactive_setup
from .standalone import standalone_send


def register(ctx) -> None:
    """Called by the Hermes plugin system."""
    tools.register_tools(ctx)
    ctx.register_platform(
        name="valse", label="VALSE", adapter_factory=ValseAdapter,
        dashboard_description="Connect Hermes to VALSE Messenger chats and direct messages.",
        docs_url="https://web.valse.me",
        dashboard_env_vars=("VALSE_API_URL", "VALSE_BOT_EMAIL", "VALSE_ALLOWED_USERS"),
        check_fn=settings.check_requirements, validate_config=settings.validate_config,
        is_connected=settings.is_connected,
        required_env=["VALSE_API_URL", "VALSE_BOT_EMAIL", "VALSE_BOT_PASSWORD"],
        install_hint="pip install aiohttp", setup_fn=interactive_setup,
        cron_deliver_env_var="VALSE_HOME_CHANNEL",
        standalone_sender_fn=standalone_send,  # without it `deliver=valse` fails in cron
        max_message_length=wire.MAX_TEXT_LEN, emoji="🎼", allow_update_command=True,
        pii_safe=False,
        platform_hint=PLATFORM_HINT, platform_hint_tool_notes=PLATFORM_HINT_TOOL_NOTES,
        env_overrides=gateway_env.ENV_OVERRIDES,
        env_enable_credentials=gateway_env.ENV_ENABLE_CREDENTIALS, **gateway_env.AUTHZ,
    )
