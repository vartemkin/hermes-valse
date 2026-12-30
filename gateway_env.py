"""VALSE env -> gateway config bridge (``PlatformEntry.env_overrides``).

Keep this module import-light: only ``gateway.config`` + ``gateway.platform_env``
may be imported here. VALSE credentials are the triple (api url, bot email, bot
password) — a bot is a regular user account, so there is no single bot token.

The ``EnvCred``/``home_step`` rows resolve ``Platform("valse")`` on first CALL, not
at import: as a user-installed plugin this file executes *before* the platform
registry learns the name, and ``Platform()`` only resolves after registration. Core
runs the steps at config-load time — registration included — so deferring the row
construction to that moment is what makes the env bridge work out-of-tree.
"""

from gateway.config import Platform
from gateway.platform_env import EnvCred, home_step

ENV_ENABLE_CREDENTIALS = ("VALSE_API_URL", "VALSE_BOT_EMAIL", "VALSE_BOT_PASSWORD")


class _DeferredRow:
    """One env-bridge step built on first use (see module docstring)."""

    def __init__(self, build):
        self._build, self._row = build, None

    def __call__(self, config):
        if self._row is None:
            self._row = self._build()
        return self._row(config)


ENV_OVERRIDES = (
    _DeferredRow(lambda: EnvCred(
        Platform("valse"),
        ENV_ENABLE_CREDENTIALS,
        fixed=(("api_url", "VALSE_API_URL"), ("bot_email", "VALSE_BOT_EMAIL"),
               ("bot_password", "VALSE_BOT_PASSWORD")),
        optional=(("client_id", "VALSE_CLIENT_ID"),),
    )),
    _DeferredRow(lambda: home_step(Platform("valse"), "VALSE_HOME_CHANNEL")),
)

# Authorization env names (``PlatformEntry`` fields). Core reads them from this file when the
# live entry lacks them: a user plugin overriding this platform, safe mode, the plugin disabled.
AUTHZ = {
    "allowed_users_env": "VALSE_ALLOWED_USERS",
    "allow_all_env": "VALSE_ALLOW_ALL_USERS",
    "allowlist_suppresses_pairing": True,
}
