# hermes-valse — VALSE Messenger gateway plugin for Hermes Agent

A standalone (out-of-tree) **platform plugin**: it teaches the Hermes gateway the
`valse` platform (VALSE Messenger, WebSocket bot protocol — see `BOT_GUIDE.md`
upstream) without touching the hermes-agent core. A VALSE bot is a *regular user
account*, so credentials are the triple **api url + bot email + bot password**,
not a token.

Layout mirrors the bundled platform plugins (`plugins/platforms/<name>/`):

```
__init__.py       exports register(ctx)
registration.py   platform + tool registration
adapter.py        ValseAdapter: lifecycle, reconnect, receive, send
standalone.py     out-of-process (cron) delivery
tools.py          agent tools: react / edit / delete
ws_session.py     frame reading + handshake (adapter and standalone)
valse_client.py   HTTP session: login, upload, download, WS connect
valse_wire.py     protocol: limits, parsers, outbound frame builders
confirmations.py  message.ack and broadcast waiters
history.py        message -> chat tracking, 'last' / 'last_out' aliases
reactions.py      reaction snapshot diffing
chats.py          chat name/type cache
media.py          inbound attachment caching
settings.py       credentials, requirement checks
setup_wizard.py   interactive setup
gateway_env.py    env -> gateway config bridge (EnvCred rows, AUTHZ env names)
adapter_hint.py   platform hint strings for the agent prompt
plugin.yaml       manifest (kind: platform, requires_env)
tests/            pytest suite (runs against a sibling hermes checkout)
```

## Install into a Hermes home

Drop this directory where user-plugin discovery looks:

```
$HERMES_HOME/plugins/platforms/valse/     # e.g. ~/.hermes/plugins/platforms/valse
```

and opt the plugin in (user platforms never auto-load):

```
hermes plugins enable platforms/valse
```

With Docker, `/work/docker-compose.yml` bind-mounts this repo to exactly that
path (`./hermes-valse:/opt/data/plugins/platforms/valse:ro`); run the enable
once via `docker compose run --rm gateway hermes plugins enable platforms/valse`.

## Configuration

Environment (secrets belong in `$HERMES_HOME/.env`; compose passes them from `/work/.env`):

| Variable | Meaning |
|---|---|
| `VALSE_API_URL` | API base, e.g. `https://web.valse.me/api/v1` (required) |
| `VALSE_BOT_EMAIL` | bot account email (required) |
| `VALSE_BOT_PASSWORD` | bot account password (required) |
| `VALSE_CLIENT_ID` | WS client id (default: email local part) |
| `VALSE_HOME_CHANNEL` / `_NAME` | proactive-message chat |
| `VALSE_ALLOWED_USERS` | comma-separated allowed sender ids/emails |
| `VALSE_ALLOW_ALL_USERS` | `true` to skip the allowlist |

All three credentials must be present for the platform to connect; partial
credentials leave it disabled. The same values can live in
`config.yaml → platforms.valse.extra` (`api_url`, `bot_email`, `bot_password`,
`client_id`).

## Agent tools

The plugin never reacts on its own: a reaction appears only when the agent calls
`valse_react`.

While connected, the plugin exposes the `valse` toolset (scoped to this
platform): `valse_react`, `valse_edit_message`, `valse_delete_message`. The
agent may only touch what the protocol allows — one reaction per user per
message, own messages editable/deletable. `message_id` aliases: `''`/`last` =
last inbound, `last_out` = the bot's last send. Unlike core's fire-and-forget
streaming edits, tool calls await the server's confirmation broadcast
(`message.updated`/`message.deleted`/`message.reactions`, 10 s), so the agent
never reports a fake success.

## Tests

Need a Hermes checkout (for `gateway.*` imports) and its PM test environment:

```
cd hermes-valse
<hermes-test-env-python> -m pytest tests -q
# hermes checkout location: sibling ./hermes-agent by default, or HERMES_REPO=/path
```

`tests/conftest.py` pins `HERMES_HOME` to a scratch dir (never `~/.hermes`) and
loads this package as `valse_platform`.

## Note for maintainers

The platform name resolves only *after* the plugin registers it, so nothing may
call `Platform("valse")` at module import time: `gateway_env.py` builds its env
rows on first call (`_DeferredRow`) and `ValseAdapter.__init__` constructs the
enum member per instance. Import-time construction fails with
`'valse' is not a valid Platform` in exactly the mounted-plugin setup above.
