"""Agent tools ``valse_react`` / ``valse_edit_message`` / ``valse_delete_message``.

Tools are registered once per process and drive whichever adapter is currently live.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Optional

from . import valse_wire as wire
from .history import UnknownMessage

if TYPE_CHECKING:
    from .adapter import ValseAdapter

_TRUTHY = ("true", "1", "yes", "on")  # models send booleans as strings
_NOT_CONNECTED = "Error: the VALSE adapter is not connected."

_active: Optional["ValseAdapter"] = None


def set_active(adapter: "ValseAdapter") -> None:
    global _active
    _active = adapter


def clear_active(adapter: "ValseAdapter") -> None:
    global _active
    if _active is adapter:
        _active = None


def available() -> bool:
    """check_fn: the tools exist only while an adapter is live (fail closed)."""
    return bool(_active and _active.is_connected)


def _arg(args: Any, key: str) -> str:
    value = args.get(key) if isinstance(args, dict) else None
    return str(value or "")


def _is_true(args: Any, key: str) -> bool:
    value = args.get(key) if isinstance(args, dict) else None
    return value is True or str(value).strip().lower() in _TRUTHY


async def react(args: dict[str, Any], **_: Any) -> str:
    """Put the bot's emoji reaction on a message, or clear its own."""
    adapter = _active
    if adapter is None:
        return _NOT_CONNECTED
    try:
        chat, mid = adapter.resolve_message(_arg(args, "message_id"), _arg(args, "chat_id"))
    except UnknownMessage as exc:
        return f"Error: {exc}"
    if _is_true(args, "remove"):
        if await adapter.unreact_confirmed(chat, mid):
            return f"Removed the bot's reaction on message {mid} (chat {chat})."
        return ("Error: removal not confirmed — the bot has no reaction there, or the "
                "confirmation broadcast did not arrive in time.")
    emoji = _arg(args, "emoji").strip()
    if not emoji:
        return "Error: 'emoji' is required to set a reaction (e.g. 👍); use remove=true to clear."
    if await adapter.react_confirmed(chat, mid, emoji):
        return f"Reaction {emoji} set on message {mid} (chat {chat})."
    return ("Error: reaction not confirmed — VALSE stores one reaction per user per message, "
            "and the target message may be gone.")


async def edit(args: dict[str, Any], **_: Any) -> str:
    """Rewrite a message the bot sent earlier."""
    adapter = _active
    if adapter is None:
        return _NOT_CONNECTED
    text = _arg(args, "text")
    if not text.strip():
        return "Error: 'text' (the new full message text) is required."
    if len(text) > wire.MAX_TEXT_LEN:
        return (f"Error: VALSE caps one message at {wire.MAX_TEXT_LEN} characters — "
                f"this text is {len(text)} long. Shorten it or send a new message instead.")
    try:
        chat, mid = _resolve_own(adapter, args)
    except UnknownMessage as exc:
        return f"Error: {exc}"
    if await adapter.edit_confirmed(chat, mid, text):
        return f"Message {mid} edited."
    return (f"Error: edit of {mid} not confirmed — VALSE only lets the bot edit its own "
            "messages, and the message must still exist.")


async def delete(args: dict[str, Any], **_: Any) -> str:
    """Delete a message the bot sent earlier."""
    adapter = _active
    if adapter is None:
        return _NOT_CONNECTED
    try:
        chat, mid = _resolve_own(adapter, args)
    except UnknownMessage as exc:
        return f"Error: {exc}"
    if await adapter.delete_confirmed(chat, mid):
        return f"Message {mid} deleted."
    return (f"Error: delete of {mid} not confirmed — the bot can only delete its own "
            "messages (or they are already gone).")


def _resolve_own(adapter: "ValseAdapter", args: Any) -> tuple[str, str]:
    """Edit/delete default to the bot's last send, the only kind it may change."""
    message_id = _arg(args, "message_id").strip() or "last_out"
    return adapter.resolve_message(message_id, _arg(args, "chat_id"))


# --- Registration ---

def _string(description: str) -> dict[str, str]:
    return {"type": "string", "description": description}


_CHAT_ID = _string("Optional; resolved from message_id (or the latest chat) when omitted.")
_OWN_MESSAGE_ID = _string("Message id; omit or 'last_out' = the bot's last reply.")

# (name, handler, description, properties, required)
_TOOLS = (
    ("valse_react", react,
     "Put the bot's emoji reaction on a VALSE message, or clear its own reaction "
     "(remove=true). VALSE stores one reaction per user per message.",
     {
         "message_id": _string("VALSE message id; '' / 'last' = the last inbound message in the "
                               "chat, 'last_out' = the bot's last sent message."),
         "emoji": _string("Reaction emoji, e.g. '👍'. Not needed with remove=true."),
         "remove": {"type": "boolean",
                    "description": "true — clear the bot's reaction instead of setting one."},
         "chat_id": _CHAT_ID,
     }, ["message_id"]),
    ("valse_edit_message", edit,
     "Edit a message the bot previously sent in VALSE (own messages only).",
     {
         "message_id": _OWN_MESSAGE_ID,
         "text": _string("The new full text of the message."),
         "chat_id": _CHAT_ID,
     }, ["text"]),
    ("valse_delete_message", delete,
     "Delete a message the bot previously sent in VALSE (own messages only).",
     {"message_id": _OWN_MESSAGE_ID, "chat_id": _CHAT_ID}, []),
)

HANDLERS = {name: handler for name, handler, *_ in _TOOLS}


def register_tools(ctx: Any) -> None:
    for name, handler, description, properties, required in _TOOLS:
        parameters: dict[str, Any] = {"type": "object", "properties": properties}
        if required:
            parameters["required"] = required
        ctx.register_tool(
            name=name, toolset="valse",
            schema={"name": name, "description": description, "parameters": parameters},
            handler=handler, is_async=True, description=description, emoji="💬",
            check_fn=available, default_platforms=("valse",))
