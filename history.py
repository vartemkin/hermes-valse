"""Which messages were seen where: backs the ``''`` / ``last`` / ``last_out`` tool aliases."""

from __future__ import annotations

# Cap for the message_id -> chat map (last_in/last_out are per chat, naturally bounded).
_TRACK_MAX = 1024


class UnknownMessage(LookupError):
    """A tool argument that cannot be resolved; ``str()`` is shown to the agent."""


class MessageHistory:
    def __init__(self) -> None:
        self.active_chat = ""
        # Insertion order of these dicts is recency order.
        self.last_in: dict[str, str] = {}
        self.last_out: dict[str, str] = {}
        self.chat_of: dict[str, str] = {}

    def remember(self, message_id: str, chat_id: str) -> None:
        if len(self.chat_of) >= _TRACK_MAX and message_id not in self.chat_of:
            self.chat_of.pop(next(iter(self.chat_of)), None)
        self.chat_of[message_id] = chat_id

    def remember_in(self, chat_id: str, message_id: str) -> None:
        self.active_chat = chat_id
        self.last_in.pop(chat_id, None)  # pop+set keeps recency, not first sight
        self.last_in[chat_id] = message_id
        self.remember(message_id, chat_id)

    def remember_out(self, chat_id: str, message_id: str) -> None:
        if chat_id and message_id:
            self.last_out.pop(chat_id, None)
            self.last_out[chat_id] = message_id
            self.remember(message_id, chat_id)

    def resolve(self, message_id: str, chat_id: str) -> tuple[str, str]:
        """``(chat_id, message_id)`` for tool arguments.

        ``''``/``last``/``last_in`` is the last inbound message, ``last_out`` the bot's last
        acked send. Without ``chat_id`` they use the active chat, then the most recent one
        (cron turns have history but no active chat). A literal id only resolves through
        seen messages: guessing a chat would act on the wrong one."""
        message_id, chat_id = message_id.strip(), chat_id.strip()
        if message_id in ("", "last", "last_in"):
            return self._latest(self.last_in, chat_id, "no inbound messages in chat {}")
        if message_id == "last_out":
            return self._latest(self.last_out, chat_id,
                                "the bot has not sent anything in chat {} yet")
        chat = chat_id or self.chat_of.get(message_id, "")
        if not chat:
            raise UnknownMessage(f"unknown chat for message {message_id} — pass chat_id "
                                 "(or use 'last' / 'last_out' for the current chat)")
        return chat, message_id

    def _latest(self, table: dict[str, str], chat_id: str, error: str) -> tuple[str, str]:
        chat = chat_id or self.active_chat or next(reversed(table), "")
        message_id = table.get(chat, "")
        if not message_id:
            raise UnknownMessage(error.format(chat or "?"))
        return chat, message_id
