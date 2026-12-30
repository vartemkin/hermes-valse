"""Turns ``message.reactions`` snapshots into per-user added/removed changes (§13).

The server broadcasts full per-message summaries, not deltas.
"""

from __future__ import annotations

from typing import Any, NamedTuple, Optional

# Bounded number of per-message snapshots.
_STATE_MAX = 512


class ReactionChange(NamedTuple):
    event_name: str  # "reaction:added" | "reaction:removed"
    user_id: str
    emoji: str


class ReactionUpdate(NamedTuple):
    confirmation: Optional[str]  # BroadcastWaiters kind proven by the bot's own reaction
    changes: list[ReactionChange]  # other users only; the bot's would echo its lifecycle emoji


class ReactionTracker:
    def __init__(self) -> None:
        # message_id -> {user_id: (emoji, kind)}
        self.state: dict[str, dict[str, tuple[str, str]]] = {}

    def apply(self, message_id: str, summaries: Any, bot_id: str) -> ReactionUpdate:
        current: dict[str, tuple[str, str]] = {}
        for summary in summaries or []:
            if not isinstance(summary, dict):
                continue
            reaction = (str(summary.get("reaction") or ""), str(summary.get("kind") or "emoji"))
            for user_id in summary.get("userIds") or []:
                current[str(user_id)] = reaction

        if len(self.state) >= _STATE_MAX and message_id not in self.state:
            self.state.pop(next(iter(self.state)), None)
        previous = self.state.get(message_id, {})
        self.state[message_id] = current

        confirmation = None
        if bot_id in current:
            confirmation = f"react:{current[bot_id][0]}"  # only the requested emoji settles
        elif bot_id in previous:
            confirmation = "unreact"

        changes = [
            ReactionChange(event_name, user_id, reaction[0])
            for event_name, source, other in (("reaction:removed", previous, current),
                                              ("reaction:added", current, previous))
            for user_id, reaction in source.items()
            if user_id != bot_id and other.get(user_id) != reaction
        ]
        return ReactionUpdate(confirmation, changes)
