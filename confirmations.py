"""Futures that correlate outbound frames with the server's replies."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import Any, Awaitable, Callable

logger = logging.getLogger(__name__)

# edit/delete/reaction have no ack: the only receipt is the broadcast (protocol.ts:272-275).
SETTLE_TIMEOUT_S = 10.0


class PendingAcks:
    """``message.send`` -> ``message.ack``, correlated by ``clientMsgId`` (§7)."""

    def __init__(self, client_id: str) -> None:
        self._client_id = client_id
        self._seq = 0
        self._futures: dict[str, asyncio.Future] = {}

    def open(self) -> tuple[str, asyncio.Future]:
        self._seq += 1
        client_msg_id = f"{self._client_id}-{self._seq}"  # unique per session (§11.4)
        future = self._futures[client_msg_id] = asyncio.get_running_loop().create_future()
        return client_msg_id, future

    def resolve(self, client_msg_id: str, result: dict[str, Any]) -> bool:
        """True if a send was still waiting under this id."""
        future = self._futures.get(client_msg_id)
        if future is None or future.done():
            return False
        future.set_result(result)
        return True

    def discard(self, client_msg_id: str) -> None:
        self._futures.pop(client_msg_id, None)

    def cancel_all(self) -> None:
        for future in list(self._futures.values()):
            if not future.done():
                future.cancel()
        self._futures.clear()


class BroadcastWaiters:
    """Waiters for the broadcast confirming an operation on a message."""

    def __init__(self) -> None:
        self._waiters: dict[str, list[tuple[str, asyncio.Future]]] = {}

    def __len__(self) -> int:
        return len(self._waiters)

    def resolve(self, kind: str, message_id: str) -> None:
        for waiter_kind, future in self._waiters.get(message_id, ()):
            if waiter_kind == kind and not future.done():
                future.set_result(True)

    def cancel_all(self) -> None:
        """A dead session can never satisfy its waiters: fail the tools fast."""
        for waiters in self._waiters.values():
            for _, future in waiters:
                if not future.done():
                    future.cancel()
        self._waiters.clear()

    async def send_and_wait(self, send: Callable[[], Awaitable[Any]], kind: str,
                            message_id: str) -> bool:
        """Run ``send`` and wait for the matching broadcast; False if it is not confirmed."""
        future = asyncio.get_running_loop().create_future()
        waiters = self._waiters.setdefault(message_id, [])
        waiters.append((kind, future))
        try:
            await send()
            await asyncio.wait_for(future, SETTLE_TIMEOUT_S)
            return True
        except asyncio.CancelledError:
            # cancel_all() is an honest failure. A cancellation of the CALLING task (turn
            # stop) must keep propagating.
            task = asyncio.current_task()
            if task is None or task.cancelling():
                raise
            logger.debug("VALSE: %s of %s cancelled by session teardown", kind, message_id)
            return False
        except Exception as exc:  # timeout, or a dead WS refusing the send
            logger.debug("VALSE: %s of %s unconfirmed (%s)", kind, message_id, type(exc).__name__)
            return False
        finally:
            with contextlib.suppress(ValueError):
                waiters.remove((kind, future))
            if not waiters:
                self._waiters.pop(message_id, None)
