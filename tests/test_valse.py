"""Tests for the VALSE Messenger gateway adapter (out-of-tree plugin repo).

The package is imported as ``valse_platform`` — set up by conftest; the real Hermes
loader uses a hash-derived synthetic namespace, so tests must not hardcode an
absolute ``plugins.platforms...`` import either."""
import asyncio
import shutil
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from gateway.config import Platform, PlatformConfig
from valse_platform import register
from valse_platform import tools as tools_mod
from valse_platform import valse_wire as wire

_VALSE_ENV = ("VALSE_API_URL", "VALSE_BOT_EMAIL", "VALSE_BOT_PASSWORD", "VALSE_CLIENT_ID",
              "VALSE_HOME_CHANNEL", "VALSE_HOME_CHANNEL_NAME", "VALSE_ALLOWED_USERS",
              "VALSE_ALLOW_ALL_USERS")


def _clear_valse_env(monkeypatch):
    for name in _VALSE_ENV:
        monkeypatch.delenv(name, raising=False)


def _make_adapter(monkeypatch, **extra):
    _clear_valse_env(monkeypatch)
    monkeypatch.setenv("VALSE_API_URL", "https://valse.example.com/api/v1")
    monkeypatch.setenv("VALSE_BOT_EMAIL", "bot-hermes@bot.local")
    monkeypatch.setenv("VALSE_BOT_PASSWORD", "secret")
    from valse_platform.adapter import ValseAdapter

    cfg = PlatformConfig(enabled=True, extra={
        "api_url": "https://valse.example.com/api/v1",
        "bot_email": "bot-hermes@bot.local",
        "bot_password": "secret",
        **extra,
    })
    adapter = ValseAdapter(cfg)
    adapter.set_authorization_check(lambda *args, **kwargs: True)  # the runner wires one at startup
    return adapter


class _FakeWS:
    """Records outbound frames; with an adapter attached it answers each message.send
    with a matching message.ack, exactly as the receive loop would."""

    def __init__(self, adapter=None):
        self.frames = []
        self._adapter = adapter

    async def send_json(self, frame):
        self.frames.append(frame)
        cid = frame.get("clientMsgId")
        if self._adapter is not None and frame.get("type") == "message.send" and cid:
            await self._adapter._on_message_ack(
                {"type": "message.ack", "clientMsgId": cid, "messageId": f"srv-{len(self.frames)}"})


class TestValseConfigLoading:
    """An out-of-tree platform is unknown to core until user-plugin discovery loads it,
    so stage a scratch HERMES_HOME with this repo mounted at ``plugins/platforms/valse``
    and enabled in config.yaml — exactly the docker-compose layout."""

    @staticmethod
    def _stage_home(tmp_path, monkeypatch):
        dest = tmp_path / "plugins" / "platforms" / "valse"
        dest.mkdir(parents=True)
        repo = Path(wire.__file__).parent  # this checkout's package dir
        for source in (*repo.glob("*.py"), repo / "plugin.yaml"):
            shutil.copyfile(source, dest / source.name)
        (tmp_path / "config.yaml").write_text("plugins:\n  enabled:\n    - platforms/valse\n")
        monkeypatch.setenv("HERMES_HOME", str(tmp_path))

    def test_staged_plugin_enables_from_env(self, tmp_path, monkeypatch):
        _clear_valse_env(monkeypatch)
        self._stage_home(tmp_path, monkeypatch)
        monkeypatch.setenv("VALSE_API_URL", "https://valse.example.com/api/v1")
        monkeypatch.setenv("VALSE_BOT_EMAIL", "bot-hermes@bot.local")
        monkeypatch.setenv("VALSE_BOT_PASSWORD", "secret")
        monkeypatch.setenv("VALSE_CLIENT_ID", "hermes-bot")
        monkeypatch.setenv("VALSE_HOME_CHANNEL", "chat_1")
        monkeypatch.setenv("VALSE_HOME_CHANNEL_NAME", "Home")
        from gateway.config import GatewayConfig, _apply_env_overrides
        from gateway.platform_registry import platform_registry
        from hermes_cli.plugins import discover_plugins

        discover_plugins()
        assert platform_registry.is_registered("valse")
        config = GatewayConfig()
        _apply_env_overrides(config)
        assert Platform("valse") in config.platforms
        vc = config.platforms[Platform("valse")]
        assert vc.enabled is True
        assert vc.extra["api_url"] == "https://valse.example.com/api/v1"
        assert vc.extra["bot_email"] == "bot-hermes@bot.local"
        assert vc.extra["bot_password"] == "secret"
        assert vc.extra["client_id"] == "hermes-bot"
        home = config.get_home_channel(Platform("valse"))
        assert home is not None
        assert home.chat_id == "chat_1"
        assert home.name == "Home"

    def test_partial_credentials_do_not_enable(self, monkeypatch):
        _clear_valse_env(monkeypatch)
        monkeypatch.setenv("VALSE_API_URL", "https://valse.example.com/api/v1")
        monkeypatch.setenv("VALSE_BOT_EMAIL", "bot-hermes@bot.local")
        from gateway.config import GatewayConfig, _apply_env_overrides

        config = GatewayConfig()
        _apply_env_overrides(config)
        assert "valse" not in {p.value for p in config.platforms}


class TestValseWire:
    def test_ws_url_from_api_base(self):
        assert wire.ws_url("https://web.valse.me/api/v1") == "wss://web.valse.me/api/v1/messenger/ws"

    def test_media_path_guard(self):
        assert wire.is_media_path("/media/user-1/9f2c9b.png")
        assert not wire.is_media_path("https://evil.example/x.png")
        assert not wire.is_media_path("/media/../../etc/passwd")
        assert not wire.is_media_path(None)

    def test_upload_file_keeps_signed_object_verbatim(self):
        file_obj = {"id": "f1", "url": "/media/u1/uuid.png", "kind": "image",
                    "name": "pic.png", "mimeType": "image/png", "sig": "hmac"}
        att = wire.parse_upload_file({"success": True, "file": file_obj})
        assert att is not None and att.media_url == "/media/u1/uuid.png"
        assert att.media == file_obj
        assert wire.parse_upload_file({"success": True, "file": {"url": "https://evil/x"}}) is None

    def test_wire_message_falls_back_to_frame_chat_id(self):
        msg = wire.parse_wire_message({"id": "m1", "senderId": "u1", "content": "hi"}, "c1")
        assert msg is not None and msg.chat_id == "c1"
        assert wire.parse_wire_message({"senderId": "u1", "content": "hi"}, "c1") is None


class TestValseSend:
    @pytest.mark.asyncio
    async def test_send_splits_at_server_ceiling(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        adapter._ws = _FakeWS(adapter)
        result = await adapter.send("chat1", "x" * 12_000, reply_to="r1")
        assert result.success
        sends = [f for f in adapter._ws.frames if f["type"] == "message.send"]
        assert len(sends) == 2
        assert all(len(f["text"]) <= wire.MAX_TEXT_LEN for f in sends)
        assert sends[0]["replyToMessageId"] == "r1"
        assert "replyToMessageId" not in sends[1]
        assert sends[0]["clientMsgId"] != sends[1]["clientMsgId"]

    @pytest.mark.asyncio
    async def test_media_send_carries_the_signed_pair_verbatim(self, monkeypatch, tmp_path):
        adapter = _make_adapter(monkeypatch)
        adapter._ws = _FakeWS(adapter)
        signed = {"id": "f1", "url": "/media/u1/uuid.png", "kind": "image",
                  "name": "pic.png", "mimeType": "image/png", "sig": "hmac"}
        att = wire.MediaAttachment(media_url="/media/u1/uuid.png", media=signed)
        adapter._client = SimpleNamespace(upload=AsyncMock(return_value=att))
        path = tmp_path / "pic.png"
        path.write_bytes(b"png-bytes")
        result = await adapter.send_image_file("chat1", str(path), caption="look")
        assert result.success
        frame = adapter._ws.frames[0]
        assert frame["messageType"] == "image" and frame["mediaUrl"] == "/media/u1/uuid.png"
        assert frame["metadata"]["media"] == signed  # any edit fails the server sig check
        assert frame["text"] == "look"

    @pytest.mark.asyncio
    async def test_session_error_in_reply_to_refuses_the_send(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        ws = _FakeWS()  # no auto-ack: the refusal comes through session.error
        adapter._ws = ws
        task = asyncio.create_task(adapter._send_and_ack({"chatId": "c1", "text": "hi"}))
        while not ws.frames:
            await asyncio.sleep(0)
        cid = ws.frames[0]["clientMsgId"]
        await adapter._on_session_error(
            {"type": "session.error", "code": "not_found", "message": "x", "inReplyTo": cid})
        result = await task
        assert not result.success
        assert "not_found" in result.error


    @pytest.mark.asyncio
    async def test_delete_sends_the_protocol_message_ids_array(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        adapter._ws = _FakeWS()
        assert await adapter.delete_message("c1", "m1") is True
        assert adapter._ws.frames == [
            {"type": "message.delete", "chatId": "c1", "messageIds": ["m1"]}]  # protocol.ts:208


class TestValseInbound:
    @pytest.mark.asyncio
    async def test_self_duplicate_and_system_frames_are_dropped(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        adapter._my_user_id = "bot1"
        seen = []

        async def capture(event):
            seen.append(event)

        adapter.handle_message = capture
        msg = {"id": "m1", "senderId": "u9", "messageType": "text", "content": "hi"}
        await adapter._on_message_new({"chatId": "c1", "message": msg})
        await adapter._on_message_new({"chatId": "c1", "message": msg})  # redelivery
        await adapter._on_message_new(
            {"chatId": "c1", "message": {**msg, "id": "m2", "senderId": "bot1"}})  # self-filter
        await adapter._on_message_new(
            {"chatId": "c1", "message": {"id": "m3", "senderId": "u9", "messageType": "system",
                                         "content": "x joined"}})
        await asyncio.sleep(0)  # let the cache-miss chats.get task run out (no WS -> no-op)
        assert len(seen) == 1
        event = seen[0]
        assert event.text == "hi"
        assert event.source.chat_id == "c1" and event.source.user_id == "u9"

    @pytest.mark.asyncio
    async def test_media_is_fetched_only_for_authorized_senders(self, monkeypatch):
        import valse_platform.media as media_mod
        monkeypatch.setattr(media_mod, "cache_inbound",
                            AsyncMock(return_value="/cached/path"))
        frame = {"chatId": "c1", "message": {
            "id": "m1", "senderId": "u9", "messageType": "file",
            "mediaUrl": "/media/u9/report.pdf",
            "metadata": {"media": {"kind": "file", "name": "report.pdf",
                                   "mimeType": "application/pdf"}}}}

        adapter = _make_adapter(monkeypatch)  # authorized -> True
        adapter._my_user_id = "bot1"
        seen = []

        async def capture(event):
            seen.append(event)

        adapter.handle_message = capture
        client = SimpleNamespace(download=AsyncMock(return_value=b"pdf-bytes"))
        adapter._client = client
        await adapter._on_message_new(frame)
        assert client.download.await_count == 1
        assert seen and seen[0].media_urls == ["/cached/path"]

        denied = _make_adapter(monkeypatch)
        denied._my_user_id = "bot1"
        denied.handle_message = capture
        denied.set_authorization_check(lambda *args, **kwargs: False)
        denied._client = client
        seen.clear()
        await denied._on_message_new(frame)
        await asyncio.sleep(0)
        assert client.download.await_count == 1  # no token/disk spent on an unknown sender
        assert seen == []


class TestValseReactions:
    """reaction.set/remove outbound (lifecycle 👀→✅/❌) and the inbound
    message.reactions summary -> per-user added/removed fan-out (§13)."""

    @staticmethod
    def _event(chat_id="c1", message_id="m1"):
        return SimpleNamespace(source=SimpleNamespace(chat_id=chat_id), message_id=message_id)

    @pytest.mark.asyncio
    async def test_lifecycle_swaps_ack_for_outcome_reaction(self, monkeypatch):
        from gateway.platforms.event import ProcessingOutcome
        adapter = _make_adapter(monkeypatch)
        adapter._ws = _FakeWS()
        event = self._event()
        await adapter.on_processing_start(event)
        assert adapter._ws.frames == [
            {"type": "reaction.set", "chatId": "c1", "messageId": "m1", "reaction": "👀"}]
        adapter._ws.frames.clear()
        await adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS)  # base hook
        assert [(f["type"], f.get("reaction")) for f in adapter._ws.frames] == \
            [("reaction.remove", None), ("reaction.set", "✅")]

    @pytest.mark.asyncio
    async def test_reactions_can_be_switched_off_by_env(self, monkeypatch):
        from gateway.platforms.event import ProcessingOutcome
        monkeypatch.setenv("VALSE_REACTIONS", "false")
        adapter = _make_adapter(monkeypatch)
        adapter._ws = _FakeWS()
        event = self._event()
        await adapter.on_processing_start(event)
        await adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS)
        assert adapter._ws.frames == []

    @pytest.mark.asyncio
    async def test_inbound_summaries_diff_into_hook_events(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        adapter._my_user_id = "bot1"
        seen = []

        async def hook(payload):
            seen.append((payload["event_name"], payload["user_id"], payload["reaction"]))

        adapter.set_reaction_handler(hook)

        def frame(user_ids_by_emoji):
            return {"type": "message.reactions", "chatId": "c1", "messageId": "m1",
                    "reactions": [{"reaction": r, "kind": "emoji", "userIds": uids}
                                  for r, uids in user_ids_by_emoji.items()]}

        await adapter._dispatch_frame(frame({"👍": ["u9"]}))          # first sight: added
        await adapter._dispatch_frame(frame({"👍": ["u9", "bot1"]}))  # own reaction: silent
        await adapter._dispatch_frame(frame({"❤️": ["u9"]}))           # replace: removed+added
        assert seen == [("reaction:added", "u9", "👍"),
                        ("reaction:removed", "u9", "👍"), ("reaction:added", "u9", "❤️")]

    @pytest.mark.asyncio
    async def test_broken_hook_does_not_kill_the_receive_loop(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        adapter._my_user_id = "bot1"

        async def boom(payload):
            raise RuntimeError("hook exploded")

        adapter.set_reaction_handler(boom)
        await adapter._dispatch_frame({"type": "message.reactions", "chatId": "c1",
                                       "messageId": "m1", "reactions":
                                       [{"reaction": "👍", "kind": "emoji", "userIds": ["u9"]}]})
        assert adapter._reactions.state["m1"] == {"u9": ("👍", "emoji")}  # state kept despite the hook


class TestValseAgentTools:
    """valse_react / valse_edit_message / valse_delete_message: alias resolution plus settle
    confirmation — the server never acks these ops, its broadcasts are the only receipt."""

    @staticmethod
    def _go_live(monkeypatch, adapter):
        monkeypatch.setattr(tools_mod, "_active", adapter)
        return tools_mod

    @staticmethod
    async def _await_frame(adapter, frame_type):
        while True:
            for frame in adapter._ws.frames:
                if frame["type"] == frame_type:
                    return frame
            await asyncio.sleep(0)

    @pytest.mark.asyncio
    async def test_react_and_remove_settle_on_reactions_broadcast(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        adapter._my_user_id = "bot1"
        adapter._ws = _FakeWS()
        adapter._chats.cache["c1"] = {"name": "c1", "type": "direct"}  # no chats.get side task
        adapter.handle_message = AsyncMock()
        await adapter._on_message_new(  # feeds the '' / 'last' alias bookkeeping
            {"chatId": "c1", "message": {"id": "m1", "senderId": "u9", "messageType": "text",
                                         "content": "hi"}})
        self._go_live(monkeypatch, adapter)

        task = asyncio.create_task(tools_mod.react({"message_id": "", "emoji": "👍"}))
        frame = await self._await_frame(adapter, "reaction.set")
        assert (frame["chatId"], frame["messageId"]) == ("c1", "m1")  # '' resolved to last-in
        await adapter._dispatch_frame(
            {"type": "message.reactions", "chatId": "c1", "messageId": "m1",
             "reactions": [{"reaction": "👍", "kind": "emoji", "userIds": ["u9", "bot1"]}]})
        assert "Reaction 👍 set" in await task
        assert not adapter._settlers

        adapter._ws.frames.clear()
        task = asyncio.create_task(tools_mod.react({"message_id": "last", "remove": True}))
        await self._await_frame(adapter, "reaction.remove")
        await adapter._dispatch_frame(  # summary without the bot = removal confirmed
            {"type": "message.reactions", "chatId": "c1", "messageId": "m1",
             "reactions": [{"reaction": "❤️", "kind": "emoji", "userIds": ["u9"]}]})
        assert "Removed the bot's reaction" in await task

    @pytest.mark.asyncio
    async def test_edit_and_delete_settle_on_broadcasts(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        adapter._ws = _FakeWS(adapter)
        result = await adapter.send("c1", "draft")  # the fake ack feeds the last_out alias
        assert result.message_id in adapter._history.last_out.values()
        self._go_live(monkeypatch, adapter)

        task = asyncio.create_task(tools_mod.edit({"text": "final"}))  # '' = last_out
        frame = await self._await_frame(adapter, "message.edit")
        mid = frame["messageId"]
        assert "final" in frame["text"]
        await adapter._dispatch_frame({"type": "message.updated", "chatId": "c1",
                                       "message": {"id": mid}})
        assert await task == f"Message {mid} edited."

        task = asyncio.create_task(tools_mod.delete({}))
        frame = await self._await_frame(adapter, "message.delete")
        assert frame["messageIds"] == [mid]
        await adapter._dispatch_frame({"type": "message.deleted", "chatId": "c1",
                                       "messageIds": frame["messageIds"]})
        assert await task == f"Message {mid} deleted."
        assert not adapter._settlers

    @pytest.mark.asyncio
    async def test_unconfirmed_ops_report_errors_not_fake_success(self, monkeypatch):
        monkeypatch.setattr("valse_platform.confirmations.SETTLE_TIMEOUT_S", 0.05)  # no broadcast ever comes
        adapter = _make_adapter(monkeypatch)
        adapter._ws = _FakeWS()
        self._go_live(monkeypatch, adapter)
        for report in (await tools_mod.edit({"message_id": "m7", "chat_id": "c1",
                                                     "text": "x"}),
                       await tools_mod.delete({"message_id": "m7", "chat_id": "c1"})):
            assert report.startswith("Error:") and "not confirmed" in report
        assert not adapter._settlers  # waiters cleaned on the timeout path too

    @pytest.mark.asyncio
    async def test_unresolvable_message_id_fails_without_touching_the_ws(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        adapter._ws = _FakeWS()
        self._go_live(monkeypatch, adapter)
        report = await tools_mod.react({"message_id": "m404", "emoji": "👍"})
        assert "unknown chat" in report
        assert adapter._ws.frames == []

    def test_a_literal_message_id_never_falls_back_to_the_active_chat(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        adapter._history.active_chat = "c1"
        adapter._history.last_in["c1"] = "m1"
        with pytest.raises(LookupError, match="unknown chat"):
            adapter.resolve_message("m9", "")  # unseen id must not guess c1
        assert adapter.resolve_message("m9", "c7") == ("c7", "m9")  # an explicit chat still works

    def test_the_most_recently_seen_chat_wins_over_the_first_seen_one(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        adapter._history.remember_in("c1", "m1")
        adapter._history.remember_in("c2", "m2")
        adapter._history.remember_in("c1", "m3")  # back to c1: it is the newest chat again
        for active in ("c1", ""):  # alias fallback must not depend on _active_chat ordering
            adapter._history.active_chat = active
            assert adapter.resolve_message("last", "") == ("c1", "m3")

    @pytest.mark.asyncio
    async def test_updated_frame_without_a_chat_id_keeps_the_known_mapping(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        adapter._history.remember("m1", "c1")
        await adapter._on_message_updated({"type": "message.updated", "chatId": "",
                                           "message": {"id": "m1"}})
        assert adapter._history.chat_of["m1"] == "c1"  # an empty chatId must not clobber it

    @pytest.mark.asyncio
    async def test_a_different_reaction_on_the_message_does_not_fake_the_receipt(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)  # the lifecycle ✅ broadcast lands on the same message
        adapter._my_user_id = "bot1"
        adapter._ws = _FakeWS()
        adapter._chats.cache["c1"] = {"name": "c1", "type": "direct"}
        adapter.handle_message = AsyncMock()
        await adapter._on_message_new(
            {"chatId": "c1", "message": {"id": "m1", "senderId": "u9", "messageType": "text",
                                         "content": "hi"}})
        self._go_live(monkeypatch, adapter)
        task = asyncio.create_task(
            tools_mod.react({"message_id": "m1", "chat_id": "c1", "emoji": "👍"}))
        await self._await_frame(adapter, "reaction.set")
        await adapter._dispatch_frame(  # the bot reacting ✅ is NOT a receipt for our 👍
            {"type": "message.reactions", "chatId": "c1", "messageId": "m1",
             "reactions": [{"reaction": "✅", "kind": "emoji", "userIds": ["bot1"]}]})
        assert not task.done()
        await adapter._dispatch_frame(
            {"type": "message.reactions", "chatId": "c1", "messageId": "m1",
             "reactions": [{"reaction": "👍", "kind": "emoji", "userIds": ["bot1"]}]})
        assert "Reaction 👍 set" in await task

    @pytest.mark.asyncio
    async def test_removing_a_reaction_the_bot_never_made_is_not_confirmed(self, monkeypatch):
        monkeypatch.setattr("valse_platform.confirmations.SETTLE_TIMEOUT_S", 0.05)
        adapter = _make_adapter(monkeypatch)
        adapter._my_user_id = "bot1"
        adapter._ws = _FakeWS()
        adapter._chats.cache["c1"] = {"name": "c1", "type": "direct"}
        adapter.handle_message = AsyncMock()
        await adapter._on_message_new(
            {"chatId": "c1", "message": {"id": "m1", "senderId": "u9", "messageType": "text",
                                         "content": "hi"}})
        await adapter._dispatch_frame(  # u9 reacted; the bot never did
            {"type": "message.reactions", "chatId": "c1", "messageId": "m1",
             "reactions": [{"reaction": "👍", "kind": "emoji", "userIds": ["u9"]}]})
        self._go_live(monkeypatch, adapter)
        report = await tools_mod.react({"message_id": "m1", "chat_id": "c1", "remove": True})
        assert report.startswith("Error:") and "not confirmed" in report

    @pytest.mark.asyncio
    async def test_remove_accepts_real_booleans_not_only_their_truthiness(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        adapter._my_user_id = "bot1"
        adapter._ws = _FakeWS()
        adapter._chats.cache["c1"] = {"name": "c1", "type": "direct"}
        adapter.handle_message = AsyncMock()
        await adapter._on_message_new(
            {"chatId": "c1", "message": {"id": "m1", "senderId": "u9", "messageType": "text",
                                         "content": "hi"}})
        self._go_live(monkeypatch, adapter)
        task = asyncio.create_task(tools_mod.react(
            {"message_id": "m1", "chat_id": "c1", "emoji": "👍", "remove": "false"}))
        frame = await self._await_frame(adapter, "reaction.set")  # "false" must not remove
        assert frame["reaction"] == "👍"
        assert not any(f["type"] == "reaction.remove" for f in adapter._ws.frames)
        await adapter._dispatch_frame(
            {"type": "message.reactions", "chatId": "c1", "messageId": "m1",
             "reactions": [{"reaction": "👍", "kind": "emoji", "userIds": ["bot1"]}]})
        assert "Reaction 👍 set" in await task
        task = asyncio.create_task(
            tools_mod.react({"message_id": "m1", "chat_id": "c1", "remove": "true"}))
        await self._await_frame(adapter, "reaction.remove")
        await adapter._dispatch_frame(
            {"type": "message.reactions", "chatId": "c1", "messageId": "m1", "reactions": []})
        assert "Removed the bot's reaction" in await task

    @pytest.mark.asyncio
    async def test_session_teardown_fails_waiting_tools_rather_than_killing_the_turn(self, monkeypatch):
        # _ws_loop/_teardown cancel pending waiters; _settle_send must turn that into an honest
        # error string — a raw CancelledError is a BaseException and core dispatch only catches
        # Exception, so it would take down the whole agent turn.
        adapter = _make_adapter(monkeypatch)
        adapter._ws = _FakeWS(adapter)
        result = await adapter.send("c1", "draft")
        self._go_live(monkeypatch, adapter)
        task = asyncio.create_task(
            tools_mod.delete({"message_id": result.message_id, "chat_id": "c1"}))
        await self._await_frame(adapter, "message.delete")
        adapter._drop_waiters()
        report = await task
        assert report.startswith("Error:") and "not confirmed" in report
        assert not adapter._settlers

    @pytest.mark.asyncio
    async def test_unauthorized_inbound_does_not_retarget_the_aliases(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        adapter.set_authorization_check(lambda sender, *rest: sender == "u9")
        adapter._ws = _FakeWS()
        adapter._chats.cache.update({"c1": {"name": "c1", "type": "direct"},
                                    "c2": {"name": "c2", "type": "direct"}})
        adapter.handle_message = AsyncMock()
        for chat, sender, mid in (("c1", "u9", "m1"), ("c2", "u10", "m2")):
            await adapter._on_message_new({"chatId": chat, "message": {
                "id": mid, "senderId": sender, "messageType": "text", "content": "hi"}})
        assert adapter._history.active_chat == "c1" and adapter._history.last_in == {"c1": "m1"}
        self._go_live(monkeypatch, adapter)
        task = asyncio.create_task(tools_mod.react({"message_id": "", "emoji": "👀"}))
        frame = await self._await_frame(adapter, "reaction.set")
        assert (frame["chatId"], frame["messageId"]) == ("c1", "m1")  # not the drop-in's c2/m2
        adapter._drop_waiters()
        assert "not confirmed" in await task

    @pytest.mark.asyncio
    async def test_oversized_edit_is_refused_before_the_socket(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        adapter._ws = _FakeWS(adapter)
        await adapter.send("c1", "draft")  # feed the last_out alias
        self._go_live(monkeypatch, adapter)
        report = await tools_mod.edit({"text": "x" * (wire.MAX_TEXT_LEN + 1)})
        assert report.startswith("Error:") and "Shorten it" in report
        assert not any(f["type"] == "message.edit" for f in adapter._ws.frames)

    def test_tools_hide_themselves_while_disconnected(self, monkeypatch):
        for state, expected in ((None, False), (SimpleNamespace(is_connected=True), True),
                                (SimpleNamespace(is_connected=False), False)):
            monkeypatch.setattr(tools_mod, "_active", state)
            assert tools_mod.available() is expected

    def test_register_wires_the_three_tools_scoped_to_valse(self):
        calls = []
        ctx = SimpleNamespace(register_tool=lambda **kw: calls.append(kw),
                              register_platform=lambda **kw: None)
        register(ctx)
        assert sorted(call["name"] for call in calls) == \
            ["valse_delete_message", "valse_edit_message", "valse_react"]
        for call in calls:
            assert call["toolset"] == "valse" and call["default_platforms"] == ("valse",)
            assert call["handler"] is tools_mod.HANDLERS[call["name"]]
            assert call["check_fn"] is tools_mod.available


class TestValseStandalone:
    @pytest.mark.asyncio
    async def test_missing_credentials_report_nothing_sent(self, monkeypatch):
        from valse_platform.standalone import standalone_send
        _clear_valse_env(monkeypatch)
        result = await standalone_send(PlatformConfig(enabled=True, extra={}), "chat1", "hi")
        assert result.get("success") is not True
        assert "error" in result
        assert result.get("retryable") is True  # nothing reached the chat: cron may replay


class _ClosedWS:
    async def send_json(self, frame):
        raise ConnectionResetError("closing")

    async def close(self):
        pass


class TestValseFailureReporting:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("handshake_done", [False, True])
    async def test_unsupported_protocol_is_never_retried(self, monkeypatch, handshake_done):
        from valse_platform.valse_client import ValseClient
        adapter = _make_adapter(monkeypatch)
        monkeypatch.setattr(ValseClient, "login", AsyncMock(return_value="jwt"))
        monkeypatch.setattr(adapter, "_acquire_platform_lock", lambda *a: True)
        notify = AsyncMock()
        monkeypatch.setattr(adapter, "_notify_fatal_error", notify)
        error = wire.ValseError("protocol_unsupported")

        async def session():
            if handshake_done and not adapter._handshake.done():
                adapter._handshake.set_result(True)
                while not adapter.is_connected:
                    await asyncio.sleep(0)
            raise error

        monkeypatch.setattr(adapter, "_run_session", session)
        assert await adapter.connect() is handshake_done
        if handshake_done:
            await adapter._ws_task
        assert adapter.fatal_error_code == "valse_protocol_unsupported"
        assert adapter.fatal_error_retryable is False
        assert notify.await_count == int(handshake_done)
        await adapter.disconnect()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("code, retryable", [("connect_failed", True), ("auth_failed", False)])
    async def test_only_transient_login_failures_are_retried(self, monkeypatch, code, retryable):
        from valse_platform.valse_client import ValseClient
        adapter = _make_adapter(monkeypatch)
        monkeypatch.setattr(ValseClient, "login",
                            AsyncMock(side_effect=wire.ValseError(code, "boom")))
        monkeypatch.setattr(adapter, "_acquire_platform_lock", lambda *a: True)
        released = []
        monkeypatch.setattr(adapter, "_release_platform_lock", lambda: released.append(True))
        assert await adapter.connect() is False
        assert (adapter.fatal_error_code, adapter.fatal_error_retryable) == (code, retryable)
        assert released and adapter._client is None

    @pytest.mark.asyncio
    async def test_http_timeouts_do_not_escape_the_client(self):
        from valse_platform.valse_client import ValseClient

        def timeout(*args, **kwargs):
            raise TimeoutError

        client = ValseClient("https://valse.example.com/api/v1", "e", "p", "c")
        real_session = client._session
        client._session = SimpleNamespace(post=timeout, get=timeout, closed=True)
        try:
            with pytest.raises(wire.ValseError) as caught:
                await client.login()
            assert caught.value.code == "connect_failed"
            client.token = "jwt"
            assert await client.upload(b"x", "a.txt") is None
            assert await client.download("/media/u/a.txt") is None
        finally:
            await real_session.close()

    @pytest.mark.asyncio
    async def test_unreadable_local_file_is_a_failure(self, monkeypatch, tmp_path):
        adapter = _make_adapter(monkeypatch)
        adapter._ws = _FakeWS()
        for path in (tmp_path / "missing.pdf", tmp_path):
            result = await adapter.send_document("c1", str(path))
            assert not result.success and str(tmp_path.parent) not in result.error
        assert adapter._ws.frames == []

    @pytest.mark.asyncio
    async def test_failed_write_is_not_reported_as_edit_or_delete(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        adapter._ws = _ClosedWS()
        result = await adapter.edit_message("c1", "m1", "text")
        assert not result.success and result.retryable
        assert await adapter.delete_message("c1", "m1") is False

    @pytest.mark.asyncio
    async def test_standalone_takes_core_media_pairs_and_warns(self, monkeypatch, tmp_path):
        from valse_platform import standalone, ws_session
        sent = []

        async def ack(ws, client_msg_id, payload):
            sent.append(payload)
            return {"messageId": client_msg_id}

        att = wire.MediaAttachment("/media/u/a.txt", {"kind": "file"})
        monkeypatch.setattr(standalone.ValseClient, "ws_connect", AsyncMock())
        monkeypatch.setattr(standalone.ValseClient, "upload", AsyncMock(return_value=att))
        monkeypatch.setattr(ws_session, "handshake", AsyncMock())
        monkeypatch.setattr(standalone, "_send_and_await_ack", ack)
        path = tmp_path / "a.txt"
        path.write_text("x")
        config = PlatformConfig(enabled=True, extra={
            "api_url": "https://valse.example.com/api/v1", "bot_email": "b@bot.local",
            "bot_password": "p"})
        result = await standalone.standalone_send(
            config, "c1", "", media_files=[(str(path), False), (str(tmp_path / "gone"), True)])
        assert result["success"] and [p["mediaUrl"] for p in sent] == ["/media/u/a.txt"]
        assert result["warnings"] == ["cannot read file: gone"]
