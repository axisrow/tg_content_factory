"""Tests for the shared TelegramActionService contract."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from telethon.errors import ChatWriteForbiddenError, MessageIdInvalidError, MessageNotModifiedError
from telethon.tl.functions.messages import EditMessageRequest
from telethon.tl.types import Channel, ChatPhotoEmpty, InputPeerChannel, InputPeerUser

from tests.helpers import cached_dialog_lookup
from tg_agent.services.telegram_actions import (
    DeleteDialogsResult,
    LeaveDialogsResult,
    TelegramActionClientUnavailableError,
    TelegramActionEntityResolutionError,
    TelegramActionMessageNotFoundError,
    TelegramActionService,
)
from tg_agent.telegram.dialog_removal import DialogRemoval, RemovalOutcomes
from tg_agent.telegram.relay import error_payload, rebuild_error


def _pool_with_client(client):
    pool = MagicMock()
    pool.get_native_client_by_phone = AsyncMock(return_value=(client, "+1"))
    pool.get_available_client = AsyncMock(return_value=(client, "+1"))
    pool.get_client_by_phone = AsyncMock(return_value=(client, "+1"))
    pool.release_client = AsyncMock()
    return pool


@pytest.mark.anyio
async def test_send_reaction_resolves_entity_and_releases_client():
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")
    client.send_reaction = AsyncMock()
    pool = _pool_with_client(client)

    result = await TelegramActionService(pool).send_reaction(
        phone="+1",
        chat_id="@chat",
        message_id=42,
        emoji="🔥",
    )

    assert result.phone == "+1"
    client.get_input_entity.assert_awaited_once_with("@chat")
    client.send_reaction.assert_awaited_once_with("entity", 42, "🔥")
    pool.release_client.assert_awaited_once_with("+1")


@pytest.mark.anyio
async def test_send_reaction_clear_passes_none_and_releases_client():
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")
    client.send_reaction = AsyncMock()
    pool = _pool_with_client(client)

    result = await TelegramActionService(pool).send_reaction(
        phone="+1",
        chat_id="@chat",
        message_id=42,
        emoji=None,
    )

    assert result.phone == "+1"
    client.get_input_entity.assert_awaited_once_with("@chat")
    client.send_reaction.assert_awaited_once_with("entity", 42, None)
    pool.release_client.assert_awaited_once_with("+1")


@pytest.mark.anyio
async def test_create_channel_sets_username_and_returns_link():
    client = AsyncMock()
    channel = SimpleNamespace(id=123, username="")
    client.create_channel = AsyncMock(return_value=SimpleNamespace(chats=[channel]))
    client.update_channel_username = AsyncMock()
    pool = _pool_with_client(client)

    result = await TelegramActionService(pool).create_channel(
        phone="+1",
        title="Title",
        about="About",
        username="public_name",
    )

    assert result.channel_id == 123
    assert result.channel_username == "public_name"
    assert result.invite_link == "https://t.me/public_name"
    client.create_channel.assert_awaited_once_with(
        title="Title",
        about="About",
        broadcast=True,
        megagroup=False,
    )
    client.update_channel_username.assert_awaited_once_with(channel, "public_name")


@pytest.mark.anyio
async def test_create_public_channel_reserves_both_lifecycle_writes_first():
    events: list[str] = []
    channel = SimpleNamespace(id=123, username="")

    class Client:
        def reserve_rate_limit_slots(self, operation: str, *, slots: int = 1) -> None:
            events.append(f"reserve:{operation}:{slots}")

        async def create_channel(self, **kwargs):
            events.append("create")
            assert kwargs.pop("_rate_limit_reserved") is True
            return SimpleNamespace(chats=[channel])

        async def update_channel_username(self, target, username, **kwargs):
            events.append("username")
            assert target is channel
            assert username == "public_name"
            assert kwargs == {"_rate_limit_reserved": True}

    result = await TelegramActionService(_pool_with_client(Client())).create_channel(
        phone="+1",
        title="Title",
        username="public_name",
    )

    assert result.channel_username == "public_name"
    assert events == ["reserve:telegram_create_channel:2", "create", "username"]


@pytest.mark.anyio
async def test_create_group_passes_megagroup_flags_without_username_update():
    client = AsyncMock()
    group = SimpleNamespace(id=456, username="")
    client.create_channel = AsyncMock(return_value=SimpleNamespace(chats=[group]))
    client.update_channel_username = AsyncMock()
    pool = _pool_with_client(client)

    result = await TelegramActionService(pool).create_channel(
        phone="+1",
        title="Group",
        about="About",
        broadcast=False,
        megagroup=True,
    )

    assert result.channel_id == 456
    assert result.channel_username == ""
    client.create_channel.assert_awaited_once_with(
        title="Group",
        about="About",
        broadcast=False,
        megagroup=True,
    )
    client.update_channel_username.assert_not_awaited()


@pytest.mark.anyio
async def test_join_dialog_public_resolves_entity_joins_and_clears_cache():
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")
    client.join_channel = AsyncMock()
    pool = _pool_with_client(client)
    pool.invalidate_dialogs_cache = MagicMock()

    result = await TelegramActionService(pool).join_dialog(
        phone="+1",
        target="https://t.me/prog_ai/1290",
    )

    assert result.phone == "+1"
    assert result.target == "@prog_ai"
    assert result.via_invite is False
    client.get_input_entity.assert_awaited_once_with("@prog_ai")
    client.join_channel.assert_awaited_once_with("entity")
    pool.invalidate_dialogs_cache.assert_called_once_with("+1")
    pool.release_client.assert_awaited_once_with("+1")


@pytest.mark.anyio
async def test_join_dialog_private_invite_uses_import_hash():
    client = AsyncMock()
    client.get_entity = AsyncMock()
    client.import_chat_invite = AsyncMock()
    pool = _pool_with_client(client)

    result = await TelegramActionService(pool).join_dialog(
        phone="+1",
        target="https://t.me/+AAAAExampleHash",
    )

    assert result.via_invite is True
    client.import_chat_invite.assert_awaited_once_with("AAAAExampleHash")
    client.get_entity.assert_not_awaited()
    pool.release_client.assert_awaited_once_with("+1")


@pytest.mark.anyio
async def test_download_media_looks_up_message_checks_path_and_releases_client(tmp_path):
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")
    message = SimpleNamespace(id=7)

    async def _iter_messages(entity, ids):
        assert entity == "entity"
        assert ids == 7
        yield message

    media_path = tmp_path / "media.jpg"
    media_path.write_text("x")
    client.iter_messages = MagicMock(return_value=_iter_messages("entity", 7))
    client.download_media = AsyncMock(return_value=str(media_path))
    pool = _pool_with_client(client)

    result = await TelegramActionService(pool).download_media(
        phone="+1",
        chat_id="@chat",
        message_id=7,
        output_dir=tmp_path,
    )

    assert result.path == str(media_path)
    client.download_media.assert_awaited_once_with(message, file=str(tmp_path.resolve()))
    pool.release_client.assert_awaited_once_with("+1")


@pytest.mark.anyio
async def test_leave_dialogs_delegates_to_pool_leave_channels():
    pool = MagicMock()
    pool.leave_channels = AsyncMock(return_value={100: True, 200: False})

    result = await TelegramActionService(pool).leave_dialogs(
        phone="+1",
        dialogs=[(100, "channel"), (200, "supergroup")],
    )

    assert result.success_count == 1
    assert result.failed_count == 1
    pool.leave_channels.assert_awaited_once_with("+1", [(100, "channel"), (200, "supergroup")])


@pytest.mark.anyio
async def test_delete_dialogs_delegates_to_pool_delete_dialogs():
    pool = MagicMock()
    pool.delete_dialogs = AsyncMock(return_value={100: True, 200: False})

    result = await TelegramActionService(pool).delete_dialogs(
        phone="+1",
        dialogs=[(100, "channel"), (200, "supergroup")],
    )

    assert result.success_count == 1
    assert result.failed_count == 1
    pool.delete_dialogs.assert_awaited_once_with("+1", [(100, "channel"), (200, "supergroup")])


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("method", "result_type", "pool_method"),
    [
        ("leave_dialogs", LeaveDialogsResult, "leave_channels"),
        ("delete_dialogs", DeleteDialogsResult, "delete_dialogs"),
    ],
)
async def test_dialogs_result_keeps_the_pool_outcomes(method, result_type, pool_method):
    """#2337: the typed per-dialog outcome of the pool reaches the caller — the
    status and its reason — while ``results`` keeps the booleans the callers
    that only counts read."""
    deferred = DialogRemoval(False, "deferred_by_gate", "deferred by gate: channel_lifecycle, retry in 91 s")
    left = DialogRemoval(True, "done")
    answered = RemovalOutcomes()
    answered.record(100, deferred)
    answered.record(200, left)
    pool = MagicMock()
    setattr(pool, pool_method, AsyncMock(return_value=answered))

    result = await getattr(TelegramActionService(pool), method)(
        phone="+1", dialogs=[(100, "channel"), (200, "supergroup")]
    )

    assert isinstance(result, result_type)
    assert result.results == {100: False, 200: True}
    assert result.outcomes == {100: deferred, 200: left}
    assert (result.success_count, result.failed_count) == (1, 0)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("method", "pool_method"),
    [("leave_dialogs", "leave_channels"), ("delete_dialogs", "delete_dialogs")],
)
async def test_dialogs_result_of_a_boolean_pool_double_derives_its_outcomes(method, pool_method):
    """#2337: a pool that answers plain booleans is still served — ``True`` is a
    removal that went out and ``False`` a failure, as before."""
    pool = MagicMock()
    setattr(pool, pool_method, AsyncMock(return_value={100: True, 200: False}))

    result = await getattr(TelegramActionService(pool), method)(
        phone="+1", dialogs=[(100, "channel"), (200, "supergroup")]
    )

    assert result.outcomes == {
        100: DialogRemoval(True, "done"),
        200: DialogRemoval(False, "failed", "failed"),
    }
    assert (result.success_count, result.failed_count) == (1, 1)


@pytest.mark.anyio
async def test_action_service_raises_when_client_unavailable():
    pool = MagicMock()
    pool.get_native_client_by_phone = AsyncMock(return_value=None)

    with pytest.raises(TelegramActionClientUnavailableError):
        await TelegramActionService(pool).send_message(phone="+1", recipient="@u", text="hi")


@pytest.mark.anyio
async def test_send_message_disables_link_preview_by_default():
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")
    client.send_message = AsyncMock(return_value=SimpleNamespace(id=7))
    pool = _pool_with_client(client)

    result = await TelegramActionService(pool).send_message(phone="+1", recipient="@u", text="hi")

    assert result.message_id == 7
    client.send_message.assert_awaited_once_with("entity", "hi", link_preview=False)
    pool.release_client.assert_awaited_once_with("+1")


@pytest.mark.anyio
async def test_send_message_silent_passes_through_to_the_client():
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")
    client.send_message = AsyncMock(return_value=SimpleNamespace(id=8))
    pool = _pool_with_client(client)

    await TelegramActionService(pool).send_message(phone="+1", recipient="@u", text="hi", silent=True)

    client.send_message.assert_awaited_once_with("entity", "hi", link_preview=False, silent=True)


@pytest.mark.anyio
async def test_send_message_reply_to_passes_through_to_the_client():
    """#1902: an in-chat reply send carries reply_to (reply_to_message_id)."""
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")
    client.send_message = AsyncMock(return_value=SimpleNamespace(id=10))
    pool = _pool_with_client(client)

    await TelegramActionService(pool).send_message(
        phone="+1", recipient="@chat", text="answering", reply_to=55
    )

    client.send_message.assert_awaited_once_with(
        "entity", "answering", link_preview=False, reply_to=55
    )
    # Unchecked by default: a caller that answers its own just-posted message
    # does not pay a read per reply (#1940).
    client.iter_messages.assert_not_called()


@pytest.mark.anyio
async def test_send_message_verified_reply_target_missing_sends_nothing():
    """#1940: Telegram drops an unknown reply id and delivers a plain message —
    a verified reply to a missing target sends nothing and names the target."""
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")

    async def _no_messages(entity, ids):
        assert ids == 2147480000
        return
        yield  # pragma: no cover

    client.iter_messages = MagicMock(return_value=_no_messages("entity", 2147480000))
    pool = _pool_with_client(client)

    with pytest.raises(TelegramActionMessageNotFoundError, match="Reply target #2147480000"):
        await TelegramActionService(pool).send_message(
            phone="+1", recipient="@chat", text="answering", reply_to=2147480000, verify_reply_to=True
        )

    client.send_message.assert_not_awaited()


@pytest.mark.anyio
async def test_send_message_verified_reply_target_present_sends_the_reply():
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")
    client.send_message = AsyncMock(return_value=SimpleNamespace(id=14))

    async def _target(entity, ids):
        assert ids == 55
        yield SimpleNamespace(id=55)

    client.iter_messages = MagicMock(return_value=_target("entity", 55))
    pool = _pool_with_client(client)

    result = await TelegramActionService(pool).send_message(
        phone="+1", recipient="@chat", text="answering", reply_to=55, verify_reply_to=True
    )

    assert result.message_id == 14
    client.send_message.assert_awaited_once_with(
        "entity", "answering", link_preview=False, reply_to=55
    )


@pytest.mark.anyio
async def test_send_message_comment_to_passes_through_to_the_client():
    """#1903: a comment send carries comment_to so Telethon routes it to the
    linked discussion group of the recipient channel's post."""
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")
    client.send_message = AsyncMock(return_value=SimpleNamespace(id=9))
    pool = _pool_with_client(client)

    await TelegramActionService(pool).send_message(
        phone="+1", recipient="@channel", text="nice", comment_to=42
    )

    client.send_message.assert_awaited_once_with(
        "entity", "nice", link_preview=False, comment_to=42
    )


@pytest.mark.anyio
async def test_send_message_plain_parse_mode_sends_the_text_verbatim():
    """#1937: `plain` opts out of the client's Markdown — an empty entity list is
    "provided", so nothing is parsed and the text goes out as written."""
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")
    client.send_message = AsyncMock(return_value=SimpleNamespace(id=11))
    pool = _pool_with_client(client)

    await TelegramActionService(pool).send_message(
        phone="+1", recipient="@u", text="a[0](x) **y** <z>", parse_mode="plain"
    )

    client.send_message.assert_awaited_once_with(
        "entity", "a[0](x) **y** <z>", link_preview=False, formatting_entities=[]
    )


@pytest.mark.parametrize(
    ("parse_mode", "markup"),
    [("html", "<b>bold</b> & plain"), ("md", "**bold** & plain")],
)
@pytest.mark.anyio
async def test_send_message_markup_parse_mode_sends_parsed_entities(parse_mode, markup):
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")
    client.send_message = AsyncMock(return_value=SimpleNamespace(id=12))
    pool = _pool_with_client(client)

    await TelegramActionService(pool).send_message(
        phone="+1", recipient="@u", text=markup, parse_mode=parse_mode
    )

    call = client.send_message.await_args
    assert call.args[1] == "bold & plain"
    assert [type(entity).__name__ for entity in call.kwargs["formatting_entities"]] == [
        "MessageEntityBold"
    ]


@pytest.mark.anyio
async def test_send_message_unknown_parse_mode_makes_no_request():
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")
    client.send_message = AsyncMock(return_value=SimpleNamespace(id=13))
    pool = _pool_with_client(client)

    with pytest.raises(ValueError, match="parse_mode"):
        await TelegramActionService(pool).send_message(
            phone="+1", recipient="@u", text="hi", parse_mode="rtf"
        )

    # The text is parsed before the chat is resolved: a typo in the option
    # costs no Telegram request.
    client.get_entity.assert_not_awaited()
    client.get_input_entity.assert_not_awaited()
    client.send_message.assert_not_awaited()


@pytest.mark.anyio
async def test_send_message_comment_to_records_the_discussion_group_chat(db):
    """#1903 review: the registry row joins the deletion store by chat, and a
    comment's id lives in the linked discussion group's id space — the row
    must carry the group's chat (message.peer_id), not the recipient channel,
    while recipient keeps the channel context.
    #1946: the row says it is a comment and names the post it answers; the
    result carries the landing chat for the caller's echo."""
    from telethon import types

    channel_peer = types.PeerChannel(channel_id=555)
    group_peer = types.PeerChannel(channel_id=2000)
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value=channel_peer)
    client.get_input_entity = AsyncMock(return_value=channel_peer)
    client.send_message = AsyncMock(
        return_value=SimpleNamespace(id=777, peer_id=group_peer)
    )
    pool = _pool_with_client(client)

    result = await TelegramActionService(pool, db=db).send_message(
        phone="+1", recipient="@chat", text="nice", comment_to=42, source="dialogs_send"
    )

    rows = await db.execute_fetchall(
        "SELECT chat_id, chat_type, recipient, ref FROM sent_messages"
    )
    assert [tuple(row) for row in rows] == [(-1000000002000, "comment", "@chat", "42")]
    assert result.chat_id == -1000000002000


@pytest.mark.anyio
async def test_edit_message_disables_link_preview_by_default():
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")
    client.edit_message = AsyncMock()
    pool = _pool_with_client(client)

    result = await TelegramActionService(pool).edit_message(
        phone="+1", chat_id="@chat", message_id=9, text="new"
    )

    client.edit_message.assert_awaited_once_with("entity", 9, "new", link_preview=False)
    pool.release_client.assert_awaited_once_with("+1")
    assert result.note is None  # an edit that went out carries no note


@pytest.mark.anyio
@pytest.mark.parametrize("arrives_through_the_relay", [False, True], ids=["owned-client", "relay"])
async def test_edit_message_answers_an_already_applied_text_as_a_success(arrives_through_the_relay):
    """#2116: Telegram's MESSAGE_NOT_MODIFIED means the message already carries the
    requested content — the goal of the edit. The action succeeds and says that
    nothing was sent. A gateway-bound worker gets the owner's answer through the
    relay, which rebuilds it as the same class."""
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")
    # The answer of the stand of the issue, caused by EditMessageRequest; Telethon 1.46 words it
    # "Content of the message was not modified". The guard is the class: the wording belongs to
    # Telethon and is not asserted here, so its upgrade does not fail this test for nothing.
    refused: BaseException = MessageNotModifiedError(
        EditMessageRequest(peer=InputPeerChannel(channel_id=100, access_hash=1), id=9, message="same")
    )
    if arrives_through_the_relay:
        refused = rebuild_error(error_payload(refused))
    client.edit_message = AsyncMock(side_effect=refused)
    pool = _pool_with_client(client)

    result = await TelegramActionService(pool).edit_message(
        phone="+1", chat_id="@chat", message_id=9, text="same"
    )

    assert result.phone == "+1"
    assert result.note == "already applied — nothing to change"
    client.edit_message.assert_awaited_once_with("entity", 9, "same", link_preview=False)
    pool.release_client.assert_awaited_once_with("+1")


@pytest.mark.anyio
@pytest.mark.parametrize(
    "refusal",
    [MessageIdInvalidError(None), ChatWriteForbiddenError(None)],
    ids=["message-deleted", "no-rights"],
)
async def test_edit_message_keeps_a_real_refusal_an_error(refusal):
    """#2116: only "not modified" is an idempotent success — a deleted message or a
    missing right is still an error, with Telegram's own reason."""
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")
    client.edit_message = AsyncMock(side_effect=refusal)
    pool = _pool_with_client(client)

    with pytest.raises(type(refusal)):
        await TelegramActionService(pool).edit_message(
            phone="+1", chat_id="@chat", message_id=9, text="new"
        )

    pool.release_client.assert_awaited_once_with("+1")


def _edit_media_client(caption="old caption", entities=("entity-a",)):
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")
    message = SimpleNamespace(id=7, message=caption, entities=entities)

    async def _iter_messages(entity, ids):
        assert ids == 7
        yield message

    client.iter_messages = MagicMock(return_value=_iter_messages("entity", 7))
    client.edit_message = AsyncMock()
    return client


@pytest.mark.anyio
async def test_edit_message_media_preserves_caption_and_entities(tmp_path):
    client = _edit_media_client()
    pool = _pool_with_client(client)
    media = tmp_path / "replacement.png"
    media.write_text("x")

    await TelegramActionService(pool).edit_message_media(
        phone="+1", chat_id="@chat", message_id=7, file=str(media)
    )

    client.edit_message.assert_awaited_once_with(
        "entity", 7, "old caption", file=str(media), parse_mode=None, formatting_entities=["entity-a"]
    )
    pool.release_client.assert_awaited_once_with("+1")


@pytest.mark.anyio
async def test_edit_message_media_empty_text_clears_caption(tmp_path):
    client = _edit_media_client(caption="", entities=[])
    pool = _pool_with_client(client)
    media = tmp_path / "replacement.png"
    media.write_text("x")

    await TelegramActionService(pool).edit_message_media(
        phone="+1", chat_id="@chat", message_id=7, file=str(media)
    )

    client.edit_message.assert_awaited_once_with(
        "entity", 7, "", file=str(media), parse_mode=None, formatting_entities=[]
    )


@pytest.mark.anyio
async def test_edit_message_media_replaces_caption_with_parse_mode(tmp_path):
    client = _edit_media_client()
    pool = _pool_with_client(client)
    media = tmp_path / "replacement.png"
    media.write_text("x")

    await TelegramActionService(pool).edit_message_media(
        phone="+1", chat_id="@chat", message_id=7, file=str(media), text="**new**", parse_mode="md"
    )

    client.edit_message.assert_awaited_once_with("entity", 7, "**new**", file=str(media), parse_mode="md")


@pytest.mark.anyio
async def test_edit_message_media_plain_text_disables_parsing(tmp_path):
    client = _edit_media_client()
    pool = _pool_with_client(client)
    media = tmp_path / "replacement.png"
    media.write_text("x")

    await TelegramActionService(pool).edit_message_media(
        phone="+1", chat_id="@chat", message_id=7, file=str(media), text="literal **x**", parse_mode="plain"
    )

    client.edit_message.assert_awaited_once_with(
        "entity", 7, "literal **x**", file=str(media), parse_mode=None
    )


@pytest.mark.anyio
async def test_edit_message_media_default_parse_mode_keeps_telethon_default(tmp_path):
    client = _edit_media_client()
    pool = _pool_with_client(client)
    media = tmp_path / "replacement.png"
    media.write_text("x")

    await TelegramActionService(pool).edit_message_media(
        phone="+1", chat_id="@chat", message_id=7, file=str(media), text="plain words"
    )

    client.edit_message.assert_awaited_once_with("entity", 7, "plain words", file=str(media))


@pytest.mark.anyio
async def test_edit_message_media_rejects_unknown_parse_mode(tmp_path):
    client = _edit_media_client()
    pool = _pool_with_client(client)
    media = tmp_path / "replacement.png"
    media.write_text("x")

    with pytest.raises(ValueError, match="parse_mode"):
        await TelegramActionService(pool).edit_message_media(
            phone="+1", chat_id="@chat", message_id=7, file=str(media), text="new", parse_mode="rich"
        )

    client.edit_message.assert_not_awaited()


@pytest.mark.anyio
async def test_edit_message_media_requires_an_existing_local_file(tmp_path):
    client = _edit_media_client()
    pool = _pool_with_client(client)

    with pytest.raises(FileNotFoundError, match="replacement.png"):
        await TelegramActionService(pool).edit_message_media(
            phone="+1", chat_id="@chat", message_id=7, file=str(tmp_path / "replacement.png")
        )

    client.edit_message.assert_not_awaited()


@pytest.mark.anyio
async def test_edit_message_media_missing_message_raises(tmp_path):
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")

    async def _iter_messages(entity, ids):
        return
        yield

    client.iter_messages = MagicMock(return_value=_iter_messages("entity", 7))
    client.edit_message = AsyncMock()
    pool = _pool_with_client(client)
    media = tmp_path / "replacement.png"
    media.write_text("x")

    with pytest.raises(TelegramActionMessageNotFoundError):
        await TelegramActionService(pool).edit_message_media(
            phone="+1", chat_id="@chat", message_id=7, file=str(media)
        )

    client.edit_message.assert_not_awaited()


# --------------------------------------------------------------------------- #
# sent-messages registry (#1893)
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
async def test_send_message_records_a_registry_row(db):
    from telethon import types

    peer = types.PeerChannel(channel_id=555)
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value=peer)
    client.get_input_entity = AsyncMock(return_value=peer)
    client.send_message = AsyncMock(return_value=SimpleNamespace(id=777))
    pool = _pool_with_client(client)

    result = await TelegramActionService(pool, db=db).send_message(
        phone="+1", recipient="@chat", text="привет", source="dialogs_send", ref="run:42"
    )

    assert result.phone == "+1"
    rows = await db.execute_fetchall(
        "SELECT phone, chat_id, message_id, chat_type, recipient, text, source, ref"
        " FROM sent_messages"
    )
    assert [tuple(row) for row in rows] == [
        ("+1", -1000000000555, 777, "channel", "@chat", "привет", "dialogs_send", "run:42"),
    ]


@pytest.mark.anyio
async def test_send_message_dm_shape_records_null_chat(db):
    from telethon import types

    peer = types.PeerUser(user_id=888)
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value=peer)
    client.get_input_entity = AsyncMock(return_value=peer)
    client.send_message = AsyncMock(return_value=SimpleNamespace(id=9))
    pool = _pool_with_client(client)

    await TelegramActionService(pool, db=db).send_message(
        phone="+1", recipient="+888", text="hi", is_user=True, source="dm_draft"
    )

    rows = await db.execute_fetchall(
        "SELECT chat_id, chat_type, source FROM sent_messages"
    )
    assert [tuple(row) for row in rows] == [(None, "dm", "dm_draft")]


@pytest.mark.anyio
async def test_send_message_to_self_records_a_null_chat_row(db):
    """#1936: Saved Messages resolves to the id-less InputPeerSelf — a DM row
    with a NULL chat like any other private chat, not a failed registry write."""
    from telethon import types

    self_peer = types.InputPeerSelf()
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value=self_peer)
    client.get_input_entity = AsyncMock(return_value=self_peer)
    client.send_message = AsyncMock(return_value=SimpleNamespace(id=9))
    pool = _pool_with_client(client)

    await TelegramActionService(pool, db=db).send_message(
        phone="+1", recipient="me", text="note", source="dialogs_send"
    )

    rows = await db.execute_fetchall(
        "SELECT chat_id, chat_type, recipient FROM sent_messages"
    )
    assert [tuple(row) for row in rows] == [(None, "dm", "me")]


@pytest.mark.anyio
async def test_send_message_without_db_skips_registry_and_does_not_crash():
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value="entity")
    client.get_input_entity = AsyncMock(return_value="entity")
    client.send_message = AsyncMock(return_value=SimpleNamespace(id=7))
    pool = _pool_with_client(client)

    result = await TelegramActionService(pool).send_message(phone="+1", recipient="@u", text="hi")

    assert result.message_id == 7
    assert result.chat_id is None  # a plain send lands where it was addressed (#1946)


@pytest.mark.anyio
async def test_send_message_registry_failure_never_breaks_the_send():
    from telethon import types

    peer = types.PeerChannel(channel_id=555)
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value=peer)
    client.get_input_entity = AsyncMock(return_value=peer)
    client.send_message = AsyncMock(return_value=SimpleNamespace(id=777))

    class _BrokenDb:
        repos = SimpleNamespace(
            sent_messages=SimpleNamespace(record_many=AsyncMock(side_effect=RuntimeError("db down")))
        )

    pool = _pool_with_client(client)

    result = await TelegramActionService(pool, db=cast(Any, _BrokenDb())).send_message(
        phone="+1", recipient="@chat", text="hi", source="dialogs_send"
    )

    assert result.message_id == 777


@pytest.mark.anyio
async def test_forward_messages_records_one_row_per_forwarded_id(db):
    from telethon import types

    peer = types.PeerChannel(channel_id=556)
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value=peer)
    client.get_input_entity = AsyncMock(return_value=peer)
    client.forward_messages = AsyncMock(
        return_value=[SimpleNamespace(id=1), SimpleNamespace(id=2)]
    )
    pool = _pool_with_client(client)

    result = await TelegramActionService(pool, db=db).forward_messages(
        phone="+1", from_chat="@src", to_chat="@dst", message_ids=[10, 20], source="dialogs_forward"
    )

    assert result.message_ids == (1, 2)
    assert result.count == 2
    rows = await db.execute_fetchall(
        "SELECT phone, chat_id, message_id, chat_type, text, source FROM sent_messages ORDER BY message_id"
    )
    assert [tuple(row) for row in rows] == [
        ("+1", -1000000000556, 1, "channel", None, "dialogs_forward"),
        ("+1", -1000000000556, 2, "channel", None, "dialogs_forward"),
    ]


@pytest.mark.anyio
async def test_forward_messages_names_each_delivered_message_media_class(db):
    """#2470: the registry keeps the media class of each forwarded message,
    read off the message at the boundary — a mixed forward is one row per
    message, each what it is."""
    from telethon import types

    peer = types.PeerChannel(channel_id=558)
    stamp = datetime.now(timezone.utc)
    photo = types.MessageMediaPhoto(
        photo=types.Photo(id=1, access_hash=1, file_reference=b"", date=stamp, sizes=[], dc_id=1)
    )
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value=peer)
    client.get_input_entity = AsyncMock(return_value=peer)
    client.forward_messages = AsyncMock(
        return_value=[
            SimpleNamespace(id=1, media=photo),
            SimpleNamespace(id=2, media=None),
        ]
    )
    pool = _pool_with_client(client)

    await TelegramActionService(pool, db=db).forward_messages(
        phone="+1", from_chat="@src", to_chat="@dst", message_ids=[10, 20], source="dialogs_forward"
    )

    rows = await db.execute_fetchall(
        "SELECT message_id, media_type FROM sent_messages ORDER BY message_id"
    )
    assert [tuple(row) for row in rows] == [(1, "photo"), (2, None)]


@pytest.mark.anyio
async def test_forward_messages_counts_the_confirmed_messages():
    """#1974: `count` is what Telegram confirmed, as `message_ids` is — not what was asked for."""
    client = AsyncMock()
    client.forward_messages = AsyncMock(return_value=[SimpleNamespace(id=5)])

    result = await TelegramActionService(_pool_with_client(client)).forward_messages(
        phone="+1", from_chat="@src", to_chat="@dst", message_ids=[10, 20]
    )

    assert result.count == 1
    assert result.message_ids == (5,)


@pytest.mark.anyio
async def test_forward_messages_records_the_landing_peer_of_the_delivered_message(db):
    """#1946: the pipeline forward node hands a bare dialog id and skips the
    resolve — the store would class that id as a DM. The row follows the peer
    of the delivered message."""
    from telethon import types

    client = AsyncMock()
    client.forward_messages = AsyncMock(
        return_value=[SimpleNamespace(id=5, peer_id=types.PeerChannel(channel_id=557))]
    )
    pool = _pool_with_client(client)

    result = await TelegramActionService(pool, db=db).forward_messages(
        phone="+1", from_chat=111, to_chat=557, message_ids=[9],
        resolve_entities=False, source="pipeline_forward",
    )

    assert result.message_ids == (5,)
    rows = await db.execute_fetchall(
        "SELECT chat_id, message_id, chat_type, recipient FROM sent_messages"
    )
    assert [tuple(row) for row in rows] == [(-1000000000557, 5, "channel", "557")]


# --------------------------------------------------------------------------- #
# deletion journal for the deletions this process makes (#1950)
# --------------------------------------------------------------------------- #


def _client_deleting_in(entity):
    """A client deleting in ``entity`` — the conversation answers every id as
    its own (#2195)."""
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value=entity)
    client.get_input_entity = AsyncMock(return_value=entity)

    async def _iter_messages(conversation, ids=None, **_kwargs):
        for message_id in ids or ():
            yield SimpleNamespace(id=message_id, peer_id=conversation)

    client.iter_messages = _iter_messages
    client.delete_messages = AsyncMock()
    return client


def _client_deleting_self(ids, self_id=101):
    """A Saved Messages client: the guard judges the conversation by the
    account's own id, and the conversation holds exactly ``ids``."""
    from telethon import types

    self_peer = types.PeerUser(user_id=self_id)
    client = _client_with_messages(types.InputPeerSelf(), {value: self_peer for value in ids}.get)
    client.get_me = AsyncMock(return_value=SimpleNamespace(id=self_id))
    return client


@pytest.mark.anyio
async def test_delete_messages_in_saved_messages_journals_the_deletion(db):
    """Saved Messages reports a deletion only in the answer to the request — the
    gateway's update loop never sees it. The deleting process writes the row
    itself, in the shape ``messages wait`` reads for a registered send."""

    client = _client_deleting_self([9, 10])

    result = await TelegramActionService(_pool_with_client(client), db=db).delete_messages(
        phone="+1", chat_id="me", message_ids=[9, 10]
    )

    assert result.count == 2
    rows = await db.execute_fetchall(
        "SELECT phone, chat_id, message_id FROM observed_deletions ORDER BY message_id"
    )
    assert [tuple(row) for row in rows] == [("+1", None, 9), ("+1", None, 10)]
    found = await db.repos.observed_deletions.lookup_deletion(9, phone="+1")
    assert found is not None and found[:2] == ("+1", None)


@pytest.mark.anyio
async def test_delete_messages_in_a_channel_journals_the_marked_chat(db):
    """A channel deletion is also pushed as an update: both reports name one
    row, and the store's unique index keeps it single. The delete itself is
    channel-scoped (#2195): the guard does not verify channel ids, an id the
    channel no longer answers deletes as before."""
    from telethon import types

    channel = types.PeerChannel(channel_id=555)
    client = _client_with_messages(channel, {777: channel}.get)
    await TelegramActionService(_pool_with_client(client), db=db).delete_messages(
        phone="+1", chat_id="@chat", message_ids=[777, 888]
    )

    added_by_the_update = await db.repos.observed_deletions.record_many("+1", -1000000000555, [777])
    rows = await db.execute_fetchall("SELECT phone, chat_id, message_id FROM observed_deletions")
    assert added_by_the_update == 0
    assert [tuple(row) for row in rows] == [
        ("+1", -1000000000555, 777), ("+1", -1000000000555, 888)
    ]


@pytest.mark.anyio
async def test_a_failed_delete_journals_nothing(db):

    client = _client_deleting_self([9])
    client.delete_messages = AsyncMock(side_effect=RuntimeError("boom"))

    with pytest.raises(RuntimeError, match="boom"):
        await TelegramActionService(_pool_with_client(client), db=db).delete_messages(
            phone="+1", chat_id="me", message_ids=[9]
        )

    rows = await db.execute_fetchall("SELECT message_id FROM observed_deletions")
    assert rows == []


@pytest.mark.anyio
async def test_delete_messages_with_a_skipped_resolve_journals_nothing(db):
    """A skipped resolve may hand a bare dialog id, which the store would class
    as a DM (#1946) — no row beats a wrong row."""
    client = _client_deleting_in(None)
    client.get_entity = AsyncMock(side_effect=AssertionError("must not resolve"))
    client.get_input_entity = client.get_entity

    result = await TelegramActionService(_pool_with_client(client), db=db).delete_messages(
        phone="+1", chat_id=555, message_ids=[7], resolve_entity=False
    )

    assert result.count == 1
    client.delete_messages.assert_awaited_once_with(555, [7])
    rows = await db.execute_fetchall("SELECT message_id FROM observed_deletions")
    assert rows == []


@pytest.mark.anyio
async def test_delete_messages_with_a_skipped_resolve_is_not_verified(db):
    """(#2195) A caller that skips the resolve may hand a bare id that is an
    unmarked channel (#1946) — the guard judges only what it resolved and
    keeps the legacy behavior for the skipped path."""
    from telethon import types

    client = _client_with_messages(555, {7: types.PeerChannel(channel_id=555)}.get)

    result = await TelegramActionService(_pool_with_client(client), db=db).delete_messages(
        phone="+1", chat_id=555, message_ids=[7], resolve_entity=False
    )

    assert result.count == 1
    client.delete_messages.assert_awaited_once_with(555, [7])


def _client_with_messages(entity, peer_of_message):
    """A client whose conversation ``entity`` yields the messages ``peer_of_message``
    maps id → peer (``None`` names a message that is not in this conversation)."""
    client = AsyncMock()
    client.get_entity = AsyncMock(return_value=entity)
    client.get_input_entity = AsyncMock(return_value=entity)

    async def _iter(conversation, ids=None, **_kwargs):
        for message_id in ids or []:
            peer = peer_of_message(message_id)
            if peer is not None:
                yield SimpleNamespace(id=message_id, peer_id=peer)

    client.iter_messages = _iter
    client.delete_messages = AsyncMock()
    return client


@pytest.mark.anyio
async def test_delete_messages_refuses_a_message_of_another_conversation(db):
    """(#2195) A private-chat delete names no chat: Telegram takes the id from the
    message itself, so an id of another conversation of this account deletes that
    one. The command reads the messages first and refuses before anything is
    deleted — even when only one of the requested ids is foreign."""
    from telethon import types

    from tg_agent.services.telegram_actions import TelegramActionForeignMessageError

    mine, other = types.PeerUser(user_id=101), types.PeerUser(user_id=202)
    client = _client_with_messages(mine, {10: mine, 11: other, 12: other}.get)

    with pytest.raises(TelegramActionForeignMessageError) as refused:
        await TelegramActionService(_pool_with_client(client), db=db).delete_messages(
            phone="+1", chat_id="@a", message_ids=[10, 11, 12]
        )

    assert "11, 12" in str(refused.value) and "@a" in str(refused.value)
    client.delete_messages.assert_not_awaited()
    rows = await db.execute_fetchall("SELECT message_id FROM observed_deletions")
    assert rows == []


@pytest.mark.anyio
async def test_delete_messages_refuses_an_id_the_conversation_does_not_answer(db):
    """(#2195) Telethon's own read yields ``None`` for an id that belongs to
    another conversation and for a deleted one alike; a peer-less delete hits
    either blindly — an id the conversation does not vouch for is refused."""
    from telethon import types

    from tg_agent.services.telegram_actions import TelegramActionForeignMessageError

    mine = types.PeerUser(user_id=101)
    client = _client_with_messages(mine, {10: mine}.get)

    with pytest.raises(TelegramActionForeignMessageError) as refused:
        await TelegramActionService(_pool_with_client(client), db=db).delete_messages(
            phone="+1", chat_id="@a", message_ids=[10, 99]
        )

    assert "99" in str(refused.value)
    client.delete_messages.assert_not_awaited()


@pytest.mark.anyio
async def test_delete_messages_of_a_verified_conversation_still_deletes(db):
    """(#2195) A message the read places in this conversation is deleted as
    before — the guard adds the check, not a second path. A peer the transport
    does not describe is skipped, not judged foreign."""
    from telethon import types

    mine = types.PeerUser(user_id=101)
    client = _client_with_messages(mine, {10: mine, 11: object()}.get)

    result = await TelegramActionService(_pool_with_client(client), db=db).delete_messages(
        phone="+1", chat_id="@a", message_ids=[10, 11]
    )

    assert result.count == 2
    client.delete_messages.assert_awaited_once_with(mine, [10, 11])
    rows = await db.execute_fetchall("SELECT message_id FROM observed_deletions")
    assert [tuple(row) for row in rows] == [(10,), (11,)]


@pytest.mark.anyio
async def test_delete_messages_with_an_unjudgeable_conversation_still_deletes():
    """(#2195) Best effort like ``_marked_id``: a peer the transport does not
    describe is not judged — an id it does not answer deletes as before,
    Telegram decides. Only such a conversation takes the fallback; Saved
    Messages are judged by a request, and a request that failed is no verdict
    that the conversation cannot be judged (#2214)."""
    entity = object()
    client = _client_with_messages(entity, {10: object()}.get)

    result = await TelegramActionService(_pool_with_client(client)).delete_messages(
        phone="+1", chat_id="@a", message_ids=[10, 99]
    )

    assert result.count == 2
    client.delete_messages.assert_awaited_once_with(entity, [10, 99])


def _client_over_two_private_chats(profile_read):
    """A client over an account's two private conversations — Saved Messages,
    holding message 10, and another chat holding message 30 — whose profile is
    answered by ``profile_read``. A private-chat delete names no chat: Telegram
    takes the conversation from each id, so a foreign id removes that message
    where it lives (#2214). Answers the client and the account's live ids."""
    from telethon import types

    client = _client_with_messages(types.InputPeerSelf(), {10: types.PeerUser(user_id=101)}.get)
    live = {10, 30}
    client.delete_messages = AsyncMock(side_effect=lambda conversation, ids: live.difference_update(ids))
    client.get_me = profile_read
    return client, live


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("profile_read", "failure"),
    [
        pytest.param(AsyncMock(side_effect=asyncio.TimeoutError()), asyncio.TimeoutError, id="timeout"),
        pytest.param(AsyncMock(return_value=None), TelegramActionEntityResolutionError, id="unanswered"),
    ],
)
async def test_a_saved_messages_delete_keeps_foreign_messages_when_the_profile_read_fails(
    db, profile_read, failure
):
    """(#2214) Saved Messages are judged by one request — the account's own
    profile — and it can fail. A conversation that cannot be judged is one
    thing, a check that failed is another: left to the fallback, the peer-less
    delete took the foreign id where it lived and reported a deletion. The
    failure leaves as itself, before any message and before the journal."""
    client, live = _client_over_two_private_chats(profile_read)

    with pytest.raises(failure):
        await TelegramActionService(_pool_with_client(client), db=db).delete_messages(
            phone="+1", chat_id="me", message_ids=[30]
        )

    assert live == {10, 30}
    rows = await db.execute_fetchall("SELECT message_id FROM observed_deletions")
    assert rows == []


@pytest.mark.anyio
async def test_a_saved_messages_delete_refuses_a_foreign_message_once_the_profile_is_read(db):
    """(#2195) The profile's answer is what the read-back is judged by: Saved
    Messages do not answer the foreign id, and the whole command is refused
    before anything is deleted."""
    from tg_agent.services.telegram_actions import TelegramActionForeignMessageError

    client, live = _client_over_two_private_chats(AsyncMock(return_value=SimpleNamespace(id=101)))

    with pytest.raises(TelegramActionForeignMessageError):
        await TelegramActionService(_pool_with_client(client), db=db).delete_messages(
            phone="+1", chat_id="me", message_ids=[30]
        )

    assert live == {10, 30}
    rows = await db.execute_fetchall("SELECT message_id FROM observed_deletions")
    assert rows == []


@pytest.mark.anyio
async def test_delete_messages_journal_failure_never_breaks_the_delete():

    client = _client_deleting_self([9])

    class _BrokenDb:
        repos = SimpleNamespace(
            observed_deletions=SimpleNamespace(record_many=AsyncMock(side_effect=RuntimeError("db down")))
        )

    result = await TelegramActionService(
        _pool_with_client(client), db=cast(Any, _BrokenDb())
    ).delete_messages(phone="+1", chat_id="me", message_ids=[9])

    assert result.count == 1


# ---------------------------------------------------------------------------
# #2360 — `read_history` names the chat it read: the marked dialog id (it
# always answered it) with the type and title at hand — the account's dialog
# cache, no request; else the resolved peer's own class and name.
# ---------------------------------------------------------------------------

READ_MARKED_ID = -1001900000107
READ_PHONE = "+79000000001"


def _history_pool(client):
    """A pool double whose leased client resolves one peer and reports its marked id."""
    pool = _pool_with_client(client)
    pool.get_native_client_by_phone = AsyncMock(return_value=(client, READ_PHONE))
    pool.release_client = AsyncMock()
    pool._auth = SimpleNamespace(api_id=1, api_hash="hash")
    return pool


def _history_client(entity):
    client = AsyncMock()
    client.get_input_entity = AsyncMock(return_value=entity)
    client.get_peer_id = AsyncMock(return_value=READ_MARKED_ID)
    return client


async def _read_history(pool):
    with patch(
        "tg_agent.services.telegram_actions.read_dialog_history", AsyncMock(return_value=[])
    ):
        return await TelegramActionService(pool).read_history(
            phone=READ_PHONE, chat_id="@probe_room"
        )


@pytest.mark.anyio
async def test_read_history_names_the_chat_from_the_dialog_cache():
    """#2360: the dialog cache of the account that read — the list `dialogs list`
    prints, no request — names the chat: the type the sweep classified it as and
    its title, looked up by the marked id the read answers."""
    pool = _history_pool(_history_client(InputPeerChannel(1900000107, 7)))
    pool._get_cached_dialog = AsyncMock(
        return_value={"channel_id": 1900000107, "channel_type": "supergroup", "title": "Probe Room"}
    )

    result = await _read_history(pool)

    assert (result.dialog_id, result.dialog_type, result.dialog_title) == (
        READ_MARKED_ID, "supergroup", "Probe Room"
    )
    pool._get_cached_dialog.assert_awaited_once_with(READ_PHONE, READ_MARKED_ID)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("peer", "dialog_type"),
    [(-1001900000107, "channel"), (9000000042, "dm"), (-77, "group")],
    ids=["channel", "private-chat", "basic-group"],
)
async def test_read_history_names_the_chat_from_the_marked_id_alone(peer, dialog_type):
    """#2360: the type is read off the marked id the read answers — a peer
    standing in for a resolved one (a plain namespace in a CLI double) is cast
    nowhere — and a pool that does not expose the cache lookup (a double, an
    older build) is asked for nothing."""
    client = AsyncMock()
    client.get_input_entity = AsyncMock(return_value=SimpleNamespace(id=1))
    client.get_peer_id = AsyncMock(return_value=peer)
    pool = _history_pool(client)

    result = await _read_history(pool)

    assert (result.dialog_id, result.dialog_type, result.dialog_title) == (peer, dialog_type, None)
    pool._get_cached_dialog.assert_not_called()


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("entity", "peer", "dialog_type", "dialog_title"),
    [
        (
            Channel(
                id=1900000107, title="Probe Room", photo=ChatPhotoEmpty(),
                date=datetime(2025, 1, 1, tzinfo=timezone.utc),
            ),
            READ_MARKED_ID,
            "channel",
            "Probe Room",
        ),
        (InputPeerChannel(1900000107, 7), READ_MARKED_ID, "channel", None),
        (InputPeerUser(9000000042, 7), 9000000042, "dm", None),
    ],
    ids=["full-entity", "input-peer-channel", "input-peer-user"],
)
async def test_read_history_keeps_the_ids_class_and_the_peers_name_when_no_dialog_is_cached(
    entity, peer, dialog_type, dialog_title
):
    """#2360: a dialog the cache does not hold keeps the class the marked id names
    and the name the resolved entity carries — an input peer carries none."""
    client = _history_client(entity)
    client.get_peer_id = AsyncMock(return_value=peer)
    pool = _history_pool(client)
    pool._get_cached_dialog = AsyncMock(return_value=None)

    result = await _read_history(pool)

    assert (result.dialog_type, result.dialog_title) == (dialog_type, dialog_title)


@pytest.mark.anyio
async def test_read_history_keeps_the_resolved_chat_where_the_cache_holds_another_peer_family():
    """#2360 review: the cache lookup strips the marker, so the account's DM under
    1900000107 answered for the channel ``-1001900000107`` — a well-shaped row named
    that read a private chat. A row of another peer family is not the chat read: the
    class the marked id names and the resolved peer's own name stand."""
    pool = _history_pool(
        _history_client(
            Channel(
                id=1900000107, title="Probe Room", photo=ChatPhotoEmpty(),
                date=datetime(2025, 1, 1, tzinfo=timezone.utc),
            )
        )
    )
    pool._get_cached_dialog = cached_dialog_lookup(
        READ_PHONE, {"channel_id": 1900000107, "channel_type": "dm", "title": "Ann"}
    )

    result = await _read_history(pool)

    assert (result.dialog_id, result.dialog_type, result.dialog_title) == (
        READ_MARKED_ID, "channel", "Probe Room"
    )
