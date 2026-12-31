"""Agent tools for Dialogs, topics, and channel creation."""

from __future__ import annotations

import logging
from typing import Annotated

from claude_agent_sdk import tool
from mcp.types import ToolAnnotations

from tg_agent.agent.tools._categories import ToolCategory, ToolMeta
from tg_agent.agent.tools._registry import (
    ToolInputError,
    _text_response,
    arg_str,
    find_dialogs_by_exact_title,
    format_dialog_title_candidates,
    get_tool_context,
    normalize_phone,
    require_confirmation,
)
from tg_agent.agent.tools._telegram_runtime import prepare_telegram_tool
from tg_agent.agent.tools.messaging_write import _coerce_exact_int
from tg_agent.parsers import bare_channel_id, marked_channel_id, normalize_identifier
from tg_agent.services.join_watch import DEFAULT_WATCH_SEC
from tg_agent.services.telegram_actions import (
    JoinLimitExceededError,
    TelegramActionClientUnavailableError,
    TelegramActionService,
    press_journal_note,
)
from tg_agent.telegram.dialog_removal import DONE, DialogRemoval

logger = logging.getLogger(__name__)

_TYPE_ALIASES: dict[str, set[str]] = {
    "channels": {"channel"},
    "groups": {"group", "supergroup", "gigagroup", "forum", "monoforum"},
    "chats": {"dm", "bot", "saved"},
}


def _resolve_tool_dialog_types(ids: list[int], my_dialogs: list[dict]) -> list[tuple[int, str]]:
    """Pair each dialog id with its cached ``channel_type`` (#2336).

    ``dialog_cache`` stores bare-positive ids while callers may pass Telegram's
    marked ``-100…`` form. Unknown ids fall back to ``"channel"`` → ``PeerChannel``
    (never a guessed ``"dm"`` — #842 review).

    An unmarked ``-<n>`` is a basic group's id. A channel/supergroup the cache
    keeps under the same bare number is another peer, and that fallback would
    hand the pool this very channel — such a list is refused whole, before the
    service is asked (2382 review).
    """
    by_bare = {bare_channel_id(d["channel_id"]): d for d in my_dialogs}
    resolved: list[tuple[int, str]] = []
    for cid in ids:
        bare = bare_channel_id(cid)
        cached = by_bare.get(bare)
        ctype = cached["channel_type"] if cached else None
        over_a_channel = (
            cached is not None
            and cid < 0
            and bare == abs(cid)
            and ctype not in ("dm", "bot", "saved", "group")
            and cached["channel_id"] != cid
        )
        if over_a_channel:
            # An unmarked ``-<n>`` over a channel-like row the bare key alone
            # reached — a row kept under the very id typed is the peer the
            # caller names: the fallback below would address that channel.
            raise ToolInputError(
                f"{cid}: id базовой группы, но под этим номером в диалогах аккаунта стоит "
                f"{ctype} — id неоднозначен, ничего не отправлено. "
                f"Назовите канал голым id {bare} или помеченным: {marked_channel_id(bare)}."
            )
        # A negative id whose bare number carries a different peer family is a
        # miss (#2336, #2391 review): the row is not the peer it names.
        if ctype is None or (
            cid < 0 and (ctype in ("dm", "bot", "saved") or (bare != abs(cid) and ctype == "group"))
        ):
            ctype = "channel"
        resolved.append((cid, ctype))
    return resolved


def _not_done_lines(result, verb: str) -> str:
    """A line per dialog a leave/delete did not do, in its own word (#2337).

    A request the local gate held back is a deferral with its deadline — not a
    failure to retry at once — and a chat the account is not in, or an id that
    names nothing, is a miss with nothing to retry: the agent reads what became
    of each dialog instead of a bare count. The words are the CLI table's.
    """
    outcomes = getattr(result, "outcomes", None)
    if not isinstance(outcomes, dict):
        return ""
    lines = [
        f"\n{channel_id}: {removal.line(verb)}"
        for channel_id, removal in outcomes.items()
        if isinstance(removal, DialogRemoval) and removal.status != DONE
    ]
    return "".join(lines)


# Permission metadata for this module's tools (#245). Single source of
# truth: permissions.py derives TOOL_CATEGORIES / MODULE_GROUPS /
# PHONE_BINDED_TOOLS from these declarations; invariants in
# tests/test_tool_permissions_autoderive.py keep them in sync with the
# @tool() definitions.
TOOL_GROUPS: list[tuple[str, dict[str, ToolMeta]]] = [
    ("Диалоги", {
        "search_dialogs": ToolMeta(ToolCategory.READ, phone_bound=True, flood_category="history"),
        "refresh_dialogs": ToolMeta(ToolCategory.WRITE, phone_bound=True),
        "leave_dialogs": ToolMeta(ToolCategory.DELETE, phone_bound=True, flood_category="channel_lifecycle"),
        "delete_dialogs": ToolMeta(ToolCategory.DELETE, phone_bound=True, flood_category="channel_lifecycle"),
        "join_channel": ToolMeta(ToolCategory.WRITE, phone_bound=True, flood_category="channel_lifecycle"),
        "join_chat": ToolMeta(ToolCategory.WRITE, phone_bound=True, flood_category="channel_lifecycle"),
        "subscribe_channel": ToolMeta(ToolCategory.WRITE, phone_bound=True, flood_category="channel_lifecycle"),
        "press_callback_button": ToolMeta(ToolCategory.WRITE, phone_bound=True, flood_category="send"),
        "create_telegram_channel": ToolMeta(ToolCategory.WRITE, phone_bound=True, flood_category="channel_lifecycle"),
        "get_forum_topics": ToolMeta(ToolCategory.READ),
        "clear_dialog_cache": ToolMeta(ToolCategory.WRITE, phone_bound=True),
        "get_cache_status": ToolMeta(ToolCategory.READ),
        "resolve_entity": ToolMeta(ToolCategory.READ, phone_bound=True),
    }),
]

def register(db, client_pool, embedding_service, **kwargs):
    ctx = get_tool_context(kwargs, db=db, client_pool=client_pool, embedding_service=embedding_service)
    tools = []

    @tool(
        "search_dialogs",
        "Search your Telegram account dialogs — channels, groups, private chats, bots, saved messages. "
        "This does NOT search message content (use search_messages for that). "
        "Params: search — find by @username, t.me/username, https://t.me/username, numeric ID, "
        "or title substring (case-insensitive); matches username field exactly or title as substring; "
        "type — filter: 'channels' (channel), 'groups' (group/supergroup/gigagroup/forum/monoforum), "
        "'chats' (dm/bot/saved), or exact type like 'supergroup', 'dm', 'bot'; "
        "limit — cap results (default: all).",
        {
            "phone": Annotated[str, "Номер телефона аккаунта (например +79001234567)"],
            "search": Annotated[str, "Поиск по @username, t.me ссылке, числовому ID или подстроке названия"],
            "type": Annotated[str, "Фильтр по типу: channels, groups, chats или точный тип (supergroup, dm, bot)"],
            "limit": Annotated[int, "Максимальное количество результатов"],
        },
    )
    async def search_dialogs(args):
        pool_gate = ctx.require_pool("Поиск диалогов")
        if pool_gate:
            return pool_gate
        phone, err = await ctx.resolve_live_read_phone(args.get("phone", ""), tool_name="search_dialogs")
        if err:
            return err
        perm_gate = await ctx.require_phone_permission(phone, "search_dialogs")
        if perm_gate:
            return perm_gate
        try:
            from tg_agent.services.channel_service import ChannelService

            svc = ChannelService(db, client_pool, None)
            dialogs = await svc.get_my_dialogs(phone)
            total = len(dialogs)
            type_filter = (args.get("type") or "").strip().lower()
            if type_filter:
                allowed = _TYPE_ALIASES.get(type_filter, {type_filter})
                dialogs = [d for d in dialogs if (d.get("channel_type") or "") in allowed]
            raw_query = (args.get("search") or "").strip()
            search_query = raw_query.lower()  # kept for error message display
            if raw_query:
                clean, kind = normalize_identifier(raw_query)
                if kind == "username":
                    dialogs = [
                        d for d in dialogs
                        if clean == (d.get("username") or "").lower()
                        or clean in (d.get("title") or "").lower()
                    ]
                elif kind == "numeric_id":
                    # channel_id stores Telethon entity.id (bare positive int).
                    # Users may provide Bot API format (-1001234567890) where -100 is a prefix.
                    bare_id = clean[4:] if clean.startswith("-100") else clean.lstrip("-")
                    dialogs = [
                        d for d in dialogs
                        if str(d.get("channel_id", "")) == bare_id
                        or clean in (d.get("title") or "").lower()
                    ]
                else:
                    dialogs = [
                        d for d in dialogs
                        if clean in (d.get("title") or "").lower()
                        or clean in (d.get("username") or "").lower()
                    ]
                logger.info(
                    "search_dialogs: phone=%s query=%r kind=%s total=%d matched=%d",
                    phone,
                    raw_query,
                    kind,
                    total,
                    len(dialogs),
                )
            limit = args.get("limit")
            if limit is not None:
                try:
                    limit = max(1, int(limit))
                    dialogs = dialogs[:limit]
                except (TypeError, ValueError):
                    pass
            if not dialogs:
                if total == 0:
                    return _text_response(f"Диалоги для {phone} не найдены.")
                parts = []
                if type_filter:
                    parts.append(f"тип: {type_filter}")
                if search_query:
                    parts.append(f"поиск: '{search_query}'")
                filters_desc = ", ".join(parts)
                return _text_response(
                    f"Нет диалогов по запросу ({filters_desc}). "
                    f"Всего диалогов для {phone}: {total}."
                )
            lines = [f"Диалоги ({len(dialogs)}):"]
            if any(d.get("_degraded") for d in dialogs):
                lines.append(
                    "Источник: stale dialog_cache (degraded); live refresh не удался или аккаунт во flood-wait."
                )
            elif ctx.runtime_context is not None and ctx.runtime_context.runtime_kind == "snapshot":
                lines.append(
                    "Источник: worker snapshot / cached dialog_cache; live Telegram API не вызывался."
                )
            for d in dialogs:
                title = d.get("title", "?")
                did = d.get("channel_id", "?")
                dtype = d.get("channel_type", "?")
                lines.append(f"- id={did}, type={dtype}: {title}")
            return _text_response("\n".join(lines))
        except Exception as e:
            return _text_response(f"Ошибка получения диалогов: {e}")

    tools.append(search_dialogs)

    @tool(
        "refresh_dialogs",
        "Refresh cached dialog list for an account from Telegram. "
        "Use when messaging tools fail to resolve a numeric chat_id.",
        {"phone": Annotated[str, "Номер телефона аккаунта (например +79001234567)"]},
    )
    async def refresh_dialogs(args):
        live_gate = ctx.require_live_runtime("Обновление диалогов", tool_name="refresh_dialogs")
        if live_gate:
            return live_gate
        phone, err = await ctx.resolve_phone(args.get("phone", ""))
        if err:
            return err
        perm_gate = await ctx.require_phone_permission(phone,"refresh_dialogs")
        if perm_gate:
            return perm_gate
        try:
            from tg_agent.services.channel_service import ChannelService

            svc = ChannelService(db, client_pool, None)
            dialogs = await svc.get_my_dialogs(phone, refresh=True)
            if any(d.get("_degraded") for d in dialogs):
                return _text_response(
                    f"Live refresh не удался; показан stale dialog_cache: {len(dialogs)} шт."
                )
            return _text_response(f"Диалоги обновлены: {len(dialogs)} шт.")
        except Exception as e:
            return _text_response(f"Ошибка обновления диалогов: {e}")

    tools.append(refresh_dialogs)

    @tool(
        "leave_dialogs",
        "⚠️ DANGEROUS: Leave (unsubscribe from) Telegram channels/groups. "
        "dialog_ids = comma-separated Telegram chat IDs (get from search_dialogs). "
        "Always ask user for confirmation first.",
        {
            "phone": Annotated[str, "Номер телефона аккаунта (например +79001234567)"],
            "dialog_ids": Annotated[str, "Telegram ID диалогов через запятую"],
            "confirm": Annotated[bool, "Установите true для подтверждения действия"],
        },
        annotations=ToolAnnotations(destructiveHint=True),
    )
    async def leave_dialogs(args):
        live_gate = ctx.require_live_runtime("Выход из диалогов", tool_name="leave_dialogs")
        if live_gate:
            return live_gate
        phone, err = await ctx.resolve_phone(args.get("phone", ""))
        if err:
            return err
        dialog_ids_str = args.get("dialog_ids", "")
        if not dialog_ids_str:
            return _text_response("Ошибка: dialog_ids обязателен.")
        perm_gate = await ctx.require_phone_permission(phone,"leave_dialogs")
        if perm_gate:
            return perm_gate
        gate = require_confirmation(
            f"выйдет из {len(dialog_ids_str.split(','))} диалогов на аккаунте {phone}", args
        )
        if gate:
            return gate
        try:
            ids = [int(x.strip()) for x in dialog_ids_str.split(",") if x.strip()]
            # Resolve per-dialog channel_type so leave_channels routes DMs/bots/
            # legacy-groups to the right Peer instead of defaulting to PeerChannel
            # (audit #837/7). Mirrors the CLI leave path (cli/commands/dialogs.py).
            from tg_agent.services.channel_service import ChannelService

            my_dialogs = await ChannelService(db, client_pool, None).get_my_dialogs(phone)
            dialog_ids = _resolve_tool_dialog_types(ids, my_dialogs)
            result = await TelegramActionService(client_pool).leave_dialogs(
                phone=phone,
                dialogs=dialog_ids,
            )
            return _text_response(
                f"Выход завершён: {result.success_count}/{len(result.results)} диалогов покинуты."
                + _not_done_lines(result, "left")
            )
        except Exception as e:
            return _text_response(f"Ошибка выхода из диалогов: {e}")

    tools.append(leave_dialogs)

    @tool(
        "delete_dialogs",
        "⚠️ DANGEROUS & IRREVERSIBLE: Permanently DELETE Telegram channels/groups you own "
        "(DeleteChannel/DeleteChat), not just leave them. dialog_ids = comma-separated Telegram "
        "chat IDs (get from search_dialogs). Only the creator can delete; this destroys the "
        "entity for all members. Always ask user for confirmation first.",
        {
            "phone": Annotated[str, "Номер телефона аккаунта (например +79001234567)"],
            "dialog_ids": Annotated[str, "Telegram ID диалогов через запятую"],
            "confirm": Annotated[bool, "Установите true для подтверждения действия"],
        },
        annotations=ToolAnnotations(destructiveHint=True),
    )
    async def delete_dialogs(args):
        live_gate = ctx.require_live_runtime("Удаление диалогов", tool_name="delete_dialogs")
        if live_gate:
            return live_gate
        phone, err = await ctx.resolve_phone(args.get("phone", ""))
        if err:
            return err
        dialog_ids_str = args.get("dialog_ids", "")
        if not dialog_ids_str:
            return _text_response("Ошибка: dialog_ids обязателен.")
        perm_gate = await ctx.require_phone_permission(phone, "delete_dialogs")
        if perm_gate:
            return perm_gate
        gate = require_confirmation(
            f"НАВСЕГДА удалит {len(dialog_ids_str.split(','))} диалогов на аккаунте {phone}", args
        )
        if gate:
            return gate
        try:
            ids = [int(x.strip()) for x in dialog_ids_str.split(",") if x.strip()]
            # Resolve per-dialog channel_type so delete_dialogs picks the right TL request
            # (DeleteChannel/DeleteChat/delete_dialog). Unknown ids fall back to "channel"
            # → PeerChannel, mirroring the leave path (audit #837/7).
            from tg_agent.services.channel_service import ChannelService

            my_dialogs = await ChannelService(db, client_pool, None).get_my_dialogs(phone)
            dialog_ids = _resolve_tool_dialog_types(ids, my_dialogs)
            result = await TelegramActionService(client_pool).delete_dialogs(
                phone=phone,
                dialogs=dialog_ids,
            )
            return _text_response(
                f"Удаление завершено: {result.success_count}/{len(result.results)} диалогов удалены."
                + _not_done_lines(result, "deleted")
            )
        except Exception as e:
            return _text_response(f"Ошибка удаления диалогов: {e}")

    tools.append(delete_dialogs)

    join_channel_schema = {
        "phone": Annotated[str, "Номер телефона аккаунта (например +79001234567)"],
        "target": Annotated[str, "Канал/группа: @username, t.me ссылка или invite link"],
        "confirm": Annotated[bool, "Установите true для подтверждения действия"],
    }

    async def _join_channel_execute(args, phone: str):
        try:
            target = arg_str(args, "target", required=True)
        except ToolInputError:
            return _text_response("Ошибка: target обязателен.")
        gate = require_confirmation(f"подпишет аккаунт {phone} на {target}", args)
        if gate:
            return gate
        try:
            # The join funnel with its limit, journal and watch (#2154, #2187) — for the
            # tool as for the CLI; the window subscribes before the request leaves (#2188).
            result = await TelegramActionService(client_pool, db).join_dialog(
                phone=phone,
                target=target,
                watch_sec=DEFAULT_WATCH_SEC,
            )
            mode = "по invite-ссылке" if result.via_invite else "по публичному идентификатору"
            # The line stays true to Telegram; what the join's record could not keep
            # follows it (#2173) — an error here reads as a join to send again.
            notes = "".join(f"\n⚠️ {note}" for note in result.notes())
            if result.status == "requested":
                return _text_response(
                    f"Аккаунт {result.phone} подал заявку на вступление в {result.target} ({mode}) — "
                    f"ждёт одобрения администратора, это ещё не вступление.{notes}"
                )
            verdict = ""
            if result.watch is not None:
                verdict = f"\nВердикт: {result.watch.line}"
                verdict += "".join(f"\n⚠️ {problem}" for problem in result.watch.problems)
                if result.pressed_text is not None:
                    verdict += f"\nНажато автоматически: {result.pressed_text!r}."
            # What the press did or could not is on the notes above (#2297): a press
            # that did not happen, and a press whose record was not kept.
            if result.watch_error is not None:
                verdict += f"\n⚠️ Окно слежения после вступления не удалось: {result.watch_error}."
            return _text_response(
                f"Аккаунт {result.phone} подписан/вступил в {result.target} ({mode}).{notes}{verdict}"
            )
        except JoinLimitExceededError as e:
            return _text_response(f"Лимит вступлений: {e}\nОбход — только решением владельца: dialogs join --force.")
        except TelegramActionClientUnavailableError:
            return _text_response(f"Клиент для {phone} не найден или flood-wait активен.")
        except Exception as e:
            return _text_response(f"Ошибка подписки/вступления: {e}")

    @tool(
        "join_channel",
        "Join/subscribe to a Telegram channel or group from a connected account. "
        "Synonyms: subscribe_channel, join_chat, подписаться на канал, вступить в группу/чат. "
        "target accepts @username, t.me link, https://t.me link, private invite link, or tg://join link. "
        "Ask user for confirmation first. The call then holds for an anti-bot watch of up to 50 s "
        "and ends with a 'Вердикт:' line (clean / challenge / restricted / kicked) — pass it to the user. "
        "A challenge's check button (an inline callback button that reads like one) is pressed from "
        "the account a few seconds after the challenge; the answer says what was pressed, or why "
        "nothing was. When nothing was pressed, tell the user the check still needs a human; when it "
        "was, `dialogs join-status --refresh` confirms whether the chat lifted the check.",
        join_channel_schema,
    )
    async def join_channel(args):
        phone, err = await prepare_telegram_tool(
            ctx,
            args,
            tool_name="join_channel",
            action="Подписка/вступление в Telegram-канал",
        )
        if err:
            return err
        return await _join_channel_execute(args, phone)

    tools.append(join_channel)

    @tool(
        "join_chat",
        "Alias for join_channel. Join a Telegram group/chat/channel from a connected account. "
        "Use this when the user asks to вступить в группу, войти в чат, join group, or join chat. "
        "target accepts @username, t.me link, private invite link, or tg://join link. "
        "Ask user for confirmation first.",
        join_channel_schema,
    )
    async def join_chat(args):
        phone, err = await prepare_telegram_tool(
            ctx,
            args,
            tool_name="join_chat",
            action="Вступление в Telegram-группу/чат",
        )
        if err:
            return err
        return await _join_channel_execute(args, phone)

    tools.append(join_chat)

    @tool(
        "subscribe_channel",
        "Alias for join_channel. Subscribe to a Telegram channel or group from a connected account. "
        "Use this when the user asks to подписаться на канал, subscribe to channel, or follow a Telegram channel. "
        "target accepts @username, t.me link, private invite link, or tg://join link. "
        "Ask user for confirmation first.",
        join_channel_schema,
    )
    async def subscribe_channel(args):
        phone, err = await prepare_telegram_tool(
            ctx,
            args,
            tool_name="subscribe_channel",
            action="Подписка на Telegram-канал",
        )
        if err:
            return err
        return await _join_channel_execute(args, phone)

    tools.append(subscribe_channel)

    @tool(
        "press_callback_button",
        "Press an inline callback button of a Telegram message from a connected account — an "
        "anti-bot's check button by default. Use it for a challenge that is still waiting: the "
        "join's automatic press missed its label, or the join happened without it. With no text "
        "the press matches the built-in check words plus what this account pressed in this chat "
        "before; text is a case-insensitive substring of the intended button's label and matches "
        "by itself alone. Only inline callback buttons are pressed — never a URL button or a reply "
        "keyboard. chat_id accepts @username, t.me link, or numeric ID. Ask user for confirmation "
        "first. The answer names the pressed button, or the offered buttons when none matched — "
        "then ask the user which one is the check and call again with its text. "
        "`dialogs join-status --refresh` confirms whether the chat lifted the check.",
        {
            "phone": Annotated[str, "Номер телефона аккаунта (например +79001234567)"],
            "chat_id": Annotated[str, "ID чата (@username, t.me ссылка, числовый ID)"],
            "message_id": Annotated[int, "ID сообщения с кнопкой в Telegram"],
            "text": Annotated[
                str | None,
                "Подстрока (без учёта регистра) текста кнопки; не задано — кнопка антибота "
                "распознаётся сама (встроенные слова плюс метки, нажатые в этом чате раньше)",
            ],
            "confirm": Annotated[bool, "Установите true для подтверждения действия"],
        },
    )
    async def press_callback_button(args):
        phone, err = await prepare_telegram_tool(
            ctx,
            args,
            tool_name="press_callback_button",
            action="Нажатие кнопки",
        )
        if err:
            return err
        try:
            chat_id = arg_str(args, "chat_id", required=True)
        except ToolInputError as exc:
            return exc.to_response()
        # A fractional id is refused, never truncated onto another message's button.
        message_id = _coerce_exact_int(args.get("message_id"))
        if message_id is None:
            return _text_response("Ошибка: message_id обязателен и должен быть целым числом.")
        text = arg_str(args, "text") or None
        # `dialogs press` asks unless `--yes`: a press goes out in the account's name.
        gate = require_confirmation(
            f"нажмёт кнопку, содержащую {text!r}, на сообщении #{message_id} в чате {chat_id}"
            if text
            else f"нажмёт кнопку антибота на сообщении #{message_id} в чате {chat_id} (распознаётся сама)",
            args,
        )
        if gate:
            return gate
        try:
            # The store is the press's own too, as for `dialogs press` (#2297): the labels the
            # chat was pressed with before are read from it, and a press of a waiting
            # challenge is journaled.
            result = await TelegramActionService(client_pool, db=db).press_callback_button(
                phone=phone,
                chat_id=chat_id,
                message_id=message_id,
                text=text,
                native=True,
            )
        except TelegramActionClientUnavailableError:
            return _text_response(f"Клиент для {phone} не найден или flood-wait активен.")
        except Exception as e:
            return _text_response(f"Ошибка нажатия кнопки: {e}")
        if result.error is not None:
            return _text_response(f"Кнопка не нажата: {result.error}")
        answer = (
            f"Нажата кнопка {result.pressed_text!r} на сообщении #{message_id} "
            f"в чате {chat_id} (аккаунт {result.phone})."
        )
        # The press went out — its line stays — and the record it could not keep is named
        # (#2173): never a press to make again.
        if result.journal_error is not None:
            answer += f"\n⚠️ {press_journal_note(result.journal_error)}"
        return _text_response(answer)

    tools.append(press_callback_button)

    @tool(
        "create_telegram_channel",
        "⚠️ Create a new Telegram channel via a connected account. "
        "Ask user for confirmation first.",
        {
            "phone": Annotated[str, "Номер телефона аккаунта (например +79001234567)"],
            "title": Annotated[str, "Название канала"],
            "about": Annotated[str, "Описание канала"],
            "username": Annotated[str, "Username канала (без @)"],
            "confirm": Annotated[bool, "Установите true для подтверждения действия"],
        },
    )
    async def create_telegram_channel(args):
        live_gate = ctx.require_live_runtime("Создание канала", tool_name="create_telegram_channel")
        if live_gate:
            return live_gate
        phone, err = await ctx.resolve_phone(args.get("phone", ""))
        if err:
            return err
        title = args.get("title", "")
        if not title:
            return _text_response("Ошибка: title обязателен.")
        perm_gate = await ctx.require_phone_permission(phone,"create_telegram_channel")
        if perm_gate:
            return perm_gate
        gate = require_confirmation(f"создаст новый Telegram-канал '{title}'", args)
        if gate:
            return gate
        try:
            about = args.get("about", "")
            username = args.get("username", "")
            result = await TelegramActionService(client_pool).create_channel(
                phone=phone,
                title=title,
                about=about,
                username=username,
            )
            username_note = ""
            if username:
                if result.channel_username == username:
                    username_note = f"\n- Username: @{username}"
                elif result.username_error:
                    username_note = f"\n- Username: не удалось установить ({result.username_error})"
            return _text_response(
                f"Канал создан!\n- ID: {result.channel_id}\n- Title: {title}{username_note}"
            )
        except TelegramActionClientUnavailableError:
            return _text_response(f"Клиент для {phone} не найден или flood-wait активен.")
        except Exception as e:
            return _text_response(f"Ошибка создания канала: {e}")

    tools.append(create_telegram_channel)

    @tool(
        "get_forum_topics",
        "Get forum topics for a supergroup with topics enabled. "
        "channel_id = Telegram numeric ID (from list_channels or search_dialogs).",
        {"channel_id": Annotated[int, "Числовой Telegram ID канала"]},
    )
    async def get_forum_topics(args):
        channel_id = args.get("channel_id")
        if channel_id is None:
            return _text_response("Ошибка: channel_id обязателен.")
        try:
            topics = await db.get_forum_topics(int(channel_id))
            if not topics:
                return _text_response(f"Топики для канала {channel_id} не найдены.")
            lines = [f"Топики канала {channel_id} ({len(topics)}):"]
            for t in topics:
                lines.append(f"- id={t['id']}: {t['title']}")
            return _text_response("\n".join(lines))
        except Exception as e:
            return _text_response(f"Ошибка получения топиков: {e}")

    tools.append(get_forum_topics)

    @tool(
        "clear_dialog_cache",
        "⚠️ Clear cached dialog list for an account. Ask user for confirmation first.",
        {
            "phone": Annotated[str, "Номер телефона аккаунта (например +79001234567)"],
            "confirm": Annotated[bool, "Установите true для подтверждения действия"],
        },
    )
    async def clear_dialog_cache(args):
        phone = normalize_phone(args.get("phone", ""))
        if phone:
            perm_gate = await ctx.require_phone_permission(phone,"clear_dialog_cache")
            if perm_gate:
                return perm_gate
        else:
            from tg_agent.agent.tools.permissions import TOOL_PERMISSIONS_SETTING

            if await db.get_setting(TOOL_PERMISSIONS_SETTING):
                return _text_response(
                    "❌ Укажите phone для clear_dialog_cache: глобальная очистка кеша недоступна, "
                    "когда настроен ACL инструментов агента."
                )
        gate = require_confirmation(
            f"очистит кеш диалогов{' для ' + phone if phone else ' для всех аккаунтов'}", args
        )
        if gate:
            return gate
        try:
            if phone:
                if client_pool is not None:
                    client_pool.invalidate_dialogs_cache(phone)
                await db.repos.dialog_cache.clear_dialogs(phone)
            else:
                if client_pool is not None:
                    client_pool.invalidate_dialogs_cache()
                await db.repos.dialog_cache.clear_all_dialogs()
            return _text_response("Кеш диалогов очищен.")
        except Exception as e:
            return _text_response(f"Ошибка очистки кеша: {e}")

    tools.append(clear_dialog_cache)

    @tool("get_cache_status", "Show dialog cache status: DB entries and age per account", {})
    async def get_cache_status(args):
        try:
            phones = await db.repos.dialog_cache.get_all_phones()
            if not phones:
                return _text_response("Кеш диалогов пуст.")
            lines = ["Статус кеша диалогов:"]
            for ph in sorted(phones):
                count = await db.repos.dialog_cache.count_dialogs(ph)
                cached_at = await db.repos.dialog_cache.get_cached_at(ph)
                cached_at_str = cached_at.strftime("%Y-%m-%d %H:%M:%S UTC") if cached_at else "—"
                lines.append(f"- {ph}: {count} записей, обновлён {cached_at_str}")
            return _text_response("\n".join(lines))
        except Exception as e:
            return _text_response(f"Ошибка получения статуса кеша: {e}")

    tools.append(get_cache_status)

    @tool(
        "resolve_entity",
        "Resolve any Telegram entity by @username, t.me/ link, or numeric ID via live Telegram API. "
        "Returns type (dm/bot/channel/group/supergroup), id, title, and username. "
        "Use when you need to identify what @username is (user, bot, channel, group) "
        "or when search_dialogs cannot find a dialog by username. "
        "Does NOT require the entity to be in your dialogs. "
        "Params: identifier — @username, t.me/username, or numeric ID; phone — preferred account (optional).",
        {
            "identifier": Annotated[str, "Идентификатор (@username, t.me ссылка или числовой ID)"],
            "phone": Annotated[str, "Номер телефона аккаунта (например +79001234567)"],
        },
    )
    async def resolve_entity(args):
        live_gate = ctx.require_live_runtime("Resolve entity", tool_name="resolve_entity")
        if live_gate:
            return live_gate
        identifier = (args.get("identifier") or "").strip()
        if not identifier:
            return _text_response("Ошибка: identifier обязателен.")
        phone, err = await ctx.resolve_live_read_phone(args.get("phone", ""), tool_name="resolve_entity")
        if err:
            return err
        perm_gate = await ctx.require_phone_permission(phone,"resolve_entity")
        if perm_gate:
            return perm_gate
        try:
            entity = await client_pool.resolve_any_entity(identifier, phone=phone)
            if not entity:
                matches = await find_dialogs_by_exact_title(
                    db,
                    client_pool,
                    phone,
                    identifier,
                    allow_refresh=True,
                )
                if len(matches) > 1:
                    return format_dialog_title_candidates(identifier, matches)
                if len(matches) == 1:
                    dialog = matches[0]
                    lines = [
                        f"Найдено по названию: {dialog.get('title', identifier)}",
                        f"- Тип: {dialog.get('channel_type', '?')}",
                        f"- ID: {dialog.get('channel_id', '?')}",
                    ]
                    if dialog.get("username"):
                        lines.append(f"- Username: @{dialog['username']}")
                    return _text_response("\n".join(lines))
                if identifier.lstrip("-").isdigit():
                    return _text_response(
                        f"Сущность '{identifier}' не найдена ни как Telegram ID, "
                        f"ни как название диалога для {phone}."
                    )
                return _text_response(f"Сущность '{identifier}' не найдена в Telegram.")
            lines = [
                f"Найдено: {entity['title']}",
                f"- Тип: {entity['channel_type']}",
                f"- ID: {entity['channel_id']}",
            ]
            if entity.get("username"):
                lines.append(f"- Username: @{entity['username']}")
            return _text_response("\n".join(lines))
        except RuntimeError as e:
            if "no_client" in str(e):
                return _text_response("Нет доступных Telegram-аккаунтов.")
            return _text_response(
                f"Ошибка runtime при resolve_entity: {e}. "
                "Это не означает, что аккаунт отключён или чат не существует."
            )
        except Exception as e:
            return _text_response(f"Ошибка resolve: {e}")

    tools.append(resolve_entity)

    return tools
