"""Concrete handlers for all pipeline node types."""
from __future__ import annotations

import asyncio
import hashlib
import logging
import random
import re
from typing import Any

from telethon_floodgate import TelegramRateLimitedError

from tg_agent.services import assetfeed_service
from tg_agent.services.pipeline_filters import filter_messages
from tg_agent.services.pipeline_nodes.base import BaseNodeHandler, NodeContext
from tg_agent.services.pipeline_result import increment_action_count
from tg_agent.services.telegram_actions import TelegramActionClientUnavailableError, TelegramActionService
from tg_agent.telegram.reactions import TelegramReactionInvalidError, normalize_outgoing_reaction_emoji
from tg_agent.telegram.rpc_guard import describe_rpc_failure
from tg_agent.utils.sanitize import sanitize_name, sanitize_user_content

try:  # telethon is an optional dependency at test-time
    from telethon.errors import (
        ChatWriteForbiddenError,  # pyright: ignore[reportAssignmentType]
        FloodWaitError,  # pyright: ignore[reportAssignmentType]
        ReactionInvalidError,  # pyright: ignore[reportAssignmentType]
    )
except ImportError:  # pragma: no cover — handlers import path used without telethon
    class FloodWaitError(Exception):  # type: ignore[no-redef]
        seconds = 0

    class ChatWriteForbiddenError(Exception):  # type: ignore[no-redef]
        pass

    class ReactionInvalidError(Exception):  # type: ignore[no-redef]
        pass


logger = logging.getLogger(__name__)

async def _perform_telegram_action(service, services, node_id, action, message, **arguments):
    return await getattr(service, action)(**arguments)


def _record_refusal(context: NodeContext, node_id: str, exc: TelegramRateLimitedError, what: str) -> None:
    """A guard refused before dispatch: a flood wait carrying the guard's own deadline.

    The client acquisition raises it for an account flood it would not wait out
    (#2054), the RPC gate for its own windows. Nothing went out, and the next
    message would be refused the same way — so the callers stop at it instead of
    logging one "unexpected error" per message for the rest of the window.
    """
    context.record_error(
        node_id=node_id,
        code="flood_wait",
        detail=f"{what} refused before dispatch: {describe_rpc_failure(exc)}",
        retry_after=int(exc.retry_after_sec),
    )


def _build_source_messages(messages: list) -> str:
    """Render the ``context_messages`` list into the ``[header] text`` block fed to LLM/agent nodes.

    Shared by the LLM-generate and agent-loop handlers — identical rendering of
    each message (``[channel_title|username] stripped_text (id:.. date:..)``),
    blank-separated. Empty/whitespace texts are dropped.
    """
    from datetime import datetime

    source_parts: list[str] = []
    for m in messages:
        text = (m.text or "").strip()
        if not text:
            continue
        # Untrusted Telegram content entering the LLM/agent prompt (#1546):
        # strip invisible/bidi/control chars; keep emoji intact.
        text = sanitize_user_content(text, preserve_emoji=True)
        header = sanitize_name(m.channel_title or m.channel_username or "")
        when = m.date.isoformat() if isinstance(m.date, datetime) else str(m.date)
        source_parts.append(f"[{header}] {text} (id:{m.message_id} date:{when})")
    return "\n\n".join(source_parts)


def _current_node_id(services: dict, default: str = "?") -> str:
    """Return the node id for the currently-executing handler.

    PipelineExecutor.execute injects ``_current_node_id`` into services right
    before dispatching each handler so that node-level error records carry the
    source-of-truth id (issue #463).
    """
    value = services.get("_current_node_id")
    return str(value) if value else default


async def _dedup_context(
    services: dict, node_id: str, action: str, node_config: dict, *, target: str | None = None
):
    """Return (repo, processed_message_ids) when action dedup is active (issue #471).

    Dedup is opt-out via node_config["deduplicate"]=false and only engages when a
    pipeline_id and a db with the pipeline_action_log repo are available — so unit
    tests and ad-hoc executions without those keys keep the previous behaviour.
    The processed-id set is a snapshot of *prior* runs; callers must not mutate it
    mid-run so that multi-target forwards still reach every target in one run.
    ``target`` scopes the snapshot to a delivery destination (issue #1537): a
    message already forwarded to dialog A must not block its delivery to B.
    """
    if not node_config.get("deduplicate", True):
        return None, set()
    db = services.get("db")
    pipeline_id = services.get("pipeline_id")
    if db is None or pipeline_id is None:
        return None, set()
    repo = getattr(getattr(db, "repos", None), "pipeline_action_log", None)
    if repo is None:
        return None, set()
    # Scope the loaded log to the fetch window: anything older can't match this
    # run's candidates, so loading it would only grow memory unboundedly over the
    # life of the pipeline. Returns {(channel_id, message_id)} pairs.
    since_hours = float(services.get("since_hours", 24.0))
    processed = await repo.processed_message_ids(
        pipeline_id, node_id, action, since_hours=since_hours, target=target
    )
    return repo, processed


def _resolve_account_phone(account_phone: str | None, services: dict, context: NodeContext) -> str | None:
    """Return explicit account_phone, or discover one from source channel access map."""
    if account_phone:
        return account_phone
    client_pool = services.get("client_pool")
    if client_pool is None:
        return None
    source_ids = context.get_global("source_channel_ids") or []
    for cid in source_ids:
        phone = client_pool.get_phone_for_channel(cid)
        if phone:
            return phone
    return None


class SourceHandler(BaseNodeHandler):
    """Source node: declares which channel IDs to use as data sources."""

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        channel_ids = node_config.get("channel_ids", [])
        context.set_global("source_channel_ids", channel_ids)


class FetchMessagesHandler(BaseNodeHandler):
    """Fetch recent messages from source channels into context."""

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        db = services.get("db")
        if db is None:
            node_id = _current_node_id(services, default="fetch_messages")
            context.record_error(
                node_id=node_id,
                code="missing_dependency",
                detail="db not available in services",
            )
            logger.warning("FetchMessagesHandler[%s]: no db, skipping", node_id)
            context.set_global("context_messages", [])
            return
        node_id = _current_node_id(services, default="fetch_messages")
        channel_ids = context.get_global("source_channel_ids", [])
        since_hours = float(services.get("since_hours", context.get_global("since_hours", 24.0)))
        messages = await db.repos.messages.get_recent_for_channels(channel_ids, since_hours)
        limit = int(node_config["limit"]) if "limit" in node_config else None
        if limit is not None and len(messages) > limit:
            messages = messages[:limit]
        context.set_global("context_messages", messages)
        logger.info(
            "FetchMessagesHandler[%s]: fetched %d messages from %d channel(s) within %.1fh",
            node_id,
            len(messages),
            len(channel_ids),
            since_hours,
        )


class RetrieveContextHandler(BaseNodeHandler):
    """Retrieve context from search engine."""

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        search_engine = services.get("search_engine")
        if search_engine is None:
            node_id = _current_node_id(services, default="retrieve_context")
            context.record_error(
                node_id=node_id,
                code="missing_dependency",
                detail="search_engine not available in services",
            )
            logger.warning("RetrieveContextHandler[%s]: no search_engine, skipping", node_id)
            context.set_global("context_messages", [])
            return

        node_id = _current_node_id(services, default="retrieve_context")
        query = context.get_global("generation_query", "") or context.get_global("prompt_template", "")
        limit = int(node_config.get("limit", 8))
        method = node_config.get("method", "hybrid")
        source_channel_ids = context.get_global("source_channel_ids", [])
        channel_id = source_channel_ids[0] if len(source_channel_ids) == 1 else context.get_global("channel_id")

        try:
            # Gate on an actual semantic index, not merely numpy being importable: hybrid/semantic
            # retrieval embeds the query via an external provider before checking the index, so a
            # never-indexed (LLM-only) deployment must fall back to local search instead.
            semantic_usable = method in ("hybrid", "semantic") and await search_engine.has_semantic_index()
            if method == "hybrid" and semantic_usable:
                effective_method = "hybrid"
                result = await search_engine.search_hybrid(query, channel_id=channel_id, limit=limit)
            elif method == "semantic" and semantic_usable:
                effective_method = "semantic"
                result = await search_engine.search_semantic(query, channel_id=channel_id, limit=limit)
            else:
                effective_method = "local"
                result = await search_engine.search_local(query, channel_id=channel_id, limit=limit)
            context.set_global("context_messages", result.messages)
            logger.info(
                "RetrieveContextHandler[%s]: retrieved %d messages via %s",
                node_id,
                len(result.messages),
                effective_method,
            )
        except Exception as exc:
            context.record_error(
                node_id=node_id,
                code="retrieval_failed",
                detail=f"{type(exc).__name__}: {exc}",
            )
            logger.warning("RetrieveContextHandler: search failed, using empty context", exc_info=True)
            context.set_global("context_messages", [])


class LlmGenerateHandler(BaseNodeHandler):
    """Generate text via LLM using retrieved context."""

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        provider_callable = services.get("provider_callable")
        if provider_callable is None:
            raise RuntimeError("LlmGenerateHandler: no provider_callable in services")

        from tg_agent.agent.prompt_template import render_prompt_template

        prompt_template = node_config.get("prompt_template") or context.get_global("prompt_template", "")
        max_tokens = int(node_config.get("max_tokens", 2000))
        temperature = float(node_config.get("temperature", 0.7))
        model = node_config.get("model") or services.get("default_model") or ""

        # Build source messages string from context
        messages = context.get_global("context_messages", [])
        source_messages = _build_source_messages(messages)

        rendered = render_prompt_template(
            prompt_template,
            {
                "source_messages": source_messages,
                "query": context.get_global("generation_query", ""),
            },
        )

        result = await provider_callable(
            rendered,
            model=model,
            max_tokens=max_tokens,
            temperature=temperature,
        )
        if isinstance(result, str):
            generated_text = result
            citations: list = []
        else:
            generated_text = result.get("text") or result.get("generated_text") or ""
            citations = result.get("citations", [])
        context.set_global("generated_text", generated_text)
        context.set_global("citations", citations)
        node_id = _current_node_id(services, default="llm_generate")
        logger.info(
            "LlmGenerateHandler[%s]: generated %d chars via model=%s (%d source messages)",
            node_id,
            len(generated_text),
            model or "<default>",
            len(messages),
        )


class LlmRefineHandler(BaseNodeHandler):
    """Refine/rewrite text using LLM."""

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        provider_callable = services.get("provider_callable")
        if provider_callable is None:
            raise RuntimeError("LlmRefineHandler: no provider_callable in services")

        text = context.get_global("generated_text", "") or ""
        # If no text generated yet, try to use source messages as input.
        # Same untrusted-content path as LlmGenerateHandler (#1546): sanitize
        # before the text enters the LLM prompt.
        if not text:
            messages = context.get_global("context_messages", [])
            parts = []
            for m in messages:
                t = sanitize_user_content((m.text or "").strip(), preserve_emoji=True)
                if t:
                    parts.append(t)
            text = "\n\n".join(parts[:3])

        prompt = node_config.get("prompt", "Перепиши следующий текст:\n\n{text}")
        rendered = prompt.replace("{text}", text)
        max_tokens = int(node_config.get("max_tokens", 1000))
        temperature = float(node_config.get("temperature", 0.7))
        model = node_config.get("model") or services.get("default_model") or ""

        result = await provider_callable(
            rendered,
            model=model,
            max_tokens=max_tokens,
            temperature=temperature,
        )
        refined = result if isinstance(result, str) else (result.get("text") or result.get("generated_text") or "")
        if refined:
            context.set_global("generated_text", refined)
            node_id = _current_node_id(services, default="llm_refine")
            logger.info(
                "LlmRefineHandler[%s]: refined to %d chars via model=%s",
                node_id,
                len(refined),
                model or "<default>",
            )


class ImageGenerateHandler(BaseNodeHandler):
    """Generate an image based on generated text."""

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        node_id = _current_node_id(services, default="image_generate")
        if services.get("dry_run"):
            logger.info("ImageGenerateHandler[%s]: dry-run — skipping paid generation", node_id)
            return
        image_service = services.get("image_service")
        if image_service is None:
            context.record_error(
                node_id=node_id,
                code="missing_dependency",
                detail="image_service not available in services",
            )
            logger.warning("ImageGenerateHandler[%s]: no image_service, skipping", node_id)
            return

        text = context.get_global("generated_text", "") or ""
        model = node_config.get("model") or services.get("default_image_model") or ""
        if not model:
            logger.info("ImageGenerateHandler: no image model configured, skipping")
            return

        # Double-billing guard on retry (#1117). The paid image POST below runs
        # inside the DAG, before ContentGenerationService can dedupe it across
        # runs. If a prior failed run of this pipeline already paid for an image,
        # ContentGenerationService resolved it into services["reusable_image"]
        # as (source_run_id, url). Reuse-and-consume it instead of paying again:
        # claim_orphan_image transfers the URL onto this run and clears it on the
        # source so a later scheduled post cannot re-inherit the same stale image.
        reusable = services.get("reusable_image")
        run_id = services.get("run_id")
        db = services.get("db")
        if reusable and run_id is not None and db is not None:
            source_run_id, reusable_url = reusable
            try:
                await db.repos.generation_runs.claim_orphan_image(
                    source_run_id, run_id, reusable_url
                )
                context.set_global("image_url", reusable_url)
                logger.info(
                    "ImageGenerateHandler[%s]: reused already-paid image from failed "
                    "run_id=%s instead of re-billing the provider (#1117)",
                    node_id,
                    source_run_id,
                )
                return
            except Exception:
                logger.warning(
                    "ImageGenerateHandler[%s]: failed to claim orphan image; "
                    "falling back to a fresh generation",
                    node_id,
                    exc_info=True,
                )

        try:
            image_url = await image_service.generate(model, text)
            if image_url:
                context.set_global("image_url", image_url)
                logger.info("ImageGenerateHandler[%s]: image generated url=%s", node_id, image_url)
            else:
                logger.info("ImageGenerateHandler[%s]: generation returned no image", node_id)
        except Exception as exc:
            context.record_error(
                node_id=node_id,
                code="image_generation_failed",
                detail=f"{type(exc).__name__}: {exc}",
            )
            logger.warning("ImageGenerateHandler: image generation failed", exc_info=True)


class PublishHandler(BaseNodeHandler):
    """Publish generated content to target dialogs."""

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        # Actual publishing is handled by PublishService post-execution
        # Store publish config in context for the executor to use
        targets = node_config.get("targets", [])
        mode = node_config.get("mode", "moderated")
        reply = bool(node_config.get("reply", False))
        context.set_global("publish_targets", targets)
        context.set_global("publish_mode", mode)
        context.set_global("publish_reply", reply)
        # When reply=True, capture the first matched message ID as the reply target
        if reply:
            messages = context.get_global("context_messages", [])
            if messages:
                first = messages[0]
                context.set_global("reply_to_message_id", getattr(first, "message_id", None))


class NotifyHandler(BaseNodeHandler):
    """Send a notification via the notification bot."""

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        # Resolve node_id up front: it is used by both the missing-dependency guard
        # and the success log on the normal path. Assigning it only inside the guard
        # left it undefined for every successful send (NameError at the success log).
        node_id = _current_node_id(services, default="notify")
        if services.get("dry_run"):
            logger.info("NotifyHandler[%s]: dry-run — skipping notification", node_id)
            return
        notification_service = services.get("notification_service")
        if notification_service is None:
            context.record_error(
                node_id=node_id,
                code="missing_dependency",
                detail="notification_service not available in services",
            )
            logger.warning("NotifyHandler[%s]: no notification_service, skipping", node_id)
            return

        text = context.get_global("generated_text", "") or context.get_global("trigger_text", "") or ""
        template = node_config.get("message_template", "{text}")
        channel_title = context.get_global("trigger_channel_title", "")
        message = template.replace("{text}", text).replace("{channel_title}", channel_title)

        try:
            await notification_service.send_text(message)
            logger.info("NotifyHandler[%s]: notification sent (%d chars)", node_id, len(message))
        except Exception:
            logger.warning("NotifyHandler[%s]: failed to send notification", node_id, exc_info=True)


class FilterHandler(BaseNodeHandler):
    """Filter messages by various criteria."""

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        node_id = _current_node_id(services, default="filter")
        messages = context.get_global("context_messages", [])
        filtered = filter_messages(messages, node_config)
        context.set_global("filtered_messages", filtered)
        context.set_global("context_messages", filtered)
        before, after = len(messages), len(filtered)
        logger.info(
            "FilterHandler[%s]: %d → %d messages (filtered %d)",
            node_id,
            before,
            after,
            before - after,
        )


class DelayHandler(BaseNodeHandler):
    """Wait for a random or fixed delay."""

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        min_sec = float(node_config.get("min_seconds", 0))
        max_sec = float(node_config.get("max_seconds", 0))
        if max_sec > min_sec:
            delay = random.uniform(min_sec, max_sec)
        else:
            delay = min_sec
        if delay > 0:
            await asyncio.sleep(delay)


class ReactHandler(BaseNodeHandler):
    """Put a reaction on messages (requires Telegram client)."""

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        node_id = _current_node_id(services, default="react")
        if services.get("dry_run"):
            logger.info("ReactHandler[%s]: dry-run — skipping reactions", node_id)
            return
        client_pool = services.get("client_pool")
        if client_pool is None:
            context.record_error(
                node_id=node_id,
                code="no_client_pool",
                detail="client_pool not available in services",
            )
            logger.warning("ReactHandler[%s]: no client_pool, skipping", node_id)
            raise RuntimeError("ReactHandler: client_pool not available")

        messages = context.get_global("context_messages", [])
        raw_random_emojis = node_config.get("random_emojis", [])
        random_emoji_list: list[str] = []
        if isinstance(raw_random_emojis, (list, tuple)):
            for raw_emoji in raw_random_emojis:
                try:
                    random_emoji_list.append(normalize_outgoing_reaction_emoji(str(raw_emoji)))
                except TelegramReactionInvalidError as exc:
                    context.record_error(
                        node_id=node_id,
                        code="reaction_invalid",
                        detail=str(exc),
                    )
        # Read only when the primary emoji parsed (an invalid one with random
        # emojis behind it returns or falls back to those).
        emoji: str = ""
        try:
            emoji = normalize_outgoing_reaction_emoji(node_config.get("emoji") or "👍")
        except TelegramReactionInvalidError as exc:
            if random_emoji_list:
                logger.info(
                    "ReactHandler[%s]: primary emoji invalid (%s); falling back to random_emojis",
                    node_id,
                    exc,
                )
            else:
                context.record_error(
                    node_id=node_id,
                    code="reaction_invalid",
                    detail=str(exc),
                )
                return
        resolved_phone = _resolve_account_phone(services.get("account_phone"), services, context)
        action_service = services.get("telegram_actions") or TelegramActionService(client_pool)
        dedup_repo, processed_ids = await _dedup_context(services, node_id, "react", node_config)  # {(chan, msg)}
        pipeline_id = services.get("pipeline_id")
        skipped = 0

        for message in messages:
            if (message.channel_id, message.message_id) in processed_ids:
                skipped += 1
                continue
            try:
                chosen_emoji = random.choice(random_emoji_list) if random_emoji_list else emoji
                await _perform_telegram_action(action_service, services, node_id, "send_reaction", message,
                    phone=resolved_phone,
                    chat_id=message.channel_id,
                    message_id=message.message_id,
                    emoji=chosen_emoji,
                    native=False,
                    allow_any=resolved_phone is None,
                    resolve_entity=False,
                )
                increment_action_count(context, "react")
                if dedup_repo is not None:
                    await dedup_repo.log_action(
                        pipeline_id, node_id, "react", message.channel_id, message.message_id
                    )
                logger.info(
                    "ReactHandler[%s]: reacted %s to message_id=%s channel_id=%s phone=%s",
                    node_id,
                    chosen_emoji,
                    message.message_id,
                    message.channel_id,
                    resolved_phone or "<any>",
                )
            except TelegramActionClientUnavailableError:
                context.record_error(
                    node_id=node_id,
                    code="no_available_client",
                    detail=(
                        f"no client_pool slot available for phone={resolved_phone}"
                        if resolved_phone
                        else "all accounts are flood-waited or disconnected"
                    ),
                )
                break
            except TelegramRateLimitedError as exc:
                _record_refusal(context, node_id, exc, f"reacting to message {message.message_id}")
                break
            except FloodWaitError as exc:
                context.record_error(
                    node_id=node_id,
                    code="flood_wait",
                    detail=f"FloodWaitError on message {message.message_id}: {exc}",
                    retry_after=int(getattr(exc, "seconds", 0) or 0),
                )
            except ChatWriteForbiddenError as exc:
                context.record_error(
                    node_id=node_id,
                    code="chat_write_forbidden",
                    detail=(
                        f"ChatWriteForbiddenError on message {message.message_id}: {exc}"
                    ),
                )
            except ReactionInvalidError as exc:
                context.record_error(
                    node_id=node_id,
                    code="reaction_invalid",
                    detail=f"ReactionInvalidError on message {message.message_id}: {exc}",
                )
            except Exception as exc:
                context.record_error(
                    node_id=node_id,
                    code="unexpected_error",
                    detail=f"{type(exc).__name__}: {exc}",
                )
                logger.warning(
                    "ReactHandler[%s]: failed to react to message %s",
                    node_id,
                    message.message_id,
                    exc_info=True,
                )
        if skipped:
            logger.info("ReactHandler[%s]: skipped %d already-reacted message(s)", node_id, skipped)


class ForwardHandler(BaseNodeHandler):
    """Forward messages to target dialogs (requires Telegram client)."""

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        node_id = _current_node_id(services, default="forward")
        if services.get("dry_run"):
            logger.info("ForwardHandler[%s]: dry-run — skipping forwards", node_id)
            return
        client_pool = services.get("client_pool")
        if client_pool is None:
            context.record_error(
                node_id=node_id,
                code="no_client_pool",
                detail="client_pool not available in services",
            )
            logger.warning("ForwardHandler[%s]: no client_pool, skipping", node_id)
            raise RuntimeError("ForwardHandler: client_pool not available")

        messages = context.get_global("context_messages", [])
        targets = node_config.get("targets", [])
        action_service = services.get("telegram_actions") or TelegramActionService(
            client_pool, db=services.get("db")
        )
        pipeline_id = services.get("pipeline_id")

        for target in targets:
            phone = target.get("phone", "")
            dialog_id = target.get("dialog_id")
            if not phone or not dialog_id:
                continue
            # Delivery dedup is per target (issue #1537): a retry after one
            # target failed must still deliver to the failed target while
            # skipping the targets that already received the message.
            target_key = f"{phone}:{dialog_id}"
            dedup_repo, processed_ids = await _dedup_context(
                services, node_id, "forward", node_config, target=target_key
            )
            try:
                if not messages:
                    await action_service.ensure_client(phone=phone, native=False)
                    continue
                for message in messages:
                    # processed_ids is a prior-run snapshot; not mutated mid-run so
                    # every target still receives the message within this run.
                    if (message.channel_id, message.message_id) in processed_ids:
                        continue
                    result = await _perform_telegram_action(
                        action_service, services, node_id, "forward_messages", message,
                        phone=phone,
                        from_chat=message.channel_id,
                        to_chat=dialog_id,
                        message_ids=[message.message_id],
                        native=False,
                        resolve_entities=False,
                        collapse_single_message_id=True,
                        source="pipeline_forward",
                    )
                    if not result.message_ids:
                        # Telethon answers a forward whose Updates carry no message
                        # with None instead of raising. Nothing confirms a delivery
                        # then: the message is neither counted nor logged as
                        # forwarded, so the next run tries it again instead of
                        # skipping it for good (#1981).
                        context.record_error(
                            node_id=node_id,
                            code="forward_unconfirmed",
                            detail=(
                                f"Telegram returned no message for channel_id={message.channel_id} "
                                f"message_id={message.message_id} forwarded to dialog_id={dialog_id}"
                            ),
                        )
                        continue
                    increment_action_count(context, "forward")
                    if dedup_repo is not None:
                        await dedup_repo.log_action(
                            pipeline_id, node_id, "forward", message.channel_id, message.message_id,
                            target=target_key,
                        )
                    logger.info(
                        "ForwardHandler[%s]: forwarded message_id=%s channel_id=%s to dialog_id=%s phone=%s",
                        node_id,
                        message.message_id,
                        message.channel_id,
                        dialog_id,
                        phone,
                    )
            except TelegramActionClientUnavailableError:
                context.record_error(
                    node_id=node_id,
                    code="no_available_client",
                    detail=f"no client_pool slot available for phone={phone}",
                )
                continue
            except TelegramRateLimitedError as exc:
                _record_refusal(context, node_id, exc, f"forwarding to {dialog_id}")
            except FloodWaitError as exc:
                context.record_error(
                    node_id=node_id,
                    code="flood_wait",
                    detail=f"FloodWaitError forwarding to {dialog_id}: {exc}",
                    retry_after=int(getattr(exc, "seconds", 0) or 0),
                )
            except ChatWriteForbiddenError as exc:
                context.record_error(
                    node_id=node_id,
                    code="chat_write_forbidden",
                    detail=f"ChatWriteForbiddenError forwarding to {dialog_id}: {exc}",
                )
            except Exception as exc:
                context.record_error(
                    node_id=node_id,
                    code="unexpected_error",
                    detail=f"{type(exc).__name__}: {exc}",
                )
                logger.warning(
                    "ForwardHandler[%s]: failed to forward to %s",
                    node_id,
                    dialog_id,
                    exc_info=True,
                )


class DeleteMessageHandler(BaseNodeHandler):
    """Delete filtered messages (requires Telegram client)."""

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        node_id = _current_node_id(services, default="delete_message")
        if services.get("dry_run"):
            logger.info("DeleteMessageHandler[%s]: dry-run — skipping deletes", node_id)
            return
        client_pool = services.get("client_pool")
        if client_pool is None:
            context.record_error(
                node_id=node_id,
                code="no_client_pool",
                detail="client_pool not available in services",
            )
            logger.warning("DeleteMessageHandler[%s]: no client_pool, skipping", node_id)
            raise RuntimeError("DeleteMessageHandler: client_pool not available")

        messages = context.get_global("context_messages", [])
        resolved_phone = _resolve_account_phone(services.get("account_phone"), services, context)
        action_service = services.get("telegram_actions") or TelegramActionService(client_pool)
        dedup_repo, processed_ids = await _dedup_context(services, node_id, "delete_message", node_config)
        pipeline_id = services.get("pipeline_id")
        skipped = 0

        for message in messages:
            if (message.channel_id, message.message_id) in processed_ids:
                skipped += 1
                continue
            try:
                await _perform_telegram_action(action_service, services, node_id, "delete_messages", message,
                    phone=resolved_phone,
                    chat_id=message.channel_id,
                    message_ids=[message.message_id],
                    native=False,
                    allow_any=resolved_phone is None,
                    resolve_entity=False,
                )
                increment_action_count(context, "delete_message")
                if dedup_repo is not None:
                    await dedup_repo.log_action(
                        pipeline_id, node_id, "delete_message", message.channel_id, message.message_id
                    )
                logger.info(
                    "DeleteMessageHandler[%s]: deleted message_id=%s channel_id=%s phone=%s",
                    node_id,
                    message.message_id,
                    message.channel_id,
                    resolved_phone or "<any>",
                )
            except TelegramActionClientUnavailableError:
                context.record_error(
                    node_id=node_id,
                    code="no_available_client",
                    detail=(
                        f"no client_pool slot available for phone={resolved_phone}"
                        if resolved_phone
                        else "all accounts are flood-waited or disconnected"
                    ),
                )
                break
            except TelegramRateLimitedError as exc:
                _record_refusal(context, node_id, exc, f"deleting message {message.message_id}")
                break
            except FloodWaitError as exc:
                context.record_error(
                    node_id=node_id,
                    code="flood_wait",
                    detail=f"FloodWaitError deleting message {message.message_id}: {exc}",
                    retry_after=int(getattr(exc, "seconds", 0) or 0),
                )
            except ChatWriteForbiddenError as exc:
                context.record_error(
                    node_id=node_id,
                    code="chat_write_forbidden",
                    detail=(
                        f"ChatWriteForbiddenError deleting message {message.message_id}: {exc}"
                    ),
                )
            except Exception as exc:
                context.record_error(
                    node_id=node_id,
                    code="unexpected_error",
                    detail=f"{type(exc).__name__}: {exc}",
                )
                logger.warning(
                    "DeleteMessageHandler[%s]: failed to delete message %s",
                    node_id,
                    message.message_id,
                    exc_info=True,
                )
        if skipped:
            logger.info(
                "DeleteMessageHandler[%s]: skipped %d already-deleted message(s)", node_id, skipped
            )


class EditMessageHandler(BaseNodeHandler):
    """Edit filtered messages: replace their text or append to it (requires Telegram client).

    Node parameters: ``text`` (required, non-empty) and ``mode`` — ``"replace"``
    (default) sets the message text as-is; ``"append"`` adds ``text`` after a
    blank line to the existing text. Append skips messages whose text is empty
    (nothing to append to) and ones already ending with ``text`` (idempotent
    re-runs). The base text comes from the collected message (``message.text``);
    # ponytail: edits made in Telegram after collection are not re-fetched —
    fine for freshly-collected posts, switch to a live fetch if staleness bites.
    """

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        node_id = _current_node_id(services, default="edit_message")
        if services.get("dry_run"):
            logger.info("EditMessageHandler[%s]: dry-run — skipping edits", node_id)
            return
        client_pool = services.get("client_pool")
        if client_pool is None:
            context.record_error(
                node_id=node_id,
                code="no_client_pool",
                detail="client_pool not available in services",
            )
            logger.warning("EditMessageHandler[%s]: no client_pool, skipping", node_id)
            raise RuntimeError("EditMessageHandler: client_pool not available")

        new_text = str(node_config.get("text", ""))
        if not new_text:
            context.record_error(
                node_id=node_id,
                code="missing_text",
                detail="edit_message node requires a non-empty 'text' parameter",
            )
            return
        append = str(node_config.get("mode", "replace")).strip().lower() == "append"

        messages = context.get_global("context_messages", [])
        resolved_phone = _resolve_account_phone(services.get("account_phone"), services, context)
        if resolved_phone is None:
            # edit_message pins a phone (unlike delete_messages it has no
            # allow-any fallback): editing needs the admin account explicitly.
            context.record_error(
                node_id=node_id,
                code="no_account_phone",
                detail="edit_message requires account_phone to be set on the pipeline",
            )
            return
        action_service = services.get("telegram_actions") or TelegramActionService(client_pool)
        dedup_repo, processed_ids = await _dedup_context(services, node_id, "edit_message", node_config)
        pipeline_id = services.get("pipeline_id")
        skipped = 0

        for message in messages:
            if (message.channel_id, message.message_id) in processed_ids:
                skipped += 1
                continue
            base_text = (message.text or "").rstrip()
            if append:
                if not base_text or base_text.endswith(new_text):
                    # Nothing to append to, or the text is already there
                    # (idempotent re-runs must not double the footer).
                    skipped += 1
                    continue
                edit_text = f"{base_text}\n\n{new_text}"
            else:
                edit_text = new_text
            try:
                await _perform_telegram_action(action_service, services, node_id, "edit_message", message,
                    phone=resolved_phone,
                    chat_id=message.channel_id,
                    message_id=message.message_id,
                    text=edit_text,
                )
                increment_action_count(context, "edit_message")
                if dedup_repo is not None:
                    await dedup_repo.log_action(
                        pipeline_id, node_id, "edit_message", message.channel_id, message.message_id
                    )
                logger.info(
                    "EditMessageHandler[%s]: edited message_id=%s channel_id=%s phone=%s mode=%s",
                    node_id,
                    message.message_id,
                    message.channel_id,
                    resolved_phone,
                    "append" if append else "replace",
                )
            except TelegramActionClientUnavailableError:
                context.record_error(
                    node_id=node_id,
                    code="no_available_client",
                    detail=f"no client_pool slot available for phone={resolved_phone}",
                )
                break
            except TelegramRateLimitedError as exc:
                _record_refusal(context, node_id, exc, f"editing message {message.message_id}")
                break
            except FloodWaitError as exc:
                context.record_error(
                    node_id=node_id,
                    code="flood_wait",
                    detail=f"FloodWaitError editing message {message.message_id}: {exc}",
                    retry_after=int(getattr(exc, "seconds", 0) or 0),
                )
            except ChatWriteForbiddenError as exc:
                context.record_error(
                    node_id=node_id,
                    code="chat_write_forbidden",
                    detail=(
                        f"ChatWriteForbiddenError editing message {message.message_id}: {exc}"
                    ),
                )
            except Exception as exc:
                context.record_error(
                    node_id=node_id,
                    code="unexpected_error",
                    detail=f"{type(exc).__name__}: {exc}",
                )
                logger.warning(
                    "EditMessageHandler[%s]: failed to edit message %s",
                    node_id,
                    message.message_id,
                    exc_info=True,
                )
        if skipped:
            logger.info(
                "EditMessageHandler[%s]: skipped %d message(s)", node_id, skipped
            )


class ConditionHandler(BaseNodeHandler):
    """Branch execution based on a condition."""

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        field = node_config.get("field", "generated_text")
        operator = node_config.get("operator", "not_empty")
        value = node_config.get("value", "")

        actual = context.get_global(field, "")
        result = False

        if operator == "not_empty":
            result = bool(actual)
        elif operator == "empty":
            result = not bool(actual)
        elif operator == "contains":
            result = str(value).lower() in str(actual).lower()
        elif operator == "eq":
            result = str(actual) == str(value)
        elif operator == "gt":
            try:
                result = float(actual) > float(value)
            except (TypeError, ValueError):
                result = False

        context.set_global("condition_result", result)


class SearchQueryTriggerHandler(BaseNodeHandler):
    """Trigger based on a search query matching collected messages."""

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        search_engine = services.get("search_engine")
        if search_engine is None:
            node_id = _current_node_id(services, default="search_query_trigger")
            context.record_error(
                node_id=node_id,
                code="missing_dependency",
                detail="search_engine not available in services",
            )
            logger.warning("SearchQueryTriggerHandler[%s]: no search_engine, skipping", node_id)
            return

        query = node_config.get("query", "")
        limit = int(node_config.get("limit", 10))
        if not query:
            return

        try:
            result = await search_engine.search_local(query, limit=limit)
            if result.messages:
                m = result.messages[0]
                context.set_global("trigger_text", m.text or "")
                context.set_global("trigger_channel_title", m.channel_title or "")
                context.set_global("context_messages", result.messages)
                context.set_global("trigger_matched", True)
            else:
                context.set_global("trigger_matched", False)
        except Exception:
            logger.warning("SearchQueryTriggerHandler: search failed", exc_info=True)
            context.set_global("trigger_matched", False)


class AgentLoopHandler(BaseNodeHandler):
    """Agent loop node: multi-step agent with tool access (ReAct pattern).

    Unlike a single-shot LLM call, this handler:
    1. Sends system prompt + messages to LLM
    2. Parses tool call requests from the response
    3. Executes approved tools from services["agent_tools"]
    4. Feeds results back to LLM
    5. Repeats until final answer or max_steps reached

    Config keys:
        system_prompt (str): System prompt for the agent.
        model (str): LLM model override.
        max_tokens (int): Max response tokens per step.
        temperature (float): Response temperature.
        max_steps (int): Maximum agent loop iterations (default 5).
    """

    _TOOL_CALL_RE = re.compile(
        r"```json\s*(\{[^`]+\})\s*```",
        re.DOTALL,
    )

    _REACT_SUFFIX = """

Если тебе нужно вызвать инструмент (tool), используй следующий формат:
```json
{"tool": "<tool_name>", "args": {<arguments>}}
```
Система выполнит инструмент и вернёт результат. Ты можешь вызывать инструменты несколько раз.
Когда ты получил все необходимые данные, дай финальный ответ без JSON-блока."""

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        provider_callable = services.get("provider_callable")
        if provider_callable is None:
            raise RuntimeError("AgentLoopHandler: no provider_callable in services")

        system_prompt = node_config.get("system_prompt", "Ты полезный ассистент.")
        model = node_config.get("model") or services.get("default_model") or ""
        max_tokens = int(node_config.get("max_tokens", 2000))
        temperature = float(node_config.get("temperature", 0.7))
        max_steps = max(1, int(node_config.get("max_steps", 5)))
        agent_tools = services.get("agent_tools", {})

        # Build tool descriptions for system prompt
        tool_desc = ""
        if agent_tools:
            import inspect
            parts = []
            for name, fn in agent_tools.items():
                doc = inspect.getdoc(fn) or ""
                parts.append(f"- {name}: {doc}")
            tool_desc = "\n\nДоступные инструменты:\n" + "\n".join(parts)
            if "get_account_info" in agent_tools:
                tool_desc += (
                    "\n\nЕсли задача касается Telegram-аккаунта, номера, подключения или reconnect, "
                    "сначала вызови get_account_info. Не делай выводы про SMS/2FA или отключение "
                    "аккаунта без live результата этого инструмента."
                )

        full_system = system_prompt + tool_desc + self._REACT_SUFFIX

        # Build source messages string from context
        source_messages = _build_source_messages(context.get_global("context_messages", []))

        user_message = (
            f"Сообщения для анализа:\n\n{source_messages}" if source_messages else "Нет сообщений для анализа."
        )

        conversation = [
            {"role": "system", "content": full_system},
            {"role": "user", "content": user_message},
        ]

        import json as _json

        def _serialize_conversation(conv: list[dict]) -> str:
            """Flatten multi-turn conversation into a single prompt string."""
            role_labels = {"system": "SYSTEM", "user": "USER", "assistant": "ASSISTANT"}
            parts = []
            for msg in conv:
                role = msg.get("role", "")
                content = msg.get("content", "")
                label = role_labels.get(role, role.upper())
                parts.append(f"{label}:\n{content}")
            return "\n\n".join(parts)

        response_text = ""
        # max_steps is at least 1, so the loop always runs; the start value keeps
        # the step count below meaningful if it ever did not.
        step = -1
        for step in range(max_steps):
            logger.info("AgentLoop step %d/%d", step + 1, max_steps)
            prompt_text = _serialize_conversation(conversation)
            result = await provider_callable(
                prompt=prompt_text,
                model=model,
                max_tokens=max_tokens,
                temperature=temperature,
            )
            if isinstance(result, str):
                response_text = result
            else:
                response_text = result.get("text") or result.get("generated_text") or str(result)

            # Check for tool calls
            match = self._TOOL_CALL_RE.search(response_text)
            if not match:
                # Final answer — no tool call pattern found
                break

            json_str = match.group(1)
            try:
                call = _json.loads(json_str)
                tool_name = call.get("tool", "")
                tool_args = call.get("args") or {}
            except (_json.JSONDecodeError, AttributeError) as exc:
                # Malformed tool-call JSON ends the loop with an empty answer. The
                # max_steps path below logs the same outcome; do the same here (#676).
                logger.warning(
                    "AgentLoop step %d/%d: malformed tool-call JSON (%s); ending loop. Payload: %r",
                    step + 1,
                    max_steps,
                    exc,
                    json_str[:200],
                )
                break

            # Execute tool
            fn = agent_tools.get(tool_name)
            if fn is None:
                tool_result = f"[Unknown tool: {tool_name}]"
            else:
                try:
                    import inspect as _inspect
                    retval = fn(**tool_args)
                    if _inspect.isawaitable(retval):
                        retval = await retval
                    tool_result = str(retval)
                except Exception as exc:
                    tool_result = f"[Tool error: {exc}]"

            logger.info("AgentLoop tool %r → %s", tool_name, tool_result[:100])

            conversation.append({"role": "assistant", "content": response_text})
            conversation.append({
                "role": "user",
                "content": f"Результат инструмента `{tool_name}`:\n{tool_result}",
            })

        # If max_steps exhausted and last response is still a tool call, discard it
        if self._TOOL_CALL_RE.search(response_text):
            logger.warning(
                "AgentLoop: max_steps exhausted without final answer, discarding tool-call output"
            )
            response_text = ""

        context.set_global("generated_text", response_text)
        logger.info(
            "AgentLoop: completed in %d steps, %d chars generated",
            min(step + 1, max_steps),
            len(response_text or ""),
        )


AI_DETECTION_KEY = "ai_detection"
AI_DETECTION_HOLD_KEY = "ai_detection_hold"
DEFAULT_MAX_AI_FRACTION = 0.5


def text_sha256(text: str) -> str:
    """Fingerprint of the text a verdict belongs to (the verdict never stores the text)."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def parse_max_ai_fraction(raw: Any) -> float:
    """``max_ai_fraction`` as a number from 0 to 1; anything else is a ``ValueError``."""
    try:
        value = float(raw)
    except (TypeError, ValueError):
        value = -1.0
    if not 0.0 <= value <= 1.0:
        raise ValueError(f"ai_detect: max_ai_fraction must be a number from 0 to 1, got {raw!r}")
    return value


async def assess_ai_draft(text: str, max_ai_fraction: float) -> tuple[dict[str, Any], bool, str | None]:
    """Check ``text`` with the AssetFeed AI detector: ``(verdict, held, error)``.

    Held: a scored share above ``max_ai_fraction``, a failed check, or an answer
    that is neither a score nor a known unscorable status — only a text the
    detector says it cannot score (under 50 words, unsupported language) passes
    unchecked. The verdict carries ``text_sha256`` so a later change of the text
    is noticed (``ContentGenerationService`` re-checks the final text).
    """
    record: dict[str, Any] = {"max_ai_fraction": max_ai_fraction, "text_sha256": text_sha256(text)}
    try:
        detection = await assetfeed_service.detect_ai_text(text)
    except assetfeed_service.AssetFeedError as exc:
        record.update(status="error", held=True)
        return record, True, str(exc)
    if detection.scored:
        held = (detection.ai_fraction or 0.0) > max_ai_fraction
    else:
        held = not detection.unscorable
    record.update(
        status=detection.status,
        ai_fraction=detection.ai_fraction,
        verdict=detection.verdict,
        words=detection.words,
        held=held,
    )
    return record, held, None


class AiDetectHandler(BaseNodeHandler):
    """Score the generated text with the AssetFeed AI detector and hold an AI-written draft.

    The verdict is written to ``ai_detection`` (it lands in the run metadata) and,
    when the text's AI-written share is above ``max_ai_fraction``, the run is held
    for moderation (``ai_detection_hold``): the executor reports the effective
    publish mode as ``moderated``, so an AUTO pipeline does not publish it.
    A check that failed, or an answer the node cannot read, holds the draft too —
    an unchecked text is not published unseen; a text the detector cannot score
    (under 50 words, unsupported language) is not held. No generated text —
    nothing to check. A text changed after the node (a later refine node, a
    refinement step, an A/B variant) is checked again before auto-approval.

    Config keys:
        max_ai_fraction (float): highest AI-written share (0–1) published without a
            moderator (default 0.5).
    """

    async def execute(self, node_config: dict, context: NodeContext, services: dict) -> None:
        node_id = _current_node_id(services, default="ai_detect")
        max_ai_fraction = parse_max_ai_fraction(node_config.get("max_ai_fraction", DEFAULT_MAX_AI_FRACTION))

        text = str(context.get_global("generated_text", "") or "")
        if not text.strip():
            logger.info("AiDetectHandler[%s]: no generated text to check", node_id)
            return

        record, held, error = await assess_ai_draft(text, max_ai_fraction)
        if error is not None:
            context.record_error(node_id=node_id, code="ai_detect_failed", detail=error)
            logger.warning("AiDetectHandler[%s]: check failed, draft held for moderation: %s", node_id, error)
        context.set_global(AI_DETECTION_KEY, record)
        if held:
            context.set_global(AI_DETECTION_HOLD_KEY, True)
        logger.info(
            "AiDetectHandler[%s]: status=%s ai_fraction=%s held=%s",
            node_id,
            record.get("status"),
            record.get("ai_fraction"),
            held,
        )
