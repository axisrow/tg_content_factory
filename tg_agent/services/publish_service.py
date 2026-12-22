from __future__ import annotations

import asyncio
import inspect
import logging
from dataclasses import dataclass
from typing import Any, Protocol

from telethon_floodgate import HandledFloodWaitError, TelegramRateLimitedError

from tg_agent.database import Database
from tg_agent.models import ContentPipeline, GenerationRun, PipelinePublishMode, PipelineTarget
from tg_agent.services.provider_service import DEFAULT_STUB_PREFIX
from tg_agent.services.sent_registry import record_send
from tg_agent.telegram.backends import adapt_transport_session
from tg_agent.telegram.relay import RelayDeliveryUnconfirmedError
from tg_agent.telegram.rpc_guard import describe_rpc_failure, named_wait_sec
from tg_agent.utils.errors import error_text
from tg_shared.media import get_media_type

logger = logging.getLogger(__name__)


# Bound the time the sequential publish dispatcher waits for a send without
# cancelling it at the first deadline. After a short confirmation window, stop
# and drain the local task before recording an unconfirmed delivery.
SEND_TIMEOUT_SEC = 120.0
SEND_CONFIRMATION_GRACE_SEC = 5.0
CLIENT_RELEASE_TIMEOUT_SEC = 5.0


class _PublishUncertaintyPersistenceError(RuntimeError):
    """The publish claim must remain held when an uncertain send cannot be recorded."""


def _consume_release_task(task: asyncio.Task[Any]) -> None:
    try:
        task.result()
    except BaseException:
        pass


async def _await_release_task(task: asyncio.Task[Any]) -> bool:
    """Wait briefly for client cleanup without losing shutdown cancellation."""
    cancelled = False
    deadline = asyncio.get_running_loop().time() + CLIENT_RELEASE_TIMEOUT_SEC
    while not task.done():
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            task.cancel()
            task.add_done_callback(_consume_release_task)
            logger.error("Timed out releasing Telegram client after %.1fs", CLIENT_RELEASE_TIMEOUT_SEC)
            break
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=remaining)
        except asyncio.CancelledError:
            cancelled = True
        except asyncio.TimeoutError:
            task.cancel()
            task.add_done_callback(_consume_release_task)
            logger.error("Timed out releasing Telegram client after %.1fs", CLIENT_RELEASE_TIMEOUT_SEC)
            break
        except Exception:
            break

    if task.done():
        try:
            task.result()
        except asyncio.CancelledError:
            logger.warning("Telegram client release task was cancelled")
        except Exception:
            logger.exception("Failed to release Telegram client")
    return cancelled


async def _stop_send_task(task: asyncio.Task[Any], session: Any) -> bool:
    """Stop local and transport work before a target can be manually retried."""
    caller_cancelled = False
    current_task = asyncio.current_task()
    if not task.done():
        task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        caller_cancelled = bool(current_task and current_task.cancelling())
    except Exception:
        # The send is already classified as unconfirmed; its eventual local
        # exception must not replace that result or produce an unhandled warning.
        pass
    abort = getattr(session, "abort", None)
    if callable(abort):
        try:
            await abort()
        except asyncio.CancelledError:
            caller_cancelled = caller_cancelled or bool(current_task and current_task.cancelling())
            if not caller_cancelled:
                logger.warning("Cancellation interrupted Telegram send abort")
        except Exception:
            # Uncertainty is still the safe outcome if transport cleanup itself
            # fails; the operator must verify the target before retrying.
            logger.warning("Could not abort timed-out Telegram send", exc_info=True)
    return caller_cancelled


class _PublishClientPool(Protocol):
    async def get_client_by_phone(
        self,
        phone: str,
        *,
        wait_for_flood: bool = False,
    ) -> tuple[Any, str] | None: ...

    async def release_client(self, phone: str, *, session: Any | None = None) -> None: ...

    async def resolve_dialog_entity(
        self,
        session: Any,
        phone: str,
        dialog_id: int,
        target_type: str | None = None,
    ) -> Any: ...


@dataclass
class PublishResult:
    success: bool
    message_id: int | None = None
    error: str | None = None
    phone: str | None = None
    dialog_id: int | None = None
    # True when the send timed out AFTER the MTProto request may already have
    # reached Telegram (issue #1239). The delivery is unconfirmed, not known-
    # failed: it must NOT be blindly re-sent on retry (would duplicate) nor
    # silently treated as delivered (might be lost). See publish_run.
    uncertain: bool = False
    # The wait a flood/throttle refusal named — nothing was dispatched, so a
    # retry after this deadline is safe (#2057). None: either delivered, or a
    # failure that names no wait (the retry decision is the caller's).
    retry_after_sec: float | None = None


def _target_key(target: PipelineTarget) -> str:
    """Stable identity for a publish target — (phone, dialog_id) pair."""
    return f"{target.phone}:{target.dialog_id}"


class PublishService:
    """Service for publishing generated content to Telegram targets.

    Handles:
    - Fetching pipeline targets (phone + dialog_id pairs)
    - Sending text and optional image to each target
    - Updating generation_runs.published_at on success
    """

    def __init__(self, db: Database, client_pool: _PublishClientPool | None) -> None:
        self._db = db
        self._client_pool = client_pool

    async def publish_run(
        self,
        run: GenerationRun,
        pipeline: ContentPipeline,
    ) -> list[PublishResult]:
        """Publish a generation run to all pipeline targets."""
        if run.id is None or pipeline.id is None:
            return [PublishResult(success=False, error="Missing run or pipeline id")]

        text = (run.generated_text or "").strip()
        if not text:
            logger.warning("Run %s has no generated_text, skipping publish", run.id)
            return [PublishResult(success=False, error="No generated text")]

        # The registry's stub is not a generation (#2292): a run whose text is its
        # echo — written before generation refused the stub — never reaches a
        # channel, whoever approved it. The raw text is what is compared: the
        # stub answers from position 0 and its prefix ends with a space, so the
        # echo of an empty prompt is the bare prefix — which strip() would cut.
        if (run.generated_text or "").startswith(DEFAULT_STUB_PREFIX):
            logger.warning("Run %s carries the default-provider placeholder, refusing to publish", run.id)
            return [
                PublishResult(
                    success=False,
                    error="Run text is the default-provider placeholder, not generated content",
                )
            ]

        # Single, service-level guard against publishing a run whose generation
        # did not complete (issue #1036 review, Codex). publish_run is the one
        # path every publish entrypoint funnels through — CONTENT_GENERATE
        # auto-publish, the CONTENT_PUBLISH batch, the web/CLI moderation
        # "publish" button (via the dispatcher), and the agent publish tool. A
        # run can carry generated_text (saved before a later step failed) yet end
        # at status='failed'; or a human/agent could approve a failed run. Gating
        # delivery on status='completed' here blocks every such case at the one
        # irreversible boundary, not just in CONTENT_PUBLISH's SQL filter.
        if run.status != "completed":
            logger.warning(
                "Run %s is not eligible for publish: status=%s (must be 'completed')",
                run.id,
                run.status,
            )
            return [PublishResult(success=False, error="Run generation is not completed")]

        effective_mode = (
            (run.metadata or {}).get("effective_publish_mode", pipeline.publish_mode.value)
        )
        if (
            effective_mode == PipelinePublishMode.MODERATED.value
            and run.moderation_status not in {"approved", "published"}
        ):
            logger.warning(
                "Run %s is not eligible for publish: moderation_status=%s publish_mode=%s",
                run.id,
                run.moderation_status,
                effective_mode,
            )
            return [PublishResult(success=False, error="Run is not approved for publish")]

        targets = await self._db.repos.content_pipelines.list_targets(pipeline.id)
        if not targets:
            logger.warning("Pipeline %s has no targets", pipeline.id)
            return [PublishResult(success=False, error="No targets configured")]

        previous_moderation_status = run.moderation_status
        claimed = await self._db.repos.generation_runs.claim_for_publish(
            run.id, previous_moderation_status
        )
        if not claimed:
            return [PublishResult(success=False, error="Run is already being published")]

        claim_active = True
        try:
            # Track per-target delivery across attempts: on a partial failure the run
            # stays eligible for retry, so without this a re-publish would re-send to
            # targets that already succeeded, duplicating messages (issue #633).
            # Progress is read from persisted state, not from the handed-in run
            # object: the caller may hold a snapshot fetched before a previous
            # attempt recorded published_targets, and re-sending from it would
            # duplicate posts (issue #1538).
            fresh = await self._db.repos.generation_runs.get(run.id)
            metadata = dict((fresh.metadata if fresh is not None else run.metadata) or {})
            delivered: set[str] = set(metadata.get("published_targets") or [])
            # A transport-level send timeout may happen AFTER the request reached
            # Telegram (issue #1239). The delivery is UNCONFIRMED — neither known-
            # delivered nor known-failed. A retry must NOT re-send these blindly (it
            # would duplicate the post if the send actually landed); instead they are
            # surfaced for a manual check.
            unconfirmed: set[str] = set(metadata.get("unconfirmed_targets") or [])

            results: list[PublishResult] = []
            for target in targets:
                await self._db.repos.generation_runs.refresh_publish_claim(run.id)
                key = _target_key(target)
                if key in delivered:
                    # Already published on a previous attempt — skip to avoid a duplicate.
                    results.append(PublishResult(success=True))
                    continue
                if key in unconfirmed:
                    # A prior attempt timed out mid-send: the post may already be in
                    # the channel. Re-sending blindly risks a duplicate, so this
                    # target is NOT auto-retried — it needs a human to confirm whether
                    # it was delivered. Report failure without contacting Telegram.
                    results.append(
                        PublishResult(
                            success=False,
                            error="Unconfirmed delivery — manual check required",
                            uncertain=True,
                            phone=target.phone,
                            dialog_id=target.dialog_id,
                        )
                    )
                    continue
                result = await self._publish_to_target(run, target)
                results.append(result)
                if result.uncertain:
                    # Send timed out after the request may have been dispatched.
                    # Record the target as unconfirmed — persisted immediately, same
                    # incremental-write discipline as delivered targets (#1116) — so a
                    # retry skips it instead of re-sending a possibly-delivered post.
                    unconfirmed.add(key)
                    # Pass only this target: set_metadata unions target-progress
                    # lists with the current DB value, avoiding resurrection of
                    # targets resolved concurrently by an operator. The same write
                    # takes back the mark of the send in flight (#2344).
                    try:
                        await self._db.repos.generation_runs.set_metadata(
                            run.id, {"unconfirmed_targets": [key], "publish_in_flight": None}
                        )
                    except (asyncio.CancelledError, Exception) as exc:
                        raise _PublishUncertaintyPersistenceError(
                            f"Could not persist uncertain send for {key}"
                        ) from exc
                    continue
                if not result.success:
                    continue
                # Persist progress immediately after EACH delivery — never batched to a
                # single end-of-loop write (issue #1116). A send to Telegram is
                # irreversible and there is no transaction spanning send + DB write, so
                # if this write fails the run cannot remember what was delivered. The
                # write also takes back the mark of the send in flight (#2344), and a
                # write that fails must not cost the mark: Telegram answered for this
                # target, so the post is out — the exception stops the loop with the
                # claim held and the send marked, and the release of such a claim
                # quarantines the target as unconfirmed instead of leaving it to be
                # re-sent on a retry.
                delivered.add(key)
                try:
                    await self._db.repos.generation_runs.set_metadata(
                        run.id, {"published_targets": sorted(delivered), "publish_in_flight": None}
                    )
                except (asyncio.CancelledError, Exception) as exc:
                    raise _PublishUncertaintyPersistenceError(
                        f"Could not persist delivered target for {key}"
                    ) from exc

            if all(r.success for r in results):
                await self._db.repos.generation_runs.set_published_at(run.id)
                claim_active = False
                logger.info("Published run %s to %d targets", run.id, len(targets))

            return results

        except _PublishUncertaintyPersistenceError:
            # Releasing the claim after losing the uncertainty marker would make
            # the next publish retry a possibly delivered message. Leave the
            # claim held so the run fails closed until an operator repairs it.
            # The mark of the send in flight stays on the row: once this process
            # is gone and the lease has passed, the claim is released with that
            # target recorded as unconfirmed (#2344) — the write that failed here.
            claim_active = False
            raise
        finally:
            if claim_active:
                await self._db.repos.generation_runs.release_publish_claim(
                    run.id, previous_moderation_status
                )

    async def _persist_cancelled_uncertainty(
        self,
        run: GenerationRun,
        target: PipelineTarget,
        send_task: asyncio.Task[Any],
        session: Any,
    ) -> None:
        """Drain an in-flight send and persist the target as unconfirmed.

        A cancellation while the request is still in flight leaves no delivery
        guarantee; this persistence must land before the outer finally releases
        the publish claim, or a retry sends the post again. The write itself
        fails closed — a cancellation or failure inside it raises
        :class:`_PublishUncertaintyPersistenceError`, which keeps the claim
        held for an operator (#1239, #2344 review).
        """
        await _stop_send_task(send_task, session)
        try:
            await self._db.repos.generation_runs.set_metadata(
                run.id, {"unconfirmed_targets": [_target_key(target)]}
            )
        except asyncio.CancelledError as exc:
            raise _PublishUncertaintyPersistenceError(
                f"Cancellation interrupted persistence of cancelled send for "
                f"{_target_key(target)}"
            ) from exc
        except Exception as exc:
            raise _PublishUncertaintyPersistenceError(
                f"Could not persist cancelled send for {_target_key(target)}"
            ) from exc

    async def _record_publish(
        self,
        *,
        acquired_phone: str | None,
        entity: Any,
        recipient: Any,
        msg: Any,
        text: str | None,
        ref: int | None,
    ) -> None:
        """Sent-messages registry rows for a confirmed publish (#1893).

        Accounting only: a failed write logs and moves on — the publish
        result stays the primary fact. ``publish_files`` may deliver one
        message or an album list; each id gets its own row, named by the
        media class read off it (#2470).
        """
        messages = msg if isinstance(msg, (list, tuple)) else [msg]
        delivered = [item for item in messages if getattr(item, "id", None) is not None]
        await record_send(
            self._db,
            phone=acquired_phone or "",
            entity=entity,
            recipient=recipient,
            message_ids=[item.id for item in delivered],
            text=text,
            media_type=[get_media_type(item) for item in delivered],
            source="pipeline_publish",
            ref=str(ref) if ref is not None else None,
        )

    async def _publish_to_target(
        self,
        run: GenerationRun,
        target: PipelineTarget,
    ) -> PublishResult:
        """Publish to a single target."""
        pool = self._client_pool
        if pool is None:
            return PublishResult(success=False, error="client_pool not configured")
        acquired_phone: str | None = None
        session = None
        delivery_confirmed = False
        delivery_uncertain = False
        release_cancelled = False
        try:
            # Publishing may need to abort a stalled transport.  The regular
            # pool acquisition can return a shared lease, so use an ephemeral
            # client when the pool exposes that operation; disconnecting
            # it cannot tear down another caller's shared pooled session.
            isolated_acquire = getattr(type(pool), "get_native_client_by_phone", None)
            if callable(isolated_acquire):
                result = await isolated_acquire(pool, target.phone, wait_for_flood=True)
            else:
                result = await pool.get_client_by_phone(target.phone, wait_for_flood=True)
            if result is None:
                return PublishResult(
                    success=False,
                    error=f"No client for phone {target.phone}",
                )
            client, acquired_phone = result
            session = adapt_transport_session(
                client,
                disconnect_on_close=False,
                phone=acquired_phone,
                pool=pool,
            )

            entity = await self._resolve_entity(session, acquired_phone, target)
            if entity is None:
                return PublishResult(
                    success=False,
                    error=f"Could not resolve dialog_id={target.dialog_id}",
                )

            reply_to = None
            if run.metadata and run.metadata.get("publish_reply"):
                reply_to = run.metadata.get("reply_to_message_id")

            # Build the send coroutine WITHOUT starting it. All pre-send work —
            # including refresh_s3_url — happens here, OUTSIDE the timeout try
            # below: a timeout re-signing the S3 URL means nothing was sent to
            # Telegram, so it must stay a plain retry-eligible failure (handled by
            # the outer except), NOT be mislabeled as an unconfirmed delivery
            # (issue #1239, Codex re-review). Only the actual send is inside the
            # narrow try/except that produces uncertain=True.
            if run.image_url:
                # Re-sign at publish time: a run that sat in moderation/schedule
                # longer than the 7-day presigned TTL would otherwise send a dead
                # S3 link (#869/#873/#874). Non-S3 URLs pass through unchanged.
                from tg_agent.services.s3_store import refresh_s3_url

                image_url = await refresh_s3_url(run.image_url)

                def _send() -> Any:
                    return session.publish_files(entity, image_url, caption=run.generated_text)
            else:
                # Text posts (digest flow): a bare URL must not render a Telegram
                # web preview card — same default as dialogs send/edit (#1693).
                # Media captions via send_file never render previews.
                send_kwargs: dict = {"link_preview": False}
                if reply_to is not None:
                    send_kwargs["reply_to"] = reply_to

                def _send() -> Any:
                    return session.send_message(entity, run.generated_text, **send_kwargs)

            # Keep the irreversible send alive in its own task. wait_for wraps
            # shield(send_task), so its timeout bounds this dispatcher without
            # cancelling the actual send (issue #1383). A short second wait lets
            # a slow but successful request be recorded as delivered. If it still
            # does not finish, the target is unconfirmed and cannot be retried
            # blindly.
            # The send is leaving: the claim says so until the write that records
            # its outcome (#2344). A publisher that dies in between leaves the
            # mark on the row, and the release of its claim then records the
            # target as unconfirmed — the post may already be out (#1383).
            await self._db.repos.generation_runs.mark_publish_in_flight(run.id, _target_key(target))
            send_task = asyncio.create_task(_send())
            try:
                msg = await asyncio.wait_for(
                    asyncio.shield(send_task), timeout=SEND_TIMEOUT_SEC
                )
            except asyncio.TimeoutError:
                try:
                    msg = await asyncio.wait_for(
                        asyncio.shield(send_task), timeout=SEND_CONFIRMATION_GRACE_SEC
                    )
                except asyncio.CancelledError:
                    # The grace wait sits inside the timeout handler, so the
                    # sibling CancelledError arm cannot catch it (#2344 review):
                    # a cancellation here is the same in-flight uncertainty as
                    # the first wait's — drain the send, persist it, and fail
                    # closed if that persistence is interrupted, so the claim
                    # is not released under a send that may land.
                    await self._persist_cancelled_uncertainty(run, target, send_task, session)
                    raise
                except asyncio.TimeoutError:
                    # A transport timeout gives no delivery guarantee: the
                    # request may already be on its way to Telegram. Stop and
                    # drain the local task before exposing the target as
                    # unconfirmed, so a manual retry cannot race a detached send.
                    send_cancelled = await _stop_send_task(send_task, session)
                    delivery_uncertain = True
                    logger.error(
                        "Timeout sending to %s:%s — delivery unconfirmed, target needs a manual check",
                        target.phone,
                        target.dialog_id,
                    )
                    if send_cancelled:
                        try:
                            await self._db.repos.generation_runs.set_metadata(
                                run.id, {"unconfirmed_targets": [_target_key(target)]}
                            )
                        except asyncio.CancelledError as exc:
                            raise _PublishUncertaintyPersistenceError(
                                f"Cancellation interrupted persistence of uncertain send for "
                                f"{_target_key(target)}"
                            ) from exc
                        except Exception as exc:
                            raise _PublishUncertaintyPersistenceError(
                                f"Could not persist uncertain send for {_target_key(target)}"
                            ) from exc
                        raise asyncio.CancelledError from None
                    return PublishResult(
                        success=False,
                        error="Timeout — delivery unconfirmed",
                        uncertain=True,
                        phone=acquired_phone,
                        dialog_id=target.dialog_id,
                    )

            except asyncio.CancelledError:
                # Dispatcher shutdown can cancel either shielded wait while the
                # request is still in flight. Persist uncertainty before the
                # publish claim is released, then propagate cancellation.
                await self._persist_cancelled_uncertainty(run, target, send_task, session)
                raise

            delivery_confirmed = True
            # Sent-messages registry (#1893): one row per delivered id.
            # The uncertain/timeout paths above record nothing — no
            # confirmed id to dedupe or join the deletion store by.
            try:
                await self._record_publish(
                    acquired_phone=acquired_phone,
                    entity=entity,
                    recipient=target.dialog_id,
                    msg=msg,
                    text=run.generated_text,
                    ref=run.id,
                )
            except asyncio.CancelledError as exc:
                # Telegram has already returned the post; only the accounting
                # write is interrupted (#2344 review). The outer finally must
                # not release the claim — a retry would send the same post
                # again. Fail closed: the claim stays held for an operator.
                raise _PublishUncertaintyPersistenceError(
                    f"Cancellation interrupted the send registry write for {_target_key(target)}"
                ) from exc
            return PublishResult(
                success=True,
                message_id=msg.id if hasattr(msg, "id") else None,
                phone=acquired_phone,
                dialog_id=target.dialog_id,
            )

        except _PublishUncertaintyPersistenceError:
            raise
        except RelayDeliveryUnconfirmedError as exc:
            delivery_uncertain = True
            return PublishResult(
                success=False,
                error=error_text(exc),
                uncertain=True,
                phone=acquired_phone,
                dialog_id=target.dialog_id,
            )
        except asyncio.TimeoutError:
            # A timeout BEFORE the send (client acquisition / flood wait / entity
            # resolution). Nothing was dispatched, so this is a plain failure the
            # run can safely retry — not an unconfirmed delivery.
            logger.error("Timeout publishing to %s:%s", target.phone, target.dialog_id)
            return PublishResult(success=False, error="Timeout")
        except Exception as e:
            logger.exception("Failed to publish to %s:%s", target.phone, target.dialog_id)
            # Flood/throttle refusals carry curated RPC attribution (#1828):
            # which RPC refused and whether anything was dispatched. Anything
            # else keeps its plain message. A refusal that names its wait is a
            # retryable refusal of a target nothing was sent to (#2057).
            error = describe_rpc_failure(e) if isinstance(
                e, (HandledFloodWaitError, TelegramRateLimitedError)
            ) else error_text(e)
            wait = named_wait_sec(e)
            return PublishResult(
                success=False,
                error=error,
                phone=acquired_phone,
                dialog_id=target.dialog_id,
                retry_after_sec=wait or None,
            )
        finally:
            if acquired_phone is not None:
                # New ClientPool releases the exact lease session; older test
                # doubles and integrations still expose the phone-only API.
                try:
                    supports_session = "session" in inspect.signature(pool.release_client).parameters
                except (TypeError, ValueError):
                    supports_session = False
                if supports_session and session is not None:
                    release_coro = pool.release_client(acquired_phone, session=session)
                else:
                    release_coro = pool.release_client(acquired_phone)

                # Do not let shutdown cancellation erase a known successful
                # delivery before publish_run persists its progress.  The
                # release runs in its own task so cancellation is deferred
                # until cleanup completes; ordinary cleanup errors are logged
                # without changing the delivery result either.
                release_task = asyncio.create_task(release_coro)
                release_cancelled = await _await_release_task(release_task)
                if release_cancelled:
                    logger.warning(
                        "Deferred shutdown cancellation until Telegram delivery was recorded for %s",
                        acquired_phone,
                    )
                    if delivery_confirmed or delivery_uncertain:
                        key = _target_key(target)
                        metadata = {
                            "published_targets" if delivery_confirmed else "unconfirmed_targets": [key]
                        }
                        try:
                            await self._db.repos.generation_runs.set_metadata(run.id, metadata)
                        except asyncio.CancelledError as exc:
                            raise _PublishUncertaintyPersistenceError(
                                f"Cancellation interrupted persistence of delivered send for {key}"
                            ) from exc
                        except Exception as exc:
                            raise _PublishUncertaintyPersistenceError(
                                f"Could not persist delivered send for {key}"
                            ) from exc
                    raise asyncio.CancelledError

    async def _resolve_entity(
        self,
        session,
        phone: str,
        target: PipelineTarget,
    ):
        """Resolve dialog_id to entity."""
        try:
            resolver = getattr(self._client_pool, "resolve_dialog_entity", None)
            if callable(resolver):
                return await resolver(session, phone, target.dialog_id, target.dialog_type)

            return await session.resolve_input_entity(target.dialog_id)
        except Exception as e:
            logger.warning("Could not resolve dialog_id %s: %s", target.dialog_id, e)
            return None

    async def preview_targets(self, pipeline_id: int) -> list[dict]:
        """Get preview info about pipeline targets."""
        targets = await self._db.repos.content_pipelines.list_targets(pipeline_id)
        return [
            {
                "phone": target.phone,
                "dialog_id": target.dialog_id,
                "title": target.title,
                "type": target.dialog_type,
            }
            for target in targets
        ]
