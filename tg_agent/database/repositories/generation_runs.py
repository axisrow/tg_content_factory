"""Репозиторий запусков генерации контента (таблица ``generation_runs``).

Доступ через `db.repos.generation_runs`. Хранит жизненный цикл одного запуска
пайплайна: сгенерированный текст/картинку, статус выполнения (status) и
отдельный статус модерации (moderation_status: pending → approved/rejected →
published, #1036), A/B-варианты и оценку качества. Запись идёт через
locked-хелперы Database (execute_write/transaction).
"""

from __future__ import annotations

import logging
import os
from typing import TYPE_CHECKING

import aiosqlite

from tg_agent.database.pool import ReadConnection
from tg_agent.models import GenerationRun
from tg_agent.utils.datetime import parse_datetime
from tg_agent.utils.json import safe_json_dumps, safe_json_loads
from tg_agent.utils.process_identity import holder_alive, process_start_identity

if TYPE_CHECKING:
    from tg_agent.database.facade import Database

logger = logging.getLogger(__name__)

# A moderation write from these states is a no-op: ``publishing`` is owned by the
# claim/release/refresh trio and ``published`` only by set_published_at (#1234).
# The second clause is the provenance guard (#1315): an automatic write never
# overrides a human moderation decision. Parameters: (status, origin, run_id, origin).
_MODERATION_UPDATE_SQL = (
    "UPDATE generation_runs SET moderation_status = ?, moderation_origin = ?, "
    "updated_at = datetime('now') "
    "WHERE id = ? AND moderation_status NOT IN ('publishing', 'published') "
    "AND (? = 'human' OR moderation_origin != 'human')"
)
# The run's metadata as the JSON functions read it: a NULL or invalid blob is ``{}``.
_METADATA_JSON = "CASE WHEN json_valid(metadata) THEN metadata ELSE '{}' END"
# The keys a claim writes on the run; a release takes them all back.
_CLAIM_KEYS = ("publish_recovery_guard", "publish_claim", "publish_in_flight")
_CLAIM_KEYS_SQL = ", ".join(f"'$.{key}'" for key in _CLAIM_KEYS)
# The statuses a claim is taken from — and so the ones a release gives back.
_CLAIMED_FROM_STATUSES = ("approved", "published")
# A publish claim is a lease (#2344): past this age a claim whose publisher is
# gone is released. The publish loop renews updated_at before each target, and
# ten minutes is well above the 120-second Telegram send timeout.
PUBLISH_CLAIM_LEASE_SECONDS = 600


def _publish_holder_alive(metadata: object) -> bool:
    """Whether a claimed run's ``$.publish_claim`` names a process running now."""
    claim = metadata.get("publish_claim") if isinstance(metadata, dict) else None
    if not isinstance(claim, dict):
        return False
    return holder_alive(claim.get("pid"), claim.get("start_identity"))


def _publish_claimed_from(metadata: object) -> str:
    """The status a claimed run's claim was taken from; ``approved`` where the claim does not say."""
    claim = metadata.get("publish_claim") if isinstance(metadata, dict) else None
    if isinstance(claim, dict) and claim.get("previous_status") in _CLAIMED_FROM_STATUSES:
        return str(claim["previous_status"])
    return "approved"


def publish_send_unaccounted(metadata: object) -> str | None:
    """The target of a claimed run's send that left with no recorded outcome, or ``None``.

    A publisher marks the claim with the target it is sending to and the write
    that records the outcome — delivered or unconfirmed — takes the mark back
    (#2344). A mark that is still there names a send that may already be out,
    so the release of such a claim records the target as unconfirmed before
    the claim goes (#1383): a retry never sends to it again, and
    ``pipeline resolve-unconfirmed`` is the operator's verb (#1261).
    """
    if not isinstance(metadata, dict):
        return None
    in_flight = metadata.get("publish_in_flight")
    if not in_flight:
        return None
    recorded = set(metadata.get("published_targets") or []) | set(metadata.get("unconfirmed_targets") or [])
    return None if in_flight in recorded else str(in_flight)


class GenerationRunsRepository:
    """CRUD и переходы статусов запусков генерации (`generation_runs`)."""

    def __init__(
        self,
        db: ReadConnection,
        *,
        database: "Database | None" = None,
    ):
        self._db = db
        self._database = database

    @staticmethod
    def _to_generation_run(row: aiosqlite.Row) -> GenerationRun:
        metadata = safe_json_loads(row["metadata"])
        quality_issues = safe_json_loads(row["quality_issues"]) if "quality_issues" in row.keys() else None
        variants = safe_json_loads(row["variants"]) if "variants" in row.keys() else None

        return GenerationRun(
            id=row["id"],
            pipeline_id=row["pipeline_id"],
            status=row["status"],
            prompt=row["prompt"],
            generated_text=row["generated_text"],
            metadata=metadata,
            image_url=row["image_url"] if "image_url" in row.keys() else None,
            moderation_status=(
                row["moderation_status"] if "moderation_status" in row.keys() else "pending"
            )
            or "pending",
            moderation_origin=(
                row["moderation_origin"] if "moderation_origin" in row.keys() else "auto"
            )
            or "auto",
            quality_score=row["quality_score"] if "quality_score" in row.keys() else None,
            quality_issues=quality_issues,
            variants=variants,
            selected_variant=row["selected_variant"] if "selected_variant" in row.keys() else None,
            published_at=parse_datetime(row["published_at"] if "published_at" in row.keys() else None),
            created_at=parse_datetime(row["created_at"]),
            updated_at=parse_datetime(row["updated_at"]),
        )

    async def create_run(self, pipeline_id: int | None, prompt: str) -> int:
        """Создать запуск в статусе ``pending`` для пайплайна и промпта; вернуть его id."""
        assert self._database is not None, (
            "GenerationRunsRepository.create_run requires a Database reference"
        )
        cur = await self._database.execute_write(
            ("INSERT INTO generation_runs (pipeline_id, status, prompt, created_at) "
             "VALUES (?, 'pending', ?, datetime('now'))"),
            (pipeline_id, prompt),
        )
        return cur.lastrowid or 0

    async def set_status(self, run_id: int, status: str, metadata: dict | None = None) -> None:
        """Обновить статус выполнения запуска; при переданном ``metadata`` — заодно перезаписать JSON-метаданные."""
        assert self._database is not None, (
            "GenerationRunsRepository.set_status requires a Database reference"
        )
        if metadata is not None:
            await self._database.execute_write(
                ("UPDATE generation_runs SET status = ?, metadata = ?, "
                 "updated_at = datetime('now') WHERE id = ?"),
                (status, safe_json_dumps(metadata, ensure_ascii=False), run_id),
            )
        else:
            await self._database.execute_write(
                "UPDATE generation_runs SET status = ?, updated_at = datetime('now') WHERE id = ?",
                (status, run_id),
            )

    async def save_result(
        self, run_id: int, generated_text: str, metadata: dict | None = None
    ) -> None:
        """Сохранить сгенерированный текст и метаданные, переводя запуск в статус ``completed``."""
        assert self._database is not None, (
            "GenerationRunsRepository.save_result requires a Database reference"
        )
        await self._database.execute_write(
            ("UPDATE generation_runs SET generated_text = ?, metadata = ?, status = 'completed', "
             "updated_at = datetime('now') WHERE id = ?"),
            (generated_text, safe_json_dumps(metadata or {}, ensure_ascii=False), run_id),
        )

    async def set_moderation_status(
        self,
        run_id: int,
        status: str,
        *,
        origin: str = "auto",
        actor: str | None = None,
        reason: str | None = None,
    ) -> int:
        """Set the run's moderation lifecycle state (issue #1036).

        Valid values and what they mean for the content cycle:

        - ``pending``   — awaiting a human moderation decision. Only reachable
          for MODERATED pipelines; it is the create_run / DB default. AUTO
          content never rests here (it has no human review).
        - ``approved``  — cleared for publishing. Set by a human approve action
          (MODERATED) or automatically the moment an AUTO run finishes
          generating (so AUTO skips ``pending`` entirely).
        - ``rejected``  — a human declined the draft; it will not be published.
        - ``published`` — delivered to every target. Set atomically together with
          ``published_at`` by :meth:`set_published_at`; never set here directly.

        Invariant: a run is never simultaneously ``pending`` and carrying a
        ``published_at``. ``list_pending_moderation`` surfaces ``pending`` +
        ``approved`` (drafts and approved-but-not-yet-delivered runs).

        State machine (issue 1234): a moderation decision must not flip a
        terminal publish state — ``publishing`` is owned by the claim/release/
        refresh trio and ``published`` only by :meth:`set_published_at`. The
        guard lives in the WHERE clause so the check and the write stay
        atomic; writes from those states are no-ops. Re-decisions between
        non-terminal states (``approved`` ↔ ``rejected``) stay allowed.

        Provenance (#1315): ``origin='human'`` is an operator decision — it is
        stored in ``moderation_origin`` and journaled. An automatic write
        (``origin='auto'``: the AUTO pipeline, an agent without the owner's
        confirmed request) never overrides a human decision; the suppressed
        attempt is journaled instead, so a human-rejected run cannot be put back
        into the publish queue behind the operator's back.

        Returns the number of updated rows (0 = no-op or suppressed).
        """
        assert self._database is not None, (
            "GenerationRunsRepository.set_moderation_status requires a Database reference"
        )
        async with self._database.transaction() as conn:
            return await self._apply_moderation_decision(
                conn, run_id, status, origin=origin, actor=actor, reason=reason
            )

    async def _apply_moderation_decision(
        self,
        conn: aiosqlite.Connection,
        run_id: int,
        status: str,
        *,
        origin: str,
        actor: str | None,
        reason: str | None,
    ) -> int:
        """Guarded moderation write + journal entry inside the caller's transaction."""
        assert self._database is not None
        cur = await conn.execute(
            "SELECT moderation_status, moderation_origin FROM generation_runs WHERE id = ?",
            (run_id,),
        )
        row = await cur.fetchone()
        if row is None:
            return 0
        cur = await conn.execute(_MODERATION_UPDATE_SQL, (status, origin, run_id, origin))
        rowcount = cur.rowcount or 0
        suppressed = rowcount == 0 and origin != "human" and row["moderation_origin"] == "human"
        if suppressed:
            logger.warning(
                "Suppressed automatic moderation decision: run_id=%s %s -> %s; "
                "human decision is authoritative",
                run_id,
                row["moderation_status"],
                status,
            )
        if suppressed or (rowcount > 0 and origin == "human"):
            await self._database.repos.decisions.record(
                entity="generation_run",
                entity_key=run_id,
                field="moderation_status",
                old_value=row["moderation_status"],
                new_value=status,
                origin=origin,
                actor=actor,
                reason=reason,
                commit=False,
            )
        return rowcount

    async def claim_for_publish(self, run_id: int, expected_status: str) -> bool:
        """Atomically claim a run so concurrent publishers cannot both send it.

        The claim names its holder (#2344): ``$.publish_claim`` carries the
        pid and start identity of the claiming process (the #2125 pair), so
        :meth:`release_expired_publish_claims` tells a publisher that is still
        sending from one whose process is gone — and the status the claim was
        taken from, ``approved`` or ``published``, which a release gives back.
        """
        assert self._database is not None, (
            "GenerationRunsRepository.claim_for_publish requires a Database reference"
        )
        try:
            start_identity = process_start_identity(os.getpid())
        except OSError:
            # A host without a way to read the identity (no `ps` executable,
            # non-Linux without one — #2344 review) still claims: the holder is
            # written without a verifiable identity, and the sweep keeps such
            # a claim for manual reconciliation instead of judging it dead.
            start_identity = None
        holder = safe_json_dumps(
            {
                "pid": os.getpid(),
                "start_identity": start_identity,
                "previous_status": expected_status,
            },
            ensure_ascii=False,
        )
        cur = await self._database.execute_write(
            ("UPDATE generation_runs SET moderation_status = 'publishing', "
             f"metadata = json_set({_METADATA_JSON}, "
             "'$.publish_recovery_guard', 1, '$.publish_claim', json(?)), updated_at = datetime('now') "
             "WHERE id = ? AND moderation_status IN ('approved', 'published') AND moderation_status = ?"),
            (holder, run_id, expected_status),
        )
        return cur.rowcount == 1

    async def release_publish_claim(self, run_id: int, previous_status: str) -> None:
        """Release a publish claim without overwriting a later state.

        The guard key and the holder go with it (#2344): a released claim is
        an ordinary run again, and a later recovery or sweep finds no claim
        of it to release.
        """
        assert self._database is not None, (
            "GenerationRunsRepository.release_publish_claim requires a Database reference"
        )
        await self._database.execute_write(
            ("UPDATE generation_runs SET moderation_status = ?, "
             f"metadata = json_remove({_METADATA_JSON}, {_CLAIM_KEYS_SQL}), "
             "updated_at = datetime('now') "
             "WHERE id = ? AND moderation_status = 'publishing'"),
            (previous_status, run_id),
        )

    async def refresh_publish_claim(self, run_id: int) -> None:
        """Renew the publish lease while a long-running send is in progress."""
        assert self._database is not None, (
            "GenerationRunsRepository.refresh_publish_claim requires a Database reference"
        )
        await self._database.execute_write(
            "UPDATE generation_runs SET updated_at = datetime('now') "
            "WHERE id = ? AND moderation_status = 'publishing'",
            (run_id,),
        )

    async def mark_publish_in_flight(self, run_id: int, target_key: str) -> None:
        """Say on the claim that a send to ``target_key`` is leaving (#2344).

        The mark stays until the write that records the send's outcome —
        delivered or unconfirmed — takes it back, so a publisher that dies in
        between leaves it on the row: see :func:`publish_send_unaccounted`.
        """
        assert self._database is not None, (
            "GenerationRunsRepository.mark_publish_in_flight requires a Database reference"
        )
        await self._database.execute_write(
            ("UPDATE generation_runs SET "
             f"metadata = json_set({_METADATA_JSON}, '$.publish_in_flight', ?), "
             "updated_at = datetime('now') "
             "WHERE id = ? AND moderation_status = 'publishing'"),
            (target_key, run_id),
        )

    async def set_moderation_status_bulk(
        self,
        run_ids: list[int],
        status: str,
        *,
        origin: str = "auto",
        actor: str | None = None,
        reason: str | None = None,
    ) -> list[int]:
        """Atomically set ``moderation_status`` for many runs (issue #1041).

        Bulk approve/reject previously looped one autocommit
        :meth:`set_moderation_status` per id, so a failure on id N left ids
        1..N-1 committed with no rollback — a half-applied batch that the tool
        still reported as a full success. Wrapping every id in a single
        ``BEGIN IMMEDIATE`` transaction makes the batch all-or-nothing: a
        mid-batch error rolls the whole update back and propagates so the
        caller can surface the failure instead of a partial-success message.

        Same guards as :meth:`set_moderation_status` (#1234 terminal states,
        #1315 provenance). Returns the ids that were NOT updated (missing,
        terminal, or protected by a human decision) so the caller can report
        them instead of claiming the whole batch.
        """
        assert self._database is not None, (
            "GenerationRunsRepository.set_moderation_status_bulk requires a Database reference"
        )
        if not run_ids:
            return []
        skipped: list[int] = []
        async with self._database.transaction() as conn:
            for run_id in run_ids:
                changed = await self._apply_moderation_decision(
                    conn, run_id, status, origin=origin, actor=actor, reason=reason
                )
                if changed == 0:
                    skipped.append(run_id)
        return skipped

    async def set_image_url(self, run_id: int, image_url: str) -> None:
        """Привязать к запуску URL/путь сгенерированной картинки."""
        assert self._database is not None, (
            "GenerationRunsRepository.set_image_url requires a Database reference"
        )
        await self._database.execute_write(
            "UPDATE generation_runs SET image_url = ?, updated_at = datetime('now') WHERE id = ?",
            (image_url, run_id),
        )

    async def find_orphan_image(
        self, pipeline_id: int, exclude_run_id: int | None = None
    ) -> tuple[int, str] | None:
        """Find a paid-for image a retry can reuse, as ``(source_run_id, url)`` (#1117).

        Image generation is billed per request (#958). The paid POST happens
        before the fallible post-image steps (quality scoring, moderation-status
        alignment) in :meth:`ContentGenerationService.generate`. If one of those
        raises, the run is marked ``failed`` and the periodic ``content_generate``
        scheduler job creates a *brand-new* run on its next tick — a different
        ``run_id``, so an in-run ``image_url`` check cannot dedupe it. Without a
        cross-run guard the retry would generate (and pay for) the image again.

        This returns the most recent **failed** run of the same pipeline that still
        carries an ``image_url`` (paid yet stranded), together with its run id so the
        caller can :meth:`claim_orphan_image` — moving the URL onto the retry run AND
        clearing it on the source in one transaction. Returning the id is what lets
        the orphan be *consumed*: a plain reuse-by-value would leave the failed row
        matchable forever, so every later scheduled post would inherit the same stale
        image (review: Codex, Claude). Consuming it bounds reuse to exactly once.

        The ``status = 'failed'`` filter is deliberate and load-bearing. A run only
        leaves a paid-but-orphaned image behind when it failed *after* the image POST
        (the bug window #1117 closes). A run that is ``completed`` — even one still
        awaiting moderation/publish (``moderation_status`` of ``pending``/``approved``,
        not yet ``published``) — is a legitimate post in flight; its image belongs to
        *that* post. Reusing it for the next scheduled run would make every fresh post
        silently inherit the previous post's picture. Filtering on ``failed`` (not
        merely "not published") scopes reuse to exactly the stranded-after-billing
        case. ``exclude_run_id`` skips the in-flight run itself.
        """
        cur = await self._db.execute(
            (
                "SELECT id, image_url FROM generation_runs "
                "WHERE pipeline_id = ? AND status = 'failed' "
                "AND image_url IS NOT NULL AND image_url != '' "
                "AND id != ? "
                "ORDER BY id DESC LIMIT 1"
            ),
            (pipeline_id, exclude_run_id if exclude_run_id is not None else -1),
        )
        row = await cur.fetchone()
        if not row:
            return None
        return (row["id"], row["image_url"])

    async def claim_orphan_image(
        self, source_run_id: int, target_run_id: int, image_url: str
    ) -> None:
        """Move a stranded paid image from a failed run onto the retry run (#1117).

        Atomically (one transaction) sets ``image_url`` on ``target_run_id`` and
        clears it on ``source_run_id``. Clearing the source is what makes reuse a
        one-shot **transfer**, not an unbounded copy: once consumed, the failed run
        no longer matches :meth:`find_orphan_image`, so a later scheduled post will
        not re-inherit the same image (review: Codex, Claude — the stale-image
        defect). Clearing the source is safe: a ``failed`` run is never published
        (the publish path gates on ``status='completed'``), so its ``image_url`` is
        dead bookkeeping once the live retry owns the picture.
        """
        assert self._database is not None, (
            "GenerationRunsRepository.claim_orphan_image requires a Database reference"
        )
        async with self._database.transaction() as conn:
            await conn.execute(
                "UPDATE generation_runs SET image_url = ?, updated_at = datetime('now') WHERE id = ?",
                (image_url, target_run_id),
            )
            await conn.execute(
                "UPDATE generation_runs SET image_url = NULL, updated_at = datetime('now') WHERE id = ?",
                (source_run_id,),
            )

    async def set_published_at(self, run_id: int) -> None:
        """Отметить запуск опубликованным: ставит ``published_at`` и ``moderation_status='published'`` атомарно.

        Единственный путь, проставляющий ``published_at`` синхронно со статусом
        ``published`` — используйте его, а не ручной
        ``set_moderation_status('published')`` (тот пишет произвольную строку
        статуса и ``published_at`` не трогает), иначе получите published-запуск
        без отметки времени.
        """
        assert self._database is not None, (
            "GenerationRunsRepository.set_published_at requires a Database reference"
        )
        # A human rejection is final (#1315): even a stray caller cannot flip it
        # to ``published``. The real path always comes from a ``publishing`` claim.
        await self._database.execute_write(
            ("UPDATE generation_runs SET published_at = datetime('now'), "
             "moderation_status = 'published', updated_at = datetime('now') WHERE id = ? "
             "AND NOT (moderation_status = 'rejected' AND moderation_origin = 'human')"),
            (run_id,),
        )

    async def set_metadata(self, run_id: int, metadata: dict) -> None:
        """Merge metadata into the run JSON without touching other fields.

        The read and write happen in one transaction. Callers recording
        publish progress pass only the changed key, avoiding stale whole-blob
        writes that could lose a concurrent target update. Target progress
        lists are unioned as well: two publishers may have stale snapshots of
        the same key and both deliveries must remain recorded.
        """
        assert self._database is not None, (
            "GenerationRunsRepository.set_metadata requires a Database reference"
        )
        async with self._database.transaction() as conn:
            cur = await conn.execute("SELECT metadata FROM generation_runs WHERE id = ?", (run_id,))
            row = await cur.fetchone()
            current = safe_json_loads(row[0]) if row else None
            merged = dict(current) if isinstance(current, dict) else {}
            merged.update(metadata)
            for key in ("published_targets", "unconfirmed_targets"):
                if key not in metadata or not metadata[key]:
                    continue
                existing = current.get(key) if isinstance(current, dict) else None
                if isinstance(existing, list):
                    merged[key] = sorted(set(existing) | set(metadata[key]))
            await conn.execute(
                "UPDATE generation_runs SET metadata = ?, updated_at = datetime('now') WHERE id = ?",
                (safe_json_dumps(merged, ensure_ascii=False), run_id),
            )

    async def resolve_unconfirmed_target(self, run_id: int, target: str, *, delivered: bool) -> bool:
        """Resolve one manually checked target from ``unconfirmed_targets``.

        Returns ``False`` when the run/target is not currently unconfirmed.  The
        read-modify-write is atomic so two operators cannot lose a resolution.
        """
        assert self._database is not None, (
            "GenerationRunsRepository.resolve_unconfirmed_target requires a Database reference"
        )
        async with self._database.transaction() as conn:
            cur = await conn.execute("SELECT metadata FROM generation_runs WHERE id = ?", (run_id,))
            row = await cur.fetchone()
            current = safe_json_loads(row[0]) if row else None
            if not isinstance(current, dict):
                return False
            unconfirmed = set(current.get("unconfirmed_targets") or [])
            if target not in unconfirmed:
                return False
            unconfirmed.remove(target)
            current["unconfirmed_targets"] = sorted(unconfirmed)
            if delivered:
                published = set(current.get("published_targets") or [])
                published.add(target)
                current["published_targets"] = sorted(published)
            await conn.execute(
                "UPDATE generation_runs SET metadata = ?, updated_at = datetime('now') WHERE id = ?",
                (safe_json_dumps(current, ensure_ascii=False), run_id),
            )
            return True

    async def set_quality_score(
        self, run_id: int, score: float, issues: list[str] | None = None
    ) -> None:
        """Сохранить оценку качества запуска и (опционально) список выявленных проблем."""
        assert self._database is not None, (
            "GenerationRunsRepository.set_quality_score requires a Database reference"
        )
        issues_json = safe_json_dumps(issues, ensure_ascii=False) if issues else None
        await self._database.execute_write(
            ("UPDATE generation_runs SET quality_score = ?, quality_issues = ?, "
             "updated_at = datetime('now') WHERE id = ?"),
            (score, issues_json, run_id),
        )

    async def set_variants(self, run_id: int, variants: list[str]) -> None:
        """Сохранить список A/B-вариантов текста запуска (issue #1068)."""
        assert self._database is not None, (
            "GenerationRunsRepository.set_variants requires a Database reference"
        )
        await self._database.execute_write(
            "UPDATE generation_runs SET variants = ?, updated_at = datetime('now') WHERE id = ?",
            (safe_json_dumps(variants, ensure_ascii=False), run_id),
        )

    async def select_variant(self, run_id: int, variant_index: int, generated_text: str) -> bool:
        """Сделать выбранный A/B-вариант финальным текстом запуска (issue #1068).

        Заодно обнуляет ``quality_score``/``quality_issues`` — они относились к
        прежнему тексту и были бы устаревшими (см. комментарий ниже).

        ``False`` — запуск ``publishing``/``published``, текст не изменён: что ушло
        в Telegram, то и показывает запуск (#2023). Условие стоит в ``WHERE``:
        проверка и запись — одно выражение, и публикация, случившаяся между чтением
        вызывающего и этой записью, не оставляет запуск с текстом, отличным от поста.
        """
        assert self._database is not None, (
            "GenerationRunsRepository.select_variant requires a Database reference"
        )
        # Selecting a variant changes generated_text, so any existing
        # quality_score/quality_issues belong to the PREVIOUS text and would be
        # stale — a low-quality selected variant could otherwise hide behind a
        # passing score from the base text (review: Codex, #1068). Clear them on
        # every selection; ContentGenerationService re-scores the selected text
        # in its auto-select path, and a manual selection leaves the run
        # honestly unscored until re-evaluated.
        cur = await self._database.execute_write(
            ("UPDATE generation_runs SET generated_text = ?, selected_variant = ?, "
             "quality_score = NULL, quality_issues = NULL, "
             "updated_at = datetime('now') WHERE id = ? "
             "AND moderation_status NOT IN ('publishing', 'published')"),
            (generated_text, variant_index, run_id),
        )
        return cur.rowcount > 0

    async def list_pending_moderation(
        self,
        pipeline_id: int | None = None,
        limit: int = 50,
        offset: int = 0,
        order: str = "newest",
    ) -> list[GenerationRun]:
        """Очередь модерации: запуски со статусом ``pending`` или ``approved``.

        Это черновики и одобренные, но ещё не доставленные. Без ``pipeline_id`` —
        по всем пайплайнам; страница задаётся ``limit``/``offset``, новые первыми.

        ``order``: ``"newest"`` — по ``id DESC`` (очередь модерации);
        ``"created_at_asc"`` — по ``created_at ASC, id ASC`` (календарь
        предстоящих, #1619: усечение страницы не должно менять начало
        отсортированной очереди, поэтому порядок задаётся до LIMIT).

        Запуск, чей пайплайн уже не существует, ни в какую очередь не входит
        (#2350): его нельзя ни одобрить, ни опубликовать — см. :meth:`orphaned`.
        """
        if order == "newest":
            order_sql = "ORDER BY id DESC"
        elif order == "created_at_asc":
            order_sql = "ORDER BY created_at ASC, id ASC"
        else:
            raise ValueError(f"Invalid order: {order!r}")
        live_work_sql = (
            " AND (pipeline_id IS NULL OR EXISTS ("
            "SELECT 1 FROM content_pipelines cp WHERE cp.id = generation_runs.pipeline_id))"
        )
        if pipeline_id is None:
            cur = await self._db.execute(
                "SELECT * FROM generation_runs WHERE moderation_status IN ('pending', 'approved')"
                f"{live_work_sql} {order_sql} LIMIT ? OFFSET ?",
                (limit, offset),
            )
        else:
            cur = await self._db.execute(
                "SELECT * FROM generation_runs WHERE moderation_status IN ('pending', 'approved')"
                f" AND pipeline_id = ?{live_work_sql} {order_sql} LIMIT ? OFFSET ?",
                (pipeline_id, limit, offset),
            )
        rows = await cur.fetchall()
        return [self._to_generation_run(row) for row in rows]

    async def reset_running_on_startup(self) -> int:
        """Reset generation_runs stuck in 'running' state to 'failed' on server startup."""
        assert self._database is not None, (
            "GenerationRunsRepository.reset_running_on_startup requires a Database reference"
        )
        cur = await self._database.execute_write(
            "UPDATE generation_runs SET status = 'failed', updated_at = datetime('now') WHERE status = 'running'",
        )
        # A claim is a lease, not an unconditional reset (#1383): a replacement
        # worker must not release a live publisher during an overlapping
        # rollout — and one whose publisher is gone must not stay publishing
        # for ever (#2344). A claim with no holder on record — a legacy guarded
        # row — is kept: a send may have landed that nothing records, and the
        # operator names it with ``moderation-list --publishing``.
        abandoned = await self.release_expired_publish_claims()
        return (cur.rowcount or 0) + abandoned

    async def release_expired_publish_claims(self) -> int:
        """Release publish claims past their lease whose publisher is gone (#2344).

        Returns how many runs were released. Age alone releases nothing: the
        publish loop renews ``updated_at`` before each target, and a live
        publisher may wait longer than the lease inside one target (a flood
        wait). So the claims past :data:`PUBLISH_CLAIM_LEASE_SECONDS` are read
        and each goes by its holder (``$.publish_claim``, the #2125 pair): a
        process still running keeps its claim, and a holder that is gone is
        released to the status the claim was taken from
        (:func:`_publish_claimed_from`). A claim with no holder on record — a
        guarded row of the version before the holder was written — is not a
        lease this rule can judge: a send may have landed that nothing records,
        so it is kept, ``moderation-list --publishing`` names it, and an
        operator reconciles it (#1383). For the claims that are released, a
        send that left with no recorded outcome is first written into
        ``unconfirmed_targets`` (:func:`publish_send_unaccounted`), so the
        released run is never sent there twice (#1383) and the operator
        settles it with ``pipeline resolve-unconfirmed`` (#1261).
        ``moderation_origin`` is not written: the release gives back what the
        claim took and decides nothing (#1307).
        """
        assert self._database is not None, (
            "GenerationRunsRepository.release_expired_publish_claims requires a Database reference"
        )
        cur = await self._db.execute(
            "SELECT id, metadata FROM generation_runs WHERE moderation_status = 'publishing' "
            "AND updated_at < datetime('now', ?)",
            (f"-{PUBLISH_CLAIM_LEASE_SECONDS} seconds",),
        )
        gone = []
        for row in await cur.fetchall():
            metadata = safe_json_loads(row["metadata"])
            claim = metadata.get("publish_claim") if isinstance(metadata, dict) else None
            if not isinstance(claim, dict):
                continue  # no holder on record: kept, named by --publishing (#2344, #1383)
            if not claim.get("pid") or not claim.get("start_identity"):
                # A holder this rule cannot judge (#2344 review): the identity
                # read failed at claim time (a host without `ps`), and liveness
                # has no answer — a live pid with no recorded identity would
                # read as dead and release a running publisher's claim. Kept
                # for manual reconciliation, named by --publishing.
                continue
            if not _publish_holder_alive(metadata):
                gone.append(row["id"])
        if not gone:
            return 0
        released = 0
        async with self._database.transaction() as conn:
            for run_id in gone:
                released += await self._release_dead_claim(conn, run_id)
        return released

    async def _release_dead_claim(self, conn: aiosqlite.Connection, run_id: int) -> int:
        """Release one expired claim of a gone publisher inside the caller's transaction (#2344).

        The row is read under the lock and written whole, so a resolution an
        operator writes meanwhile is not overwritten. A send that left with no
        recorded outcome is written into ``unconfirmed_targets`` first — the
        write the publisher makes on its own timeout path — and the run goes
        back to the status the claim was taken from.
        """
        cur = await conn.execute(
            "SELECT metadata FROM generation_runs WHERE id = ? AND moderation_status = 'publishing' "
            "AND updated_at < datetime('now', ?)",
            (run_id, f"-{PUBLISH_CLAIM_LEASE_SECONDS} seconds"),
        )
        row = await cur.fetchone()
        if row is None:
            return 0  # released, settled or renewed since the candidates were read
        metadata = safe_json_loads(row["metadata"])
        metadata = dict(metadata) if isinstance(metadata, dict) else {}
        claimed_from = _publish_claimed_from(metadata)
        unaccounted = publish_send_unaccounted(metadata)
        for key in _CLAIM_KEYS:
            metadata.pop(key, None)
        if unaccounted is not None:
            metadata["unconfirmed_targets"] = sorted(
                set(metadata.get("unconfirmed_targets") or []) | {unaccounted}
            )
        cur = await conn.execute(
            "UPDATE generation_runs SET moderation_status = ?, metadata = ?, updated_at = datetime('now') "
            "WHERE id = ? AND moderation_status = 'publishing'",
            (claimed_from, safe_json_dumps(metadata, ensure_ascii=False), run_id),
        )
        return cur.rowcount or 0

    async def list_publishing(
        self,
        pipeline_id: int | None = None,
        limit: int = 50,
    ) -> list[GenerationRun]:
        """Runs claimed for publishing right now, the oldest claim first (#2344).

        A claimed run is in no moderation queue: ``publishing`` is neither
        ``pending`` nor ``approved``, so :meth:`list_pending_moderation` does
        not show it. Without ``pipeline_id`` — across all pipelines.
        """
        where = "moderation_status = 'publishing'"
        params: list[object] = []
        if pipeline_id is not None:
            where += " AND pipeline_id = ?"
            params.append(pipeline_id)
        params.append(limit)
        cur = await self._db.execute(
            f"SELECT * FROM generation_runs WHERE {where} ORDER BY updated_at, id LIMIT ?",
            tuple(params),
        )
        rows = await cur.fetchall()
        return [self._to_generation_run(row) for row in rows]

    async def get(self, run_id: int) -> GenerationRun | None:
        """Один запуск по id, либо ``None`` если такого нет."""
        cur = await self._db.execute("SELECT * FROM generation_runs WHERE id = ?", (run_id,))
        row = await cur.fetchone()
        if not row:
            return None
        return self._to_generation_run(row)

    async def orphaned(self, run: GenerationRun) -> bool:
        """The run names a pipeline that no longer exists — an orphan (#2350).

        Such a run outlived its pipeline: deleted before #2350 cleaned up after
        itself, or written by a generation that ended after the delete. It is no
        live work — reported as orphaned, in no moderation queue, neither
        approved nor published. A run without a pipeline is not an orphan.
        """
        if run.pipeline_id is None:
            return False
        cur = await self._db.execute("SELECT 1 FROM content_pipelines WHERE id = ?", (run.pipeline_id,))
        return await cur.fetchone() is None

    async def generating_run_id(self, pipeline_id: int, *, conn: aiosqlite.Connection) -> int | None:
        """A run of the pipeline a generation still owns (#2350 review): ``running`` —
        the call was claimed and its LLM answer has not come back yet.

        Runs on the caller's transaction connection. The delete refuses it: removed
        under the call, the run's rowid lands in the next run that table hands out,
        and the stale save_result/set_status of the interrupted call would overwrite
        a foreign run. A ``pending`` run is not owned yet — it has no call, and the
        delete cancels the task that would start one.
        """
        cur = await conn.execute(
            "SELECT id FROM generation_runs WHERE pipeline_id = ? AND status = 'running' "
            "ORDER BY id LIMIT 1",
            (pipeline_id,),
        )
        row = await cur.fetchone()
        return int(row["id"]) if row else None

    async def publishing_run_id(self, pipeline_id: int, *, conn: aiosqlite.Connection) -> int | None:
        """A run of the pipeline claimed for publishing right now, the oldest first (#2350).

        Runs on the caller's transaction connection — the delete of the pipeline
        asks before it takes anything (:class:`PipelineDeleteRefusedError`).
        """
        cur = await conn.execute(
            "SELECT id FROM generation_runs WHERE pipeline_id = ? AND moderation_status = 'publishing' "
            "ORDER BY id LIMIT 1",
            (pipeline_id,),
        )
        row = await cur.fetchone()
        return int(row["id"]) if row else None

    async def delete_for_pipeline(self, pipeline_id: int, *, conn: aiosqlite.Connection) -> int:
        """Удалить запуски пайплайна; вернуть число. Внутри транзакции вызывающего (#2350).

        ``conn`` — соединение открытой ``Database.transaction()`` того, кто удаляет
        пайплайн (``ContentPipelinesRepository.delete``): запуски уходят вместе с
        ним или не уходят вовсе.
        """
        cur = await conn.execute("DELETE FROM generation_runs WHERE pipeline_id = ?", (pipeline_id,))
        return cur.rowcount or 0

    async def list_runs_for_calendar(self, days: int = 30) -> list[GenerationRun]:
        """Запуски за последние ``days`` дней (для календаря контента), новые первыми."""
        cur = await self._db.execute(
            "SELECT * FROM generation_runs WHERE created_at >= date('now', ?) ORDER BY created_at DESC",
            (f"-{days} days",),
        )
        rows = await cur.fetchall()
        return [self._to_generation_run(row) for row in rows]

    async def list_by_pipeline(
        self,
        pipeline_id: int,
        limit: int = 20,
        offset: int = 0,
        status: str | None = None,
        moderation_status: str | None = None,
    ) -> list[GenerationRun]:
        """Запуски одного пайплайна, новые первыми; фильтры по ``status`` и
        ``moderation_status`` опциональны, страница — ``limit``/``offset``."""
        where = "pipeline_id = ?"
        params: list[object] = [pipeline_id]
        if status:
            where += " AND status = ?"
            params.append(status)
        if moderation_status:
            where += " AND moderation_status = ?"
            params.append(moderation_status)
        cur = await self._db.execute(
            f"SELECT * FROM generation_runs WHERE {where} ORDER BY id DESC LIMIT ? OFFSET ?",
            (*params, limit, offset),
        )
        rows = await cur.fetchall()
        return [self._to_generation_run(row) for row in rows]

    async def get_calendar_stats(self) -> dict:
        """Return counts grouped by moderation_status, plus published count."""
        cur = await self._db.execute(
            "SELECT moderation_status, COUNT(*) as cnt FROM generation_runs "
            "WHERE moderation_status IN ('pending', 'approved') "
            "GROUP BY moderation_status"
        )
        rows = await cur.fetchall()
        counts = {row["moderation_status"]: int(row["cnt"]) for row in rows}
        cur2 = await self._db.execute(
            "SELECT COUNT(*) as cnt FROM generation_runs "
            "WHERE moderation_status = 'published'"
        )
        row2 = await cur2.fetchone()
        return {
            "pending": counts.get("pending", 0),
            "approved": counts.get("approved", 0),
            "published": int(row2["cnt"]) if row2 else 0,
        }
