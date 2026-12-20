from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from claude_agent_sdk import tool
from mcp.types import ToolAnnotations

from tg_agent.agent.tools._photo_loader_runtime import (
    photo_auto_upload_service,
    photo_task_service,
    resolve_photo_target,
    split_file_paths,
)
from tg_agent.agent.tools._registry import (
    ToolInputError,
    _text_response,
    arg_bool,
    arg_int,
    is_affirmative,
    require_confirmation,
)
from tg_agent.agent.tools.photo_loader_schemas import (
    CANCEL_PHOTO_ITEM_SCHEMA,
    CREATE_AUTO_UPLOAD_SCHEMA,
    CREATE_PHOTO_BATCH_SCHEMA,
    DELETE_AUTO_UPLOAD_SCHEMA,
    PUBLISH_PHOTO_BATCH_SCHEMA,
    RUN_PHOTO_DUE_SCHEMA,
    SCHEDULE_PHOTOS_SCHEMA,
    SEND_PHOTOS_NOW_SCHEMA,
    TOGGLE_AUTO_UPLOAD_SCHEMA,
    UPDATE_AUTO_UPLOAD_SCHEMA,
)
from tg_agent.models import PhotoAutoUploadJob, PhotoSendMode
from tg_agent.utils.datetime import parse_required_schedule_datetime


def register_send_tools(db: Any, ctx: Any, client_pool: Any) -> list[Any]:
    tools: list[Any] = []

    @tool(
        "send_photos_now",
        "⚠️ Send photos to a Telegram dialog immediately. "
        "target = dialog_id from list_photo_dialogs (or 'me'). "
        "file_paths = comma-separated server-local paths. mode: album/separate. "
        "Ask for confirmation first.",
        SEND_PHOTOS_NOW_SCHEMA,
    )
    async def send_photos_now(args):
        pool_gate = ctx.require_pool("Отправка фото")
        if pool_gate:
            return pool_gate
        phone, err = await ctx.resolve_phone(args.get("phone", ""))
        if err:
            return err
        perm_gate = await ctx.require_phone_permission(phone, "send_photos_now")
        if perm_gate:
            return perm_gate
        gate = require_confirmation("отправит фото в Telegram-диалог", args)
        if gate:
            return gate
        try:
            svc = photo_task_service(db, client_pool)
            target = args.get("target", "")
            files = split_file_paths(args.get("file_paths", ""))
            mode = args.get("mode", "album")
            caption = args.get("caption")
            if not phone or not target or not files:
                return _text_response("Ошибка: phone, target и file_paths обязательны.")
            photo_target = await resolve_photo_target(client_pool, phone, target)
            result = await svc.send_now(
                phone=phone,
                target=photo_target,
                file_paths=files,
                mode=mode,
                caption=caption,
            )
            if result.error:
                # Some files are live, some failed: the item is COMPLETED on
                # purpose (#864). Say what went out, or the whole list is rerun
                # and the live files are published twice (#1981).
                sent_ids = result.telegram_message_ids or []
                return _text_response(
                    f"Фото отправлены не все: {len(sent_ids)} из {len(result.file_paths)} файл(ов), "
                    f"id сообщений {sent_ids}; {result.error}. "
                    "Отправленные уже в чате — повтори только оставшиеся."
                )
            return _text_response(f"Фото отправлены. Item id={result.id}, status={result.status}")
        except Exception as exc:
            return _text_response(f"Ошибка отправки фото: {exc}")

    tools.append(send_photos_now)

    @tool(
        "schedule_photos",
        "⚠️ Schedule photos to be sent at a specific time. "
        "target = dialog_id from list_photo_dialogs. "
        "schedule_at = ISO datetime (e.g. '2025-12-31T10:00:00'). "
        "file_paths = comma-separated server-local paths. Ask for confirmation first.",
        SCHEDULE_PHOTOS_SCHEMA,
    )
    async def schedule_photos(args):
        pool_gate = ctx.require_pool("Планирование фото")
        if pool_gate:
            return pool_gate
        phone, err = await ctx.resolve_phone(args.get("phone", ""))
        if err:
            return err
        perm_gate = await ctx.require_phone_permission(phone, "schedule_photos")
        if perm_gate:
            return perm_gate
        gate = require_confirmation("запланирует отправку фото", args)
        if gate:
            return gate
        try:
            svc = photo_task_service(db, client_pool)
            target = args.get("target", "")
            files = split_file_paths(args.get("file_paths", ""))
            schedule_at_str = args.get("schedule_at", "")
            mode = args.get("mode", "album")
            caption = args.get("caption")
            if not phone or not target or not files or not schedule_at_str:
                return _text_response("Ошибка: phone, target, file_paths и schedule_at обязательны.")
            schedule_at = parse_required_schedule_datetime(schedule_at_str)
            # Resolve 'me'/'self'/dialog-name targets like send_photos_now does — a raw
            # int(target) crashes on the documented 'me' literal (audit #838/10), and a
            # bare id loses target_type="saved" so Saved Messages mis-resolves to a channel.
            photo_target = await resolve_photo_target(client_pool, phone, target)
            result = await svc.schedule_send(
                phone=phone,
                target=photo_target,
                file_paths=files,
                mode=mode,
                schedule_at=schedule_at,
                caption=caption,
            )
            if result.error:
                # What is scheduled is already queued on Telegram: a retry of
                # the whole list queues it twice. Name it and the way back (#1981).
                queued_ids = result.telegram_message_ids or []
                return _text_response(
                    f"Фото запланированы не все: {len(queued_ids)} из {len(result.file_paths)} файл(ов), "
                    f"id сообщений {queued_ids}; {result.error}. "
                    f"Запланированные уже в очереди Telegram — перед повтором отмени их: "
                    f"cancel_photo_item item_id={result.id}."
                )
            return _text_response(f"Фото запланированы на {schedule_at}. Item id={result.id}")
        except Exception as exc:
            return _text_response(f"Ошибка планирования фото: {exc}")

    tools.append(schedule_photos)

    @tool(
        "cancel_photo_item",
        "⚠️ Cancel a scheduled photo item. item_id from list_photo_items. Ask user for confirmation first.",
        CANCEL_PHOTO_ITEM_SCHEMA,
    )
    async def cancel_photo_item(args):
        item_id = args.get("item_id")
        if item_id is None:
            return _text_response("Ошибка: item_id обязателен.")
        gate = require_confirmation(f"отменит запланированное фото item_id={item_id}", args)
        if gate:
            return gate
        try:
            svc = photo_task_service(db, client_pool)
            # The service says why a cancel did not happen: the photo may be
            # out already (#2076), and "maybe already sent" is not the same.
            # When the cancelled row still names a photo that is out (#2077),
            # the answer says so too.
            result = await svc.cancel_item_result(int(item_id))
            if result.cancelled:
                note = f" {result.reason}" if result.reason else ""
                return _text_response(f"Фото item_id={item_id} отменено.{note}")
            if result.uncertain:
                # Past the schedule time the answer does not say whether the
                # photo went out (#2076): not a cancel that failed — one that
                # another attempt could settle.
                return _text_response(f"Отмена item_id={item_id} не подтверждена: исход неизвестен. {result.reason}")
            return _text_response(f"Не удалось отменить item_id={item_id}: {result.reason}")
        except Exception as exc:
            return _text_response(f"Ошибка отмены фото: {exc}")

    tools.append(cancel_photo_item)
    return tools


def register_batch_write_tools(db: Any, ctx: Any, client_pool: Any) -> list[Any]:
    tools: list[Any] = []

    @tool(
        "create_photo_batch",
        "⚠️ Create a photo batch for sending to a Telegram dialog. "
        "Params: phone, target (dialog_id), file_paths (comma-sep), caption. "
        "Ask user for confirmation first.",
        CREATE_PHOTO_BATCH_SCHEMA,
    )
    async def create_photo_batch(args):
        pool_gate = ctx.require_pool("Создание батча фото")
        if pool_gate:
            return pool_gate
        phone, err = await ctx.resolve_phone(args.get("phone", ""))
        if err:
            return err
        perm_gate = await ctx.require_phone_permission(phone, "create_photo_batch")
        if perm_gate:
            return perm_gate
        target = args.get("target", "")
        files = split_file_paths(args.get("file_paths", ""))
        caption = args.get("caption")
        if not target or not files:
            return _text_response("Ошибка: target и file_paths обязательны.")
        gate = require_confirmation(
            f"создаст батч фото для отправки: файлы={files}, target={target}", args
        )
        if gate:
            return gate
        try:
            svc = photo_task_service(db, client_pool)
            # All files in ONE entry so normalize_mode sees len(files)>1 and keeps
            # ALBUM. Splitting one-entry-per-file downgrades ALBUM→SEPARATE because
            # each entry has len==1 (#1180). The entry contract matches
            # PhotoTaskService.create_batch (reads entry["files"], a list) and the
            # web manifest shape {"files": [...]} (#1126). "at" is still required
            # by the manifest parser, but create_batch stores items as HELD until
            # publish_photo_batch explicitly moves them into the due queue (#1173).
            now_iso = datetime.now(timezone.utc).isoformat()
            entries = [{"files": files, "at": now_iso}]
            # Resolve 'me'/'self'/dialog-name targets like send/schedule do — a raw
            # int(target) crashes on the documented 'me' literal (#1126), and a bare
            # id loses target_type="saved" so Saved Messages mis-resolves to a channel.
            photo_target = await resolve_photo_target(client_pool, phone, target)
            batch_id = await svc.create_batch(
                phone=phone,
                target=photo_target,
                entries=entries,
                caption=caption,
            )
            return _text_response(f"Батч создан: id={batch_id}")
        except Exception as exc:
            return _text_response(f"Ошибка создания батча: {exc}")

    tools.append(create_photo_batch)

    @tool(
        "publish_photo_batch",
        "⚠️ Publish a held photo batch into the local due queue. "
        "After publish, cron/run_photo_due may send the batch items to Telegram. "
        "Ask user for confirmation first.",
        PUBLISH_PHOTO_BATCH_SCHEMA,
    )
    async def publish_photo_batch(args):
        batch_id = args.get("batch_id")
        if batch_id is None:
            return _text_response("Ошибка: batch_id обязателен.")
        gate = require_confirmation(f"опубликует батч фото batch_id={batch_id} в очередь отправки", args)
        if gate:
            return gate
        try:
            svc = photo_task_service(db, client_pool)
            published = await svc.publish_batch(int(batch_id))
            if published:
                return _text_response(f"Батч опубликован: id={batch_id}, items={published}")
            return _text_response(f"Не удалось опубликовать batch_id={batch_id} (нет held items).")
        except Exception as exc:
            return _text_response(f"Ошибка публикации батча: {exc}")

    tools.append(publish_photo_batch)

    @tool(
        "run_photo_due",
        "⚠️ Process all due photo items and auto-upload jobs (sends to Telegram). "
        "Ask user for confirmation first. Pass dry_run=true to preview what would be "
        "sent without sending anything (no confirmation needed).",
        RUN_PHOTO_DUE_SCHEMA,
    )
    async def run_photo_due(args):
        pool_gate = ctx.require_pool("Обработка фото")
        if pool_gate:
            return pool_gate
        # bool("false") is True — a JSON-string dry_run="false" would silently force
        # preview-only and never actually send; coerce via is_affirmative (#1115).
        dry_run = arg_bool(args, "dry_run", False)
        if dry_run:
            # Preview only — no send, no mark, no state change. Skip the confirmation
            # gate (nothing happens) and the photo-item path (it has no dry-run).
            try:
                auto_svc = photo_auto_upload_service(db, client_pool)
                previews = await auto_svc.run_due(dry_run=True)
                if not isinstance(previews, list):  # defensive: dry_run always returns a list
                    return _text_response("Ошибка обработки фото: неожиданный ответ dry-run.")
                if not previews:
                    return _text_response("[dry-run] Нет due авто-заданий — отправлять нечего.")
                lines = [f"[dry-run] Отправилось бы {len(previews)} авто-задани(е/я/й); ничего не отправлено:"]
                for preview in previews:
                    title = preview.target_title or preview.target_dialog_id
                    lines.append(
                        f"  job #{preview.job_id} → {title} "
                        f"(dialog_id={preview.target_dialog_id}, mode={preview.send_mode.value}): "
                        f"{len(preview.files)} файл(ов)"
                    )
                    lines.extend(f"    - {file_path}" for file_path in preview.files)
                return _text_response("\n".join(lines))
            except Exception as exc:
                return _text_response(f"Ошибка обработки фото: {exc}")
        gate = require_confirmation("отправит все запланированные фото в Telegram", args)
        if gate:
            return gate
        try:
            tasks_svc = photo_task_service(db, client_pool)
            auto_svc = photo_auto_upload_service(db, client_pool)
            items = await tasks_svc.run_due()
            jobs = await auto_svc.run_due()
            # A claimed item whose send failed is in `items`; say how many (#1969).
            # One a flood left pending again waits for its window (#2054): said apart.
            not_sent = f", не отправлено={tasks_svc.last_run_failed}" if tasks_svc.last_run_failed else ""
            deferred = tasks_svc.last_run_deferred
            waiting = (
                f", отложено={deferred}: " + "; ".join(tasks_svc.last_run_errors[:5])
                if deferred
                else ""
            )
            # A scheduled item past its time is no due work (#2076): the run read
            # the chat for its post and completed it (#2330) — not among the items.
            settled = tasks_svc.last_run_settled
            confirmed = f", подтверждено в чате={settled}" if settled else ""
            return _text_response(f"Обработано: items={items}, auto_jobs={jobs}{not_sent}{waiting}{confirmed}")
        except Exception as exc:
            return _text_response(f"Ошибка обработки фото: {exc}")

    tools.append(run_photo_due)
    return tools


def register_auto_write_tools(db: Any, ctx: Any, client_pool: Any) -> list[Any]:
    tools: list[Any] = []

    @tool(
        "toggle_auto_upload",
        "Toggle an auto-upload job active/paused. job_id from list_auto_uploads.",
        TOGGLE_AUTO_UPLOAD_SCHEMA,
    )
    async def toggle_auto_upload(args):
        job_id = args.get("job_id")
        if job_id is None:
            return _text_response("Ошибка: job_id обязателен.")
        try:
            svc = photo_auto_upload_service(db, client_pool)
            job = await svc.get_job(int(job_id))
            if job is None:
                return _text_response(f"Автозагрузка id={job_id} не найдена.")
            await svc.update_job(int(job_id), is_active=not job.is_active)
            status = "активирована" if not job.is_active else "приостановлена"
            return _text_response(f"Автозагрузка id={job_id} {status}.")
        except Exception as exc:
            return _text_response(f"Ошибка переключения автозагрузки: {exc}")

    tools.append(toggle_auto_upload)

    @tool(
        "delete_auto_upload",
        "⚠️ DANGEROUS: Delete an auto-upload job. job_id from list_auto_uploads. "
        "Always ask user for confirmation first.",
        DELETE_AUTO_UPLOAD_SCHEMA,
        annotations=ToolAnnotations(destructiveHint=True),
    )
    async def delete_auto_upload(args):
        job_id = args.get("job_id")
        if job_id is None:
            return _text_response("Ошибка: job_id обязателен.")
        gate = require_confirmation(f"удалит автозагрузку id={job_id}", args)
        if gate:
            return gate
        try:
            svc = photo_auto_upload_service(db, client_pool)
            await svc.delete_job(int(job_id))
            return _text_response(f"Автозагрузка id={job_id} удалена.")
        except Exception as exc:
            return _text_response(f"Ошибка удаления автозагрузки: {exc}")

    tools.append(delete_auto_upload)

    @tool(
        "create_auto_upload",
        "⚠️ Create an auto-upload job to send photos from a server-side folder on a schedule. "
        "target = dialog_id from list_photo_dialogs. mode: album/separate. Ask for confirmation first.",
        CREATE_AUTO_UPLOAD_SCHEMA,
    )
    async def create_auto_upload(args):
        pool_gate = ctx.require_pool("Создание автозагрузки")
        if pool_gate:
            return pool_gate
        phone, err = await ctx.resolve_phone(args.get("phone", ""))
        if err:
            return err
        perm_gate = await ctx.require_phone_permission(phone, "create_auto_upload")
        if perm_gate:
            return perm_gate
        folder_path = args.get("folder_path", "")
        target = args.get("target", "")
        interval = int(args.get("interval_minutes", 60))
        mode = args.get("mode", "album")
        caption = args.get("caption")
        if not target or not folder_path:
            return _text_response("Ошибка: target и folder_path обязательны.")
        gate = require_confirmation(
            f"создаст автозагрузку фото: folder={folder_path}, target={target}", args
        )
        if gate:
            return gate
        try:
            svc = photo_auto_upload_service(db, client_pool)
            # Resolve 'me'/'self'/dialog-name targets like send/schedule do — a raw
            # int(target) crashes on the documented 'me' literal (#1126), and a bare
            # id loses target_type="saved" so Saved Messages mis-resolves to a channel.
            pt = await resolve_photo_target(client_pool, phone, target)
            job_id = await svc.create_job(
                PhotoAutoUploadJob(
                    phone=phone,
                    target_dialog_id=pt.dialog_id,
                    target_title=pt.title,
                    target_type=pt.target_type,
                    folder_path=folder_path,
                    send_mode=PhotoSendMode(mode),
                    caption=caption,
                    interval_minutes=interval,
                )
            )
            return _text_response(f"Автозагрузка создана: id={job_id}")
        except Exception as exc:
            return _text_response(f"Ошибка создания автозагрузки: {exc}")

    tools.append(create_auto_upload)

    @tool(
        "update_auto_upload",
        "⚠️ Update an existing auto-upload job settings. job_id from list_auto_uploads. "
        "mode: album/separate. Ask user for confirmation first.",
        UPDATE_AUTO_UPLOAD_SCHEMA,
    )
    async def update_auto_upload(args):
        job_id = args.get("job_id")
        if job_id is None:
            return _text_response("Ошибка: job_id обязателен.")
        # Three-state: None leaves is_active unchanged; only coerce when present, so a
        # JSON-string is_active="false" deactivates instead of staying truthy (#1115).
        raw_is_active = args.get("is_active")
        is_active = is_affirmative(raw_is_active) if raw_is_active is not None else None
        # Validate the interval BEFORE writing: arg_int turns a non-numeric value into a
        # friendly ToolInputError (instead of an unhandled ValueError escaping the
        # handler), and a sub-1 value would violate PhotoAutoUploadJob.interval_minutes
        # (Field ge=1) and poison every later get/list_auto_jobs read — reject it up
        # front rather than corrupt the job (#1115 cycle-review, Codex finding).
        # Validate the interval BEFORE writing: arg_int turns a non-numeric value into a
        # friendly ToolInputError (instead of an unhandled ValueError escaping the
        # handler), and a sub-1 value would violate PhotoAutoUploadJob.interval_minutes
        # (Field ge=1) and poison every later get/list_auto_jobs read — reject it up
        # front rather than corrupt the job (#1115 cycle-review, Codex finding).
        try:
            interval_minutes = arg_int(args, "interval_minutes")
        except ToolInputError as exc:
            return exc.to_response()
        if interval_minutes is not None and interval_minutes < 1:
            return _text_response("Ошибка: interval_minutes должен быть >= 1.")
        changes = []
        if args.get("folder_path"):
            changes.append(f"folder={args['folder_path']}")
        if args.get("mode"):
            changes.append(f"mode={args['mode']}")
        if interval_minutes is not None:
            changes.append(f"interval={interval_minutes}m")
        if is_active is not None:
            changes.append(f"active={is_active}")
        desc = f"обновит автозагрузку id={job_id}"
        if changes:
            desc += f" ({', '.join(changes)})"
        gate = require_confirmation(desc, args)
        if gate:
            return gate
        try:
            svc = photo_auto_upload_service(db, client_pool)
            existing = await svc.get_job(int(job_id))
            if existing is None:
                return _text_response(f"Автозагрузка id={job_id} не найдена.")
            mode_str = args.get("mode")
            await svc.update_job(
                int(job_id),
                folder_path=args.get("folder_path"),
                send_mode=PhotoSendMode(mode_str) if mode_str else None,
                caption=args.get("caption"),
                interval_minutes=interval_minutes,
                is_active=is_active,
            )
            return _text_response(f"Автозагрузка id={job_id} обновлена.")
        except Exception as exc:
            return _text_response(f"Ошибка обновления автозагрузки: {exc}")

    tools.append(update_auto_upload)
    return tools
