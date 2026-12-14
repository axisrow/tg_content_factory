# Фото-загрузчик

Батчевая отправка фото в Telegram-каналы с поддержкой расписания и авто-очереди.

## Отправка фото

Обязательные опции: `--phone`, `--target` (id диалога, `@username` или `me` — «Избранное»)
и `--files` (повторяется на каждый файл). У `schedule-send` — ещё `--at` (ISO-дата/время,
не ближе 15 секунд; без зоны читается как UTC), у `batch-create` — `--manifest` (путь к
JSON/YAML-манифесту).

```bash
python -m tg_agent.main photo-loader send --phone +79001234567 --target me \
  --files photo1.jpg --files photo2.jpg
python -m tg_agent.main photo-loader schedule-send --phone +79001234567 --target me \
  --files photo1.jpg --files photo2.jpg --at "2026-12-25T12:00:00"
python -m tg_agent.main photo-loader batch-create --phone +79001234567 --target me \
  --manifest manifest.json
python -m tg_agent.main photo-loader run-due    # запустить задачи по расписанию
```

## Управление батчами

```bash
python -m tg_agent.main photo-loader batch-list
python -m tg_agent.main photo-loader batch-cancel ITEM_ID
```

## Авто-загрузка

`auto-create` требует `--phone`, `--target`, `--folder` и `--interval` (минуты).

```bash
python -m tg_agent.main photo-loader auto-create --phone +79001234567 --target me \
  --folder ./photos --interval 60
python -m tg_agent.main photo-loader auto-list
python -m tg_agent.main photo-loader auto-update JOB_ID
python -m tg_agent.main photo-loader auto-toggle JOB_ID
python -m tg_agent.main photo-loader auto-delete JOB_ID
```

## Просмотр диалогов

```bash
python -m tg_agent.main photo-loader dialogs --phone +79001234567
python -m tg_agent.main photo-loader refresh --phone +79001234567
```
