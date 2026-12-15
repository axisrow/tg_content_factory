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

Одна папка — одно задание на аккаунт и диалог (#2367): журнал отправленных файлов ведётся на задание, и второе задание на ту же папку отправляло бы каждый файл дважды. Повторный `auto-create` — как и `auto-update ID --folder` на папку другого задания того же аккаунта и цели — отказывается с `Error: Auto job #N already watches folder …` и кодом выхода 1. Диалог сравнивается по типу получателя: канал под «голым» и помеченным `-100…` id — один чат, а «Избранное»/личка и канал под одним номером — разные получатели и проходят (#2367 review). Измените задание #N через `auto-update`; задания, зарегистрированные дважды до этого правила, продолжают дублировать отправку, пока одно из них не удалено (`auto-delete`).

Пустой `--folder` — ошибка использования (#2376): `auto-create --folder ""` и `auto-update ID --folder ""` завершаются с кодом выхода 2 и сообщением `Invalid value for --folder: …`. Пустое значение означало рабочий каталог команды, и задание отправляло бы всё, что лежит в нём; текущий каталог именуется явно — `.`. Задание с пустой папкой, созданное до этого правила, не выполняется: `run-due` завершается с кодом 1, причина `Folder not given: …` остаётся в строке задания (`auto-list` покажет её как `error=…`) — задайте папку через `auto-update` или удалите задание (`auto-delete`).

Интервал меньше минуты не принимается (#2355): `auto-update ID --interval 0` завершается с кодом выхода 2 и сообщением `Invalid value for --interval: …` — модель задания требует `interval_minutes >= 1`, и раньше такое значение записывалось в базу мимо модели, после чего `auto-list`, `run-due`, починка и удаление отвечали ошибкой валидации, пока строку не правили руками. Одно такое задание не останавливает остальные: `auto-list` показывает его строкой `#ID unreadable: …` с причиной, `run-due` выполняет прочие задания и завершается с кодом 1, называя это. Починьте его `auto-update ID --interval N` или удалите `auto-delete ID` — оба работают по id, не читая строки. Задания, записанные с интервалом 0 до этого правила, остаются в базе и читаются так же.

## Просмотр диалогов

```bash
python -m tg_agent.main photo-loader dialogs --phone +79001234567
python -m tg_agent.main photo-loader refresh --phone +79001234567
```
