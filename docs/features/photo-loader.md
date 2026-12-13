# Фото-загрузчик

Батчевая отправка фото в Telegram-каналы с поддержкой расписания и авто-очереди.

## Отправка фото

```bash
python -m tg_agent.main photo-loader send --phone +79001234567
python -m tg_agent.main photo-loader schedule-send --phone +79001234567
python -m tg_agent.main photo-loader batch-create manifest.json
python -m tg_agent.main photo-loader run-due    # запустить задачи по расписанию
```

## Расписание

`schedule-send` ставит пост в расписание на стороне Telegram. Когда время
приходит, Telegram публикует пост сам, а элемент остаётся `scheduled` — он не
лежит в очереди на отправку. Следующий `run-due` (в том числе тик `photo_due`
воркера) читает чат, находит пост и завершает элемент: `completed` с живыми id
сообщений, строка в `messages sent`. `run-due --dry-run` показывает, какие
элементы due он отправил бы и для каких запланированных элементов прочитал бы
чат; `run-due --item-id ID` делает это для одного элемента — его превью тоже
только про него и без авто-заданий, как и сам запуск с `--item-id`. Элемент,
чтения для которого закончились пометкой на строке, в превью не показывается.

Пост узнаётся по времени, числу и подписи: свои фото в чате, датированные
временем расписания, ровно столько, сколько сообщений стояло в расписании, с
подписью элемента. Чужой пост не будет записан как этот. Если поста в чате нет,
элемент читается дальше при каждом запуске до суток; затем он отменяется, только
если рядом со временем в чате нет ни одного фото — ни своего в окне, ни чужого
в ту же секунду (расписание убрали на стороне Telegram), иначе остаётся
`scheduled` с пометкой о том, что чат держит, — проверьте чат, прежде чем
планировать эти файлы заново. Чтение чата не ждёт окончания flood-ожидания по
аккаунту: элемент будет прочитан при следующем запуске.

## Управление батчами

```bash
python -m tg_agent.main photo-loader batch-list
python -m tg_agent.main photo-loader batch-cancel ITEM_ID
```

## Авто-загрузка

```bash
python -m tg_agent.main photo-loader auto-create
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
