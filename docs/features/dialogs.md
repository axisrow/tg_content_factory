# Dialogs

Управление Telegram-диалогами, сообщениями и участниками прямо из CLI.

Каждое действие `dialogs` выполняется синхронно и печатает результат сразу. Пока работает воркер-демон, команда идёт на его Telegram-подключении через локальный relay (#1868): тот же вывод, без второго входа и без постановки в очередь. Без демона команда подключает аккаунт сама. Очередь Telegram-команд воркера (`dialogs queue status|cancel|clear-pending`) осталась для работы, которая ставится в неё намеренно (`scheduler trigger`, `dm drafts send` и т. п.).

## Диалоги

```bash
python -m tg_agent.main dialogs list --phone +79001234567
python -m tg_agent.main dialogs refresh --phone +79001234567
python -m tg_agent.main dialogs leave 123456 789012 --phone +79001234567 --yes
```

`dialogs leave` не выходит из канала или супергруппы, которые создал этот аккаунт (#2341). Защита двухуровневая: если созданный канал найден в кэше диалогов, запрос отклоняется целиком до подтверждения и до любого обращения к Telegram (exit 1, причина на stderr); легаси-группа (`group`, PeerChat) блокировкой не считается — её создатель может выйти. Если кэш созданный канал пропустил, пуле-гард на живой сущности отклоняет только этот элемент — остальные диалоги списка всё равно уходят. Передайте права владельца или удалите канал командой `dialogs delete`.

`dialogs leave` и `dialogs delete` принимают id канала или супергруппы в обоих видах — голый положительный и помеченный `-100…`, который печатает `dialogs join-status` (#2336); в таблице результата и в причине ошибки стоит тот id, который вы передали.

Непомеченный отрицательный id (`-123456789`) — это id базовой группы. Если под тем же номером в кэше диалогов аккаунта стоит канал или супергруппа, id неоднозначен: обе команды отклоняются целиком до подтверждения (exit 1, причина на stderr, ничего не отправляется), а инструменты агента `leave_dialogs` / `delete_dialogs` отвечают той же причиной. Назовите канал голым id или помеченной формой `-100…`.

`dialogs delete` необратим, и что именно он уничтожает, решает тип диалога в кеше (`dialogs list` печатает его в колонке Type; предпросмотр перед подтверждением повторяет его), а не слово «удалить»: канал или супергруппа, созданные этим аккаунтом, удаляются целиком для всех участников (`DeleteChannel`; может только создатель), старая маленькая группа — тоже (`DeleteChat`), у личного диалога (`dm`, `bot`) очищается история переписки для этого аккаунта (`DeleteHistory`; у собеседника копия остаётся), у `saved` — всё «Избранное» (Saved Messages). `dialogs leave` для `dm`, `bot` и `saved` отправляет тот же `DeleteHistory`: «покинуть» личный чат нельзя — его история очищается для аккаунта, а для `saved` очищается всё «Избранное» (#2372). `--yes` пропускает предпросмотр — сверьте типы по `dialogs list` заранее. Чат, который нужно просто убрать из списка, архивирует `dialogs archive` — история не трогается.

Каждый диалог в таблице результата назван тем, что с ним стало (#2337), а не одним словом `failed`:

| строка                                                | код выхода | значение |
|-------------------------------------------------------|------------|----------|
| `left` / `deleted`                                    | 0          | запрос отправлен |
| `deferred by gate: channel_lifecycle, retry in 91 s`  | 1          | локальный лимит удержал запрос, ничего не отправлено — дождитесь срока и повторите команду |
| `deferred by Telegram flood wait, retry in N s`       | 1          | запрос отправлен, Telegram ответил флуд-ожиданием, слишком долгим, чтобы ждать на месте — повторите после срока |
| `not left: the account created this channel — …`     | 1          | канал создан этим аккаунтом (#2341), запроса на выход не было |
| `already not a member`                                | 0          | аккаунта уже нет в чате |
| `not found`                                           | 0          | id не указывает ни на что, что видит аккаунт |
| `refused: <причина от Telegram>` / `failed: <причина>` | 1        | Telegram отказал либо ошибка, которую остальное не называет |

Строка `Done: N left, M failed.` считает только настоящие отказы и ошибки; при коде 1 на stderr перечислен каждый незавершённый диалог со своей причиной. Остальные диалоги списка выполняются и после отложенного.

## Сообщения

```bash
python -m tg_agent.main dialogs send @username "текст" --yes
python -m tg_agent.main dialogs react @chat 42 👍 --phone +79001234567
python -m tg_agent.main dialogs edit-message @chat 42 "новый текст" --yes
python -m tg_agent.main dialogs delete-message @chat 42 43 44 --yes
python -m tg_agent.main dialogs pin-message @chat 42 --notify
python -m tg_agent.main dialogs unpin-message @chat --message-id 42
python -m tg_agent.main dialogs mark-read @chat --max-id 100
```

## Участники

```bash
python -m tg_agent.main dialogs participants @chat --limit 100 --search "Иван"
python -m tg_agent.main dialogs edit-admin @chat @user --title "Модератор" --yes
python -m tg_agent.main dialogs edit-admin @chat @bot --rights post_messages --yes   # только публикация: остальные права выключаются, запись Telegram читается обратно
python -m tg_agent.main dialogs edit-permissions @chat @user --until-date 2025-12-31 --yes
python -m tg_agent.main dialogs kick @chat @user --yes
python -m tg_agent.main dialogs add-member @chat @bot --yes   # добавить пользователя или бота в группу или канал
python -m tg_agent.main dialogs export-invite @chat --title "QA" --usage-limit 1 --expire-date 2030-01-01T00:00:00Z   # новая инвайт-ссылка; без флагов — бессрочная и без лимита
```

## Медиа и статистика

```bash
python -m tg_agent.main dialogs download-media @chat 42 --output-dir ./downloads
python -m tg_agent.main dialogs broadcast-stats @channel
```

## Архив

```bash
python -m tg_agent.main dialogs archive @chat
python -m tg_agent.main dialogs unarchive @chat
```

## Создание каналов

```bash
python -m tg_agent.main dialogs create-channel --title "Мой канал" --username mychannel
```

## Кеш диалогов

```bash
python -m tg_agent.main dialogs cache-status
python -m tg_agent.main dialogs cache-clear --phone +79001234567
```
