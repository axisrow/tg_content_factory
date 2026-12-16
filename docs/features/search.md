# Поиск

Поиск по собранным сообщениям (FTS5, семантический, гибридный) и живой поиск в Telegram.

## Режимы

### FTS5 (по умолчанию)
Полнотекстовый поиск с поддержкой wildcard. Индекс хранится в SQLite FTS5 таблице.

```bash
python -m tg_agent.main search "ключевое слово"
python -m tg_agent.main search "искусственный интелл*"
python -m tg_agent.main search "ключевое слово" --channel-id ID   # только этот канал
```

`--channel-id` ограничивает выдачу одним каналом в режимах `local`, `semantic` и `hybrid` (#2374) — без него поиск идёт по всем каналам. Идентификатор принимается в обоих видах — голом (`1234567890`) и маркированном (`-1001234567890`): это один и тот же канал.

### Семантический
Векторные эмбеддинги через NumPy KNN (без внешних зависимостей). Находит семантически близкие сообщения.

```bash
python -m tg_agent.main search "запрос" --mode semantic
```

Для активации нужно сначала настроить провайдера эмбеддингов и проиндексировать сообщения:

```bash
python -m tg_agent.main settings semantic --provider PROVIDER --model MODEL --api-key KEY
python -m tg_agent.main search --index-now            # проиндексировать новые сообщения
python -m tg_agent.main search "запрос" --mode hybrid  # FTS5 + семантика
```

### Живой поиск в Telegram
Через Telegram API, без локальной БД. Пока работает воркер-демон, запрос идёт на его подключении через локальный relay.

```bash
python -m tg_agent.main search "запрос" --mode telegram               # глобальный поиск (Premium)
python -m tg_agent.main search "запрос" --mode my_chats               # по своим чатам
python -m tg_agent.main search "запрос" --mode channel --channel-id ID
```

`my_chats` идёт только через аккаунт по умолчанию (основной; если он не подключён — первый подключённый) и не подставляет другой аккаунт: пауза самого аккаунта возвращается как `error` и `flood_wait` (#2071). Пауза Premium-поиска хранится в базе и действует до срока в любом новом запуске (#2053).

### AI-поиск
Отдельного AI-режима в CLI нет: агент кодирования ищет сам, комбинируя `search --mode semantic|hybrid` и `messages read`. LLM-поиск через встроенный агент-чат — устаревшая опциональная поверхность:

```bash
python -m tg_agent.main agent chat -p "найди сообщения про блокчейн за последний месяц"
```

## Поисковые запросы (уведомления)

Сохранённые запросы, которые проверяются планировщиком и отправляют уведомления при новых совпадениях.

```bash
python -m tg_agent.main search-query list
python -m tg_agent.main search-query add "ключевое слово"
python -m tg_agent.main search-query add "ключевое слово" --chats "@chat1, -1001234567890"
python -m tg_agent.main search-query run 1         # разовый запуск
python -m tg_agent.main search-query stats 1       # статистика совпадений
```

Поле `Чаты` у сохранённого запроса необязательно. Пустое значение ищет по всем чатам; непустое ограничивает поиск списком `channel_id`, `@username`, `username` или ссылок `t.me`, разделённых пробелами или запятыми. Числовой `channel_id` принимается в обоих видах — `1234567890` и `-1001234567890`: это один и тот же канал (#2029).

Уведомления содержат ссылку на оригинальное сообщение (`t.me/channel/message_id`).
