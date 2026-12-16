# Настройка

## config.yaml

Создайте файл `config.yaml` в корне проекта:

```yaml
telegram:
  api_id: ${TG_API_ID}
  api_hash: ${TG_API_HASH}

database:
  path: data/tg_search.db
```

Секция `web:` (`host`, `port`, `password`) нужна только опциональной веб-панели (`serve`, пакет `tg-webui`); воркер-демон HTTP-сервер не поднимает. Он слушает только локальный relay на 127.0.0.1 (случайный порт, токен) и публикует его endpoint рядом с файлом БД (`<db>.relay.json`, права 0600): по нему CLI-процессы выполняют Telegram-запросы на подключении демона.

Ключ или секция, которых программа не читает (опечатка — `colect_interval_minutes` вместо `collect_interval_minutes`), не применяется: при каждой загрузке конфига выводится одно предупреждение WARNING на stderr с именем ключа, файла и ближайшего известного ключа. Значение, которое конфигурация отвергает (например, `scheduler.collect_interval_minutes` меньше 1), — ошибка конфигурации: команда (и демон `restart`/`worker`) завершается с кодом 1 и одной строкой `Error: <файл>: invalid configuration — …` (#2353). Исключение — `stop`, `restart` (его половина остановки) и `daemon status`: им нужны только пути проекта, поэтому отказ они выводят предупреждением и продолжают работать, ища демона рядом с `database.path`, который файл ещё называет.

## Переменные окружения

Значения `${VAR}` автоматически подставляются из окружения. Если переменная отсутствует — ключ удаляется из конфига (не пустая строка).

### Обязательные

| Переменная | Описание |
|-----------|----------|
| `TG_API_ID` | API ID из my.telegram.org |
| `TG_API_HASH` | API Hash из my.telegram.org |

### Агент контент-пайплайнов и провайдеры LLM

| Переменная | Описание |
|-----------|----------|
| `ANTHROPIC_API_KEY` | Ключ Anthropic API (бэкенд `claude-agent-sdk` агента пайплайнов) |
| `CLAUDE_CODE_OAUTH_TOKEN` | OAuth-токен Claude Code (альтернатива API-ключу) |
| `OPENAI_API_KEY` | OpenAI (LLM провайдер для пайплайнов) |
| `COHERE_API_KEY` | Cohere (LLM провайдер) |
| `OLLAMA_BASE` | URL Ollama (например `http://localhost:11434`) |

### Генерация изображений

| Переменная | Описание |
|-----------|----------|
| `TOGETHER_API_KEY` | Together AI (FLUX и другие модели) |
| `HUGGINGFACE_API_KEY` / `HUGGINGFACE_TOKEN` | HuggingFace Inference API (любое из двух имён) |
| `REPLICATE_API_TOKEN` | Replicate |

### Безопасность

| Переменная | Описание |
|-----------|----------|
| `SESSION_ENCRYPTION_KEY` | Ключ шифрования Telegram session strings (32 байта hex) |

`SESSION_ENCRYPTION_KEY` включает хранение сессий аккаунтов в зашифрованном виде
(формат `enc:v2:*`, PBKDF2-HMAC-SHA256 + Fernet). Поведение:

- **Ключ задан** — новые сессии шифруются at-rest. Шифрование детерминировано,
  поэтому два инстанса с **одним и тем же** ключом читают `enc:v2:` записи друг
  друга (основа переноса аккаунтов без plaintext — см. ниже).
- **Ключ не задан** — добавить или импортировать аккаунт нельзя: запись сессии
  отказывает с `SESSION_ENCRYPTION_KEY is required to add or import Telegram accounts.`
  (сессии никогда не пишутся открытым текстом). Существующие `enc:v2:` записи без
  ключа не читаются — такой аккаунт не подключается (`status=missing_key`:
  `Restore the original SESSION_ENCRYPTION_KEY or re-login this account`), на
  старте логируется предупреждение. Единственное исключение — проект в режиме
  gateway (см. ниже): сессиями владеет gateway, своего ключа проекту не нужно.

!!! tip "Задавайте ключ до первого аккаунта"
    Установите `SESSION_ENCRYPTION_KEY` перед добавлением аккаунтов: без ключа
    `account add` откажет, зашифрованная сессия не появится.

!!! tip "Один ключ на машину (#1699)"
    Вместо копии `.env` в каждом проекте ключ можно один раз сохранить в
    ОС-хранилище секретов: `tg-agent key set` (macOS Keychain, Windows
    Credential Manager, Linux secret-tool; на headless-машинах — 0600-файл в
    корне глобального хранилища). Порядок резолва: config.yaml/env → ОС-хранилище
    → прежнее предупреждение. `tg-agent key status` показывает источник,
    `tg-agent key clear` удаляет ключ. Слой отключается `TG_AGENT_SECRET_STORE=off`.

!!! tip "Режим gateway"
    Проекту, подключённому к общему gateway (`tg-agent global enable --account PHONE`),
    свой `SESSION_ENCRYPTION_KEY` не нужен: сессиями владеет gateway, а живые команды
    проекта выполняются на его подключении через relay.

!!! danger "Session string = полный доступ к аккаунту"
    Расшифрованная StringSession эквивалентна паролю аккаунта. Перенос сессий
    между инстансами и правила безопасности (export/import, защищённый канал,
    защита от перезаписи) описаны в гайде
    [Operators → SSO Session Transfer](../operators/sso-session-transfer.md).

## Первый запуск

Корень проекта (#1959) CLI берёт не из каталога запуска: явный `--config` (его
каталог), иначе `--root`/`TG_AGENT_ROOT`, иначе `~/.tg-agent` с `config.yaml`,
иначе — отказ с одной строкой. Файл, названный в `--config`, должен существовать:
иначе команда отказывает (exit 1) до того, как что-либо создано (#2316); каталог
без `config.yaml` называют через `--root`/`TG_AGENT_ROOT` — тогда работают
настройки по умолчанию. Экспортируйте `TG_AGENT_ROOT` в профиль/юнит
демона или передавайте `--root`:

```bash
export TG_AGENT_ROOT=~/tg-agent-factory
```

```bash
# Авторизовать аккаунт (интерактивно: код входа приходит в Telegram — вводит человек).
# `account add` — алиас send-code / verify-code: --phone обязателен; с --code
# команда проверяет код, без него — отправляет его
python -m tg_agent.main account add --phone +79000000001
python -m tg_agent.main account add --phone +79000000001 --code 12345
python -m tg_agent.main account list

# Воркер-демон: сбор по расписанию, очереди. Сначала останавливает прежний демон,
# затем работает в этом процессе — запускайте в фоне, под tmux или systemd.
python -m tg_agent.main restart

# Из другого терминала: read-only проверка — поднят ли демон, PID, хранилище
python -m tg_agent.main daemon status
```

Демон необязателен: без него каждая живая команда подключает аккаунт сама. Пока он работает, он владеет Telegram-подключениями, и живые команды выполняются на его подключении через локальный relay — без второго входа и без очереди. После обновления tg-agent перезапустите демон один раз (`restart`): старый демон не обслуживает relay, и живые команды рядом с ним сразу падают с этой подсказкой.
