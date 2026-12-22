# Контент-пайплайны

Автоматическая генерация и публикация контента в Telegram-каналы.

## Поток данных

```
Pipeline config
    → ContentGenerationService (LLM + RAG)
    → generation_runs record
    → [если AUTO] PublishService → Telegram channel
    → [если MANUAL] Moderation Queue → approve → publish
```

## Создание пайплайна

```bash
# name — позиционный аргумент; --prompt-template обязателен, если pipeline не собран
# из --json-file или --node. Источник — числовой channel_id; цель — PHONE|DIALOG_ID
# (диалог должен быть в кеше диалогов этого аккаунта); обе опции повторяются
python -m tg_agent.main pipeline add my_pipeline --prompt-template "Напиши пост по постам: {source_messages}" \
  --source 1900000107 --target "+79000000001|1900000107"
python -m tg_agent.main pipeline list
python -m tg_agent.main pipeline show 1
```

Имя пайплайна уникально (#2477): второй `pipeline add`/`import`/`from-template` с
именем, которое уже держит другой пайплайн, отказывает до записи —
`Error: Pipeline id=N already uses the name '…': pick another name, or edit id=N.`,
exit 1; `pipeline edit --name` на чужое имя отказывает так же, возврат своего имени — нет.

## Генерация контента

```bash
python -m tg_agent.main pipeline generate 1      # генерация
python -m tg_agent.main pipeline run 1           # генерация + публикация
python -m tg_agent.main pipeline runs 1          # история запусков
python -m tg_agent.main pipeline run-show 42     # детали запуска
```

## Модерация

```bash
python -m tg_agent.main pipeline queue 1       # очередь на модерацию пайплайна
python -m tg_agent.main pipeline moderation-list  # очередь на модерацию всех пайплайнов
python -m tg_agent.main pipeline approve 42     # одобрить
python -m tg_agent.main pipeline reject 42      # отклонить
python -m tg_agent.main pipeline publish 42     # опубликовать
python -m tg_agent.main pipeline bulk-approve 1 2 3
```

## Режимы публикации

- **MANUAL** — контент попадает в очередь модерации
- **AUTO** — автоматически публикуется в целевой канал

## Провайдеры LLM

Настраиваются через CLI — `tg-agent provider add NAME --api-key KEY [--base-url URL]` (а также `provider list|delete|probe|refresh|test-all`; секреты шифруются и требуют `SESSION_ENCRYPTION_KEY`) — или переменными окружения (`OPENAI_API_KEY`, `COHERE_API_KEY`, `OLLAMA_BASE`, …). Пайплайн с `--generation-backend deep_agents` генерирует через движок агента (бэкенды `deepagents` / `claude-agent-sdk`, выбор — `tg-agent settings agent --backend auto|claude|deepagents`), см. [Агенты и Telegram](agent.md).

Пока работает воркер-демон, `pipeline run|generate|publish` выполняют Telegram-шаги на его подключении через локальный relay (#1868).
