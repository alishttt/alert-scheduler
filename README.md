# alert-scheduler

Написал этот проект, чтобы разобраться с крон-планировщиком и embedded SQLite — у меня на работе был похожий Alert Manager для мониторинга продакшн-пайплайнов, и я хотел понять, как такая штука устроена внутри.

Сервис принимает SQL-алерты через REST API: ты регистрируешь запрос, порог и расписание — и по cron-у он сам запускает SQL, сравнивает результат с порогом и, если сработало, отправляет POST на webhook (Slack, Telegram, что угодно).

Только стандартная библиотека + два пакета: `modernc.org/sqlite` (pure-Go SQLite без cgo) и `robfig/cron/v3` для парсинга и тиканья cron-выражений.

## Запуск

```bash
make deps   # go mod tidy
make run    # слушает :8080, создаёт alerts.db рядом
make test   # тесты с -race флагом
```

Переменные окружения: `ADDR` (по умолчанию `:8080`), `DB_PATH` (по умолчанию `alerts.db`).

## Примеры

Создать алерт:

```bash
curl -X POST http://localhost:8080/alerts \
  -H "Content-Type: application/json" \
  -d '{
    "name": "low_stock",
    "schedule": "*/5 * * * *",
    "sql": "SELECT count(*) FROM products WHERE stock < 10",
    "threshold": 100,
    "comparator": "gt",
    "webhook_url": "https://hooks.slack.com/services/...",
    "webhook_template": "Stock alert: {{.value}} products below threshold"
  }'
```

Список алертов с пагинацией:

```bash
curl "http://localhost:8080/alerts?limit=20&offset=0"
```

Запустить алерт вручную (минуя расписание):

```bash
curl -X POST http://localhost:8080/alerts/1/run
```

История запусков (последние 100, курсорная пагинация по `before`):

```bash
curl "http://localhost:8080/alerts/1/runs?before=2025-05-06T00:00:00Z"
```

Обновить или удалить:

```bash
curl -X PUT http://localhost:8080/alerts/1 -d '{...}'
curl -X DELETE http://localhost:8080/alerts/1
```

## Архитектура

```
HTTP запрос
    │
    ▼
server/handlers.go   ← валидация (cron-парсер + SQL prepare)
    │
    ├── alerts/store.go   ← CRUD алертов и runs (database/sql, SQLite)
    │
    └── scheduler/
            ├── scheduler.go   ← robfig/cron EntryID на каждый алерт
            └── runner.go      ← SQL → compare → webhook
                                    │
                                    └── webhook/client.go   ← HTTP POST + retry
```

SQLite-схема embedded через `//go:embed` и выполняется при старте с `IF NOT EXISTS` — никаких migration-тулов.

## Ключевые решения

**Динамическое управление cron-записями.** Каждый алерт хранит свой `cron.EntryID`. При `POST /alerts` запись добавляется в планировщик, при `DELETE` — удаляется. При `PUT` — пересоздаётся с новым расписанием. Это позволяет менять алерты на лету без перезапуска.

**Семафор на 10 параллельных запусков.** SQLite плохо переносит много одновременных writer-ов. Буферизованный канал `make(chan struct{}, 10)` ограничивает количество одновременно выполняющихся SQL-запросов. Каждый run живёт в отдельной горутине, но ждёт слота в семафоре перед выполнением.

**Webhook retry с exponential backoff.** На 5xx и timeout — три попытки с паузами 1s → 2s → 4s. На 4xx — сразу fail без retry, потому что повторять бессмысленно: сервер явно сказал что запрос плохой. Статус записывается в `alert_runs.webhook_status`: `sent`, `failed` или `skipped`.

**Идемпотентность runs.** Каждый запуск пишет ровно одну запись в `alert_runs` — независимо от того, сработал алерт или нет. Это позволяет смотреть историю и отлаживать без дополнительной логики.

**Graceful shutdown.** При SIGTERM сначала останавливается HTTP-сервер (10 секунд на дорасчёт in-flight HTTP запросов), затем `scheduler.Stop(ctx)` ждёт завершения всех горутин с запущенными SQL-запросами — с дедлайном 30 секунд.

**Валидация на входе.** Cron-строка проверяется через `cron.ParseStandard()`, SQL — через `db.Prepare()` без выполнения. Ошибка парсинга возвращает 400 с описанием поля.

## TODO

- Prometheus-метрики: количество triggered/skipped/failed по алертам, latency SQL-запросов
- Конфигурация через env-файл или YAML вместо хардкода дефолтов
- Аутентификация: хотя бы статический API-ключ в заголовке
- Поддержка PostgreSQL/MySQL через смену драйвера (код уже на `database/sql`, DSN вынести в конфиг)
