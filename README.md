# Асинхронный сервис процессинга платежей

Микросервис для асинхронной обработки платежей. Принимает запросы на оплату, обрабатывает их через эмуляцию внешнего платёжного шлюза и уведомляет клиента о результате через webhook.

## Стек

- **FastAPI** + **Pydantic v2** — HTTP API
- **SQLAlchemy 2.0** (async) + **asyncpg** — доступ к БД
- **PostgreSQL** — хранилище платежей и outbox
- **RabbitMQ** + **FastStream** (+ aio-pika для топологии) — брокер сообщений
- **Alembic** — миграции
- **Docker** + **docker-compose** — окружение

## Архитектура

```
             POST /api/v1/payments
                     │
                     ▼
        ┌────────────────────────────┐
        │  API (FastAPI)             │
        │  одна транзакция:          │
        │  payments + outbox         │  ← гарантия публикации события
        └────────────┬───────────────┘
                     │ (202 Accepted)
                     ▼
        ┌────────────────────────────┐
        │  Outbox relay (publisher)  │  polls outbox (FOR UPDATE SKIP LOCKED)
        │  публикует в payments.new  │
        └────────────┬───────────────┘
                     ▼
             exchange "payments"
                     │
                     ▼
              queue payments.new
                     │
                     ▼
        ┌────────────────────────────┐
        │  Consumer (один, всё)      │
        │  1. эмуляция шлюза 2-5с    │  90% success / 10% failed
        │  2. обновление статуса     │
        │  3. отправка webhook       │  с in-call retry (3 попытки)
        │  4. retry/DLQ при ошибке   │
        └────────────────────────────┘
```

### Outbox pattern

При создании платежа запись в таблицу `payments` и событие в таблицу `outbox` пишутся **в одной транзакции**. Даже если RabbitMQ недоступен в момент запроса, событие не теряется. Отдельный **relay** периодически читает неопубликованные записи (`SELECT ... FOR UPDATE SKIP LOCKED`), публикует их в очередь `payments.new` и помечает как `published`. Это гарантирует доставку события в брокер (at-least-once) и безопасно при нескольких экземплярах relay.

### Retry и Dead Letter Queue

Реализованы два независимых уровня повторных попыток:

1. **Webhook retry (in-call).** Отправка webhook повторяется до 3 раз с экспоненциальной задержкой внутри обработки сообщения.
2. **Message-level retry + DLQ (брокер).** Если обработка сообщения не удалась (webhook так и не доставлен за все попытки, ошибка БД и т.п.), сообщение публикуется в очередь `payments.new.retry` с per-message TTL (экспоненциальная задержка), откуда через dead-letter возвращается в `payments.new` на следующую попытку. После **3 попыток** сообщение уходит в **DLQ** `payments.new.dlq`.

Топология RabbitMQ:

| Exchange          | Queue               | Назначение                                  |
|-------------------|---------------------|---------------------------------------------|
| `payments`        | `payments.new`      | Основная рабочая очередь                     |
| `payments.retry`  | `payments.new.retry`| Ожидание TTL, затем возврат в `payments.new` |
| `payments.dlx`    | `payments.new.dlq`  | Окончательно упавшие сообщения               |

### Идемпотентность

Заголовок `Idempotency-Key` обязателен при создании платежа. Ключ хранится с `UNIQUE`-ограничением. Повторный запрос с тем же ключом не создаёт дубль, а возвращает уже существующий платёж (`200 OK` вместо `202 Accepted`). Гонки двух одновременных запросов разрешаются через перехват `IntegrityError`.

### Аутентификация

Все эндпоинты требуют статический API-ключ в заголовке `X-API-Key`.

## Запуск

```bash
cp .env.example .env          # при необходимости поправьте значения
docker compose up --build
```

Поднимутся 4 сервиса: `postgres`, `rabbitmq`, `api`, `consumer`. Миграции применяются автоматически контейнером `api` при старте.

- API: http://localhost:8000
- Swagger UI: http://localhost:8000/docs
- RabbitMQ Management: http://localhost:15672 (guest / guest)

## Примеры использования

Во всех запросах используется API-ключ `secret-api-key` (значение по умолчанию).

### 1. Создание платежа

```bash
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: secret-api-key" \
  -H "Idempotency-Key: order-12345" \
  -H "Content-Type: application/json" \
  -d '{
        "amount": "199.99",
        "currency": "RUB",
        "description": "Подписка Pro",
        "metadata": {"order_id": 12345, "user_id": 777},
        "webhook_url": "https://webhook.site/your-uuid"
      }'
```

Ответ `202 Accepted`:

```json
{
  "payment_id": "3f2504e0-4f89-41d3-9a0c-0305e82c3301",
  "status": "pending",
  "created_at": "2026-07-24T12:00:00+00:00"
}
```

Повторный запрос с тем же `Idempotency-Key: order-12345` вернёт тот же платёж со статусом `200 OK`.

### 2. Получение информации о платеже

```bash
curl -s http://localhost:8000/api/v1/payments/3f2504e0-4f89-41d3-9a0c-0305e82c3301 \
  -H "X-API-Key: secret-api-key" | jq
```

```json
{
  "id": "3f2504e0-4f89-41d3-9a0c-0305e82c3301",
  "amount": "199.99",
  "currency": "RUB",
  "description": "Подписка Pro",
  "metadata": {"order_id": 12345, "user_id": 777},
  "status": "succeeded",
  "idempotency_key": "order-12345",
  "webhook_url": "https://webhook.site/your-uuid",
  "created_at": "2026-07-24T12:00:00+00:00",
  "processed_at": "2026-07-24T12:00:04+00:00"
}
```

Статус меняется `pending → succeeded | failed` в течение нескольких секунд после создания.

### Проверка webhook

Для локальной проверки уведомлений удобно использовать https://webhook.site — скопируйте свой уникальный URL и передайте его в поле `webhook_url`. После обработки платежа туда придёт POST с телом:

```json
{
  "payment_id": "3f2504e0-...",
  "status": "succeeded",
  "amount": "199.99",
  "currency": "RUB",
  "processed_at": "2026-07-24T12:00:04+00:00"
}
```

## Структура проекта

```
app/
  api/            # роутер, аутентификация
  core/           # конфиг, подключение к БД, константы/enum, топология-константы
  models/         # ORM-модели payments, outbox
  schemas/        # Pydantic-схемы запросов/ответов
  services/       # бизнес-логика: платежи, эмуляция шлюза, webhook
  workers/        # брокер, топология RabbitMQ, outbox relay, consumer, entrypoint
  main.py         # FastAPI-приложение
alembic/          # миграции
docker/           # entrypoint
docker-compose.yml
Dockerfile
```

## Конфигурация

Все параметры задаются через переменные окружения (см. `.env.example`): подключение к Postgres и RabbitMQ, `API_KEY`, а также параметры эмуляции (`PROCESSING_MIN_SECONDS`, `PROCESSING_MAX_SECONDS`, `PROCESSING_SUCCESS_RATE`) и webhook-ретраев (`WEBHOOK_MAX_RETRIES`, `WEBHOOK_RETRY_BASE_DELAY_MS`, `WEBHOOK_TIMEOUT_SECONDS`).
