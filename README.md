# Асинхронный процессинг платежей

Сервис принимает платёж, обрабатывает его через эмуляцию внешнего шлюза и
уведомляет клиента о результате по webhook. Обработка асинхронная: HTTP-ручка
только сохраняет платёж и сразу отвечает `202`, а всю работу делает воркер,
разбирающий очередь.

Стек по ТЗ: FastAPI + Pydantic v2, SQLAlchemy 2.0 (async, asyncpg), PostgreSQL,
RabbitMQ через FastStream (aio-pika — для объявления топологии), Alembic,
Docker Compose.

## Как это устроено

```
POST /api/v1/payments
        │
        ▼
   FastAPI ──── в одной транзакции пишет payments + событие в outbox ──▶ 202
        │
        ▼
   Outbox relay ── читает pending-события, публикует в payments.new
        │
        ▼
   payments.new ──▶ Consumer
                      1. шлюз: 2–5 c, ~90% успех / ~10% отказ
                      2. пишет статус (succeeded/failed)
                      3. шлёт webhook
                      4. не доставил webhook → retry → DLQ
```

API и воркер — это два процесса (сервисы `api` и `consumer` в compose). Relay
живёт внутри воркера рядом с consumer'ом, отдельно его поднимать не нужно.

### Outbox

Публиковать событие в брокер прямо из HTTP-хендлера нельзя: если брокер лежит
или запрос упадёт после публикации, платёж и событие разъедутся. Поэтому платёж
и событие пишутся в БД одной транзакцией, а relay уже отдельно вычитывает
таблицу `outbox` (`FOR UPDATE SKIP LOCKED`, поэтому несколько инстансов relay не
подерутся за строку) и публикует в `payments.new`. Гарантия — at-least-once:
если процесс умрёт между публикацией и пометкой `published`, событие уйдёт ещё
раз, а consumer к этому готов (см. идемпотентность).

### Идемпотентность

На входе: `Idempotency-Key` обязателен, лежит в БД под `UNIQUE`. Повтор с тем же
ключом не плодит дубль — возвращается уже созданный платёж (`200` вместо `202`).
Гонку двух параллельных запросов ловим через `IntegrityError` на коммите.

На обработке: шлюз дёргается только для платежа в статусе `pending` (строка
берётся с `FOR UPDATE`). Если сообщение пришло повторно — например, платёж уже
`succeeded`, но webhook не доставился и был ретрай — статус не переписывается и
шлюз повторно не вызывается, идёт только до-доставка webhook.

### Retry и DLQ

Две разные вещи, их стоит не путать:

- Доставку webhook `deliver_webhook` сам повторяет до 3 раз с экспоненциальной
  задержкой — это на случай, когда получатель моргнул.
- Если webhook так и не ушёл, consumer перекладывает сообщение в
  `payments.new.retry`. Там оно лежит под TTL (тоже экспоненциальным), по
  истечении дед-леттерится обратно в `payments.new` на следующий заход. После 3
  попыток уходит в `payments.new.dlq` на ручной разбор.

Очереди: `payments.new` (основная), `payments.new.retry` (ожидание перед
повтором), `payments.new.dlq` (окончательно упавшие). Номер попытки consumer
считает по заголовку `x-death`, который RabbitMQ наращивает при каждом
дед-леттере из retry-очереди.

### Аутентификация

Статический ключ в заголовке `X-API-Key` на всех ручках.

## Запуск

```bash
cp .env.example .env      # при желании поправить значения
docker compose up --build
```

Поднимутся `postgres`, `rabbitmq`, `api`, `consumer`. Миграции контейнер `api`
накатывает сам на старте, `consumer` ждёт готовности схемы.

- API — http://localhost:8000, Swagger — http://localhost:8000/docs
- RabbitMQ Management — http://localhost:15672 (guest / guest)

## Примеры

Ключ по умолчанию — `secret-api-key`.

Создать платёж:

```bash
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: secret-api-key" \
  -H "Idempotency-Key: order-12345" \
  -H "Content-Type: application/json" \
  -d '{
        "amount": "199.99",
        "currency": "RUB",
        "description": "Подписка Pro",
        "metadata": {"order_id": 12345},
        "webhook_url": "https://webhook.site/your-uuid"
      }'
```

В ответ придёт `202` с `payment_id` и статусом `pending`. Тот же
`Idempotency-Key` во втором запросе вернёт тот же платёж и `200`.

Посмотреть платёж (статус станет `succeeded`/`failed` за пару секунд):

```bash
curl -s http://localhost:8000/api/v1/payments/<payment_id> \
  -H "X-API-Key: secret-api-key" | jq
```

Проверить webhook проще всего через https://webhook.site — берёте оттуда свой
URL, кладёте в `webhook_url`, и после обработки туда прилетает POST с
`payment_id`, `status`, `amount`, `currency`, `processed_at`.

## Структура

```
app/
  api/        роутер, аутентификация
  core/       конфиг, движок БД, enum'ы и имена очередей
  models/     payments, outbox
  schemas/    Pydantic-схемы
  services/   создание платежа, эмуляция шлюза, доставка webhook
  workers/    брокер, топология, relay, consumer, точка входа воркера
  main.py     FastAPI-приложение
alembic/      миграции
docker/       entrypoint
```

## Конфигурация

Всё через переменные окружения (`.env.example`): доступы к Postgres и RabbitMQ,
`API_KEY`, параметры эмуляции (`PROCESSING_MIN_SECONDS`, `PROCESSING_MAX_SECONDS`,
`PROCESSING_SUCCESS_RATE`) и webhook-ретраев (`WEBHOOK_MAX_RETRIES`,
`WEBHOOK_RETRY_BASE_DELAY_MS`, `WEBHOOK_TIMEOUT_SECONDS`).
