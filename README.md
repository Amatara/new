# Асинхронный сервис процессинга платежей

Тестовое задание: сервис, который принимает платежи через REST API, асинхронно
обрабатывает их через RabbitMQ (эмуляция процессинга 2–5 с, успех ~90%),
обновляет статус в PostgreSQL и доставляет webhook клиенту.

## Архитектура

```
                POST /api/v1/payments (202)
                         │
                         ▼
┌──────────┐   1 транзакция   ┌─────────────┐   poll (FOR UPDATE   ┌────────────┐
│   API    │ ───────────────► │ PostgreSQL  │ ─ SKIP LOCKED) ─────►│ RabbitMQ   │
│ (FastAPI)│   payments+outbox│  (outbox)   │      OutboxRelay     │            │
└──────────┘                  └─────────────┘                      └─────┬──────┘
      │ GET /api/v1/payments/{id}                              exchange `payments`
      ▼                                                                  │ payments.new
   PostgreSQL                                                            ▼
                                                                ┌─────────────────┐
                                                                │ consumer       │
                                                                │ (1 процесс):   │
                                                                │  эмуляция 2–5с │
                                                                │  статус в БД   │
                                                                │  webhook ──────┼──► POST webhook_url
                                                                └─────────────────┘
        retry (экспоненциальный: 1с, 2с) ── после 3 неудач ──► exchange `payments.dlx` ──► очередь `payments.dlq`
```

- **Outbox pattern**: запись платежа и событие `payments.new` в таблице
  `outbox` — одна транзакция PostgreSQL. Relay (фоновая задача процесса API)
  публикует события в RabbitMQ и отмечает `published_at`. Семантика
  at-least-once; consumer идемпотентен — дубликаты безопасны.
- **RabbitMQ**: direct-обменник `payments`, ключ маршрутизации
  `payments.new`, рабочая очередь `payments.process`; dead-letter —
  обменник `payments.dlx` → очередь `payments.dlq` (сообщения
  накапливаются там для инспекции и не потребляются).
- **Idempotency**: заголовок `Idempotency-Key` + уникальный индекс в БД.
  Повторный запрос возвращает тот же платёж (202), событие не дублируется.
- **Auth**: статический ключ `X-API-Key` (по умолчанию `test-api-key`).
- **Retry**: транзитные ошибки (webhook недоступен, БД) → повтор с
  экспоненциальной задержкой (1 с, 2 с), счётчик `x-attempt` в заголовках;
  после 3 неудач — сообщение уходит в `payments.dlq`. Сбой эмуляции
  процессинга (10%) — это бизнес-результат (`status=failed`), он
  webhook-уведомляется и retry не подлежит.

## Стек

- FastAPI + Pydantic v2
- SQLAlchemy 2.0 (async, asyncpg) + Alembic
- PostgreSQL 16
- RabbitMQ 3.13 (FastStream)
- Docker + docker-compose

## Запуск

```bash
docker compose up -d --build
```

Сервисы: `postgres` (внутри сети 5432, наружу на 15432 — чтобы не
конфликтовать с локальным PostgreSQL), `rabbitmq` (5672, management-UI на
15672), `api` (8000, миграции применяются автоматически при старте),
`consumer` (подписчик очереди).

Ожидание готовности:

```bash
docker compose ps                       # все сервисы healthy/up
curl -s http://localhost:8000/healthz   # {"status":"ok"}
```

Логи:

```bash
docker compose logs -f api consumer
```

## Примеры API

### 1. Создание платежа (202 Accepted)

```bash
curl -s -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: test-api-key" \
  -H "Idempotency-Key: order-123-abc" \
  -d '{
    "amount": "150.00",
    "currency": "RUB",
    "description": "Оплата заказа #123",
    "metadata": {"order_id": 123, "client": "ivan.petrov"},
    "webhook_url": "http://host.docker.internal:9010/hook"
  }'
```

Важно: consumer работает внутри docker-сети, поэтому webhook-адрес
должен указывать на хост — `host.docker.internal` (обычный `localhost`
из контейнера ведёт на него самого, и webhook не доставится).

Ответ:

```json
{"payment_id": "8f2a...-...", "status": "pending", "created_at": "2026-12-02T12:00:00Z"}
```

Через 2–5 секунд consumer обработает платёж: статус станет `succeeded`
(~90%) или `failed` (~10%), и на `webhook_url` придёт POST-уведомление.

### 2. Локальный webhook-sink (чтобы куда-то доставить webhook)

```bash
python scripts/webhook_sink.py 9010     # слушает 0.0.0.0:9010, печатает тела
```

Затем укажите в теле запроса `"webhook_url": "http://localhost:9010/hook"`.
Изнутри docker-сети хост доступен как `http://host.docker.internal:9010/hook`.

### 3. Запрос статуса

```bash
curl -s http://localhost:8000/api/v1/payments/<payment_id> \
  -H "X-API-Key: test-api-key"
```

### 4. Идемпотентный повтор (тот же Idempotency-Key)

Повторный `POST` с тем же заголовком `Idempotency-Key` вернёт **тот же**
`payment_id` (202), новый платёж не создаётся, событие не дублируется.

### 5. Ошибка аутентификации

Без `X-API-Key` или с неверным — `401 Unauthorized`.

### 6. Попадание в DLQ

Создайте платёж с недостижимым `webhook_url` (например
`http://192.0.2.1:9999/hook`). Consumer трижды попробует доставить webhook
(задержки 1 с и 2 с), после чего сообщение окажется в DLQ:

```bash
docker compose exec rabbitmq rabbitmqctl list_queues name messages
# payments.process  0
# payments.dlq      1
```

Тело «мёртвого» сообщения видно в RabbitMQ Management (http://localhost:15672,
`guest`/`guest`) или так:

```bash
curl -s -u guest:guest -X POST "http://localhost:15672/api/queues/%2F/payments.dlq/get" \
  -H "content-type: application/json" \
  -d '{"count":1,"ackmode":"ack_requeue_true","encoding":"auto"}'
```

## Таблица retry

| Попытка | Действие при ошибке |
|---|---|
| 1 (первоначальная) | sleep 1 с → перепубликовать с `x-attempt: 1` |
| 2 | sleep 2 с → переопубликовать с `x-attempt: 2` |
| 3 | публикация в `payments.dlx` → очередь `payments.dlq` |

## Конфигурация (env)

| Переменная | По умолчанию | Описание |
|---|---|---|
| `API_KEY` | `test-api-key` | Статический API-ключ |
| `DATABASE_URL` | `postgresql+asyncpg://payment:payment@localhost:5432/payments` | Строка подключения PostgreSQL |
| `RABBITMQ_URL` | `amqp://guest:guest@localhost:5672/` | Подключение RabbitMQ |
| `EXCHANGE_NAME` / `QUEUE_NAME` / `DLX_NAME` / `DLQ_NAME` | `payments` / `payments.process` / `payments.dlx` / `payments.dlq` | Топология |
| `ROUTING_KEY` | `payments.new` | Ключ маршрутизации |
| `MAX_ATTEMPTS` | `3` | Макс. число попыток доставки |
| `RETRY_BASE_DELAY` | `1.0` | Базовая задержка retry (сек) |
| `OUTBOX_POLL_INTERVAL` | `0.5` | Период поллинга outbox (сек) |
| `OUTBOX_BATCH_SIZE` | `50` | Размер пачки outbox |
| `EMULATE_DELAY_MIN` / `EMULATE_DELAY_MAX` | `2.0` / `5.0` | Длительность эмуляции (сек) |
| `EMULATE_SUCCESS_RATE` | `0.9` | Вероятность успеха эмуляции |
| `WEBHOOK_TIMEOUT` | `5.0` | Таймаут webhook (сек) |

## Структура проекта

```
app/
  config.py            # настройки (pydantic-settings)
  db.py                # async engine + session
  main.py              # FastAPI + outbox relay (lifespan)
  worker.py            # точка входа consumer-процесса
  api/v1/payments.py   # POST/GET /api/v1/payments
  core/security.py     # проверка X-API-Key
  models/              # SQLAlchemy: Payment, OutboxEvent
  schemas/payment.py   # Pydantic v2 схемы
  services/            # бизнес-логика (create/get, outbox)
  messaging/           # топология RabbitMQ + модели событий
  outbox/relay.py      # outbox relay (FOR UPDATE SKIP LOCKED)
  consumer/            # handler, эмуляция, webhook
alembic/               # миграции (0001_initial: payments + outbox)
scripts/webhook_sink.py# тестовый приёмщик webhook
Dockerfile, docker-compose.yml
```

## Полезные команды

```bash
docker compose logs -f api consumer     # логи
docker compose exec rabbitmq rabbitmqctl list_queues name messages
docker compose exec rabbitmq rabbitmqctl list_exchanges name type
docker compose exec rabbitmq rabbitmqctl list_bindings
docker compose down -v                  # остановить и удалить данные
```

## Сквозной прогон (E2E)

Полный сценарий проверки всего функционала. Нужны два терминала.

**Терминал A** — приёмщик webhook (на хосте, работает без зависимостей):

```bash
python scripts/webhook_sink.py 9010
```

**Терминал B** — по порядку:

```bash
# 0. Стек: api + consumer + postgres + rabbitmq
docker compose up -d --build
docker compose ps

# 1. Живость
curl -s http://localhost:8000/healthz
# → {"status":"ok"}

# 2. Платёж (webhook уйдёт в sink из терминала A)
curl -s -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: test-api-key" \
  -H "Idempotency-Key: demo-1" \
  -d '{
    "amount": "150.00",
    "currency": "RUB",
    "description": "demo payment",
    "metadata": {"order_id": 1},
    "webhook_url": "http://host.docker.internal:9010/hook"
  }'
# → {"payment_id":"...","status":"pending","created_at":"..."}

# 3. Через 2–5 с consumer обработает: статус + webhook
sleep 6
curl -s http://localhost:8000/api/v1/payments/<payment_id> -H "X-API-Key: test-api-key"
# → status: succeeded (~90%) или failed (~10%), processed_at заполнен
# → в терминале A тело webhook (event, payment_id, status, amount, ...)

# 4. Идемпотентность: тот же Idempotency-Key → тот же payment_id (202),
#    новый платёж и событие не создаются
curl -s -o /dev/null -w "%{http_code}\n" -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: test-api-key" \
  -H "Idempotency-Key: demo-1" \
  -d '{"amount":"150.00","currency":"RUB","description":"demo payment",
       "webhook_url":"http://host.docker.internal:9010/hook"}'
# → 202, payment_id совпадает с шагами 2–3

# 5. Аутентификация: без X-API-Key → 401
curl -s -o /dev/null -w "%{http_code}\n" -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -d '{"amount":"1.00","currency":"RUB","description":"x",
       "webhook_url":"http://localhost:9999/hook"}'
# → 401

# 6. Валидация: битое тело → 422
curl -s -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: test-api-key" \
  -H "Idempotency-Key: demo-2" \
  -d '{"amount":"-5","currency":"AAA","description":"x",
       "webhook_url":"http://localhost:9999/hook"}'
# → 422 со списком ошибок полей

# 7. Outbox: событие записано вместе с платежом и опубликовано relay
docker compose exec postgres psql -U payment -d payments \
  -c "select id, event_type, created_at, published_at from outbox order by id desc limit 5;"

# 8. Платежи в БД
docker compose exec postgres psql -U payment -d payments \
  -c "select id, amount, currency, status, created_at, processed_at
      from payments order by created_at desc limit 5;"

# 9. Retry и DLQ: недостижимый webhook → 3 попытки → очередь payments.dlq
curl -s -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: test-api-key" \
  -H "Idempotency-Key: demo-dlq" \
  -d '{"amount":"99.00","currency":"USD","description":"dlq demo",
       "webhook_url":"http://192.0.2.1:9999/hook"}'

# Retry живьём: попытка 1 → sleep 1 с → попытка 2 → sleep 2 с → попытка 3 → DLQ
docker compose logs -f consumer

# Через ~20–30 с сообщение окажется в DLQ:
docker compose exec rabbitmq rabbitmqctl list_queues name messages
# payments.process  0
# payments.dlq      1

# Тело «мёртвого» сообщения (в заголовках — x-attempt и x-last-error)
curl -s -u guest:guest -X POST "http://localhost:15672/api/queues/%2F/payments.dlq/get" \
  -H "content-type: application/json" \
  -d '{"count":1,"ackmode":"ack_requeue_true","encoding":"auto"}'
```

Нюансы:

- Sink из терминала A запускается **до** шага 2 — иначе webhook некуда доставить.
- `webhook_url` должен быть достижим из docker-сети, поэтому
  `host.docker.internal`, а не `localhost`.
- `192.0.2.1` (TEST-NET-1) — гарантированно недостижимый адрес,
  чтобы retry/DLQ сработал детерминированно, без «везения».
