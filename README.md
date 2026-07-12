# Async Payment Processing Service

Микросервис асинхронной обработки платежей на FastAPI, SQLAlchemy 2.0 async, PostgreSQL, RabbitMQ/FastStream и Alembic.

## Возможности

- `POST /api/v1/payments` - создание платежа.
- `GET /api/v1/payments/{payment_id}` - получение платежа.
- Статический API key в заголовке `X-API-Key`.
- Idempotency key в заголовке `Idempotency-Key`.
- Таблицы `payments` и `outbox`.
- Outbox pattern: платеж и outbox-событие создаются в одной транзакции.
- Отдельный outbox worker публикует события в RabbitMQ.
- FastStream consumer обрабатывает платежи из `payments.new`.
- Эмуляция обработки платежа: 2-5 секунд, 90% `succeeded`, 10% `failed`.
- Webhook с 3 попытками и задержками `1`, `2`, `4` секунды.
- Retry queue и DLQ `payments.dlq`.
- Unit и integration тесты.

## Стек

- FastAPI
- Pydantic v2
- SQLAlchemy 2.0 async
- PostgreSQL
- RabbitMQ
- FastStream
- Alembic
- Docker Compose
- pytest, pytest-asyncio, mypy

## Запуск

```bash
docker compose up --build
```

После старта:

- API: `http://localhost:8000`
- Swagger UI: `http://localhost:8000/docs`
- RabbitMQ UI: `http://localhost:15672`
- RabbitMQ login/password: `guest` / `guest`
- API key: `secret-api-key`

Остановить и удалить данные:

```bash
docker compose down -v
```

## API

### Создание платежа

Для проверки webhook удобно создать временный URL на `https://webhook.site` и подставить его в `webhook_url`.

```bash
curl -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: secret-api-key" \
  -H "Idempotency-Key: payment-001" \
  -d '{
    "amount": "1200.50",
    "currency": "RUB",
    "description": "Test payment",
    "metadata": {
      "order_id": "order-123"
    },
    "webhook_url": "https://webhook.site/YOUR-REAL-URL"
  }'
```

Ответ:

```json
{
  "payment_id": "00000000-0000-0000-0000-000000000000",
  "status": "pending",
  "created_at": "2026-07-12T17:30:00Z"
}
```

Через 3-7 секунд статус обычно меняется с `pending` на `succeeded` или `failed`.

### Получение платежа

```bash
curl http://localhost:8000/api/v1/payments/<payment_id> \
  -H "X-API-Key: secret-api-key"
```

### Проверка идемпотентности

Повторите `POST /api/v1/payments` с тем же `Idempotency-Key`. Сервис вернет тот же `payment_id` и не создаст дубль.

## Проверка работы

Запустить окружение:

```bash
docker compose up --build
```

Создать платеж:

```bash
curl -s -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: secret-api-key" \
  -H "Idempotency-Key: check-payment-001" \
  -d '{
    "amount": "100.00",
    "currency": "RUB",
    "description": "Health check payment",
    "metadata": {
      "check": true
    },
    "webhook_url": "https://webhook.site/YOUR-REAL-URL"
  }'
```

Проверить статус:

```bash
curl -s http://localhost:8000/api/v1/payments/<payment_id> \
  -H "X-API-Key: secret-api-key"
```

Проверить БД:

```bash
docker compose exec postgres psql -U postgres -d payments -c \
"select id, status, processed_at from payments order by created_at desc limit 5;"
```

```bash
docker compose exec postgres psql -U postgres -d payments -c \
"select aggregate_id, status, attempts, published_at from outbox order by created_at desc limit 5;"
```

Ожидаемо:

- `payments.status` равен `succeeded` или `failed`;
- `payments.processed_at` заполнен;
- `outbox.status` равен `published`;
- `outbox.published_at` заполнен.

Проверить логи:

```bash
docker compose logs api --tail=50
docker compose logs outbox --tail=50
docker compose logs consumer --tail=80
```

## DLQ

Для проверки DLQ создайте платеж с нерабочим webhook:

```bash
curl -s -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: secret-api-key" \
  -H "Idempotency-Key: check-dlq-001" \
  -d '{
    "amount": "50.00",
    "currency": "RUB",
    "description": "DLQ check",
    "metadata": {},
    "webhook_url": "http://localhost:9999/webhook"
  }'
```

После webhook retry сообщение должно попасть в очередь `payments.dlq`. Проверить можно в RabbitMQ UI:

```text
http://localhost:15672
```

## RabbitMQ topology

- exchange `payments`, routing key `payments.new`, queue `payments.new`;
- exchange `payments.retry`, routing key `payments.retry`, queue `payments.retry`;
- retry queue имеет TTL `2000` мс и возвращает сообщение в `payments.new`;
- exchange `payments.dlx`, routing key `payments.dlq`, queue `payments.dlq`.

## Тесты и проверки

Установить зависимости:

```bash
poetry install
```

Запустить тесты:

```bash
poetry run pytest tests
```

Запустить mypy:

```bash
poetry run mypy app
```

Проверить Docker Compose:

```bash
docker compose config
```

## Миграции

Применить миграции:

```bash
alembic upgrade head
```

Текущие миграции:

- `f94798bf4d12_create_payments_table.py`
- `a3e044be3c52_create_outbox_table.py`

## Основные модули

- `app/api/payments.py` - API endpoints.
- `app/services/payments.py` - создание платежа и outbox-события в одной транзакции.
- `app/workers/outbox.py` - публикация pending-событий из outbox в RabbitMQ.
- `app/broker/rabbit.py` - FastStream RabbitMQ topology.
- `app/broker/consumer.py` - FastStream consumer обработки платежей.
- `app/services/webhook.py` - отправка webhook с retry.
- `tests/unit` - unit тесты.
- `tests/integration` - integration тесты API.

