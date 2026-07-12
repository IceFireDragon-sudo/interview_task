# Async Payment Processing Service

Дополнительная реализация тестового задания добавлена без изменения существующего кода проекта.

## Что реализовано

- `POST /api/v1/payments` с обязательными заголовками `X-API-Key` и `Idempotency-Key`.
- `GET /api/v1/payments/{payment_id}`.
- Таблицы `payments` и `outbox` через Alembic.
- Outbox pattern: API создает платеж и outbox-событие в одной транзакции, отдельный воркер публикует событие в RabbitMQ.
- Очередь `payments.new`.
- Consumer эмулирует обработку платежа 2-5 секунд, 90% успех / 10% ошибка.
- Webhook с 3 попытками и экспоненциальной задержкой `1, 2, 4` секунды.
- Retry обработки через RabbitMQ retry queue.
- DLQ `payments.dlq` после 3 неуспешных попыток.

## Запуск

```bash
docker compose up --build
```

После старта:

- API: `http://localhost:8000`
- RabbitMQ UI: `http://localhost:15672`
- RabbitMQ login/password: `guest` / `guest`
- API key: `secret-api-key`

## Создание платежа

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
    "webhook_url": "https://example.com/webhook"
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

Повторный запрос с тем же `Idempotency-Key` вернет тот же платеж и не создаст дубль.

## Получение платежа

```bash
curl http://localhost:8000/api/v1/payments/<payment_id> \
  -H "X-API-Key: secret-api-key"
```

## Добавленные модули

- `app/workers/outbox.py` - публикует pending-события из `outbox` в RabbitMQ через FastStream `RabbitBroker`.
- `app/broker/consumer.py` - FastStream consumer для `payments.new`, обновляет платеж и отправляет webhook.
- `app/broker/rabbit.py` - описывает FastStream `RabbitExchange`/`RabbitQueue` для exchange/queue/retry/DLQ topology.
- `app/services/webhook.py` - отправка webhook с retry.
- `alembic/versions/20260712_000001_create_outbox_table.py` - миграция outbox.

## RabbitMQ topology

- exchange `payments`, routing key `payments.new`, queue `payments.new`;
- exchange `payments.retry`, queue `payments.retry` с TTL 2000 мс и возвратом в `payments.new`;
- exchange `payments.dlx`, queue `payments.dlq`.
