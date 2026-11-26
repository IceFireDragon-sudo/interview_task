# Async Payment Processing Service

Микросервис асинхронной обработки платежей на FastAPI, SQLAlchemy 2.0 async, PostgreSQL, RabbitMQ/FastStream и Alembic.

## Возможности

- `POST /api/v1/payments` - создание платежа.
- `GET /api/v1/payments/{payment_id}` - получение платежа.
- Статический API key в заголовке `X-API-Key` для всех HTTP-маршрутов.
- Idempotency key в заголовке `Idempotency-Key`.
- Таблицы `payments` и `outbox`.
- Outbox pattern: платеж и outbox-событие создаются в одной транзакции.
- Отдельный outbox worker публикует события с подтверждением RabbitMQ. При сбое он продолжает попытки, в том числе для записей со старым статусом `failed`.
- FastStream consumer обрабатывает платежи из `payments.new`.
- Эмуляция обработки платежа: 2-5 секунд, 90% `succeeded`, 10% `failed`.
- До трёх попыток отправки webhook на платёж с паузами 1 и 2 секунды. Счётчик и результат доставки сохраняются в PostgreSQL.
- До трёх попыток обработки сообщения с паузами 2 и 4 секунды, затем DLQ `payments.dlq`.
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
- Swagger UI и OpenAPI: `/docs` и `/openapi.json`. Их запросы также требуют заголовок `X-API-Key`.
- RabbitMQ UI: `http://localhost:15672`
- RabbitMQ login/password: `guest` / `guest`
- API key: `secret-api-key`

RabbitMQ хранит очереди и сообщения в именованном томе `rabbitmq_data`.
При обновлении старого окружения с непустыми очередями укажите существующий том RabbitMQ и прежний hostname в Compose override перед пересозданием контейнера. Эти значения доступны через `docker inspect` старого контейнера.

Остановить и удалить данные:

```bash
docker compose down -v
```

## API

### Создание платежа

Для проверки webhook удобно создать временный URL на `https://webhook.site` и подставить его в `webhook_url`.
Webhook отправляется только на публичные HTTP(S)-адреса. Consumer проверяет IP из DNS и подключается к проверенному адресу. Локальные и частные адреса блокируются, HTTP-редиректы не выполняются.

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
Ключ после удаления пробелов по краям должен содержать не более 255 символов.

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

Для проверки DLQ создайте платеж с заведомо заблокированным локальным адресом:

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

Consumer пропустит HTTP-запрос и отправит сообщение в `payments.dlq`. Чтобы проверить три попытки с паузами 1 и 2 секунды, подставьте публичный URL, отвечающий HTTP 503. Проверить очередь можно в RabbitMQ UI:

```text
http://localhost:15672
```

## RabbitMQ topology

- exchange `payments`, routing key `payments.new`, queue `payments.new`;
- exchange `payments.dlx`, routing key `payments.dlq`, queue `payments.dlq`;
- очередь `payments.retry` с TTL 2000 мс возвращает в `payments.new` сообщения, отложенные предыдущей версией.

Consumer фиксирует каждую попытку обработки в PostgreSQL до начала работы и повторяет обработку с паузами 2 и 4 секунды. После третьей неудачной попытки, исчерпания попыток webhook или блокировки адреса он отправляет событие в `payments.dlq`. Если процесс завершится после фиксации попытки, она входит в лимит. При повторной доставке после исчерпания лимита consumer пропускает обработку и публикует сообщение в DLQ.

Если consumer не может прочитать или сохранить состояние в PostgreSQL, он учитывает уже известные ошибки и публикует сообщение обратно в `payments.new` со счётчиком `retry_count` после паузы 2 или 4 секунды. После третьей ошибки он публикует сообщение в `payments.dlq` с причиной ошибки. Исходное сообщение подтверждается после подтверждения новой публикации RabbitMQ. Если публикация не удалась, исходное сообщение возвращается в очередь.

Некорректные сообщения, включая невалидный JSON и JSON не в виде объекта, отправляются в `payments.dlq`. Для таких тел исходные байты сохраняются в поле `raw_body_base64`.

При повторной доставке consumer использует сохранённый результат платежа и счётчик завершённых попыток webhook. Успешный ответ и счётчик сохраняются в одной транзакции. Если процесс завершился до сохранения результата, попытка повторяется. Если получатель уже обработал запрос, уведомление может прийти повторно. Получатель может распознать повтор по `payment_id`.

## Тесты и проверки

Установить зависимости:

```bash
poetry install
```

Запустить тесты:

```bash
poetry run pytest tests
```

После запуска локального тестового Compose можно проверить конкурентные POST, одну запись outbox и отправку в DLQ после трёх ошибок обработки. Тест временно добавляет ограничение PostgreSQL, отклоняющее смену статуса только для созданного им платежа:

```bash
PAYMENTS_COMPOSE_TEST=1 poetry run pytest tests/integration/test_compose.py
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
- `8d923c0a74ee_track_webhook_delivery.py`
- `c92162af4c76_track_processing_failures.py`

## Основные модули

- `app/api/payments.py` - API endpoints.
- `app/services/payments.py` - создание платежа и outbox-события в одной транзакции.
- `app/workers/outbox.py` - публикация pending-событий из outbox в RabbitMQ.
- `app/broker/rabbit.py` - FastStream RabbitMQ topology.
- `app/broker/consumer.py` - FastStream consumer обработки платежей.
- `app/services/webhook.py` - отправка webhook с retry.
- `tests/unit` - unit тесты.
- `tests/integration` - integration тесты API.

