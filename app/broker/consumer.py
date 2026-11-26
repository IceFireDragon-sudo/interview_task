import asyncio
import json
import logging
import random
from base64 import b64encode
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

from faststream import FastStream
from faststream.exceptions import NackMessage
from faststream.rabbit import RabbitMessage
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from app.broker.rabbit import (
    PAYMENTS_DLQ_NAME,
    create_broker,
    declare_payment_topology,
    dlq_queue,
    dlx_exchange,
    payments_exchange,
    payments_queue,
)
from app.db.session import locked_payment_session
from app.models.payment import Payment, PaymentStatus
from app.services.webhook import WebhookDeliveryError, send_payment_webhook


logger = logging.getLogger(__name__)
MAX_PROCESSING_ATTEMPTS = 3

broker = create_broker()
app = FastStream(broker)


@app.after_startup
async def setup_rabbit() -> None:
    await declare_payment_topology(broker)


async def process_payment(session: AsyncSession, payment: Payment) -> None:
    if payment.status != PaymentStatus.pending:
        return
    await asyncio.sleep(random.randint(2, 5))
    payment.status = PaymentStatus.succeeded if random.random() < 0.9 else PaymentStatus.failed
    payment.processed_at = datetime.now(UTC)
    await session.commit()


async def publish_to_dlq(payload: dict, reason: str) -> None:
    try:
        async with asyncio.timeout(5):
            await broker.publish(
                {**payload, "error": reason[:1000]},
                queue=dlq_queue,
                exchange=dlx_exchange,
                persist=True,
            )
    except Exception as exc:
        logger.exception("Could not publish payment message to %s", PAYMENTS_DLQ_NAME)
        await asyncio.sleep(1)
        raise NackMessage(requeue=True) from exc


@dataclass
class ProcessingAttempts:
    failures: int


async def process_with_retries(payment_id: UUID, attempts: ProcessingAttempts) -> str | None:
    retry_count = attempts.failures
    async with locked_payment_session(payment_id) as session:
        payment = await session.get(Payment, payment_id)
        if payment is None:
            return "Payment not found"
        if payment.webhook_delivered:
            return None
        if payment.processing_error is not None:
            return payment.processing_error

        attempts.failures = max(payment.processing_failures, retry_count)
        while attempts.failures < MAX_PROCESSING_ATTEMPTS:
            if attempts.failures > retry_count:
                await asyncio.sleep(2 ** attempts.failures)

            # Reserve the attempt before work so redelivery cannot repeat it after a lost connection.
            payment.processing_failures = attempts.failures + 1
            await session.commit()
            try:
                await process_payment(session, payment)
                if payment.processed_at is None:
                    raise WebhookDeliveryError("Payment processing timestamp not found")
                await send_payment_webhook(session, payment)
                return None
            except WebhookDeliveryError as exc:
                logger.exception("Payment webhook delivery failed")
                payment.processing_error = str(exc)[:1000]
            except Exception as exc:
                if isinstance(exc, DBAPIError) and exc.connection_invalidated:
                    raise
                logger.exception("Payment message failed")
                await session.rollback()
                payment = await session.get_one(Payment, payment_id)
                if payment.webhook_delivered:
                    return None
                if attempts.failures + 1 >= MAX_PROCESSING_ATTEMPTS:
                    payment.processing_error = str(exc)[:1000]

            await session.commit()
            attempts.failures += 1
            if payment.processing_error is not None:
                return payment.processing_error

        return "Processing attempts exhausted"


async def decode_payment_message(message: RabbitMessage) -> dict:
    try:
        payload = json.loads(message.body)
        if isinstance(payload, dict):
            return payload
    except (ValueError, RecursionError):
        pass

    return {"raw_body_base64": b64encode(message.body).decode("ascii")}


@broker.subscriber(payments_queue, payments_exchange, decoder=decode_payment_message)
async def handle_message(payload: dict) -> None:
    retry_count = payload.get("retry_count", 0)

    try:
        payment_id = UUID(str(payload["payment_id"]))
        if type(retry_count) is not int or not 0 <= retry_count < MAX_PROCESSING_ATTEMPTS:
            raise ValueError("Invalid retry_count")
    except (KeyError, ValueError) as exc:
        await publish_to_dlq(payload, str(exc))
        return

    attempts = ProcessingAttempts(retry_count)
    try:
        error = await process_with_retries(payment_id, attempts)
    except Exception as exc:
        logger.exception("Could not read or save processing state")
        next_retry = attempts.failures + 1
        if next_retry >= MAX_PROCESSING_ATTEMPTS:
            await publish_to_dlq(payload, str(exc))
            return

        await asyncio.sleep(2 ** next_retry)
        try:
            async with asyncio.timeout(5):
                await broker.publish(
                    {**payload, "retry_count": next_retry},
                    queue=payments_queue,
                    exchange=payments_exchange,
                    persist=True,
                )
        except Exception as publish_error:
            logger.exception("Could not publish payment retry")
            raise NackMessage(requeue=True) from publish_error
        return

    if error is not None:
        await publish_to_dlq(payload, error)


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    logger.info(
        "FastStream consumer started. Queue=%s DLQ=%s",
        payments_queue.name,
        PAYMENTS_DLQ_NAME,
    )
    asyncio.run(app.run())


if __name__ == "__main__":
    main()
