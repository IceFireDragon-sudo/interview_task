import asyncio
import logging
from datetime import UTC, datetime

from sqlalchemy import select

from app.broker.rabbit import (
    create_broker,
    declare_payment_topology,
    payments_exchange,
    payments_queue,
)
from app.db.session import SessionLocal
from app.models.outbox import OutboxMessage, OutboxStatus
from app.models.payment import Payment  # noqa: F401


logger = logging.getLogger(__name__)
POLL_INTERVAL_SECONDS = 1
BATCH_SIZE = 100


async def publish_pending_outbox() -> None:
    async with create_broker() as broker:
        await declare_payment_topology(broker)
        while True:
            async with SessionLocal() as session:
                result = await session.execute(
                    select(OutboxMessage)
                    .where(OutboxMessage.status.in_((OutboxStatus.pending, OutboxStatus.failed)))
                    .order_by(OutboxMessage.created_at)
                    .limit(BATCH_SIZE)
                    .with_for_update(skip_locked=True)
                )
                messages = list(result.scalars())

                for message in messages:
                    try:
                        async with asyncio.timeout(5):
                            await broker.publish(
                                {**message.payload, "retry_count": 0},
                                queue=payments_queue,
                                exchange=payments_exchange,
                                persist=True,
                            )
                        message.status = OutboxStatus.published
                        message.published_at = datetime.now(UTC)
                        message.last_error = None
                    except Exception as exc:
                        message.status = OutboxStatus.pending
                        message.attempts += 1
                        message.last_error = str(exc)[:1000]
                        logger.exception(
                            "Could not publish outbox message %s",
                            message.id,
                        )

                await session.commit()

            await asyncio.sleep(POLL_INTERVAL_SECONDS)


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    asyncio.run(publish_pending_outbox())


if __name__ == "__main__":
    main()
