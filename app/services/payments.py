from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from app.models.outbox import OutboxMessage
from app.models.payment import Payment
from app.repositories.payments import get_payment_by_idempotency_key
from app.schemas.payment import PaymentCreate


async def create_payment(
    payment_in: PaymentCreate,
    session: AsyncSession,
    idempotency_key: str,
) -> Payment:
    existing = await get_payment_by_idempotency_key(session, idempotency_key)
    if existing is not None:
        return existing

    payment = Payment(
        amount=payment_in.amount,
        currency=payment_in.currency,
        description=payment_in.description,
        payment_metadata=payment_in.metadata,
        idempotency_key=idempotency_key,
        webhook_url=str(payment_in.webhook_url),
    )

    try:
        session.add(payment)
        await session.flush()

        session.add(
            OutboxMessage(
                aggregate_id=payment.id,
                event_type="payment.created",
                payload={"payment_id": str(payment.id)},
            )
        )
        await session.commit()
    except IntegrityError:
        await session.rollback()
        existing = await get_payment_by_idempotency_key(session, idempotency_key)
        if existing is not None:
            return existing
        raise

    await session.refresh(payment)
    return payment
