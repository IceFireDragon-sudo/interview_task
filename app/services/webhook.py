import asyncio
from datetime import datetime
from uuid import UUID

import httpx

from app.models.payment import PaymentStatus


async def send_payment_webhook(
    webhook_url: str,
    payment_id: UUID,
    status: PaymentStatus,
    processed_at: datetime,
) -> None:
    payload = {
        "payment_id": str(payment_id),
        "status": status.value,
        "processed_at": processed_at.isoformat(),
    }
    delays = (1, 2, 4)

    async with httpx.AsyncClient(timeout=5) as client:
        for attempt, delay in enumerate(delays, start=1):
            try:
                response = await client.post(webhook_url, json=payload)
                response.raise_for_status()
                return
            except httpx.HTTPError:
                if attempt == len(delays):
                    raise
                await asyncio.sleep(delay)
