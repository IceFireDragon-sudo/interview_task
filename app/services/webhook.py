import asyncio
import socket
from ipaddress import IPv6Address, ip_address, ip_network

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.payment import Payment


MAX_WEBHOOK_ATTEMPTS = 3
GLOBAL_UNICAST_IPV6 = ip_network("2000::/3")


class WebhookDeliveryError(Exception):
    pass


async def resolve_public_webhook_ip(host: str, attempt: int) -> str:
    results = await asyncio.get_running_loop().getaddrinfo(
        host, None, type=socket.SOCK_STREAM
    )
    allowed = []
    for _, _, _, _, sockaddr in results:
        address = ip_address(sockaddr[0])
        if isinstance(address, IPv6Address):
            if address.ipv4_mapped is not None:
                address = address.ipv4_mapped
            elif address not in GLOBAL_UNICAST_IPV6:
                continue
        if address.is_global and not address.is_multicast:
            allowed.append(str(address))
    if not allowed:
        raise WebhookDeliveryError("Webhook host does not resolve to a public IP address")
    return allowed[(attempt - 1) % len(allowed)]


async def send_payment_webhook(session: AsyncSession, payment: Payment) -> None:
    if payment.webhook_delivered:
        return
    if payment.webhook_attempts >= MAX_WEBHOOK_ATTEMPTS:
        raise WebhookDeliveryError("Webhook attempts exhausted")
    url = httpx.URL(payment.webhook_url)
    if url.scheme not in ("http", "https") or not url.host:
        raise WebhookDeliveryError("Webhook requires an HTTP or HTTPS URL with a host")
    host = url.raw_host.decode("ascii")
    assert payment.processed_at is not None
    payload = {
        "payment_id": str(payment.id),
        "status": payment.status.value,
        "processed_at": payment.processed_at.isoformat(),
    }
    async with httpx.AsyncClient(timeout=5, trust_env=False) as client:
        while payment.webhook_attempts < MAX_WEBHOOK_ATTEMPTS:
            if payment.webhook_attempts:
                await asyncio.sleep(2 ** (payment.webhook_attempts - 1))

            attempt = payment.webhook_attempts + 1
            try:
                async with asyncio.timeout(5):
                    address = await resolve_public_webhook_ip(host, attempt)
                    # Connect to the checked IP while retaining HTTP routing and TLS identity.
                    response = await client.post(
                        url.copy_with(host=address),
                        json=payload,
                        headers={"Host": url.netloc.decode("ascii")},
                        extensions={"sni_hostname": host},
                    )
                    response.raise_for_status()
            except (httpx.HTTPError, socket.gaierror, TimeoutError) as exc:
                payment.webhook_attempts = attempt
                await session.commit()
                if attempt == MAX_WEBHOOK_ATTEMPTS:
                    raise WebhookDeliveryError(f"Webhook attempts exhausted: {exc}") from exc
            else:
                payment.webhook_attempts = attempt
                payment.webhook_delivered = True
                await session.commit()
                return
