import asyncio
from uuid import UUID

import httpx


async def wait_for_ready(client: httpx.AsyncClient, method: str, url: str) -> None:
    for _ in range(30):
        try:
            response = await client.request(method, url)
            response.raise_for_status()
            return
        except httpx.HTTPError:
            await asyncio.sleep(1)
    raise RuntimeError(f"service at {url} did not become ready in time")


async def main() -> None:
    async with httpx.AsyncClient(base_url="http://127.0.0.1:8000") as client:
        await wait_for_ready(client, "GET", "/docs")
        await wait_for_ready(client, "POST", "http://127.0.0.1:18080/reset")
        create_response = await client.post(
            "/api/v1/payments",
            headers={"X-API-Key": "dev-secret", "Idempotency-Key": "smoke-1"},
            json={
                "amount": "11.00",
                "currency": "USD",
                "description": "smoke-order",
                "metadata": {"scope": "smoke"},
                "webhook_url": "http://webhook-mock:18080/webhooks/payments",
            },
        )
        create_response.raise_for_status()
        payment_id = UUID(create_response.json()["payment_id"])

        for _ in range(20):
            details = await client.get(
                f"/api/v1/payments/{payment_id}",
                headers={"X-API-Key": "dev-secret"},
            )
            details.raise_for_status()
            payload = details.json()
            if payload["status"] in {"succeeded", "failed"}:
                deliveries = await client.get("http://127.0.0.1:18080/received")
                deliveries.raise_for_status()
                if any(item["payment_id"] == str(payment_id) for item in deliveries.json()):
                    print(payload)
                    return
            await asyncio.sleep(1)

        raise RuntimeError("payment did not reach a final state with delivered webhook in time")


if __name__ == "__main__":
    asyncio.run(main())
