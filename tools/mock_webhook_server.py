from fastapi import FastAPI


app = FastAPI(title="Mock Webhook Server")
received: list[dict[str, object]] = []


@app.post("/webhooks/payments")
async def receive(payload: dict[str, object]) -> dict[str, bool]:
    received.append(payload)
    return {"ok": True}


@app.get("/received")
async def get_received() -> list[dict[str, object]]:
    return received


@app.post("/reset")
async def reset() -> dict[str, bool]:
    received.clear()
    return {"ok": True}
