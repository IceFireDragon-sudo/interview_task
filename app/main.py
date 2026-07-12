from fastapi import FastAPI

from app.api.payments import router as payments_router


app = FastAPI(title="Async Payment Processing Service")
app.include_router(payments_router)


@app.get("/")
async def root():
    return {"status": "ok"}
