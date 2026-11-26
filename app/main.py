from fastapi import FastAPI

from app.api.dependencies import verify_api_key
from app.api.payments import router as payments_router


app = FastAPI(title="Async Payment Processing Service")
app.middleware("http")(verify_api_key)
app.include_router(payments_router)


@app.get("/")
async def root():
    return {"status": "ok"}
