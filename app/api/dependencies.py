from secrets import compare_digest

from fastapi import Request, Response, status
from fastapi.responses import JSONResponse
from starlette.middleware.base import RequestResponseEndpoint

from app.core.config import settings


async def verify_api_key(request: Request, call_next: RequestResponseEndpoint) -> Response:
    api_key = request.headers.get("X-API-Key")
    if not api_key or not compare_digest(api_key.encode(), settings.api_key.encode()):
        return JSONResponse(
            status_code=status.HTTP_401_UNAUTHORIZED,
            content={"detail": "Invalid API key"},
        )
    return await call_next(request)
