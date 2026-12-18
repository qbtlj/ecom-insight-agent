import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI, status
from fastapi.responses import JSONResponse

from app.core.config import settings
from app.db.session import check_db_connection, dispose_engine

logging.basicConfig(
    level=logging.INFO,
    format="%(levelname)s:     %(name)s - %(message)s",
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncGenerator[None, None]:
    db_ok, error = await check_db_connection()
    if db_ok:
        logger.info("Startup check passed: database connected.")
    else:
        logger.error("Startup check failed: database unavailable (%s).", error)
    try:
        yield
    finally:
        await dispose_engine()
        logger.info("Database engine disposed.")


app = FastAPI(
    title=settings.APP_NAME,
    version="0.1.0",
    lifespan=lifespan,
)


@app.get("/health", tags=["health"])
async def health_check() -> JSONResponse:
    db_ok, error = await check_db_connection()
    if db_ok:
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content={
                "status": "ok",
                "service": settings.APP_NAME,
                "database": "connected",
            },
        )
    return JSONResponse(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        content={
            "status": "degraded",
            "service": settings.APP_NAME,
            "database": "disconnected",
            "detail": error,
        },
    )
