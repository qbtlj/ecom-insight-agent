import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, status
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from app.api import analyze_router, reviews_router
from app.core.config import settings
from app.db.session import check_db_connection, dispose_engine
from app.services.redis_guard import close_redis_client

STATIC_DIR = Path(__file__).resolve().parent / "static"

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
        await close_redis_client()
        await dispose_engine()
        logger.info("Database engine and Redis client disposed.")


app = FastAPI(
    title=settings.APP_NAME,
    version="0.1.0",
    lifespan=lifespan,
)
app.include_router(analyze_router)
app.include_router(reviews_router)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/", include_in_schema=False)
async def index_page() -> FileResponse:
    """返回单页前端入口页面。"""
    return FileResponse(STATIC_DIR / "index.html")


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
