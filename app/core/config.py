from functools import lru_cache
from pathlib import Path
from typing import Any

from pydantic_settings import BaseSettings, SettingsConfigDict

BASE_DIR = Path(__file__).resolve().parents[2]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=BASE_DIR / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # 应用配置
    APP_NAME: str = "ecom-insight-agent"
    APP_ENV: str = "development"
    APP_HOST: str = "0.0.0.0"
    APP_PORT: int = 8000
    HEALTH_CHECK_TIMEOUT: float = 3.0

    # 数据库配置
    DATABASE_URL: str = (
        "postgresql+asyncpg://postgres:postgres@localhost:5432/ecom_insight"
    )
    DB_ECHO: bool = False

    # Redis 与防护限流/缓存/超时配置（默认使用 DB 1 隔离其他项目）
    REDIS_URL: str = "redis://localhost:6379/1"
    RATE_LIMIT_MAX_REQUESTS: int = 5
    RATE_LIMIT_WINDOW_SECONDS: int = 60
    ANALYZE_CACHE_TTL_SECONDS: int = 21600
    AGENT_TIMEOUT_SECONDS: float = 150.0

    # LLM 配置
    LLM_API_KEY: str = ""
    LLM_BASE_URL: str = ""
    LLM_MODEL: str = ""
    LLM_DISABLE_THINKING_ON_FAST_TASKS: bool = True

    # Langfuse 配置
    LANGFUSE_SECRET_KEY: str = ""
    LANGFUSE_PUBLIC_KEY: str = ""
    LANGFUSE_BASE_URL: str = "https://cloud.langfuse.com"


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()


def get_fast_task_extra_body(
    *,
    model: str | None = None,
    base_url: str | None = None,
    disable_thinking: bool | None = None,
) -> dict[str, Any] | None:
    """高频结构化快任务按需关闭思考模式；仅 DeepSeek 官方接口或 deepseek-flash 生效，避免第三方中转站报 400。"""
    enabled = (
        settings.LLM_DISABLE_THINKING_ON_FAST_TASKS
        if disable_thinking is None
        else disable_thinking
    )
    if not enabled:
        return None
    effective_url = (settings.LLM_BASE_URL if base_url is None else base_url).strip().lower()
    effective_model = (settings.LLM_MODEL if model is None else model).strip().lower()
    if "api.deepseek.com" in effective_url or effective_model == "deepseek-flash":
        return {"thinking": {"type": "disabled"}}
    return None
