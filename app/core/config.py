from functools import lru_cache
from pathlib import Path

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

    # Langfuse 配置
    LANGFUSE_SECRET_KEY: str = ""
    LANGFUSE_PUBLIC_KEY: str = ""
    LANGFUSE_BASE_URL: str = "https://cloud.langfuse.com"


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
