"""Redis 防护服务：IP 滑动窗口限流（Fail-Open）与分析结果缓存（Key 归一化）。"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Sequence
from typing import Any

from fastapi import HTTPException, Request, status
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core.config import settings

logger = logging.getLogger(__name__)

_REDIS_TIMEOUT_SECONDS = 1.5
_redis_client: Redis | None = None


def get_redis_client() -> Redis:
    """懒加载获取全局异步 Redis 客户端（短超时，便于故障时快速 Fail-Open）。"""
    global _redis_client
    if _redis_client is None:
        _redis_client = Redis.from_url(
            settings.REDIS_URL,
            decode_responses=True,
            socket_connect_timeout=_REDIS_TIMEOUT_SECONDS,
            socket_timeout=_REDIS_TIMEOUT_SECONDS,
        )
    return _redis_client


async def close_redis_client() -> None:
    """应用退出时优雅释放 Redis 连接池。"""
    global _redis_client
    if _redis_client is not None:
        await _redis_client.aclose()
        _redis_client = None


def get_client_ip(request: Request) -> str:
    """提取客户端真实 IP：优先取 X-Forwarded-For 首个地址，兜底取直连 host。"""
    forwarded_for = request.headers.get("x-forwarded-for", "").strip()
    if forwarded_for:
        first_ip = forwarded_for.split(",")[0].strip()
        if first_ip:
            return first_ip
    if request.client and request.client.host:
        return request.client.host
    return "unknown"


async def check_rate_limit(request: Request) -> None:
    """按客户端 IP 计数限流：超限抛 429，Redis 不可用时 Fail-Open 直接放行。"""
    max_requests = settings.RATE_LIMIT_MAX_REQUESTS
    """
    RATE_LIMIT_WINDOW_SECONDS 是限流统计的时间窗口长度（单位：秒），默认 60。
    它和 RATE_LIMIT_MAX_REQUESTS（默认 5）配对使用，合起来就是：同一个 IP 在 60 秒内最多允许发起 5 次分析请求。
    """
    window_sec = settings.RATE_LIMIT_WINDOW_SECONDS
    client_ip = get_client_ip(request)
    key = f"ecom_insight:rl:{client_ip}"

    try:
        client = get_redis_client()
        current = int(await client.incr(key))
        # 仅首次计数时设置窗口过期时间
        if current == 1:
            await client.expire(key, window_sec) 
    except (RedisError, OSError, TimeoutError) as exc:
        logger.warning("Redis 限流检查异常，触发 Fail-Open 放行 (ip=%s): %s", client_ip, exc)
        return

    if current > max_requests:
        logger.warning("触发 IP 限流拦截: ip=%s, count=%d/%d", client_ip, current, max_requests)
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=f"请求过于频繁，每 {window_sec} 秒最多允许 {max_requests} 次分析请求，请稍后再试。",
        )


def build_analyze_cache_key(
    skus: Sequence[str],
    focus: str,
    self_sku: str | None = None,
) -> str:
    """归一化生成分析缓存 Key：SKU 去重排序 + focus 去首尾空白；指定 self_sku 时纳入 Key 防串缓存。"""
    normalized_skus = sorted({s.strip() for s in skus if s and s.strip()})
    normalized_focus = (focus or "").strip()
    normalized_self = (self_sku or "").strip()
    key_payload: dict[str, Any] = {
        "skus": normalized_skus,
        "focus": normalized_focus,
    }
    # 仅在传入有效 self_sku 时写入键体，保证 self_sku=None 与历史缓存 Key 100% 字节一致
    if normalized_self:
        key_payload["self_sku"] = normalized_self
    raw = json.dumps(
        key_payload,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    return f"ecom_insight:analyze_cache:{digest}"


async def get_cached_analysis(cache_key: str) -> dict[str, Any] | None:
    """读取缓存的分析结果；未命中或 Redis 异常时静默降级返回 None。"""
    try:
        raw = await get_redis_client().get(cache_key)
        if not raw:
            return None
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else None
    except (RedisError, OSError, TimeoutError, ValueError) as exc:
        logger.warning("读取 Redis 分析缓存异常，已降级直查 (key=%s): %s", cache_key, exc)
        return None


async def set_cached_analysis(
    cache_key: str,
    payload: dict[str, Any],
    ttl: int | None = None,
) -> None:
    """写入完整成功的分析结果缓存；Redis 异常时静默忽略不影响主流程。"""
    effective_ttl = settings.ANALYZE_CACHE_TTL_SECONDS if ttl is None else ttl
    try:
        serialized = json.dumps(payload, ensure_ascii=False)
        await get_redis_client().set(cache_key, serialized, ex=effective_ttl)
    except (RedisError, OSError, TimeoutError, TypeError) as exc:
        logger.warning("写入 Redis 分析缓存异常，已静默忽略 (key=%s): %s", cache_key, exc)
