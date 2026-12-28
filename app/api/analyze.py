"""竞品分析多阶段 SSE 流式接口与客户端断连止损。"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from contextlib import asynccontextmanager
from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field, field_validator, model_validator

from app.graphs.competitor_graph import (
    DEFAULT_ANALYSIS_FOCUS,
    DEFAULT_MAX_CONCURRENCY,
    build_competitor_graph,
)
from app.pipelines.serial_baseline import (
    DEFAULT_TEMPERATURE,
    _create_llm_client,
    _LangfuseTracer,
)
from app.services.redis_guard import (
    build_analyze_cache_key,
    check_rate_limit,
    get_cached_analysis,
    set_cached_analysis,
)

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api", tags=["analyze"])

# 禁用浏览器与反向代理（如 Nginx）缓冲，确保 SSE 帧实时透传
SSE_HEADERS = {
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
    "X-Accel-Buffering": "no",
}


class AnalyzeStreamRequest(BaseModel):
    """POST /api/analyze/stream 请求体。"""

    skus: list[str] = Field(..., min_length=1, description="待分析的 SKU 列表（必填且非空）")
    focus: str = Field(default=DEFAULT_ANALYSIS_FOCUS, description="本次分析侧重点")
    self_sku: str | None = Field(default=None, description="可选本品 SKU（用于多竞品攻防视角报告）")
    use_cache: bool = Field(default=True, description="是否启用 Redis 分析结果缓存")

    @field_validator("skus")
    @classmethod
    def _clean_skus(cls, values: list[str]) -> list[str]:
        # 去空白并保序去重，避免传入 ["  "] 绕过 min_length=1
        cleaned = list(dict.fromkeys(s.strip() for s in values if s and s.strip()))
        if not cleaned:
            raise ValueError("skus 至少包含一个非空 SKU")
        return cleaned

    @field_validator("self_sku")
    @classmethod
    def _clean_self_sku(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned or None

    @model_validator(mode="after")
    def _check_self_sku_in_skus(self) -> AnalyzeStreamRequest:
        if self.self_sku is not None and self.self_sku not in self.skus:
            raise ValueError("self_sku 必须包含在 skus 列表中")
        return self


def format_sse(event: str, data: dict[str, Any]) -> str:
    """按标准 SSE 协议格式化单帧：event + data + 双换行。"""
    payload = json.dumps(data, ensure_ascii=False)
    return f"event: {event}\ndata: {payload}\n\n"


# 持有后台异步 flush 任务强引用，防止 Langfuse 上报线程任务被 GC 提前回收
_background_flush_tasks: set[asyncio.Task[Any]] = set()


def _schedule_tracer_flush(tracer: _LangfuseTracer) -> None:
    """在后台线程非阻塞上报并关闭 Langfuse，避免同步网络 I/O 卡住事件循环与 SSE done 帧。"""
    if not tracer.enabled and tracer.client is None:
        return
    task = asyncio.create_task(asyncio.to_thread(tracer.flush_and_shutdown))
    _background_flush_tasks.add(task)

    def _on_done(done_task: asyncio.Task[Any]) -> None:
        _background_flush_tasks.discard(done_task)
        if not done_task.cancelled() and done_task.exception() is not None:
            logger.warning("Langfuse 后台异步 flush 异常（已忽略）: %s", done_task.exception())

    task.add_done_callback(_on_done)


@asynccontextmanager
async def open_stream_graph(body: AnalyzeStreamRequest):
    """构建本次 SSE 请求专用的并行分析图，并在结束或断连时非阻塞释放客户端与追踪器。"""
    client, model, _ = _create_llm_client()
    # 将同步的 Langfuse auth_check 放到工作线程，防止海外网络抖动阻塞整个 FastAPI 事件循环
    tracer = await asyncio.to_thread(_LangfuseTracer, explicit_parent=True)
    try:
        with tracer.start_trace(
            "sse_analyze_stream",
            input_data={"skus": body.skus, "focus": body.focus, "self_sku": body.self_sku},
            metadata={"model": model, "temperature": DEFAULT_TEMPERATURE},
            tags=["sse", "parallel", "map-reduce"],
        ):
            yield build_competitor_graph(
                client=client,
                model=model,
                temperature=DEFAULT_TEMPERATURE,
                max_concurrency=DEFAULT_MAX_CONCURRENCY,
                tracer=tracer,
                parent_trace_context=tracer.root_trace_context,
                use_map_reduce=True,
                stream_report=True,
            )
    finally:
        await client.close()
        _schedule_tracer_flush(tracer)


async def _replay_cached_stream(cached: dict[str, Any], body: AnalyzeStreamRequest):
    """命中 Redis 缓存时直接按标准 SSE 协议秒回放核心事件（0 次 LLM 调用）。"""
    t0 = time.perf_counter()
    # 优先回放缓存里的 plan（保留 dimensions 中文维度映射表），缺失时兜底当前请求字段
    cached_plan = cached.get("plan")
    if isinstance(cached_plan, dict) and cached_plan:
        plan_payload = dict(cached_plan)
        plan_payload.setdefault("skus", body.skus)
        plan_payload.setdefault("total_skus", len(body.skus))
        plan_payload.setdefault("focus", body.focus)
        plan_payload.setdefault("dimensions", {})
    else:
        plan_payload = {
            "skus": body.skus,
            "total_skus": len(body.skus),
            "focus": body.focus,
            "dimensions": {},
        }
    yield format_sse("plan", plan_payload)
    for agent_done in cached.get("agent_dones", []):
        yield format_sse("agent_done", agent_done)
    if cached.get("report_done"):
        yield format_sse("report_done", cached["report_done"])
    elapsed = round(time.perf_counter() - t0, 3)
    yield format_sse("done", {"total_elapsed_sec": elapsed, "cached": True})


@router.post("/analyze/stream")
async def analyze_stream(request: Request, body: AnalyzeStreamRequest) -> StreamingResponse:
    """流式执行多竞品并行分析：前置 IP 限流、缓存秒回放、断连止损与防缓存污染。"""
    # 1. 进入 SSE 流之前先做 IP 限流，超限直接返回 HTTP 429
    await check_rate_limit(request)

    # 2. 归一化 Key 查询缓存，命中则直接回放无需调用 LangGraph/LLM
    cache_key = build_analyze_cache_key(body.skus, body.focus, self_sku=body.self_sku)
    if body.use_cache:
        cached = await get_cached_analysis(cache_key)
        if cached is not None:
            logger.info("命中 Redis 分析缓存，秒回放 SSE: skus=%s", body.skus)
            return StreamingResponse(
                _replay_cached_stream(cached, body),
                media_type="text/event-stream",
                headers=SSE_HEADERS,
            )

    async def event_generator():
        t0 = time.perf_counter()
        initial_state = {
            "skus": body.skus,
            "focus": body.focus,
            "self_sku": body.self_sku,
            "competitor_payloads": [],
            "insights": [],
            "step_metrics": [],
            "failed_skus": [],
            "report_markdown": "",
            "synthesis_metrics": {},
        }
        plan_data: dict[str, Any] | None = None
        agent_dones: list[dict[str, Any]] = []
        report_done_data: dict[str, Any] | None = None
        has_failed_sku = False

        try:
            async with open_stream_graph(body) as graph:
                # 仅订阅 LangGraph 节点通过 get_stream_writer() 发射的自定义进度事件
                stream = graph.astream(initial_state, stream_mode="custom")
                try:
                    async for chunk in stream:
                        # 每次推送前检测客户端是否断开，断开立刻退出避免后台空烧 Token
                        if await request.is_disconnected():
                            logger.warning(
                                "SSE 客户端已断开连接，立即中止分析任务止损: skus=%s", body.skus
                            )
                            return
                        event_name = str(chunk.get("event", "message"))
                        event_data = chunk.get("data") or {}
                        if event_name == "plan":
                            plan_data = event_data
                        elif event_name == "agent_done":
                            if event_data.get("status") != "ok":
                                has_failed_sku = True
                            agent_dones.append(event_data)
                        elif event_name == "report_done":
                            report_done_data = event_data
                        yield format_sse(event_name, event_data)
                finally:
                    # 先关闭图流取消在途协程，再退出外层上下文释放 HTTP 客户端
                    await stream.aclose()

            # 仅当完整结束、未断连且无任何失败 SKU 时写缓存，防止 Partial Success 污染缓存
            if body.use_cache and not has_failed_sku and plan_data and report_done_data and agent_dones:
                await set_cached_analysis(
                    cache_key,
                    {
                        "plan": plan_data,
                        "agent_dones": agent_dones,
                        "report_done": report_done_data,
                    },
                )

            # 正常跑完全图后补发 done 终结事件
            elapsed = round(time.perf_counter() - t0, 3)
            yield format_sse("done", {"total_elapsed_sec": elapsed, "cached": False})
        except asyncio.CancelledError:
            logger.warning("SSE 流协程被取消（客户端断连），已立即止损: skus=%s", body.skus)
            raise
        except Exception as exc:
            logger.exception("SSE 分析流发生未捕获异常: skus=%s", body.skus)
            yield format_sse("error", {"error": str(exc)})

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers=SSE_HEADERS,
    )
