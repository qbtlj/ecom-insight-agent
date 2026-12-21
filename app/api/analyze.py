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
from pydantic import BaseModel, Field, field_validator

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

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api", tags=["analyze"])

"""
    "X-Accel-Buffering": "no" 这是专门写给 Nginx 看的暗号（X-Accel- 是 Nginx 专属前缀）。
    Nginx 默认有个习惯：收到后端吐的小块数据不会马上发给浏览器，而是先攒在缓冲区里，
    攒够一大块或等请求结束再一口气发。加上它，Nginx 就会来一帧立刻透传一帧。
"""
SSE_HEADERS = {
    "Cache-Control": "no-cache",  # 告诉浏览器这是实时动态流，别缓存，防止把流式内容存成静态缓存，导致前端看不到实时更新。
    "Connection": "keep-alive", 
    "X-Accel-Buffering": "no", 
}


class AnalyzeStreamRequest(BaseModel):
    """POST /api/analyze/stream 请求体。"""

    skus: list[str] = Field(..., min_length=1, description="待分析的 SKU 列表（必填且非空）")
    focus: str = Field(default=DEFAULT_ANALYSIS_FOCUS, description="本次分析侧重点")

    @field_validator("skus")
    @classmethod
    def _clean_skus(cls, values: list[str]) -> list[str]:
        # 去空白并保序去重，避免传入 ["  "] 绕过 min_length=1
        cleaned = list(dict.fromkeys(s.strip() for s in values if s and s.strip()))
        if not cleaned:
            raise ValueError("skus 至少包含一个非空 SKU")
        return cleaned


def format_sse(event: str, data: dict[str, Any]) -> str:
    """按标准 SSE 协议格式化单帧：event + data + 双换行。"""
    payload = json.dumps(data, ensure_ascii=False)
    return f"event: {event}\ndata: {payload}\n\n"


@asynccontextmanager
async def open_stream_graph(body: AnalyzeStreamRequest):
    """构建本次 SSE 请求专用的并行分析图，并在结束或断连时释放客户端与追踪器。"""
    client, model, _ = _create_llm_client()
    tracer = _LangfuseTracer(explicit_parent=True)
    try:
        with tracer.start_trace(
            "sse_analyze_stream",
            input_data={"skus": body.skus, "focus": body.focus},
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
        tracer.flush_and_shutdown()


@router.post("/analyze/stream")
async def analyze_stream(request: Request, body: AnalyzeStreamRequest) -> StreamingResponse:
    """流式执行多竞品并行分析，按阶段推送 SSE 事件并在断连时立即止损。"""

    async def event_generator():
        t0 = time.perf_counter()
        initial_state = {
            "skus": body.skus,
            "focus": body.focus,
            "competitor_payloads": [],
            "insights": [],
            "step_metrics": [],
            "failed_skus": [],
            "report_markdown": "",
            "synthesis_metrics": {},
        }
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
                        yield format_sse(event_name, event_data)
                finally:
                    # 先关闭图流取消在途协程，再退出外层上下文释放 HTTP 客户端
                    await stream.aclose()

            # 正常跑完全图后补发 done 终结事件
            elapsed = round(time.perf_counter() - t0, 3)
            yield format_sse("done", {"total_elapsed_sec": elapsed})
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
