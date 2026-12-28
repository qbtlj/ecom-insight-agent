"""POST /api/analyze/stream 多阶段 SSE 事件流、Partial Success 与断连止损单测。"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from fastapi import Request

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.api import analyze as analyze_api  # noqa: E402
from app.graphs.competitor_graph import build_competitor_graph  # noqa: E402
from app.main import app  # noqa: E402
from app.pipelines.map_reduce import BatchAnalysisResult, BatchPainPoint  # noqa: E402
from app.schemas.insight import (  # noqa: E402
    CompetitorInsight,
    PainPointItem,
    ProductReviewsPayload,
    ReviewRecord,
    StepMetrics,
)
from app.services import redis_guard  # noqa: E402


@pytest.fixture(autouse=True)
def _isolate_live_redis(monkeypatch: pytest.MonkeyPatch) -> None:
    """隔离本地真实 Redis，避免本文件重复运行时被真实限流或缓存干扰。"""

    async def _noop_rate_limit(_request) -> None:
        return None

    async def _noop_get_cache(_key: str):
        return None

    async def _noop_set_cache(_key: str, _payload: dict, ttl: int | None = None) -> None:
        return None

    monkeypatch.setattr(analyze_api, "check_rate_limit", _noop_rate_limit)
    monkeypatch.setattr(analyze_api, "get_cached_analysis", _noop_get_cache)
    monkeypatch.setattr(analyze_api, "set_cached_analysis", _noop_set_cache)
    monkeypatch.setattr(redis_guard, "get_cached_analysis", _noop_get_cache)


def _parse_sse_frames(raw_text: str) -> list[tuple[str, dict]]:
    """解析标准 SSE 响应文本，校验 event/data 格式并反序列化每帧 JSON。"""
    frames: list[tuple[str, dict]] = []
    for block in raw_text.strip().split("\n\n"):
        if not block.strip():
            continue
        event_name = ""
        data_lines: list[str] = []
        for line in block.splitlines():
            if line.startswith("event:"):
                event_name = line.split(":", 1)[1].strip()
            elif line.startswith("data:"):
                data_lines.append(line.split(":", 1)[1].strip())
        assert event_name, f"缺少 event 行: {block!r}"
        assert data_lines, f"缺少 data 行: {block!r}"
        frames.append((event_name, json.loads("\n".join(data_lines))))
    return frames


def _build_mock_payloads(skus: list[str], counts: dict[str, int] | None = None) -> list[ProductReviewsPayload]:
    """构造脱敏的模拟商品与评论数据（不含 aspect_hint）。"""
    counts = counts or {}
    result: list[ProductReviewsPayload] = []
    for idx, sku in enumerate(skus, start=1):
        prefix = sku.split("-")[-1]
        n = counts.get(sku, 5)
        reviews = [
            ReviewRecord(
                review_id=f"REV-{prefix}{i:03d}",
                rating=2,
                title=f"Issue {i}",
                content=f"Mock battery drain issue #{i} for {sku}.",
                language="en",
                helpful_votes=3,
            )
            for i in range(1, n + 1)
        ]
        result.append(
            ProductReviewsPayload(
                sku=sku,
                product_name=f"MockBuds {prefix}",
                brand=f"Brand{prefix}",
                category="TWS 主动降噪蓝牙耳机",
                platform="Amazon",
                price=29.99 + idx * 10,
                reviews=reviews,
            )
        )
    return result


def _make_mock_graph_factory(
    *,
    fail_skus: set[str] | None = None,
    review_counts: dict[str, int] | None = None,
    delay_sec: float = 0.02,
):
    """生成用于替代 open_stream_graph 的 Mock 上下文管理器（走真实 LangGraph 图执行）。"""
    fail_skus = fail_skus or set()

    async def fake_loader(skus):
        return _build_mock_payloads(list(skus), counts=review_counts)

    async def fake_analyzer(state):
        sku = state["sku"]
        await asyncio.sleep(delay_sec)
        if sku in fail_skus:
            raise RuntimeError(f"模拟 {sku} 子 Agent 超时异常")
        first_id = state["reviews"][0]["review_id"]
        insight = CompetitorInsight(
            sku=sku,
            product_name=state["product"]["product_name"],
            platform=state["product"]["platform"],
            price=state["product"]["price"],
            total_reviews=len(state["reviews"]),
            sentiment_summary=f"{sku} 测试口碑概览",
            top_pain_points=[
                PainPointItem(
                    dimension="battery",
                    summary=f"{sku} 续航缩水严重",
                    severity="high",
                    mention_estimate=3,
                    evidence_review_ids=[first_id],
                )
            ],
            top_strengths=["降噪表现稳定"],
        )
        metrics = StepMetrics(step=f"analyze_{sku}", duration_seconds=delay_sec, model="mock-llm")
        return insight, metrics

    async def fake_batch_analyzer(payload, batch_reviews, batch_index, batch_count):
        await asyncio.sleep(delay_sec)
        if payload.sku in fail_skus:
            raise RuntimeError(f"模拟 {payload.sku} Map 批次异常")
        res = BatchAnalysisResult(
            batch_index=batch_index,
            pain_points=[
                BatchPainPoint(
                    dimension="battery",
                    summary="开启 ANC 掉电偏快",
                    severity="high",
                    evidence_review_ids=[batch_reviews[0].review_id],
                )
            ],
            strengths=["降噪不错"],
            batch_summary="本批以续航吐槽为主。",
        )
        met = StepMetrics(step=f"map_{payload.sku}_b{batch_index}", duration_seconds=delay_sec, model="mock-llm")
        return res, met

    async def fake_synthesizer(insights):
        await asyncio.sleep(delay_sec)
        sku_list = ", ".join(item.sku for item in insights)
        md = f"# TWS 降噪耳机竞品痛点洞察报告\n\n已汇总竞品：{sku_list}"
        met = StepMetrics(step="synthesize_report", duration_seconds=delay_sec, model="mock-llm")
        return md, met

    @asynccontextmanager
    async def _fake_open_stream_graph(_body):
        yield build_competitor_graph(
            reviews_loader=fake_loader,
            analyzer=fake_analyzer,
            batch_analyzer=fake_batch_analyzer,
            synthesizer=fake_synthesizer,
            use_map_reduce=True,
            map_reduce_threshold=10,
            batch_size=8,
            use_llm_reduce=False,
        )

    return _fake_open_stream_graph


@pytest.mark.asyncio
async def test_analyze_stream_full_lifecycle_and_headers(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 200 状态码、SSE 响应头，以及完整多阶段事件顺序与 JSON 结构。"""
    # SKU-A 给 12 条触发 map_reduce，SKU-B 给 4 条走 direct，覆盖两种模式标识
    monkeypatch.setattr(
        analyze_api,
        "open_stream_graph",
        _make_mock_graph_factory(review_counts={"SKU-A": 12, "SKU-B": 4}),
    )

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/api/analyze/stream",
            json={"skus": ["SKU-A", "SKU-B"], "focus": "续航与佩戴痛点"},
        )

    # 1. 校验 HTTP 状态码与必需 SSE 响应头
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/event-stream")
    assert resp.headers.get("cache-control") == "no-cache"
    assert resp.headers.get("connection") == "keep-alive"
    assert resp.headers.get("x-accel-buffering") == "no"

    # 2. 解析所有 SSE 帧并校验阶段顺序
    frames = _parse_sse_frames(resp.text)
    names = [name for name, _ in frames]
    assert names[0] == "plan"
    assert names[-1] == "done"
    assert names.count("agent_start") == 2
    assert names.count("agent_done") == 2
    assert "synthesis_start" in names
    assert "report_done" in names
    assert names.index("synthesis_start") > max(i for i, n in enumerate(names) if n == "agent_done")
    assert names.index("report_done") > names.index("synthesis_start")

    # 3. 校验各事件核心字段内容
    by_event: dict[str, list[dict]] = {}
    for name, data in frames:
        by_event.setdefault(name, []).append(data)

    assert by_event["plan"][0] == {
        "skus": ["SKU-A", "SKU-B"],
        "total_skus": 2,
        "focus": "续航与佩戴痛点",
        "dimensions": {},
    }
    modes = {item["sku"]: item["mode"] for item in by_event["agent_start"]}
    assert modes == {"SKU-A": "map_reduce", "SKU-B": "direct"}

    for done_item in by_event["agent_done"]:
        assert done_item["status"] == "ok"
        assert done_item["error"] is None
        assert isinstance(done_item["result"], dict)
        assert done_item["elapsed_sec"] >= 0

    assert by_event["synthesis_start"][0] == {"completed_skus": 2, "failed_skus": 0}
    assert "SKU-A" in by_event["report_done"][0]["report_markdown"]
    assert "SKU-B" in by_event["report_done"][0]["report_markdown"]
    assert by_event["done"][0]["total_elapsed_sec"] >= 0


@pytest.mark.asyncio
async def test_analyze_stream_partial_success_on_single_agent_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证单路子 Agent 抛异常时推送 failed，其余竞品与最终报告照常完成（Partial Success）。"""
    monkeypatch.setattr(
        analyze_api,
        "open_stream_graph",
        _make_mock_graph_factory(fail_skus={"SKU-B"}),
    )

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/api/analyze/stream",
            json={"skus": ["SKU-A", "SKU-B", "SKU-C"]},
        )

    assert resp.status_code == 200
    frames = _parse_sse_frames(resp.text)
    by_event: dict[str, list[dict]] = {}
    for name, data in frames:
        by_event.setdefault(name, []).append(data)

    # SKU-B 降级失败，SKU-A 与 SKU-C 正常完成
    done_by_sku = {item["sku"]: item for item in by_event["agent_done"]}
    assert done_by_sku["SKU-B"]["status"] == "failed"
    assert done_by_sku["SKU-B"]["result"] is None
    assert "超时异常" in done_by_sku["SKU-B"]["error"]

    assert done_by_sku["SKU-A"]["status"] == "ok"
    assert done_by_sku["SKU-C"]["status"] == "ok"

    # 汇总阶段如实汇报 2 成功 1 失败，并正常产出报告与 done 事件
    assert by_event["synthesis_start"][0] == {"completed_skus": 2, "failed_skus": 1}
    report_md = by_event["report_done"][0]["report_markdown"]
    assert "SKU-A" in report_md and "SKU-C" in report_md and "SKU-B" not in report_md
    assert "done" in by_event


@pytest.mark.asyncio
async def test_analyze_stream_disconnect_stop_loss_and_empty_skus_validation(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """验证空 skus 校验拦截，以及客户端断开时立刻中止流并记录止损日志。"""
    monkeypatch.setattr(analyze_api, "open_stream_graph", _make_mock_graph_factory())

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        bad_resp = await client.post("/api/analyze/stream", json={"skus": []})
        assert bad_resp.status_code == 422

        # 模拟收到第 1 帧后客户端断开连接
        checks = {"n": 0}

        async def fake_is_disconnected(self: Request) -> bool:
            checks["n"] += 1
            return checks["n"] >= 2

        monkeypatch.setattr(Request, "is_disconnected", fake_is_disconnected)
        with caplog.at_level(logging.WARNING):
            disc_resp = await client.post(
                "/api/analyze/stream",
                json={"skus": ["SKU-A", "SKU-B"]},
            )

    assert disc_resp.status_code == 200
    frames = _parse_sse_frames(disc_resp.text)
    names = [name for name, _ in frames]
    assert names == ["plan"]
    assert "done" not in names
    assert "report_done" not in names
    assert any("止损" in rec.message for rec in caplog.records)


class _FakeStreamResponse:
    """模拟 OpenAI AsyncStream：依次产出多条增量文本帧与末尾 usage 帧。"""

    def __init__(self, deltas: list[str]) -> None:
        self._deltas = deltas
        self.closed = False

    def __aiter__(self):
        return self._iterate()

    async def _iterate(self):
        for text in self._deltas:
            await asyncio.sleep(0.005)
            yield SimpleNamespace(
                choices=[SimpleNamespace(delta=SimpleNamespace(content=text))],
                usage=None,
            )
        yield SimpleNamespace(
            choices=[],
            usage=SimpleNamespace(prompt_tokens=120, completion_tokens=45, total_tokens=165),
        )

    async def close(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_analyze_stream_emits_ordered_report_chunks(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证汇总报告流式吐字：按序推送多条 report_chunk，且拼接全文与 report_done 一致。"""
    expected_chunks = [
        "# TWS 降噪耳机竞品痛点洞察报告\n\n",
        "## 1. 核心执行摘要\n",
        "- SKU-A 续航缩水突出 [REV-A001]\n",
        "- SKU-B 蓝牙连接待优化 [REV-B001]",
    ]
    fake_stream = _FakeStreamResponse(expected_chunks)
    captured_kwargs: dict = {}

    async def fake_create(**kwargs):
        captured_kwargs.update(kwargs)
        return fake_stream

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create=fake_create))
    )

    async def fake_loader(skus):
        return _build_mock_payloads(list(skus), counts={"SKU-A": 3, "SKU-B": 3})

    async def fake_analyzer(state):
        sku = state["sku"]
        first_id = state["reviews"][0]["review_id"]
        insight = CompetitorInsight(
            sku=sku,
            product_name=state["product"]["product_name"],
            platform=state["product"]["platform"],
            price=state["product"]["price"],
            total_reviews=len(state["reviews"]),
            sentiment_summary=f"{sku} 测试摘要",
            top_pain_points=[
                PainPointItem(
                    dimension="battery",
                    summary=f"{sku} 痛点",
                    severity="high",
                    mention_estimate=3,
                    evidence_review_ids=[first_id],
                )
            ],
            top_strengths=["降噪不错"],
        )
        return insight, StepMetrics(step=f"analyze_{sku}", duration_seconds=0.01, model="mock")

    @asynccontextmanager
    async def _fake_open_streaming_graph(_body):
        yield build_competitor_graph(
            client=fake_client,  # type: ignore[arg-type]
            model="mock-deepseek",
            reviews_loader=fake_loader,
            analyzer=fake_analyzer,
            use_map_reduce=False,
            stream_report=True,
        )

    monkeypatch.setattr(analyze_api, "open_stream_graph", _fake_open_streaming_graph)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/api/analyze/stream",
            json={"skus": ["SKU-A", "SKU-B"], "focus": "续航与连接对比"},
        )

    assert resp.status_code == 200
    assert captured_kwargs.get("stream") is True
    assert captured_kwargs.get("stream_options") == {"include_usage": True}
    assert fake_stream.closed is True

    frames = _parse_sse_frames(resp.text)
    names = [name for name, _ in frames]
    chunk_indices = [i for i, n in enumerate(names) if n == "report_chunk"]
    assert len(chunk_indices) == len(expected_chunks)
    assert min(chunk_indices) > names.index("synthesis_start")
    assert max(chunk_indices) < names.index("report_done")

    deltas = [data["delta"] for name, data in frames if name == "report_chunk"]
    report_done = next(data for name, data in frames if name == "report_done")
    assert deltas == expected_chunks
    assert "".join(deltas).strip() == report_done["report_markdown"]


@pytest.mark.asyncio
async def test_open_stream_graph_runs_langfuse_init_and_flush_non_blocking(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 open_stream_graph 将 Langfuse 同步初始化与 flush 卸载到后台线程，不阻塞事件循环。"""
    import time
    from contextlib import contextmanager

    flush_done = asyncio.Event()
    loop = asyncio.get_running_loop()
    init_ran_in_bg = False

    class _SlowSyncTracer:
        def __init__(self, *, explicit_parent: bool = False) -> None:
            nonlocal init_ran_in_bg
            time.sleep(0.15)
            init_ran_in_bg = True
            self.enabled = True
            self.client = object()
            self.root_trace_context = None

        @contextmanager
        def start_trace(self, *_args, **_kwargs):
            yield None

        def flush_and_shutdown(self) -> None:
            time.sleep(0.15)
            loop.call_soon_threadsafe(flush_done.set)

    class _FakeClient:
        async def close(self) -> None:
            return None

    monkeypatch.setattr(analyze_api, "_create_llm_client", lambda: (_FakeClient(), "mock-model", "http://mock"))
    monkeypatch.setattr(analyze_api, "_LangfuseTracer", _SlowSyncTracer)

    # 并发跑一个高频心跳协程，若 init 阻塞了主事件循环，心跳数会退化为 0~1
    ticks = 0

    async def _heartbeat() -> None:
        nonlocal ticks
        for _ in range(6):
            await asyncio.sleep(0.02)
            ticks += 1

    body = analyze_api.AnalyzeStreamRequest(skus=["SKU-A"])

    async def _use_graph() -> float:
        async with analyze_api.open_stream_graph(body) as graph:
            assert graph is not None
            t_exit = time.perf_counter()
        return time.perf_counter() - t_exit

    exit_elapsed, _ = await asyncio.gather(_use_graph(), _heartbeat())
    assert init_ran_in_bg is True
    assert ticks >= 4  # 事件循环在 Langfuse 0.15s 同步初始化期间保持自由调度
    assert exit_elapsed < 0.1  # 上下文退出立刻返回，不干等 0.15s flush
    await asyncio.wait_for(flush_done.wait(), timeout=2.0)
