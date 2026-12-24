"""Redis IP 限流（Fail-Open）、分析结果缓存防污染与单路超时降级单元测试。"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.api import analyze as analyze_api  # noqa: E402
from app.core.config import settings  # noqa: E402
from app.graphs.competitor_graph import build_competitor_graph  # noqa: E402
from app.main import app  # noqa: E402
from app.schemas.insight import (  # noqa: E402
    CompetitorInsight,
    PainPointItem,
    ProductReviewsPayload,
    ReviewRecord,
    StepMetrics,
)
from app.services import redis_guard  # noqa: E402


class _FakeRedis:
    """内存版异步 Redis 替身，仅实现本模块用到的 incr/expire/get/set。"""

    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.ttls: dict[str, int] = {}

    async def incr(self, key: str) -> int:
        val = int(self.kv.get(key, "0")) + 1
        self.kv[key] = str(val)
        return val

    async def expire(self, key: str, seconds: int) -> bool:
        self.ttls[key] = seconds
        return True

    async def get(self, key: str) -> str | None:
        return self.kv.get(key)

    async def set(self, key: str, value: str, ex: int | None = None) -> bool:
        self.kv[key] = value
        if ex is not None:
            self.ttls[key] = ex
        return True


class _BrokenRedis:
    """模拟 Redis 宕机/超时的故障替身，用于验证 Fail-Open 放行。"""

    async def incr(self, key: str) -> int:
        raise RedisConnectionError("simulated redis down")

    async def expire(self, key: str, seconds: int) -> bool:
        raise RedisConnectionError("simulated redis down")

    async def get(self, key: str) -> str | None:
        raise RedisConnectionError("simulated redis down")

    async def set(self, key: str, value: str, ex: int | None = None) -> bool:
        raise RedisConnectionError("simulated redis down")


def _parse_sse(raw_text: str) -> list[tuple[str, dict]]:
    frames: list[tuple[str, dict]] = []
    for block in raw_text.strip().split("\n\n"):
        if not block.strip():
            continue
        event_name, data_lines = "", []
        for line in block.splitlines():
            if line.startswith("event:"):
                event_name = line.split(":", 1)[1].strip()
            elif line.startswith("data:"):
                data_lines.append(line.split(":", 1)[1].strip())
        frames.append((event_name, json.loads("\n".join(data_lines))))
    return frames


def _make_mock_stream_graph(
    *,
    call_counter: dict[str, int] | None = None,
    fail_skus: set[str] | None = None,
    slow_skus: dict[str, float] | None = None,
    agent_timeout_sec: float = 5.0,
):
    """构造走真实 LangGraph 状态的 Mock 图工厂，可模拟失败、慢响应与调用计数。"""
    fail_skus = fail_skus or set()
    slow_skus = slow_skus or {}

    async def fake_loader(skus):
        payloads: list[ProductReviewsPayload] = []
        for sku in skus:
            prefix = sku.split("-")[-1]
            payloads.append(
                ProductReviewsPayload(
                    sku=sku,
                    product_name=f"MockBuds {prefix}",
                    brand=f"Brand{prefix}",
                    category="TWS 主动降噪蓝牙耳机",
                    platform="Amazon",
                    price=49.99,
                    reviews=[
                        ReviewRecord(
                            review_id=f"REV-{prefix}001",
                            rating=2,
                            title="Battery issue",
                            content=f"Battery drops fast on {sku}",
                            language="en",
                            helpful_votes=5,
                        )
                    ],
                )
            )
        return payloads

    async def fake_analyzer(state):
        sku = state["sku"]
        await asyncio.sleep(slow_skus.get(sku, 0.01))
        if sku in fail_skus:
            raise RuntimeError(f"模拟 {sku} 失败")
        first_id = state["reviews"][0]["review_id"]
        insight = CompetitorInsight(
            sku=sku,
            product_name=state["product"]["product_name"],
            platform=state["product"]["platform"],
            price=state["product"]["price"],
            total_reviews=1,
            sentiment_summary=f"{sku} 摘要",
            top_pain_points=[
                PainPointItem(
                    dimension="battery",
                    summary=f"{sku} 续航偏短",
                    severity="high",
                    mention_estimate=1,
                    exact_mention_count=1,
                    mention_ratio=1.0,
                    evidence_review_ids=[first_id],
                )
            ],
            top_strengths=["降噪不错"],
        )
        return insight, StepMetrics(step=f"analyze_{sku}", duration_seconds=0.01, model="mock")

    async def fake_synthesizer(insights):
        skus_txt = ", ".join(item.sku for item in insights)
        return f"# 报告\n\n已汇总：{skus_txt}", StepMetrics(
            step="synthesize_report", duration_seconds=0.01, model="mock"
        )

    @asynccontextmanager
    async def _open(_body):
        if call_counter is not None:
            call_counter["graph_runs"] += 1
        yield build_competitor_graph(
            reviews_loader=fake_loader,
            analyzer=fake_analyzer,
            synthesizer=fake_synthesizer,
            use_map_reduce=False,
            agent_timeout_sec=agent_timeout_sec,
        )

    return _open


@pytest.mark.asyncio
async def test_rate_limit_allows_blocks_429_and_fail_open(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """验证 IP 限流放行、超限返回 429，以及 Redis 故障时 Fail-Open 放行。"""
    fake_redis = _FakeRedis()
    calls = {"graph_runs": 0}
    monkeypatch.setattr(redis_guard, "get_redis_client", lambda: fake_redis)
    monkeypatch.setattr(settings, "RATE_LIMIT_MAX_REQUESTS", 2)
    monkeypatch.setattr(settings, "RATE_LIMIT_WINDOW_SECONDS", 60)
    monkeypatch.setattr(analyze_api, "open_stream_graph", _make_mock_stream_graph(call_counter=calls))

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 同一 IP 前 2 次放行，第 3 次返回 429 且不进入图执行
        r1 = await client.post(
            "/api/analyze/stream",
            json={"skus": ["SKU-A"], "use_cache": False},
            headers={"X-Forwarded-For": "10.0.0.1, 192.168.1.1"},
        )
        r2 = await client.post(
            "/api/analyze/stream",
            json={"skus": ["SKU-A"], "use_cache": False},
            headers={"X-Forwarded-For": "10.0.0.1"},
        )
        r3 = await client.post(
            "/api/analyze/stream",
            json={"skus": ["SKU-A"], "use_cache": False},
            headers={"X-Forwarded-For": "10.0.0.1"},
        )
        # 另一 IP 独立计数，正常放行
        r_other = await client.post(
            "/api/analyze/stream",
            json={"skus": ["SKU-A"], "use_cache": False},
            headers={"X-Forwarded-For": "10.0.0.2"},
        )

        assert r1.status_code == 200
        assert r2.status_code == 200
        assert r3.status_code == 429
        assert r_other.status_code == 200
        assert calls["graph_runs"] == 3
        assert fake_redis.ttls["ecom_insight:rl:10.0.0.1"] == 60

        # Redis 故障时必须 Fail-Open 直接放行并记录 warning
        monkeypatch.setattr(redis_guard, "get_redis_client", lambda: _BrokenRedis())
        with caplog.at_level(logging.WARNING):
            r_fail_open = await client.post(
                "/api/analyze/stream",
                json={"skus": ["SKU-A"], "use_cache": False},
                headers={"X-Forwarded-For": "10.0.0.1"},
            )

    assert r_fail_open.status_code == 200
    assert calls["graph_runs"] == 4
    assert any("Fail-Open" in rec.message for rec in caplog.records)


@pytest.mark.asyncio
async def test_cache_key_normalization_hit_replay_and_no_cache_on_partial_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证缓存 Key 排序归一化、命中秒回放（0 次 LLM 调用），以及部分失败时不写缓存。"""
    # 1. Key 归一化：SKU 乱序/重复 + focus 前后空白应生成完全相同的 Key
    k1 = redis_guard.build_analyze_cache_key(["SKU-B", "SKU-A"], " 续航与佩戴 ")
    k2 = redis_guard.build_analyze_cache_key(["SKU-A", "SKU-B", "SKU-A"], "续航与佩戴")
    k3 = redis_guard.build_analyze_cache_key(["SKU-A", "SKU-B"], "售后对比")
    assert k1 == k2
    assert k1 != k3

    fake_redis = _FakeRedis()
    calls = {"graph_runs": 0}
    monkeypatch.setattr(redis_guard, "get_redis_client", lambda: fake_redis)
    monkeypatch.setattr(settings, "RATE_LIMIT_MAX_REQUESTS", 20)
    monkeypatch.setattr(analyze_api, "open_stream_graph", _make_mock_stream_graph(call_counter=calls))

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 首次调用：未命中缓存，执行图并写入缓存
        r1 = await client.post(
            "/api/analyze/stream",
            json={"skus": ["SKU-A", "SKU-B"], "focus": " 续航与佩戴 "},
        )
        assert r1.status_code == 200
        frames1 = _parse_sse(r1.text)
        assert calls["graph_runs"] == 1
        assert frames1[-1] == ("done", {"total_elapsed_sec": frames1[-1][1]["total_elapsed_sec"], "cached": False})
        assert k1 in fake_redis.kv

        # 二次调用（SKU 倒序）：命中同一缓存，0 次图执行，直接回放 plan -> agent_done -> report_done -> done(cached=True)
        r2 = await client.post(
            "/api/analyze/stream",
            json={"skus": ["SKU-B", "SKU-A"], "focus": "续航与佩戴"},
        )
        assert r2.status_code == 200
        assert calls["graph_runs"] == 1  # 未再次调用 LangGraph/LLM
        frames2 = _parse_sse(r2.text)
        names2 = [name for name, _ in frames2]
        assert names2[0] == "plan"
        assert names2.count("agent_done") == 2
        assert "report_done" in names2
        assert names2[-1] == "done"
        assert frames2[-1][1]["cached"] is True

        # Partial Success（SKU-B 失败）：响应正常完成，但绝不能写入缓存
        monkeypatch.setattr(
            analyze_api,
            "open_stream_graph",
            _make_mock_stream_graph(call_counter=calls, fail_skus={"SKU-B"}),
        )
        partial_key = redis_guard.build_analyze_cache_key(["SKU-A", "SKU-B"], "部分失败场景")
        r_partial = await client.post(
            "/api/analyze/stream",
            json={"skus": ["SKU-A", "SKU-B"], "focus": "部分失败场景"},
        )

    assert r_partial.status_code == 200
    assert partial_key not in fake_redis.kv


@pytest.mark.asyncio
async def test_single_agent_timeout_degrades_and_keeps_others_running(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证单路子 Agent 超时降级为 failed(error='timeout')，其余竞品与报告照常完成且不写缓存。"""
    fake_redis = _FakeRedis()
    monkeypatch.setattr(redis_guard, "get_redis_client", lambda: fake_redis)
    monkeypatch.setattr(settings, "RATE_LIMIT_MAX_REQUESTS", 20)
    monkeypatch.setattr(
        analyze_api,
        "open_stream_graph",
        _make_mock_stream_graph(slow_skus={"SKU-B": 0.5}, agent_timeout_sec=0.05),
    )

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post(
            "/api/analyze/stream",
            json={"skus": ["SKU-A", "SKU-B", "SKU-C"], "focus": "超时降级验证"},
        )

    assert resp.status_code == 200
    frames = _parse_sse(resp.text)
    by_event: dict[str, list[dict]] = {}
    for name, data in frames:
        by_event.setdefault(name, []).append(data)

    done_by_sku = {item["sku"]: item for item in by_event["agent_done"]}
    assert done_by_sku["SKU-B"]["status"] == "failed"
    assert done_by_sku["SKU-B"]["error"] == "timeout"
    assert done_by_sku["SKU-B"]["result"] is None
    assert done_by_sku["SKU-A"]["status"] == "ok"
    assert done_by_sku["SKU-C"]["status"] == "ok"

    assert by_event["synthesis_start"][0] == {"completed_skus": 2, "failed_skus": 1}
    report_md = by_event["report_done"][0]["report_markdown"]
    assert "SKU-A" in report_md and "SKU-C" in report_md and "SKU-B" not in report_md

    # 因存在超时失败 SKU，结果同样不能写入缓存
    timeout_key = redis_guard.build_analyze_cache_key(["SKU-A", "SKU-B", "SKU-C"], "超时降级验证")
    assert timeout_key not in fake_redis.kv
