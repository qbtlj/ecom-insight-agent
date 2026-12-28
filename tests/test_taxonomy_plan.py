"""前置 plan 阶段动态痛点维度规划、Prompt 透传与 Fail-Open 单元测试。"""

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

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.api import analyze as analyze_api  # noqa: E402
from app.core.config import settings  # noqa: E402
from app.graphs import competitor_graph as cg  # noqa: E402
from app.main import app  # noqa: E402
from app.prompts.analysis import (  # noqa: E402
    TAXONOMY_PLAN_SYSTEM_PROMPT,
    build_map_batch_messages,
    build_single_competitor_messages,
    build_taxonomy_plan_messages,
)
from app.schemas.insight import ProductReviewsPayload, ReviewRecord, StepMetrics  # noqa: E402
from app.services import redis_guard  # noqa: E402


def _make_payload(sku: str, critical_count: int = 8, praise_count: int = 4) -> ProductReviewsPayload:
    """构造含中差评与好评的模拟充电宝竞品负载。"""
    reviews: list[ReviewRecord] = []
    for i in range(1, critical_count + 1):
        reviews.append(
            ReviewRecord(
                review_id=f"PUB-{sku}-{i:03d}",
                rating=1 if i % 2 else 3,
                title=f"Issue {i}",
                content=f"{sku} overheating and usb-c port drop detail #{i} " + ("x" * 200),
                language="en",
                helpful_votes=2,
            )
        )
    for j in range(1, praise_count + 1):
        reviews.append(
            ReviewRecord(
                review_id=f"PUB-{sku}-P{j:02d}",
                rating=5,
                title="Great",
                content=f"PRAISE_ONLY_MARKER_{sku}_{j}",
                language="en",
                helpful_votes=0,
            )
        )
    return ProductReviewsPayload(
        sku=sku,
        product_name=f"PowerBankPro {sku}",
        brand="TestBrand",
        category="充电宝",
        platform="Amazon-DE",
        price=59.98,
        reviews=reviews,
    )


def _fake_completion_resp(content: str):
    return SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content=content))],
        usage=SimpleNamespace(prompt_tokens=80, completion_tokens=40, total_tokens=120),
    )


def test_build_taxonomy_plan_messages_samples_critical_reviews_and_truncates() -> None:
    """验证维度规划消息只抽样 1-3 星差评、轮询均摊且总抽样不超过 16 条并截断超长正文。"""
    payloads = [_make_payload("TAB-A", critical_count=10), _make_payload("TAB-B", critical_count=10)]
    messages = build_taxonomy_plan_messages(payloads)

    assert messages[0]["role"] == "system"
    assert messages[0]["content"] == TAXONOMY_PLAN_SYSTEM_PROMPT

    user_text = messages[1]["content"]
    assert "充电宝" in user_text
    assert "PowerBankPro TAB-A" in user_text and "PowerBankPro TAB-B" in user_text
    # 绝不抽入 5 星好评，且总抽样条数为 16（A、B 各 8 条）
    assert "PRAISE_ONLY_MARKER" not in user_text
    assert "抽样 1-3 星中差评（共 16 条）" in user_text
    assert user_text.count("- [TAB-A][") == 8
    assert user_text.count("- [TAB-B][") == 8
    assert "..." in user_text


def test_dimensions_guidance_injected_into_single_and_map_prompts() -> None:
    """验证 dimensions=None 向后兼容，传入维度表时准确注入严格闭合约束与 other 兜底。"""
    payload = _make_payload("TAB-A", critical_count=2, praise_count=0)
    dims = {"screen_display": "屏幕显示", "software_compatibility": "系统兼容"}

    # 未传 dimensions 时不出现维度表引导语
    plain_single = build_single_competitor_messages(payload)[1]["content"]
    plain_map = build_map_batch_messages(payload, payload.reviews, 1, 1)[1]["content"]
    assert "标准痛点维度表" not in plain_single
    assert "标准痛点维度表" not in plain_map

    # 传入 dimensions 时两类 Prompt 均包含严格闭合约束与 other 兜底
    guided_single = build_single_competitor_messages(payload, dimensions=dims)[1]["content"]
    guided_map = build_map_batch_messages(payload, payload.reviews, 1, 1, dimensions=dims)[1]["content"]
    for text in (guided_single, guided_map):
        assert "标准痛点维度表" in text
        assert "严格闭合约束" in text
        assert "- screen_display: 屏幕显示" in text
        assert "- software_compatibility: 系统兼容" in text
        assert "- other: 其他问题" in text


@pytest.mark.asyncio
async def test_plan_dimensions_success_truncates_to_12_and_normalizes_keys() -> None:
    """验证 _plan_dimensions 成功解析、归一化 key 且最多保留 12 个维度。"""
    raw_dims = {
        "battery_life": "续航电池",  # 应归一化为 battery
        **{f"dim_{i}": f"维度{i}" for i in range(1, 15)},  # 共 15 项，应截断为 12 项
    }

    async def fake_create(**_kwargs):
        return _fake_completion_resp(json.dumps({"dimensions": raw_dims}, ensure_ascii=False))

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create=fake_create))
    )
    result = await cg._plan_dimensions([_make_payload("TAB-A", critical_count=2)], fake_client, "mock-model")

    assert len(result) == 12
    assert result["battery"] == "续航电池"
    assert "battery_life" not in result


@pytest.mark.asyncio
async def test_plan_dimensions_timeout_fail_open_returns_empty_dict(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """验证 _plan_dimensions 超时时 Fail-Open 返回空字典，并记录异常类型日志。"""
    monkeypatch.setattr(cg, "TAXONOMY_PLAN_TIMEOUT_SECONDS", 0.02)

    async def slow_create(**_kwargs):
        await asyncio.sleep(0.2)
        return _fake_completion_resp('{"dimensions": {"battery": "续航"}}')

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create=slow_create))
    )
    with caplog.at_level(logging.WARNING):
        result = await cg._plan_dimensions([_make_payload("TAB-A", critical_count=2)], fake_client, "mock-model")

    assert result == {}
    assert any("TimeoutError" in rec.message for rec in caplog.records)


class _FakeRedis:
    """内存 Redis 替身，用于验证缓存回放是否完整保留 plan.dimensions。"""

    def __init__(self) -> None:
        self.kv: dict[str, str] = {}

    async def incr(self, key: str) -> int:
        val = int(self.kv.get(key, "0")) + 1
        self.kv[key] = str(val)
        return val

    async def expire(self, _key: str, _seconds: int) -> bool:
        return True

    async def get(self, key: str) -> str | None:
        return self.kv.get(key)

    async def set(self, key: str, value: str, ex: int | None = None) -> bool:
        self.kv[key] = value
        return True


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


@pytest.mark.asyncio
async def test_sse_plan_event_and_cache_replay_carry_planned_dimensions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """端到端验证：前置规划维度随 plan SSE 推送、透传给并发子 Agent，且 Redis 缓存回放保留。"""
    planned_dims = {"screen_display": "屏幕显示", "battery": "续航电池"}
    observed_prompts: list[str] = []
    llm_calls = {"count": 0}

    async def fake_create(**kwargs):
        llm_calls["count"] += 1
        messages = kwargs["messages"]
        sys_prompt = messages[0]["content"]
        user_prompt = messages[1]["content"]
        # 第 1 次：前置维度规划调用
        if sys_prompt == TAXONOMY_PLAN_SYSTEM_PROMPT:
            return _fake_completion_resp(json.dumps({"dimensions": planned_dims}, ensure_ascii=False))
        # 后续：并发单竞品分析调用，应收到标准痛点维度表
        observed_prompts.append(user_prompt)
        sku = "TAB-A" if "sku: TAB-A" in user_prompt else "TAB-B"
        insight_json = {
            "sku": sku,
            "product_name": f"PowerBankPro {sku}",
            "category": "充电宝",
            "platform": "Amazon-DE",
            "price": 59.98,
            "total_reviews": 2,
            "sentiment_summary": f"{sku} 屏幕与续航反馈明显。",
            "top_pain_points": [
                {
                    "dimension": "screen_display",
                    "summary": "屏幕闪烁",
                    "severity": "high",
                    "mention_estimate": 2,
                    "evidence_review_ids": [f"PUB-{sku}-001"],
                }
            ],
            "top_strengths": ["性价比高"],
        }
        return _fake_completion_resp(json.dumps(insight_json, ensure_ascii=False))

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create=fake_create))
    )

    async def fake_loader(skus):
        return [_make_payload(sku, critical_count=2, praise_count=0) for sku in skus]

    async def fake_synthesizer(insights):
        return "# 充电宝 竞品痛点洞察报告\n\n测试汇总", StepMetrics(
            step="synthesize_report", duration_seconds=0.01, model="mock"
        )

    @asynccontextmanager
    async def _open_graph(_body):
        yield cg.build_competitor_graph(
            client=fake_client,  # type: ignore[arg-type]
            model="mock-deepseek",
            reviews_loader=fake_loader,
            synthesizer=fake_synthesizer,
            use_map_reduce=True,
            map_reduce_threshold=60,
        )

    fake_redis = _FakeRedis()
    monkeypatch.setattr(redis_guard, "get_redis_client", lambda: fake_redis)
    monkeypatch.setattr(settings, "RATE_LIMIT_MAX_REQUESTS", 20)
    monkeypatch.setattr(analyze_api, "open_stream_graph", _open_graph)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 1. 首次运行：触发前置维度规划 + 2 路并发分析，并写入缓存
        r1 = await client.post(
            "/api/analyze/stream",
            json={"skus": ["TAB-A", "TAB-B"], "focus": "平板屏幕与续航"},
        )
        assert r1.status_code == 200
        frames1 = _parse_sse(r1.text)
        plan1 = next(data for name, data in frames1 if name == "plan")
        assert plan1["dimensions"] == planned_dims
        assert llm_calls["count"] == 3  # 1 次维度规划 + 2 次竞品分析
        assert len(observed_prompts) == 2
        assert all("- screen_display: 屏幕显示" in p for p in observed_prompts)

        # 2. 二次请求（SKU 倒序）：命中缓存 0 次 LLM 调用，回放的 plan 仍携带 dimensions
        r2 = await client.post(
            "/api/analyze/stream",
            json={"skus": ["TAB-B", "TAB-A"], "focus": "平板屏幕与续航"},
        )
        assert r2.status_code == 200
        frames2 = _parse_sse(r2.text)
        plan2 = next(data for name, data in frames2 if name == "plan")
        done2 = next(data for name, data in frames2 if name == "done")
        assert llm_calls["count"] == 3  # 未产生新 LLM 调用
        assert plan2["dimensions"] == planned_dims
        assert done2["cached"] is True


@pytest.mark.asyncio
async def test_closed_taxonomy_guardrail_folds_out_of_table_dimensions_to_other() -> None:
    """验证 Map-Reduce 与直通模式均通过确定性护栏将表外维度（如 portability）归并到 other 并精确去重。"""
    from app.pipelines.map_reduce import (
        BatchAnalysisResult,
        BatchPainPoint,
        analyze_competitor_map_reduce,
        constrain_dimension,
    )
    from app.prompts.analysis import build_synthesis_report_messages
    from app.schemas.insight import CompetitorInsight, PainPointItem

    allowed = {"capacity_actual": "容量虚标", "charging_speed": "充电速度"}
    assert constrain_dimension("capacity_actual", allowed) == "capacity_actual"
    assert constrain_dimension("portability", allowed) == "other"
    assert constrain_dimension("weight_portability", allowed) == "other"
    assert constrain_dimension("portability", None) == "portability"  # 无维度表时保持开放

    # 1. Map-Reduce 模式：2 个批次分别造出 portability 和 weight_portability，应合并进唯一 other 并去重 ID
    payload_mr = _make_payload("PB-MR", critical_count=6, praise_count=0)

    async def fake_batch_analyzer(_p, batch_reviews, batch_idx, _batch_count):
        ids = [r.review_id for r in batch_reviews]
        extra_dim = "portability" if batch_idx == 1 else "weight_portability"
        return (
            BatchAnalysisResult(
                batch_index=batch_idx,
                pain_points=[
                    BatchPainPoint(
                        dimension="capacity_actual",
                        summary=f"批次{batch_idx}容量偏低",
                        severity="high",
                        evidence_review_ids=[ids[0]],
                    ),
                    BatchPainPoint(
                        dimension=extra_dim,
                        summary=f"批次{batch_idx}偏重不便携",
                        severity="low",
                        evidence_review_ids=[ids[-1]],
                    ),
                ],
                strengths=["快充稳定"],
                batch_summary="测试摘要",
            ),
            StepMetrics(step=f"map_b{batch_idx}", duration_seconds=0.01, model="mock"),
        )

    res_mr = await analyze_competitor_map_reduce(
        payload_mr,
        map_reduce_threshold=3,
        batch_size=3,
        use_llm_reduce=False,
        batch_analyzer=fake_batch_analyzer,
        dimensions=allowed,
    )
    mr_dims = {pp.dimension: pp for pp in res_mr.insight.top_pain_points}
    assert set(mr_dims.keys()) == {"capacity_actual", "other"}
    assert mr_dims["other"].exact_mention_count == 2  # 两批表外维度合并去重

    # 2. 直通模式：表外维度同样归入 other，且汇总报告序列化为中文“其他问题”
    payload_direct = _make_payload("PB-DIR", critical_count=2, praise_count=0)

    async def fake_direct_analyzer(p):
        return (
            CompetitorInsight(
                sku=p.sku,
                product_name=p.product_name,
                category=p.category,
                platform=p.platform,
                price=p.price,
                total_reviews=len(p.reviews),
                sentiment_summary="测试直通",
                top_pain_points=[
                    PainPointItem(
                        dimension="portability",
                        summary="偏重",
                        severity="low",
                        mention_estimate=1,
                        evidence_review_ids=[p.reviews[0].review_id],
                    ),
                    PainPointItem(
                        dimension="weight_portability",
                        summary="体积略大",
                        severity="medium",
                        mention_estimate=1,
                        evidence_review_ids=[p.reviews[1].review_id],
                    ),
                ],
                top_strengths=["做工不错"],
            ),
            StepMetrics(step="analyze_PB-DIR", duration_seconds=0.01, model="mock"),
        )

    res_dir = await analyze_competitor_map_reduce(
        payload_direct,
        map_reduce_threshold=60,
        direct_analyzer=fake_direct_analyzer,
        dimensions=allowed,
    )
    assert [pp.dimension for pp in res_dir.insight.top_pain_points] == ["other"]
    assert res_dir.insight.top_pain_points[0].exact_mention_count == 2
    assert res_dir.insight.top_pain_points[0].severity == "medium"

    synth_msgs = build_synthesis_report_messages([res_dir.insight], dimensions=allowed)
    assert '"dimension": "其他问题"' in synth_msgs[1]["content"]
    assert "portability" not in synth_msgs[1]["content"]
