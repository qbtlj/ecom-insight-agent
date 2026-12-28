"""单品/多竞品自适应报告模板、本品 self_sku 攻防指令与缓存 Key 隔离单元测试。"""

from __future__ import annotations

import hashlib
import json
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
from app.graphs.competitor_graph import build_competitor_graph  # noqa: E402
from app.main import app  # noqa: E402
from app.prompts.analysis import (  # noqa: E402
    SINGLE_PRODUCT_REPORT_SYSTEM_PROMPT,
    SYNTHESIS_REPORT_SYSTEM_PROMPT,
    build_synthesis_report_messages,
    resolve_synthesis_report_title,
)
from app.schemas.insight import (  # noqa: E402
    CompetitorInsight,
    PainPointItem,
    ProductReviewsPayload,
    ReviewRecord,
    StepMetrics,
)
from app.services import redis_guard  # noqa: E402


def _make_insight(sku: str, name: str, category: str = "充电宝", price: float = 84.99) -> CompetitorInsight:
    return CompetitorInsight(
        sku=sku,
        product_name=name,
        category=category,
        platform="Amazon-DE",
        price=price,
        total_reviews=80,
        sentiment_summary=f"{name} 快充功率突出，但部分用户反馈发热与容量衰减。",
        top_pain_points=[
            PainPointItem(
                dimension="battery",
                summary="长期使用后实际容量缩水",
                severity="high",
                mention_estimate=12,
                exact_mention_count=12,
                mention_ratio=0.15,
                evidence_review_ids=[f"PUB-{sku}-001", f"PUB-{sku}-002"],
            )
        ],
        top_strengths=[f"笔记本高功率快充体验稳定（PUB-{sku}-010）"],
    )


def test_single_vs_multi_report_title_and_prompt_routing() -> None:
    """验证单品与多竞品自动分流标题、System Prompt 及运营/供应链双视角要求。"""
    p1 = _make_insight("B0BYNZXFM2", "Anker Prime Powerbank 200W", category="充电宝")
    p2 = _make_insight("B0CXHNGDC1", "UGREEN Nexode Pro 130W", category="充电宝")
    p_no_cat = _make_insight("SKU-X", "Generic Item", category="")

    # 1. 标题自动分流（单品 vs 多竞品 + 缺品类兜底）
    assert resolve_synthesis_report_title([p1]) == "# 充电宝 单品深度痛点报告"
    assert resolve_synthesis_report_title([p_no_cat]) == "# 电商单品深度痛点报告"
    assert resolve_synthesis_report_title([p1, p2]) == "# 充电宝 竞品痛点洞察报告"
    assert resolve_synthesis_report_title([p_no_cat, p_no_cat.model_copy(update={"sku": "SKU-Y"})]) == "# 电商竞品痛点洞察报告"

    # 2. 单品 Prompt 分流：严禁虚构竞品 + 含 4 大单品章节及运营/供应链双视角
    single_msgs = build_synthesis_report_messages([p1], focus="电池与退货风险")
    assert single_msgs[0]["content"] == SINGLE_PRODUCT_REPORT_SYSTEM_PROMPT
    assert "## 1. 核心诊断摘要" in single_msgs[0]["content"]
    assert "## 2. 核心痛点拆解" in single_msgs[0]["content"]
    assert "## 3. 核心优势与好评场景" in single_msgs[0]["content"]
    assert "## 4. 运营落地与产品改进建议" in single_msgs[0]["content"]
    assert "运营立即可执行" in single_msgs[0]["content"]
    assert "产品与供应链改进" in single_msgs[0]["content"]
    assert "严禁虚构" in single_msgs[0]["content"]
    assert "# 充电宝 单品深度痛点报告" in single_msgs[1]["content"]

    # 3. 多竞品未指定 self_sku：走竞品对比 Prompt，保持中立双视角
    multi_neutral = build_synthesis_report_messages([p1, p2])
    assert multi_neutral[0]["content"] == SYNTHESIS_REPORT_SYSTEM_PROMPT
    assert "# 充电宝 竞品痛点洞察报告" in multi_neutral[1]["content"]
    assert "中立横向竞品对比" in multi_neutral[1]["content"]
    assert "进攻策略" not in multi_neutral[1]["content"]


def test_build_synthesis_report_messages_injects_self_sku_attack_defense() -> None:
    """验证多竞品模式传入 self_sku 时明确标注本品并注入进攻/防守与卡位策略指令。"""
    p1 = _make_insight("B0BYNZXFM2", "Anker Prime Powerbank 200W", price=84.99)
    p2 = _make_insight("B0GGYG4RZ7", "Baseus FC41 100W Powerbank", price=44.99)

    msgs = build_synthesis_report_messages([p1, p2], focus="德亚转化与退货", self_sku="B0BYNZXFM2")
    assert msgs[0]["content"] == SYNTHESIS_REPORT_SYSTEM_PROMPT
    user_content = msgs[1]["content"]
    assert "本品为 `B0BYNZXFM2`" in user_content
    assert "Anker Prime Powerbank 200W" in user_content
    assert "其余 SKU 均为竞品" in user_content
    assert "进攻策略" in user_content
    assert "防守与卡位策略" in user_content


def test_cache_key_distinguishes_self_sku_and_preserves_legacy_none_key() -> None:
    """验证 self_sku=None 与原 Key 字节完全一致，不同 self_sku 生成独立 Key 防串缓存。"""
    skus = ["SKU-B", "SKU-A"]
    focus = " 续航对比 "

    # 校验与历史算法（不含 self_sku 字段）完全一致
    legacy_raw = json.dumps({"skus": ["SKU-A", "SKU-B"], "focus": "续航对比"}, ensure_ascii=False, separators=(",", ":"))
    expected_legacy = f"ecom_insight:analyze_cache:{hashlib.sha256(legacy_raw.encode('utf-8')).hexdigest()}"

    key_none = redis_guard.build_analyze_cache_key(skus, focus)
    key_blank = redis_guard.build_analyze_cache_key(skus, focus, self_sku="   ")
    key_self_a = redis_guard.build_analyze_cache_key(skus, focus, self_sku="SKU-A")
    key_self_a_spaces = redis_guard.build_analyze_cache_key(["SKU-A", "SKU-B"], "续航对比", self_sku=" SKU-A ")
    key_self_b = redis_guard.build_analyze_cache_key(skus, focus, self_sku="SKU-B")

    assert key_none == expected_legacy
    assert key_blank == expected_legacy
    assert key_self_a == key_self_a_spaces
    assert key_self_a != key_none
    assert key_self_b != key_none
    assert key_self_a != key_self_b


@pytest.mark.asyncio
async def test_analyze_stream_validates_self_sku_and_forwards_to_synthesis(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 /api/analyze/stream 校验 self_sku 归属（越界返回 422）并端到端透传给汇总 Prompt。"""
    captured_messages: list[list[dict[str, str]]] = []

    async def _noop_rate_limit(_request) -> None:
        return None

    async def _noop_get_cache(_key: str):
        return None

    async def _noop_set_cache(_key: str, _payload: dict, ttl: int | None = None) -> None:
        return None

    async def fake_create(**kwargs):
        captured_messages.append(kwargs["messages"])
        return SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content="# 充电宝 竞品痛点洞察报告\n\n本品攻防测试"))],
            usage=SimpleNamespace(prompt_tokens=50, completion_tokens=30, total_tokens=80),
        )

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create=fake_create))
    )

    async def fake_loader(skus):
        return [
            ProductReviewsPayload(
                sku=sku,
                product_name=f"PowerBank {sku}",
                brand="Brand",
                category="充电宝",
                platform="Amazon-DE",
                price=84.99,
                reviews=[
                    ReviewRecord(
                        review_id=f"PUB-{sku}-001",
                        rating=2,
                        title="Battery",
                        content="Drains fast.",
                        language="en",
                        helpful_votes=1,
                    )
                ],
            )
            for sku in skus
        ]

    async def fake_analyzer(state):
        sku = state["sku"]
        return _make_insight(sku, state["product"]["product_name"]), StepMetrics(
            step=f"analyze_{sku}", duration_seconds=0.01, model="mock"
        )

    @asynccontextmanager
    async def _open_graph(_body):
        yield build_competitor_graph(
            client=fake_client,  # type: ignore[arg-type]
            model="mock-deepseek",
            reviews_loader=fake_loader,
            analyzer=fake_analyzer,
            use_map_reduce=False,
            stream_report=False,
        )

    monkeypatch.setattr(analyze_api, "check_rate_limit", _noop_rate_limit)
    monkeypatch.setattr(analyze_api, "get_cached_analysis", _noop_get_cache)
    monkeypatch.setattr(analyze_api, "set_cached_analysis", _noop_set_cache)
    monkeypatch.setattr(analyze_api, "open_stream_graph", _open_graph)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 1. self_sku 不在 skus 中 -> 422
        bad = await client.post(
            "/api/analyze/stream",
            json={"skus": ["SKU-A", "SKU-B"], "self_sku": "SKU-C"},
        )
        assert bad.status_code == 422

        # 2. 合法 self_sku -> 200 且汇总 LLM 收到的 Prompt 包含本品攻防指令
        ok = await client.post(
            "/api/analyze/stream",
            json={"skus": ["SKU-A", "SKU-B"], "focus": "攻防分析", "self_sku": " SKU-A "},
        )
        assert ok.status_code == 200

    assert len(captured_messages) == 1
    assert "本品为 `SKU-A`" in captured_messages[0][1]["content"]
    assert "进攻策略" in captured_messages[0][1]["content"]


def test_build_synthesis_report_messages_maps_dimensions_to_chinese_labels() -> None:
    """验证单品与多竞品汇总 Prompt 均确定性将英文 dimension 映射为中文显示名（优先 plan 维度表）。"""
    insight = CompetitorInsight(
        sku="B0CXHNGDC1",
        product_name="UGREEN Nexode Pro 130W",
        category="充电宝",
        platform="Amazon-DE",
        price=59.98,
        total_reviews=93,
        sentiment_summary="快充与数显获好评，实际容量与充电速度存在吐槽。",
        top_pain_points=[
            PainPointItem(
                dimension="capacity_actual",
                summary="实际可用容量低于标称",
                severity="high",
                mention_estimate=18,
                exact_mention_count=18,
                mention_ratio=0.1935,
                evidence_review_ids=["PUB-B0CXHNGDC1-001"],
            ),
            PainPointItem(
                dimension="charging_speed",
                summary="多口同时输出时降功率",
                severity="high",
                mention_estimate=14,
                exact_mention_count=14,
                mention_ratio=0.1505,
                evidence_review_ids=["PUB-B0CXHNGDC1-002"],
            ),
            PainPointItem(
                dimension="after_sales",
                summary="售后响应较慢",
                severity="medium",
                mention_estimate=5,
                exact_mention_count=5,
                mention_ratio=0.0538,
                evidence_review_ids=["PUB-B0CXHNGDC1-003"],
            ),
        ],
        top_strengths=["TFT 彩屏直观显示功率（PUB-B0CXHNGDC1-010）"],
    )
    planned_dims = {"capacity_actual": "实际容量", "charging_speed": "充电速度"}

    msgs = build_synthesis_report_messages([insight], dimensions=planned_dims)
    user_text = msgs[1]["content"]

    assert '"dimension": "实际容量"' in user_text
    assert '"dimension": "充电速度"' in user_text
    assert '"dimension": "售后服务"' in user_text
    assert '"dimension": "capacity_actual"' not in user_text
    assert '"dimension": "charging_speed"' not in user_text
    # 确认原 Pydantic 对象未被原地修改（保持英文 key 供图表与契约兼容）
    assert insight.top_pain_points[0].dimension == "capacity_actual"


@pytest.mark.asyncio
async def test_synthesize_report_node_receives_planned_dimensions_end_to_end() -> None:
    """端到端验证前置 plan 规划的中文维度表会被透传到单品汇总 LLM 的 Prompt 中。"""
    from app.prompts.analysis import TAXONOMY_PLAN_SYSTEM_PROMPT

    captured_synth_prompts: list[str] = []

    async def fake_create(**kwargs):
        messages = kwargs["messages"]
        sys_prompt = messages[0]["content"]
        if sys_prompt == TAXONOMY_PLAN_SYSTEM_PROMPT:
            return SimpleNamespace(
                choices=[
                    SimpleNamespace(
                        message=SimpleNamespace(
                            content=json.dumps(
                                {"dimensions": {"capacity_actual": "实际容量", "charging_speed": "充电速度"}},
                                ensure_ascii=False,
                            )
                        )
                    )
                ],
                usage=SimpleNamespace(prompt_tokens=40, completion_tokens=20, total_tokens=60),
            )
        if sys_prompt == SINGLE_PRODUCT_REPORT_SYSTEM_PROMPT:
            captured_synth_prompts.append(messages[1]["content"])
            return SimpleNamespace(
                choices=[SimpleNamespace(message=SimpleNamespace(content="# 充电宝 单品深度痛点报告\n\n| 实际容量 |"))],
                usage=SimpleNamespace(prompt_tokens=60, completion_tokens=30, total_tokens=90),
            )
        # 单品分析调用
        insight_payload = {
            "sku": "B0CXHNGDC1",
            "product_name": "UGREEN Nexode Pro 130W",
            "category": "充电宝",
            "platform": "Amazon-DE",
            "price": 59.98,
            "total_reviews": 1,
            "sentiment_summary": "实际容量偏低",
            "top_pain_points": [
                {
                    "dimension": "capacity_actual",
                    "summary": "实际容量不足",
                    "severity": "high",
                    "mention_estimate": 1,
                    "evidence_review_ids": ["PUB-B0CXHNGDC1-001"],
                }
            ],
            "top_strengths": ["数显清晰"],
        }
        return SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content=json.dumps(insight_payload, ensure_ascii=False)))],
            usage=SimpleNamespace(prompt_tokens=50, completion_tokens=25, total_tokens=75),
        )

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create=fake_create))
    )

    async def fake_loader(skus):
        return [
            ProductReviewsPayload(
                sku=skus[0],
                product_name="UGREEN Nexode Pro 130W",
                brand="UGREEN",
                category="充电宝",
                platform="Amazon-DE",
                price=59.98,
                reviews=[
                    ReviewRecord(
                        review_id="PUB-B0CXHNGDC1-001",
                        rating=2,
                        title="Low capacity",
                        content="Actual capacity feels much lower than 20000mAh.",
                        language="en",
                        helpful_votes=3,
                    )
                ],
            )
        ]

    graph = build_competitor_graph(
        client=fake_client,  # type: ignore[arg-type]
        model="mock-deepseek",
        reviews_loader=fake_loader,
        use_map_reduce=True,
        map_reduce_threshold=60,
        stream_report=False,
    )
    final_state = await graph.ainvoke(
        {
            "skus": ["B0CXHNGDC1"],
            "competitor_payloads": [],
            "insights": [],
            "step_metrics": [],
            "report_markdown": "",
            "synthesis_metrics": {},
        }
    )

    assert final_state["dimensions"] == {"capacity_actual": "实际容量", "charging_speed": "充电速度"}
    assert len(captured_synth_prompts) == 1
    assert '"dimension": "实际容量"' in captured_synth_prompts[0]
    assert '"dimension": "capacity_actual"' not in captured_synth_prompts[0]
