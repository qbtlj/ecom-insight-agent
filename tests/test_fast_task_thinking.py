"""按任务分层开关 DeepSeek 思考模式（get_fast_task_extra_body 与调用点透传）单元测试。"""

from __future__ import annotations

import json
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.api import reviews as reviews_api  # noqa: E402
from app.core.config import get_fast_task_extra_body, settings  # noqa: E402
from app.graphs.competitor_graph import _plan_dimensions  # noqa: E402
from app.pipelines.map_reduce import BatchAnalysisResult, _invoke_json_model  # noqa: E402
from app.pipelines.serial_baseline import (  # noqa: E402
    _LangfuseTracer,
    _analyze_single_competitor,
    _synthesize_report,
)
from app.schemas.insight import CompetitorInsight, ProductReviewsPayload, ReviewRecord  # noqa: E402


def _fake_completion(content: str):
    return SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content=content))],
        usage=SimpleNamespace(prompt_tokens=20, completion_tokens=10, total_tokens=30),
    )


def _sample_payload() -> ProductReviewsPayload:
    return ProductReviewsPayload(
        sku="SKU-A",
        product_name="AeroSound Pro X",
        brand="AeroSound",
        category="TWS 主动降噪蓝牙耳机",
        platform="Amazon",
        price=59.99,
        reviews=[
            ReviewRecord(
                review_id="REV-A001",
                rating=2,
                title="Battery issue",
                content="Battery drains quickly with ANC on.",
                language="en",
                helpful_votes=4,
            )
        ],
    )


def test_get_fast_task_extra_body_rules(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证仅在开关开启且为 DeepSeek 官方接口或 deepseek-flash 时返回关闭思考参数。"""
    # 1. 官方 api.deepseek.com + 开关开启 -> 返回关闭思考
    monkeypatch.setattr(settings, "LLM_DISABLE_THINKING_ON_FAST_TASKS", True)
    monkeypatch.setattr(settings, "LLM_BASE_URL", "https://api.deepseek.com/v1")
    monkeypatch.setattr(settings, "LLM_MODEL", "deepseek-chat")
    assert get_fast_task_extra_body() == {"thinking": {"type": "disabled"}}

    # 2. 第三方中转站 + 非 deepseek-flash 模型 -> 返回 None（防 400）
    monkeypatch.setattr(settings, "LLM_BASE_URL", "https://api.siliconflow.cn/v1")
    monkeypatch.setattr(settings, "LLM_MODEL", "deepseek-ai/DeepSeek-V3.2")
    assert get_fast_task_extra_body() is None

    # 3. 模型名为 deepseek-flash（即使经其他地址） -> 返回关闭思考
    monkeypatch.setattr(settings, "LLM_MODEL", "deepseek-flash")
    assert get_fast_task_extra_body() == {"thinking": {"type": "disabled"}}

    # 4. 开关关闭 -> 即使官方接口也返回 None
    monkeypatch.setattr(settings, "LLM_DISABLE_THINKING_ON_FAST_TASKS", False)
    monkeypatch.setattr(settings, "LLM_BASE_URL", "https://api.deepseek.com/v1")
    monkeypatch.setattr(settings, "LLM_MODEL", "deepseek-flash")
    assert get_fast_task_extra_body() is None


@pytest.mark.asyncio
async def test_fast_tasks_pass_extra_body_while_synthesize_keeps_thinking(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 plan/单品提取/Map/翻译透传关闭思考参数，而 synthesize_report 保持不传。"""
    monkeypatch.setattr(settings, "LLM_DISABLE_THINKING_ON_FAST_TASKS", True)
    monkeypatch.setattr(settings, "LLM_BASE_URL", "https://api.deepseek.com/v1")
    monkeypatch.setattr(settings, "LLM_MODEL", "deepseek-chat")

    recorded: list[tuple[str, dict]] = []
    responses: list[str] = [
        # 1. _plan_dimensions
        json.dumps({"dimensions": {"battery": "续航电池"}}, ensure_ascii=False),
        # 2. _analyze_single_competitor
        json.dumps(
            {
                "sku": "SKU-A",
                "product_name": "AeroSound Pro X",
                "category": "TWS 主动降噪蓝牙耳机",
                "platform": "Amazon",
                "price": 59.99,
                "total_reviews": 1,
                "sentiment_summary": "续航偏弱",
                "top_pain_points": [],
                "top_strengths": ["降噪不错"],
            },
            ensure_ascii=False,
        ),
        # 3. _invoke_json_model (Map 批次)
        json.dumps(
            {
                "batch_index": 1,
                "pain_points": [],
                "strengths": ["降噪不错"],
                "batch_summary": "本批总体平稳",
            },
            ensure_ascii=False,
        ),
        # 4. _batch_translate_via_llm
        json.dumps(
            {"translations": [{"review_id": "REV-A001", "title_zh": "续航问题", "content_zh": "开启降噪掉电快"}]},
            ensure_ascii=False,
        ),
        # 5. _synthesize_report
        "# TWS 主动降噪蓝牙耳机 单品深度痛点报告\n\n深度运营建议",
    ]
    labels = ["plan", "single", "map", "translate", "synthesize"]

    async def fake_create(**kwargs):
        idx = len(recorded)
        recorded.append((labels[idx], dict(kwargs)))
        return _fake_completion(responses[idx])

    async def fake_close():
        return None

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create=fake_create)),
        close=fake_close,
    )
    tracer = _LangfuseTracer(enabled=False, explicit_parent=True)
    payload = _sample_payload()

    # 1) 前置 plan 维度规划
    dims = await _plan_dimensions([payload], fake_client, "deepseek-chat")
    assert dims == {"battery": "续航电池"}

    # 2) 单品痛点提取
    insight, _ = await _analyze_single_competitor(
        fake_client,
        model="deepseek-chat",
        payload=payload,
        temperature=0.1,
        tracer=tracer,
    )
    assert isinstance(insight, CompetitorInsight)

    # 3) Map / Reduce 结构化 JSON 提取
    await _invoke_json_model(
        fake_client,
        model="deepseek-chat",
        step_name="map_SKU-A_b1",
        messages=[{"role": "user", "content": "batch"}],
        response_model=BatchAnalysisResult,
        temperature=0.1,
        tracer=tracer,
        trace_input={},
        trace_metadata={},
    )

    # 4) 原评抽屉翻译
    monkeypatch.setattr(reviews_api, "_create_llm_client", lambda: (fake_client, "deepseek-chat", "https://api.deepseek.com/v1"))
    translated = await reviews_api._batch_translate_via_llm(
        [
            reviews_api.ReviewSourceItem(
                review_id="REV-A001",
                sku="SKU-A",
                product_name="AeroSound Pro X",
                platform="Amazon",
                rating=2,
                title="Battery issue",
                content="Battery drains quickly.",
                language="en",
                helpful_votes=4,
                review_date=date(2026, 8, 1),
            )
        ]
    )
    assert "REV-A001" in translated

    # 5) 最终汇总报告（保留思考模式，不得传入 extra_body）
    await _synthesize_report(
        fake_client,
        model="deepseek-chat",
        insights=[insight],
        temperature=0.1,
        tracer=tracer,
    )

    by_label = dict(recorded)
    for fast_label in ("plan", "single", "map", "translate"):
        assert by_label[fast_label].get("extra_body") == {"thinking": {"type": "disabled"}}, fast_label
    assert "extra_body" not in by_label["synthesize"]
