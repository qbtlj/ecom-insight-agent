"""验证 LangGraph Send 真异步并发与 Reducer 归并的单元测试。

支持直接用 Python 运行（无需安装 pytest），也兼容 pytest：
    .venv/bin/python tests/test_competitor_graph.py
"""

from __future__ import annotations

import asyncio
import sys
import time
import unittest
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.graphs.competitor_graph import (  # noqa: E402
    WorkerState,
    build_competitor_graph,
    worker_state_to_payload,
)
from app.schemas.insight import (  # noqa: E402
    CompetitorInsight,
    PainPointItem,
    ProductReviewsPayload,
    ReviewRecord,
    StepMetrics,
)

TEST_SKUS = ["SKU-A", "SKU-B", "SKU-C", "SKU-D"]


def _make_fake_payloads(skus: Sequence[str]) -> list[ProductReviewsPayload]:
    payloads: list[ProductReviewsPayload] = []
    for idx, sku in enumerate(skus, start=1):
        prefix = sku.split("-")[-1]
        payloads.append(
            ProductReviewsPayload(
                sku=sku,
                product_name=f"MockBuds {prefix}",
                brand=f"Brand{prefix}",
                category="TWS 主动降噪蓝牙耳机",
                platform="Shopee" if sku == "SKU-C" else "Amazon",
                price=29.99 + idx * 10,
                reviews=[
                    ReviewRecord(
                        review_id=f"REV-{prefix}001",
                        rating=1,
                        title="Issue",
                        content=f"Mock complaint for {sku}",
                        language="en",
                        helpful_votes=10,
                    )
                ],
            )
        )
    return payloads


def _make_fake_insight(state: WorkerState) -> CompetitorInsight:
    sku = state["sku"]
    prefix = sku.split("-")[-1]
    product = state["product"]
    return CompetitorInsight(
        sku=sku,
        product_name=product["product_name"],
        platform=product["platform"],
        price=product["price"],
        total_reviews=len(state["reviews"]),
        sentiment_summary=f"{sku} mock summary",
        top_pain_points=[
            PainPointItem(
                dimension="battery",
                summary=f"{sku} mock pain point",
                severity="high",
                mention_estimate=12,
                evidence_review_ids=[f"REV-{prefix}001"],
            )
        ],
        top_strengths=[f"{sku} mock strength"],
    )


def _initial_state(skus: list[str]) -> dict[str, Any]:
    return {
        "skus": skus,
        "competitor_payloads": [],
        "insights": [],
        "step_metrics": [],
        "report_markdown": "",
        "synthesis_metrics": {},
    }


class _SpyObservation:
    def __init__(self, record: dict[str, Any]) -> None:
        self._record = record

    def update(self, **kwargs: Any) -> None:
        self._record["updates"].append(kwargs)


class _SpyTracer:
    """内存版追踪器替身，记录每次观测的名称、类型与父级上下文。"""

    def __init__(self, root_trace_context: dict[str, str] | None = None) -> None:
        self.enabled = True
        self.root_trace_context = root_trace_context
        self.records: list[dict[str, Any]] = []

    @contextmanager
    def start_observation(
        self,
        name: str,
        *,
        as_type: str = "span",
        trace_context: dict[str, str] | None = None,
        **kwargs: Any,
    ) -> Iterator[_SpyObservation]:
        rec: dict[str, Any] = {
            "name": name,
            "as_type": as_type,
            "trace_context": trace_context,
            "kwargs": kwargs,
            "start": time.perf_counter(),
            "end": None,
            "updates": [],
        }
        self.records.append(rec)
        try:
            yield _SpyObservation(rec)
        finally:
            rec["end"] = time.perf_counter()


class TestCompetitorGraph(unittest.IsolatedAsyncioTestCase):
    async def test_parallel_send_fan_out_and_reducer_merge(self) -> None:
        """4 个各自 sleep >= 1.0s 的工作分支应并发执行、完整归并，并在汇总前按 SKU 排序。"""
        # 在均 >= 1.0s 的前提下设置轻微倒序错峰（A 最慢、D 最快），
        # 使分支按 D -> C -> B -> A 结束，从而验证 synthesize_report_node 确实主动按 SKU 排了序。
        delays = {
            "SKU-A": 1.06,
            "SKU-B": 1.04,
            "SKU-C": 1.02,
            "SKU-D": 1.00,
        }
        worker_starts: dict[str, float] = {}
        worker_ends: dict[str, float] = {}
        completion_order: list[str] = []
        synth_start: float | None = None
        synth_received_skus: list[str] = []

        async def mock_loader(skus: Sequence[str]) -> list[ProductReviewsPayload]:
            return _make_fake_payloads(skus)

        async def mock_analyzer(
            state: WorkerState,
        ) -> tuple[CompetitorInsight, StepMetrics]:
            sku = state["sku"]
            t0 = time.perf_counter()
            worker_starts[sku] = t0
            await asyncio.sleep(delays[sku])
            t1 = time.perf_counter()
            worker_ends[sku] = t1
            completion_order.append(sku)
            return (
                _make_fake_insight(state),
                StepMetrics(
                    step=f"analyze_{sku}",
                    duration_seconds=round(t1 - t0, 3),
                    prompt_tokens=100,
                    completion_tokens=40,
                    total_tokens=140,
                    model="mock-llm",
                ),
            )

        async def mock_synthesizer(
            insights: list[CompetitorInsight],
        ) -> tuple[str, StepMetrics]:
            nonlocal synth_start
            t0 = time.perf_counter()
            synth_start = t0
            synth_received_skus.extend(item.sku for item in insights)
            await asyncio.sleep(0.05)
            t1 = time.perf_counter()
            return (
                "# TWS 降噪耳机竞品痛点洞察报告\n\nMock report.",
                StepMetrics(
                    step="synthesize_report",
                    duration_seconds=round(t1 - t0, 3),
                    prompt_tokens=200,
                    completion_tokens=80,
                    total_tokens=280,
                    model="mock-llm",
                ),
            )

        graph = build_competitor_graph(
            max_concurrency=4,
            reviews_loader=mock_loader,
            analyzer=mock_analyzer,
            synthesizer=mock_synthesizer,
        )

        t_begin = time.perf_counter()
        result = await graph.ainvoke(_initial_state(TEST_SKUS))
        elapsed = time.perf_counter() - t_begin

        # 1. 4 个 SKU 的结果均被 operator.add 正确归并，无覆盖丢失
        self.assertEqual(len(result["insights"]), 4)
        self.assertEqual({item["sku"] for item in result["insights"]}, set(TEST_SKUS))
        self.assertEqual(len(result["step_metrics"]), 4)
        self.assertEqual(
            {m["step"] for m in result["step_metrics"]},
            {f"analyze_{sku}" for sku in TEST_SKUS},
        )

        # 2. 真异步并发：墙上耗时远小于 4 路串行总和（4.17s），且 4 个区间两两重叠
        serial_sum = sum(delays.values()) + 0.05
        self.assertGreaterEqual(elapsed, 1.0)
        self.assertLess(elapsed, 2.0)
        self.assertLess(max(worker_starts.values()), min(worker_ends.values()))

        # 3. synthesize_report_node 严格在 4 个分支全部完成后触发，且收到按 SKU 排序后的洞察
        self.assertIsNotNone(synth_start)
        assert synth_start is not None
        self.assertGreaterEqual(synth_start, max(worker_ends.values()))
        self.assertEqual(completion_order, ["SKU-D", "SKU-C", "SKU-B", "SKU-A"])
        self.assertEqual(synth_received_skus, TEST_SKUS)
        self.assertIn("TWS 降噪耳机竞品痛点洞察报告", result["report_markdown"])
        self.assertEqual(result["synthesis_metrics"]["step"], "synthesize_report")

        print(
            f"\n[Parallel Mock Summary]\n"
            f"  SKUs: {TEST_SKUS}\n"
            f"  Theoretical serial duration: ~{serial_sum:.3f}s\n"
            f"  Actual parallel duration:     {elapsed:.3f}s "
            f"(speedup: {serial_sum / elapsed:.2f}x)\n"
            f"  Worker completion order:      {completion_order}\n"
            f"  Synthesizer received order:   {synth_received_skus}\n"
            f"  Merged insights / metrics:    {len(result['insights'])} / {len(result['step_metrics'])}\n"
            f"  All 4 overlapped?             {max(worker_starts.values()) < min(worker_ends.values())}\n"
            f"  Synthesizer after last end?   {synth_start >= max(worker_ends.values())}"
        )

    async def test_semaphore_enforces_max_concurrency(self) -> None:
        """max_concurrency=2 必须将同时运行的工作分支峰值限制在 2 以内。"""
        in_flight = 0
        peak_in_flight = 0

        async def mock_loader(skus: Sequence[str]) -> list[ProductReviewsPayload]:
            return _make_fake_payloads(skus)

        async def mock_analyzer(state: WorkerState) -> tuple[dict[str, Any], dict[str, Any]]:
            nonlocal in_flight, peak_in_flight
            in_flight += 1
            peak_in_flight = max(peak_in_flight, in_flight)
            try:
                await asyncio.sleep(0.25)
            finally:
                in_flight -= 1
            return (
                _make_fake_insight(state).model_dump(mode="json"),
                {
                    "step": f"analyze_{state['sku']}",
                    "duration_seconds": 0.25,
                    "prompt_tokens": 10,
                    "completion_tokens": 5,
                    "total_tokens": 15,
                    "model": "mock-llm",
                },
            )

        async def mock_synthesizer(
            insights: list[CompetitorInsight],
        ) -> tuple[str, dict[str, Any]]:
            return (
                f"ok ({len(insights)})",
                {"step": "synthesize_report", "duration_seconds": 0.01},
            )

        graph = build_competitor_graph(
            max_concurrency=2,
            reviews_loader=mock_loader,
            analyzer=mock_analyzer,
            synthesizer=mock_synthesizer,
        )

        t0 = time.perf_counter()
        result = await graph.ainvoke(_initial_state(TEST_SKUS))
        elapsed = time.perf_counter() - t0

        self.assertEqual(len(result["insights"]), 4)
        self.assertEqual(peak_in_flight, 2)
        self.assertGreaterEqual(elapsed, 0.45)
        self.assertLess(elapsed, 1.0)
        print(
            f"\n[Semaphore Test] max_concurrency=2 | peak_in_flight={peak_in_flight} | "
            f"elapsed={elapsed:.3f}s"
        )

    async def test_langfuse_parent_trace_hook_and_aspect_hint_excluded(self) -> None:
        """所有并行观测记录均挂载到同一父级 trace_context，且不包含 aspect_hint。"""
        parent_ctx = {
            "trace_id": "0123456789abcdef0123456789abcdef",
            "parent_span_id": "0123456789abcdef",
        }
        spy_tracer = _SpyTracer()

        async def mock_loader(skus: Sequence[str]) -> list[ProductReviewsPayload]:
            return _make_fake_payloads(skus)

        async def mock_analyzer(state: WorkerState) -> tuple[CompetitorInsight, StepMetrics]:
            for rev in state["reviews"]:
                self.assertNotIn("aspect_hint", rev)
            await asyncio.sleep(0.05)
            return (
                _make_fake_insight(state),
                StepMetrics(step=f"analyze_{state['sku']}", duration_seconds=0.05),
            )

        async def mock_synthesizer(
            insights: list[CompetitorInsight],
        ) -> tuple[str, StepMetrics]:
            return "ok", StepMetrics(step="synthesize_report", duration_seconds=0.01)

        graph = build_competitor_graph(
            max_concurrency=4,
            tracer=spy_tracer,
            parent_trace_context=parent_ctx,
            reviews_loader=mock_loader,
            analyzer=mock_analyzer,
            synthesizer=mock_synthesizer,
        )
        await graph.ainvoke(_initial_state(TEST_SKUS))

        names = {r["name"] for r in spy_tracer.records}
        self.assertEqual(
            names,
            {
                "load_reviews",
                "analyze_SKU-A",
                "analyze_SKU-B",
                "analyze_SKU-C",
                "analyze_SKU-D",
                "synthesize_report",
            },
        )
        for rec in spy_tracer.records:
            self.assertEqual(rec["trace_context"], parent_ctx)
            self.assertIsNotNone(rec["end"])
            expected_type = "span" if rec["name"] == "load_reviews" else "generation"
            self.assertEqual(rec["as_type"], expected_type)

        # 额外验证 worker_state_to_payload 会剥离意外传入的 aspect_hint 键
        dirty_state: WorkerState = {
            "sku": "SKU-A",
            "product": {"product_name": "X", "platform": "Amazon", "price": 59.99},
            "reviews": [
                {
                    "review_id": "REV-A001",
                    "rating": 1,
                    "title": "T",
                    "content": "C",
                    "language": "en",
                    "helpful_votes": 1,
                    "aspect_hint": "battery",
                }
            ],
        }
        cleaned = worker_state_to_payload(dirty_state)
        self.assertNotIn("aspect_hint", cleaned.reviews[0].model_dump())

    def test_graph_topology_and_validation(self) -> None:
        """验证编译后的图边符合 START -> load_reviews -> analyze_competitor -> synthesize_report -> END。"""
        with self.assertRaises(ValueError):
            build_competitor_graph(max_concurrency=0)

        graph = build_competitor_graph()
        drawable = graph.get_graph()
        node_ids = set(drawable.nodes.keys())
        self.assertTrue(
            {"__start__", "load_reviews", "analyze_competitor", "synthesize_report", "__end__"}.issubset(
                node_ids
            )
        )
        edges = {(e.source, e.target) for e in drawable.edges}
        self.assertIn(("__start__", "load_reviews"), edges)
        self.assertIn(("load_reviews", "analyze_competitor"), edges)
        self.assertIn(("analyze_competitor", "synthesize_report"), edges)
        self.assertIn(("synthesize_report", "__end__"), edges)


if __name__ == "__main__":
    unittest.main(verbosity=2)
