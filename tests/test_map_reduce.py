"""验证 Map-Reduce 分批压缩、前置降噪、跨批次去重与 review_id 硬护栏的 0 成本单元测试。

支持直接用 Python 运行（无需安装 pytest），也兼容 pytest：
    .venv/bin/python tests/test_map_reduce.py
"""

from __future__ import annotations

import asyncio
import json
import sys
import unittest
from collections.abc import Sequence
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.graphs.competitor_graph import WorkerState, build_competitor_graph  # noqa: E402
from app.pipelines.map_reduce import (  # noqa: E402
    BatchAnalysisResult,
    BatchPainPoint,
    analyze_competitor_map_reduce,
    chunk_reviews,
    filter_noise_reviews,
    normalize_dimension,
    validate_and_sanitize_citations,
)
from app.schemas.insight import (  # noqa: E402
    CompetitorInsight,
    PainPointItem,
    ProductReviewsPayload,
    ReviewRecord,
    StepMetrics,
)


def _make_payload(sku: str, reviews: list[ReviewRecord]) -> ProductReviewsPayload:
    prefix = sku.split("-")[-1]
    return ProductReviewsPayload(
        sku=sku,
        product_name=f"MockBuds {prefix}",
        brand=f"Brand{prefix}",
        category="TWS 主动降噪蓝牙耳机",
        platform="Shopee" if sku == "SKU-C" else "Amazon",
        price=59.99,
        reviews=reviews,
    )


def _make_long_review(rid: str, rating: int, topic: str, lang: str) -> ReviewRecord:
    if lang == "en":
        body = (
            f"I have been using these wireless earbuds for three weeks during my daily "
            f"commute, open-office work blocks, and a recent flight. My main observation "
            f"centers on {topic}: after measuring real-world usage across multiple days "
            f"and comparing with my previous pair, the issue showed up repeatedly under "
            f"normal volume settings and made daily listening noticeably less reliable "
            f"(record tag {rid})."
        )
        return ReviewRecord(
            review_id=rid,
            rating=rating,
            title=f"Detailed feedback about {topic}",
            content=body,
            language="en",
            helpful_votes=12 if rating <= 2 else 3,
        )
    body = (
        f"这副耳机我连续用了快三周，覆盖早高峰地铁通勤、开放式写字楼办公以及一次短途出差。"
        f"实际体验下来最明显的反馈集中在 {topic} 方面：连续多天按中等音量实测，并与之前用过的"
        f"耳机横向对比后，该问题几乎每次都会复现，对日常使用体验影响较大，写在这里供参考"
        f"（样本编号 {rid}）。"
    )
    return ReviewRecord(
        review_id=rid,
        rating=rating,
        title=f"关于 {topic} 的真实长评反馈",
        content=body,
        language="zh",
        helpful_votes=10 if rating <= 2 else 2,
    )


class TestMapReduceAndGuardrail(unittest.IsolatedAsyncioTestCase):
    def test_filter_noise_reviews_and_chunk_reviews(self) -> None:
        """仅过滤极短无维度词的 4-5 星纯水评；1-3 星与含具体维度词的短评必须保留。"""
        samples = [
            # 应过滤的纯水评
            ReviewRecord(review_id="REV-A001", rating=5, title="不错", content="挺不错的，好评！", language="zh", helpful_votes=0),
            ReviewRecord(review_id="REV-A002", rating=4, title="还行", content="整体还行，满意。", language="zh", helpful_votes=0),
            ReviewRecord(review_id="REV-A003", rating=5, title="Good", content="Works as expected. Happy with it.", language="en", helpful_votes=1),
            ReviewRecord(review_id="REV-A004", rating=4, title="Nice", content="Pretty nice overall, no issues so far.", language="en", helpful_votes=0),
            # 应保留：短差评 / 短中评
            ReviewRecord(review_id="REV-A005", rating=1, title="差", content="垃圾", language="zh", helpful_votes=5),
            ReviewRecord(review_id="REV-A006", rating=2, title="Bad", content="Broken quickly.", language="en", helpful_votes=3),
            ReviewRecord(review_id="REV-A007", rating=3, title="一般", content="一般般。", language="zh", helpful_votes=1),
            # 应保留：含具体维度词的短好评
            ReviewRecord(review_id="REV-A008", rating=5, title="推荐", content="降噪很强！", language="zh", helpful_votes=4),
            ReviewRecord(review_id="REV-A009", rating=5, title="Love it", content="Great battery life.", language="en", helpful_votes=2),
            # 应保留：长实质性好评
            _make_long_review("REV-A010", 5, "overall experience", "en"),
        ]

        kept, filtered = filter_noise_reviews(samples)
        self.assertEqual([r.review_id for r in filtered], ["REV-A001", "REV-A002", "REV-A003", "REV-A004"])
        self.assertEqual(
            [r.review_id for r in kept],
            ["REV-A005", "REV-A006", "REV-A007", "REV-A008", "REV-A009", "REV-A010"],
        )

        # 分批校验与非法参数校验
        batches = chunk_reviews(kept, batch_size=4)
        self.assertEqual([len(b) for b in batches], [4, 2])
        self.assertEqual([r.review_id for b in batches for r in b], [r.review_id for r in kept])
        self.assertEqual(chunk_reviews([], batch_size=30), [])
        with self.assertRaises(ValueError):
            chunk_reviews(kept, batch_size=0)

        # 维度归一化
        self.assertEqual(normalize_dimension("Battery Life"), "battery")
        self.assertEqual(normalize_dimension("noise-cancellation"), "anc_noise")
        self.assertEqual(normalize_dimension("蓝牙"), "connectivity")

    async def test_350_reviews_map_reduce_peak_token_reduction_and_dedup(self) -> None:
        """350 条长评论（含 50 条水评）应自动触发 Map-Reduce、显著压降峰值 Token 并跨批精确去重。"""
        reviews: list[ReviewRecord] = []
        true_battery_ids: list[str] = []
        true_comfort_ids: list[str] = []
        true_anc_ids: list[str] = []

        seq = 1
        for i in range(120):
            rid = f"REV-A{seq:03d}"
            reviews.append(_make_long_review(rid, 1 if i % 2 == 0 else 2, "battery drain", "en" if i % 4 else "zh"))
            true_battery_ids.append(rid)
            seq += 1
        for i in range(90):
            rid = f"REV-A{seq:03d}"
            reviews.append(_make_long_review(rid, 2 if i % 3 else 3, "ear comfort", "en" if i % 4 else "zh"))
            true_comfort_ids.append(rid)
            seq += 1
        for i in range(30):
            rid = f"REV-A{seq:03d}"
            reviews.append(_make_long_review(rid, 2, "anc hiss", "en"))
            true_anc_ids.append(rid)
            seq += 1
        for i in range(60):
            rid = f"REV-A{seq:03d}"
            reviews.append(_make_long_review(rid, 5, "daily listening", "en"))
            seq += 1
        # 50 条极短无维度词纯水评（4-5★）
        fluff_templates = [
            (5, "Nice", "Works as expected. Happy with it.", "en"),
            (4, "Good", "Pretty good overall, would buy again.", "en"),
            (5, "满意", "挺不错的，用着顺手，好评。", "zh"),
            (4, "还行", "整体还行，挺满意的。", "zh"),
            (5, "Great", "Very satisfied with this purchase.", "en"),
        ]
        for i in range(50):
            rid = f"REV-A{seq:03d}"
            rating, title, content, lang = fluff_templates[i % len(fluff_templates)]
            reviews.append(
                ReviewRecord(
                    review_id=rid,
                    rating=rating,
                    title=title,
                    content=content,
                    language=lang,
                    helpful_votes=0,
                )
            )
            seq += 1

        self.assertEqual(len(reviews), 350)
        payload = _make_payload("SKU-A", reviews)

        battery_set = set(true_battery_ids)
        comfort_set = set(true_comfort_ids)
        anc_set = set(true_anc_ids)

        in_flight = 0
        peak_in_flight = 0
        raw_battery_emissions = 0

        async def mock_batch_analyzer(
            _payload: ProductReviewsPayload,
            batch_reviews: list[ReviewRecord],
            batch_index: int,
            _batch_count: int,
        ) -> tuple[BatchAnalysisResult, StepMetrics]:
            nonlocal in_flight, peak_in_flight, raw_battery_emissions
            in_flight += 1
            peak_in_flight = max(peak_in_flight, in_flight)
            try:
                await asyncio.sleep(0.02)
            finally:
                in_flight -= 1

            b_ids = [r.review_id for r in batch_reviews if r.review_id in battery_set]
            c_ids = [r.review_id for r in batch_reviews if r.review_id in comfort_set]
            a_ids = [r.review_id for r in batch_reviews if r.review_id in anc_set]

            # 故意在第 2、5 批中重复塞入第 1 批的 battery review_id，验证跨批次去重
            if batch_index in (2, 5):
                b_ids = [*b_ids, "REV-A001", "REV-A002", "REV-A001"]

            pain_points: list[BatchPainPoint] = []
            if b_ids:
                raw_battery_emissions += len(b_ids)
                # 奇偶批交替使用不同别名，验证归一化合并
                dim_label = "battery_life" if batch_index % 2 == 1 else "battery"
                pain_points.append(
                    BatchPainPoint(
                        dimension=dim_label,
                        summary=f"第 {batch_index} 批反映续航偏短",
                        severity="high",
                        evidence_review_ids=b_ids,
                    )
                )
            if c_ids:
                pain_points.append(
                    BatchPainPoint(
                        dimension="comfort",
                        summary=f"第 {batch_index} 批反映佩戴胀痛",
                        severity="medium" if batch_index == 1 else "high",
                        evidence_review_ids=c_ids,
                    )
                )
            if a_ids:
                pain_points.append(
                    BatchPainPoint(
                        dimension="anc_noise",
                        summary=f"第 {batch_index} 批反映轻微底噪",
                        severity="low",
                        evidence_review_ids=a_ids,
                    )
                )
            return (
                BatchAnalysisResult(
                    batch_index=batch_index,
                    pain_points=pain_points,
                    strengths=["日常听感稳定"],
                    batch_summary=f"批次 {batch_index} 完成。",
                ),
                StepMetrics(
                    step=f"map_SKU-A_b{batch_index}",
                    duration_seconds=0.02,
                    prompt_tokens=1200,
                    completion_tokens=200,
                    total_tokens=1400,
                    model="mock-llm",
                ),
            )

        res = await analyze_competitor_map_reduce(
            payload,
            map_reduce_threshold=60,
            batch_size=30,
            max_batch_concurrency=3,
            batch_analyzer=mock_batch_analyzer,
        )

        st = res.map_reduce_stats
        self.assertTrue(st.used_map_reduce)
        self.assertEqual(st.total_reviews, 350)
        self.assertEqual(st.filtered_noise_count, 50)
        self.assertEqual(st.batch_count, 10)  # (350 - 50) / 30 = 10
        self.assertEqual(st.batch_size, 30)
        self.assertLessEqual(peak_in_flight, 3)
        self.assertLess(st.max_single_prompt_tokens_est, st.full_prompt_tokens_est)
        self.assertGreaterEqual(st.peak_token_reduction_pct, 0.75)

        by_dim = {pp.dimension: pp for pp in res.insight.top_pain_points}
        self.assertEqual(set(by_dim.keys()), {"battery", "comfort", "anc_noise"})
        # 确认原始重复上报数 > 120，但归并去重后精确等于 120
        self.assertGreater(raw_battery_emissions, 120)
        self.assertEqual(by_dim["battery"].exact_mention_count, 120)
        self.assertEqual(len(by_dim["battery"].evidence_review_ids), 120)
        self.assertEqual(by_dim["battery"].mention_ratio, round(120 / 350, 4))
        self.assertEqual(by_dim["comfort"].exact_mention_count, 90)
        self.assertEqual(by_dim["comfort"].severity, "high")
        self.assertEqual(by_dim["anc_noise"].exact_mention_count, 30)
        self.assertEqual(res.citation_audit.pass_rate, 1.0)
        self.assertEqual(res.citation_audit.hallucinated_ids, [])
        self.assertEqual(res.citation_audit.cross_sku_ids, [])

        print(
            f"\n[350-Review Map-Reduce Summary]\n"
            f"  total_reviews={st.total_reviews} | filtered_noise={st.filtered_noise_count} | "
            f"batch_count={st.batch_count} (batch_size={st.batch_size})\n"
            f"  full_prompt_tokens_est={st.full_prompt_tokens_est:,} | "
            f"max_single_prompt_tokens_est={st.max_single_prompt_tokens_est:,} | "
            f"peak_token_reduction={st.peak_token_reduction_pct:.1%}\n"
            f"  peak_batch_in_flight={peak_in_flight} (limit=3)\n"
            f"  battery raw_emitted={raw_battery_emissions} -> exact_dedup={by_dim['battery'].exact_mention_count} "
            f"({by_dim['battery'].mention_ratio:.2%})\n"
            f"  comfort exact_dedup={by_dim['comfort'].exact_mention_count} "
            f"({by_dim['comfort'].mention_ratio:.2%}) | "
            f"anc_noise exact_dedup={by_dim['anc_noise'].exact_mention_count} "
            f"({by_dim['anc_noise'].mention_ratio:.2%})"
        )

    async def test_citation_guardrail_hallucinated_cross_sku_and_retry(self) -> None:
        """硬护栏应 100% 区分并剔除幻觉编号与跨 SKU 错引；全部洗空时记录告警并重试一次。"""
        original = CompetitorInsight(
            sku="SKU-A",
            product_name="MockBuds A",
            platform="Amazon",
            price=59.99,
            total_reviews=100,
            sentiment_summary="测试摘要",
            top_pain_points=[
                PainPointItem(
                    dimension="battery",
                    summary="续航短",
                    severity="high",
                    mention_estimate=10,
                    evidence_review_ids=["REV-A001", "REV-A002", "REV-FAKE999", "REV-B001"],
                ),
                PainPointItem(
                    dimension="comfort",
                    summary="胀痛",
                    severity="medium",
                    mention_estimate=8,
                    # 与 battery 共享 REV-A002，验证去重口径
                    evidence_review_ids=["REV-A002", "REV-A003", "REV-A9999", "REV-C005"],
                ),
            ],
            top_strengths=["降噪好"],
        )
        valid_a = {f"REV-A{i:03d}" for i in range(1, 101)}
        all_db = valid_a | {"REV-B001", "REV-C005"}

        sanitized, audit = validate_and_sanitize_citations(original, valid_a, all_db)

        # 不应原地修改 original
        self.assertIn("REV-FAKE999", original.top_pain_points[0].evidence_review_ids)
        self.assertIsNone(original.top_pain_points[0].exact_mention_count)

        # 清洗后仅剩合法且属于 SKU-A 的编号，并精确重算数量与占比
        self.assertEqual(sanitized.top_pain_points[0].evidence_review_ids, ["REV-A001", "REV-A002"])
        self.assertEqual(sanitized.top_pain_points[0].exact_mention_count, 2)
        self.assertEqual(sanitized.top_pain_points[0].mention_ratio, 0.02)
        self.assertEqual(sanitized.top_pain_points[1].evidence_review_ids, ["REV-A002", "REV-A003"])
        self.assertEqual(sanitized.top_pain_points[1].exact_mention_count, 2)
        self.assertEqual(sanitized.top_pain_points[1].mention_ratio, 0.02)

        # CitationAudit 精确匹配且满足守恒关系
        self.assertEqual(audit.valid_count, 3)  # REV-A001, REV-A002, REV-A003
        self.assertEqual(audit.hallucinated_ids, ["REV-A9999", "REV-FAKE999"])
        self.assertEqual(audit.cross_sku_ids, ["REV-B001", "REV-C005"])
        self.assertEqual(audit.total_cited, 7)
        self.assertEqual(
            audit.total_cited,
            audit.valid_count + len(audit.hallucinated_ids) + len(audit.cross_sku_ids),
        )
        self.assertEqual(audit.pass_rate, round(3 / 7, 4))

        # 端到端全洗空 -> 告警 + 重试一次后恢复
        reviews = [_make_long_review(f"REV-A{i:03d}", 1, "battery", "en") for i in range(1, 11)]
        payload = _make_payload("SKU-A", reviews)
        call_count = 0

        async def flaky_direct(p: ProductReviewsPayload) -> tuple[CompetitorInsight, StepMetrics]:
            nonlocal call_count
            call_count += 1
            ids = ["REV-FAKE001", "REV-B001"] if call_count == 1 else ["REV-A001", "REV-A002"]
            return (
                CompetitorInsight(
                    sku=p.sku,
                    product_name=p.product_name,
                    platform=p.platform,
                    price=p.price,
                    total_reviews=len(p.reviews),
                    sentiment_summary="测试",
                    top_pain_points=[
                        PainPointItem(
                            dimension="battery",
                            summary="续航差",
                            severity="high",
                            mention_estimate=2,
                            evidence_review_ids=ids,
                        )
                    ],
                ),
                StepMetrics(step="analyze_SKU-A", duration_seconds=0.01, total_tokens=100),
            )

        with self.assertLogs("app.pipelines.map_reduce", level="WARNING") as cm:
            res = await analyze_competitor_map_reduce(
                payload,
                map_reduce_threshold=60,
                all_db_review_ids={r.review_id for r in reviews} | {"REV-B001"},
                direct_analyzer=flaky_direct,
                allow_retry_on_empty_evidence=True,
            )
        self.assertEqual(call_count, 2)
        self.assertEqual(res.metrics.attempts, 2)
        self.assertEqual(len(res.warnings), 1)
        self.assertTrue(any("洗空" in line or "剔除" in line for line in cm.output))
        self.assertEqual(res.citation_audit.valid_count, 2)
        self.assertEqual(res.citation_audit.pass_rate, 1.0)
        print(
            f"\n[Citation Guardrail Summary]\n"
            f"  audit={audit.model_dump()}\n"
            f"  empty-evidence retry calls={call_count} | warnings={len(res.warnings)}"
        )

    async def test_adaptive_routing_threshold_boundary(self) -> None:
        """<= 60 条走直通模式（不调用 batch_analyzer）；61 条自动切入 Map-Reduce。"""
        direct_calls = 0
        batch_calls = 0

        async def mock_direct(p: ProductReviewsPayload) -> tuple[CompetitorInsight, StepMetrics]:
            nonlocal direct_calls
            direct_calls += 1
            return (
                CompetitorInsight(
                    sku=p.sku,
                    product_name=p.product_name,
                    platform=p.platform,
                    price=p.price,
                    total_reviews=len(p.reviews),
                    sentiment_summary="直通模式摘要",
                    top_pain_points=[
                        PainPointItem(
                            dimension="battery",
                            summary="续航偏短",
                            severity="high",
                            mention_estimate=15,
                            evidence_review_ids=["REV-A001", "REV-A002", "REV-A003"],
                        )
                    ],
                ),
                StepMetrics(step="analyze_SKU-A", duration_seconds=0.05, total_tokens=500),
            )

        async def mock_batch(
            _p: ProductReviewsPayload,
            _b: list[ReviewRecord],
            idx: int,
            _cnt: int,
        ) -> tuple[BatchAnalysisResult, StepMetrics]:
            nonlocal batch_calls
            batch_calls += 1
            return (
                BatchAnalysisResult(batch_index=idx),
                StepMetrics(step=f"map_SKU-A_b{idx}", duration_seconds=0.01),
            )

        # 恰好 60 条 -> 直通
        reviews_60 = [_make_long_review(f"REV-A{i:03d}", 1, "battery", "en") for i in range(1, 61)]
        res_60 = await analyze_competitor_map_reduce(
            _make_payload("SKU-A", reviews_60),
            map_reduce_threshold=60,
            batch_size=30,
            enable_noise_filter=False,
            direct_analyzer=mock_direct,
            batch_analyzer=mock_batch,
        )
        self.assertFalse(res_60.map_reduce_stats.used_map_reduce)
        self.assertEqual(res_60.map_reduce_stats.batch_count, 1)
        self.assertEqual(direct_calls, 1)
        self.assertEqual(batch_calls, 0)
        self.assertEqual(res_60.insight.top_pain_points[0].exact_mention_count, 3)
        self.assertEqual(res_60.insight.top_pain_points[0].mention_ratio, 0.05)

        # 61 条 -> Map-Reduce（30 + 30 + 1 = 3 批）
        reviews_61 = [_make_long_review(f"REV-A{i:03d}", 1, "battery", "en") for i in range(1, 62)]
        res_61 = await analyze_competitor_map_reduce(
            _make_payload("SKU-A", reviews_61),
            map_reduce_threshold=60,
            batch_size=30,
            enable_noise_filter=False,
            direct_analyzer=mock_direct,
            batch_analyzer=mock_batch,
        )
        self.assertTrue(res_61.map_reduce_stats.used_map_reduce)
        self.assertEqual(res_61.map_reduce_stats.batch_count, 3)
        self.assertEqual(direct_calls, 1)
        self.assertEqual(batch_calls, 3)
        print(
            f"\n[Threshold Routing] 60 reviews -> used_map_reduce={res_60.map_reduce_stats.used_map_reduce} "
            f"| 61 reviews -> used_map_reduce={res_61.map_reduce_stats.used_map_reduce} "
            f"(batches={res_61.map_reduce_stats.batch_count})"
        )

    async def test_competitor_graph_integration_and_backward_compat(self) -> None:
        """competitor_graph 启用 use_map_reduce=True 时按 SKU 自适应路由并精准拦截跨 SKU 引用。"""
        reviews_a = [_make_long_review(f"REV-A{i:03d}", 1, "battery", "en") for i in range(1, 91)]
        reviews_b = [_make_long_review(f"REV-B{i:03d}", 2, "bluetooth", "en") for i in range(1, 21)]

        async def mock_loader(_skus: Sequence[str]) -> list[ProductReviewsPayload]:
            return [_make_payload("SKU-A", reviews_a), _make_payload("SKU-B", reviews_b)]

        async def mock_batch(
            _p: ProductReviewsPayload,
            batch: list[ReviewRecord],
            idx: int,
            _cnt: int,
        ) -> tuple[BatchAnalysisResult, StepMetrics]:
            ids = [r.review_id for r in batch[:2]]
            if idx == 1:
                ids.extend(["REV-B001", "REV-FAKE777"])
            return (
                BatchAnalysisResult(
                    batch_index=idx,
                    pain_points=[
                        BatchPainPoint(
                            dimension="battery",
                            summary="续航短",
                            severity="high",
                            evidence_review_ids=ids,
                        )
                    ],
                ),
                StepMetrics(step=f"map_SKU-A_b{idx}", duration_seconds=0.01, total_tokens=100),
            )

        async def mock_direct_worker(state: WorkerState) -> tuple[CompetitorInsight, StepMetrics]:
            sku = state["sku"]
            return (
                CompetitorInsight(
                    sku=sku,
                    product_name=state["product"]["product_name"],
                    platform=state["product"]["platform"],
                    price=state["product"]["price"],
                    total_reviews=len(state["reviews"]),
                    sentiment_summary="直通摘要",
                    top_pain_points=[
                        PainPointItem(
                            dimension="connectivity",
                            summary="蓝牙断连",
                            severity="high",
                            mention_estimate=3,
                            evidence_review_ids=["REV-B001", "REV-B002"],
                        )
                    ],
                ),
                StepMetrics(step=f"analyze_{sku}", duration_seconds=0.02, total_tokens=200),
            )

        synth_skus: list[str] = []

        async def mock_synth(insights: list[CompetitorInsight]) -> tuple[str, StepMetrics]:
            synth_skus.extend(item.sku for item in insights)
            return "# Report", StepMetrics(step="synthesize_report", duration_seconds=0.01)

        graph = build_competitor_graph(
            max_concurrency=2,
            use_map_reduce=True,
            map_reduce_threshold=60,
            batch_size=30,
            enable_noise_filter=False,
            reviews_loader=mock_loader,
            analyzer=mock_direct_worker,
            batch_analyzer=mock_batch,
            synthesizer=mock_synth,
        )
        result = await graph.ainvoke(
            {
                "skus": ["SKU-A", "SKU-B"],
                "competitor_payloads": [],
                "insights": [],
                "step_metrics": [],
                "report_markdown": "",
                "synthesis_metrics": {},
            }
        )

        self.assertEqual(synth_skus, ["SKU-A", "SKU-B"])
        metrics_by_step = {m["step"]: m for m in result["step_metrics"]}
        self.assertTrue(metrics_by_step["analyze_SKU-A"]["map_reduce_stats"]["used_map_reduce"])
        self.assertFalse(metrics_by_step["analyze_SKU-B"]["map_reduce_stats"]["used_map_reduce"])
        audit_a = metrics_by_step["analyze_SKU-A"]["citation_audit"]
        self.assertEqual(audit_a["cross_sku_ids"], ["REV-B001"])
        self.assertEqual(audit_a["hallucinated_ids"], ["REV-FAKE777"])
        self.assertEqual(audit_a["valid_count"], 6)

        # 验证向后兼容：Day 9 已落盘的 insights（不含 exact_mention_count）仍可通过校验
        baseline_path = PROJECT_ROOT / "outputs" / "serial_baseline_metrics.json"
        if baseline_path.exists():
            raw = json.loads(baseline_path.read_text(encoding="utf-8"))
            for item in raw.get("insights", []):
                parsed = CompetitorInsight.model_validate(item)
                for pp in parsed.top_pain_points:
                    self.assertIsNone(pp.exact_mention_count)
                    self.assertIsNone(pp.mention_ratio)


if __name__ == "__main__":
    unittest.main(verbosity=2)
