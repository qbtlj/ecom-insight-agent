"""单品 330 条长评论 Map-Reduce 真实大模型防爆实测脚本。

仅在内存中基于数据库 SKU-A（AeroSound Pro X）的 110 条真实评论扩展至 330 条
（REV-A001 ~ REV-A330，含约 45 条极短 4-5 星纯水评），不修改数据库任何基准数据。

用法:
    .venv/bin/python scripts/run_map_reduce_benchmark.py
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
import sys
import time
import unicodedata
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from sqlalchemy import select

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.db.models import Product, Review  # noqa: E402
from app.db.session import async_session_factory, dispose_engine  # noqa: E402
from app.graphs.competitor_graph import _BoundTracer  # noqa: E402
from app.pipelines.map_reduce import (  # noqa: E402
    MapReduceAnalysisResult,
    _is_short_noise_praise,
    analyze_competitor_map_reduce,
)
from app.pipelines.serial_baseline import (  # noqa: E402
    DEFAULT_TEMPERATURE,
    _create_llm_client,
    _LangfuseTracer,
)
from app.prompts.analysis import PROMPT_VERSION  # noqa: E402
from app.schemas.insight import ProductReviewsPayload, ReviewRecord  # noqa: E402
from scripts.seed_reviews import (  # noqa: E402
    ALL_PAIN_ASPECTS,
    EN_FLUFF,
    PRODUCT_SPECS,
    ZH_FLUFF,
    ProductSpec,
    ShuffledDeck,
    _assign_languages,
    _compose_negative,
    _compose_neutral,
    _compose_positive,
    _sample_helpful_votes,
)

# ---------------------------------------------------------------------------
# 实测配置常量
# ---------------------------------------------------------------------------

TARGET_SKU = "SKU-A"
TARGET_TOTAL_REVIEWS = 330
TARGET_FLUFF_REVIEWS = 45
SEED = 42

BATCH_SIZE = 30
MAX_BATCH_CONCURRENCY = 3
HTTP_TIMEOUT_SECONDS = 300.0
TRACE_NAME = "map_reduce_330_benchmark"
OUTPUT_PATH = PROJECT_ROOT / "outputs" / "map_reduce_benchmark_metrics.json"

logger = logging.getLogger(__name__)


def _configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%H:%M:%S",
    )
    for noisy in ("httpx", "httpcore", "httpx2", "httpcore2", "openai", "opentelemetry"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


# ---------------------------------------------------------------------------
# 1. 只读查库 & 内存确定性扩展 330 条样本（不修改数据库）
# ---------------------------------------------------------------------------


async def load_base_sku_from_db(sku: str) -> tuple[dict, list[ReviewRecord], dict, set]:
    """只读加载基础 SKU、110 条评论、离线 aspect_hint 真值及全库 review_id 集合。"""
    async with async_session_factory() as session:
        product = await session.scalar(select(Product).where(Product.sku == sku))
        if product is None:
            raise RuntimeError(f"数据库中未找到商品 {sku}，请先运行 scripts/seed_reviews.py。")

        rows = list(
            await session.scalars(
                select(Review)
                .where(Review.product_id == product.id)
                .order_by(Review.review_id.asc())
            )
        )
        all_db_ids = set(await session.scalars(select(Review.review_id)))

    product_info = {
        "sku": product.sku,
        "product_name": product.name,
        "brand": product.brand,
        "category": product.category,
        "platform": product.platform,
        "price": float(product.price),
    }
    base_reviews: list[ReviewRecord] = []
    base_truth: dict[str, str] = {}
    for row in rows:
        # 传给模型的 ReviewRecord 严禁包含 aspect_hint；真值仅留在离线字典中
        base_reviews.append(
            ReviewRecord(
                review_id=row.review_id,
                rating=row.rating,
                title=row.title,
                content=row.content,
                language=row.language,
                helpful_votes=row.helpful_votes,
            )
        )
        base_truth[row.review_id] = row.aspect_hint or "unknown"

    return product_info, base_reviews, base_truth, all_db_ids


def _pure_fluff_pool(lang: str) -> list[tuple[str, str]]:
    """从种子水评池中筛选不含维度关键词的极短纯水评，避免误伤特征词。"""
    raw_pool = ZH_FLUFF if lang == "zh" else EN_FLUFF
    pure: list[tuple[str, str]] = []
    for title, content in raw_pool:
        probe = ReviewRecord(
            review_id="PROBE",
            rating=5,
            title=title,
            content=content,
            language=lang,
            helpful_votes=0,
        )
        if _is_short_noise_praise(probe):
            pure.append((title, content))
    return pure


def _build_extra_plan(spec: ProductSpec, extra_fluff: int, rng: random.Random) -> list[tuple]:
    """按 SKU-A 同分布构造 220 条新增评论的 (rating, 情感桶, aspect_hint) 配额。"""
    minor_aspects = [
        a for a in ALL_PAIN_ASPECTS if a not in (spec.primary_pain_1, spec.primary_pain_2)
    ]
    rng.shuffle(minor_aspects)

    # 差评 100 条（2x 基础 50 条）：battery=46, comfort=40, 次要维度=14
    neg_aspects = (
        [spec.primary_pain_1] * 46
        + [spec.primary_pain_2] * 40
        + [minor_aspects[i % len(minor_aspects)] for i in range(14)]
    )
    neg_ratings = [1] * 44 + [2] * 56
    rng.shuffle(neg_aspects)
    rng.shuffle(neg_ratings)

    # 中评 44 条（2x 基础 22 条）：battery=20, comfort=18, 次要维度=6
    mid_aspects = (
        [spec.primary_pain_1] * 20
        + [spec.primary_pain_2] * 18
        + [minor_aspects[(i + 2) % len(minor_aspects)] for i in range(6)]
    )
    rng.shuffle(mid_aspects)

    # 好评 76 条（2x 基础 38 条）：补足总纯水评至 45 条，其余分配核心卖点与音质
    pos_secondary = 8
    pos_sig = 76 - extra_fluff - pos_secondary
    pos_aspects = (
        [spec.signature_praise] * pos_sig
        + ["general_praise"] * extra_fluff
        + ["sound_quality"] * pos_secondary
    )
    pos_ratings = [4] * 32 + [5] * 44
    rng.shuffle(pos_aspects)
    rng.shuffle(pos_ratings)

    plan: list[tuple] = []
    plan.extend((r, "neg", a) for r, a in zip(neg_ratings, neg_aspects))
    plan.extend((3, "mid", a) for a in mid_aspects)
    plan.extend((r, "pos", a) for r, a in zip(pos_ratings, pos_aspects))
    return plan


def expand_reviews_to_330(
    product_info: dict,
    base_reviews: list[ReviewRecord],
    base_truth: dict,
) -> tuple[ProductReviewsPayload, dict]:
    """基于 110 条真库评论，在内存中确定性扩展至 330 条（REV-A001 ~ REV-A330）。"""
    random.seed(SEED)
    rng = random.Random(SEED)
    deck = ShuffledDeck(rng)

    spec = next(s for s in PRODUCT_SPECS if s.sku == product_info["sku"])
    extra_needed = TARGET_TOTAL_REVIEWS - len(base_reviews)
    existing_fluff = sum(1 for v in base_truth.values() if v == "general_praise")
    extra_fluff = max(0, TARGET_FLUFF_REVIEWS - existing_fluff)

    plan = _build_extra_plan(spec, extra_fluff, rng)
    assert len(plan) == extra_needed, f"扩展条数异常: {len(plan)} != {extra_needed}"

    # 保持与 SKU-A 相同的 ~83.6% 英文比例
    extra_en = round(extra_needed * (spec.en_count / 110))
    langs = _assign_languages(plan, extra_en, rng)

    fluff_pools = {"zh": _pure_fluff_pool("zh"), "en": _pure_fluff_pool("en")}
    seen_contents = {r.content for r in base_reviews}
    extra_drafts: list[dict] = []

    for (rating, bucket, aspect), lang in zip(plan, langs):
        if aspect == "general_praise":
            title, content = deck.draw(f"pure_fluff:{lang}", fluff_pools[lang])
        else:
            for _ in range(20):
                if bucket == "neg":
                    title, content = _compose_negative(spec, aspect, lang, deck, rng)
                elif bucket == "mid":
                    title, content = _compose_neutral(spec, aspect, lang, deck, rng)
                else:
                    title, content = _compose_positive(spec, aspect, lang, deck, rng)
                if content not in seen_contents:
                    seen_contents.add(content)
                    break
            else:
                tag = f"（追评 #{rng.randint(100, 999)}）" if lang == "zh" else f" (update #{rng.randint(100, 999)})"
                content = f"{content}{tag}"
                seen_contents.add(content)

        extra_drafts.append(
            {
                "rating": rating,
                "title": title,
                "content": content,
                "language": lang,
                "helpful_votes": _sample_helpful_votes(rating, aspect, rng),
                "aspect_hint": aspect,
            }
        )

    # 打散新增评论，使各星级、痛点与水评在后续每个 30 条批次中均匀交错
    rng.shuffle(extra_drafts)

    all_reviews = list(base_reviews)
    truth_by_id = dict(base_truth)
    for seq, item in enumerate(extra_drafts, start=len(base_reviews) + 1):
        rid = f"REV-{spec.prefix}{seq:03d}"
        all_reviews.append(
            ReviewRecord(
                review_id=rid,
                rating=item["rating"],
                title=item["title"],
                content=item["content"],
                language=item["language"],
                helpful_votes=item["helpful_votes"],
            )
        )
        truth_by_id[rid] = item["aspect_hint"]

    payload = ProductReviewsPayload(
        sku=product_info["sku"],
        product_name=product_info["product_name"],
        brand=product_info["brand"],
        category=product_info["category"],
        platform=product_info["platform"],
        price=product_info["price"],
        reviews=all_reviews,
    )
    return payload, truth_by_id


# ---------------------------------------------------------------------------
# 2. 离线真值对照与后验 100% 溯源验算
# ---------------------------------------------------------------------------


def evaluate_against_truth(
    result: MapReduceAnalysisResult,
    payload: ProductReviewsPayload,
    truth_by_id: dict,  # 离线“标准答案”字典，形如 {"REV-A001": "battery", "REV-A002": "comfort", ...}，值是从原始评论数据的aspect_hint字段取的
) -> dict:
    """等 Map-Reduce 跑完出结果后，这个函数把模型分析出的痛点和隐藏的真实标签 truth_by_id 拿来逐项比对，同时再独立验算一次最终证据是否 100% 真实可溯源。"""
    total = len(payload.reviews)
    valid_ids = {r.review_id for r in payload.reviews}
    truth_counts = Counter(truth_by_id.values())

    rows: list[dict] = []
    final_ids_all: list[str] = []
    for pp in result.insight.top_pain_points:
        dim = pp.dimension
        exact = pp.exact_mention_count if pp.exact_mention_count is not None else len(pp.evidence_review_ids)
        ratio = pp.mention_ratio if pp.mention_ratio is not None else round(exact / total, 4)
        truth_n = truth_counts.get(dim, 0)
        matched_truth = sum(1 for rid in pp.evidence_review_ids if truth_by_id.get(rid) == dim)
        final_ids_all.extend(pp.evidence_review_ids)
        rows.append(
            {
                "dimension": dim,
                "severity": pp.severity,
                "exact_mention_count": exact,
                "mention_ratio": ratio,
                "truth_aspect_count": truth_n,
                "truth_aspect_ratio": round(truth_n / total, 4),
                "matched_same_aspect_count": matched_truth,
                "summary": pp.summary,
            }
        )

    final_unique = sorted(set(final_ids_all))
    traceable_count = sum(1 for rid in final_unique if rid in valid_ids)
    traceable_rate = round(traceable_count / len(final_unique), 4) if final_unique else 1.0

    return {
        "total_reviews": total,
        "truth_distribution": dict(truth_counts.most_common()),
        "pain_point_comparison": rows,
        "final_unique_evidence_count": len(final_unique),
        "final_traceable_count": traceable_count,
        "final_traceable_rate": traceable_rate,
    }


# ---------------------------------------------------------------------------
# 3. 格式化打印与 JSON 落盘
# ---------------------------------------------------------------------------


def _disp_width(text: str) -> int:
    return sum(2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1 for ch in text)


def _rpad(text: str, width: int) -> str:
    return text + " " * max(0, width - _disp_width(text))


def _lpad(text: str, width: int) -> str:
    return " " * max(0, width - _disp_width(text)) + text


def print_benchmark_report(
    result: MapReduceAnalysisResult,
    evaluation: dict,
    *,
    model: str,
    elapsed_seconds: float,
    trace_enabled: bool,
    trace_id: str | None,
    trace_url: str | None,
) -> None:
    """在终端输出三段清晰实测报告。"""
    st = result.map_reduce_stats
    mt = result.metrics
    au = result.citation_audit
    bar = "=" * 92
    sub = "-" * 92

    print("\n" + bar)
    print(f"单品 330 条长评论 Map-Reduce 真实大模型实测 ({TRACE_NAME})")
    print(sub)
    print(
        f"商品: {result.insight.sku} ({result.insight.product_name}) | 模型: {model} | "
        f"temperature={DEFAULT_TEMPERATURE} | batch_size={BATCH_SIZE} | concurrency={MAX_BATCH_CONCURRENCY}"
    )

    # 第一段：上下文压降与耗时统计
    print("\n" + bar)
    print("【一、上下文压降与耗时统计】")
    print(sub)
    print(f"总评论数:                 {st.total_reviews} 条")
    print(f"前置降噪过滤水评数:       {st.filtered_noise_count} 条（保留 {st.total_reviews - st.filtered_noise_count} 条进入 Map-Reduce）")
    print(f"Map 切分批次数:           {st.batch_count} 批（每批上限 {st.batch_size} 条，并发度 {MAX_BATCH_CONCURRENCY}）")
    print(f"全量一次性塞入估算 Token: {st.full_prompt_tokens_est:,} tokens")
    print(f"Map-Reduce 单批峰值估算:  {st.max_single_prompt_tokens_est:,} tokens")
    print(f"单次上下文峰值压降比例:   {st.peak_token_reduction_pct:.1%}")
    print(f"端到端总耗时:             {elapsed_seconds:.2f}s（执行器内耗时 {mt.duration_seconds:.2f}s）")
    print(
        f"实际 Token 消耗:          Prompt={mt.prompt_tokens:,} | "
        f"Completion={mt.completion_tokens:,} | Total={mt.total_tokens:,}"
    )

    # 第二段：精确计数 vs 离线真值对照
    print("\n" + bar)
    print("【二、精确计数 vs 离线真值对照（分母=330 条原始评论）】")
    print(sub)
    print(
        f"{_rpad('痛点维度', 22)} {_rpad('严重度', 8)} {_lpad('精确命中数', 10)} "
        f"{_lpad('占330比例', 10)} {_lpad('真值条数', 10)} {_lpad('真值占比', 10)} {_lpad('同维度命中', 10)}"
    )
    for row in evaluation["pain_point_comparison"]:
        m_ratio = f"{row['mention_ratio']:.1%}"
        t_ratio = f"{row['truth_aspect_ratio']:.1%}"
        print(
            f"{_rpad(row['dimension'], 22)} {_rpad(row['severity'], 8)} "
            f"{_lpad(str(row['exact_mention_count']), 10)} {_lpad(m_ratio, 10)} "
            f"{_lpad(str(row['truth_aspect_count']), 10)} {_lpad(t_ratio, 10)} "
            f"{_lpad(str(row['matched_same_aspect_count']), 10)}"
        )
    truth_dist = evaluation["truth_distribution"]
    print(sub)
    print(
        "离线全量 aspect_hint 分布: "
        + ", ".join(f"{k}={v}" for k, v in truth_dist.items())
    )

    # 第三段：review_id 硬护栏审计结果
    print("\n" + bar)
    print("【三、review_id 硬护栏审计结果】")
    print(sub)
    print(f"模型原始引用去重总数 (total_cited):      {au.total_cited}")
    print(f"硬护栏放行真实编号数 (valid_count):      {au.valid_count}")
    print(f"拦截幻觉假编号 (hallucinated_ids):       {au.hallucinated_ids or '无'}")
    print(f"拦截跨 SKU 错引 (cross_sku_ids):         {au.cross_sku_ids or '无'}")
    print(f"原始引用通过率 (pass_rate):              {au.pass_rate:.2%}")
    print(
        f"清洗后最终输出证据溯源率:                "
        f"{evaluation['final_traceable_count']}/{evaluation['final_unique_evidence_count']} "
        f"({evaluation['final_traceable_rate']:.2%})"
    )
    if result.warnings:
        print(f"护栏告警记录:                            {result.warnings}")
    if trace_enabled:
        print(f"Langfuse Trace ID:                       {trace_id}")
        print(f"Langfuse URL:                            {trace_url or 'N/A'}")
    else:
        print("Langfuse:                                未启用或已降级（不影响主流程）")
    print(f"结果已保存至:                            {OUTPUT_PATH}")
    print(bar + "\n")


def save_benchmark_metrics(
    result: MapReduceAnalysisResult,
    evaluation: dict,
    *,
    model: str,
    safe_base_url: str,
    started_at: datetime,
    elapsed: float,
    tracer: _LangfuseTracer,
) -> None:
    """将完整实测指标、离线对照与结构化洞察落盘为 JSON。"""
    payload = {
        "benchmark": TRACE_NAME,
        "sku": TARGET_SKU,
        "model": model,
        "base_url": safe_base_url,
        "temperature": DEFAULT_TEMPERATURE,
        "prompt_version": PROMPT_VERSION,
        "started_at": started_at.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "elapsed_seconds": elapsed,
        "langfuse": {
            "enabled": tracer.enabled,
            "trace_id": tracer.trace_id,
            "trace_url": tracer.trace_url,
        },
        "map_reduce_stats": result.map_reduce_stats.model_dump(mode="json"),
        "metrics": result.metrics.model_dump(mode="json"),
        "citation_audit": result.citation_audit.model_dump(mode="json"),
        "evaluation_vs_truth": evaluation,
        "warnings": result.warnings,
        "insight": result.insight.model_dump(mode="json"),
    }
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT_PATH.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


# ---------------------------------------------------------------------------
# 4. 主函数：扁平 5 步编排
# ---------------------------------------------------------------------------


async def run_benchmark() -> None:
    """运行单品 330 条评论 Map-Reduce 防爆实测。"""
    _configure_logging()
    started_at = datetime.now(timezone.utc)
    t_total = time.perf_counter()

    # 步骤 1：只读加载 SKU-A 基准 110 条评论，并在内存中确定性扩展至 330 条（不写库）
    product_info, base_reviews, base_truth, db_all_ids = await load_base_sku_from_db(TARGET_SKU)
    payload_330, truth_by_id = expand_reviews_to_330(product_info, base_reviews, base_truth)
    all_known_ids = db_all_ids | {r.review_id for r in payload_330.reviews}
    logger.info("已构造 %s 共 %d 条内存评论（不写库）。", TARGET_SKU, len(payload_330.reviews))

    # 步骤 2：初始化 DeepSeek-V3.2 客户端与 Langfuse 根 Trace
    base_client, model, safe_base_url = _create_llm_client()
    client = base_client.with_options(timeout=HTTP_TIMEOUT_SECONDS, max_retries=1)
    tracer = _LangfuseTracer(explicit_parent=True)

    try:
        # 步骤 3：在根 Trace 下执行 Map-Reduce（降噪 -> 并发分批 Map -> 去重 Reduce -> 硬护栏）
        with tracer.start_trace(
            TRACE_NAME,
            input_data={"sku": TARGET_SKU, "total_reviews": len(payload_330.reviews), "batch_size": BATCH_SIZE, "max_batch_concurrency": MAX_BATCH_CONCURRENCY},
            metadata={"model": model, "base_url": safe_base_url, "temperature": DEFAULT_TEMPERATURE, "prompt_version": PROMPT_VERSION},
            tags=["map-reduce", "guardrail", "day11", "benchmark"],
        ) as root_span:
            result = await analyze_competitor_map_reduce(
                payload_330, client=client, model=model, temperature=DEFAULT_TEMPERATURE,
                batch_size=BATCH_SIZE, max_batch_concurrency=MAX_BATCH_CONCURRENCY,
                enable_noise_filter=True, all_db_review_ids=all_known_ids,
                tracer=_BoundTracer(tracer, tracer.root_trace_context),
            )
            elapsed = round(time.perf_counter() - t_total, 3)

            # 步骤 4：对照离线真值 aspect_hint 验算，并回写根 Trace 汇总指标
            evaluation = evaluate_against_truth(result, payload_330, truth_by_id)
            root_span.update(
                output={"peak_token_reduction_pct": result.map_reduce_stats.peak_token_reduction_pct, "citation_pass_rate": result.citation_audit.pass_rate, "final_traceable_rate": evaluation["final_traceable_rate"], "total_tokens": result.metrics.total_tokens},
                metadata={"elapsed_seconds": elapsed, "filtered_noise_count": result.map_reduce_stats.filtered_noise_count, "batch_count": result.map_reduce_stats.batch_count},
            )
    finally:
        await client.close()
        if base_client is not client:
            await base_client.close()
        tracer.flush_and_shutdown()
        await dispose_engine()

    # 步骤 5：落盘 JSON 并打印三段实测报告
    save_benchmark_metrics(result, evaluation, model=model, safe_base_url=safe_base_url, started_at=started_at, elapsed=elapsed, tracer=tracer)
    print_benchmark_report(result, evaluation, model=model, elapsed_seconds=elapsed, trace_enabled=tracer.enabled, trace_id=tracer.trace_id, trace_url=tracer.trace_url)


if __name__ == "__main__":
    asyncio.run(run_benchmark())
