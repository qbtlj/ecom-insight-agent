"""单竞品海量评论的 Map-Reduce 分批压缩与 review_id 确定性防幻觉护栏。

整体 5 步流程（见底部主入口 `analyze_competitor_map_reduce`）：
1. 前置估算与降噪：估算全量 Prompt Token，并过滤极短无维度词的 4-5 星纯水评。
2. 自适应路由：原始评论数 <= 阈值（默认 60）走直通模式，> 阈值走 Map-Reduce。
3. 执行分析：直通调用单次分析，或并发分批 Map 提取 + Python 确定性合并 + 可选 Reduce 润色。
4. 确定性硬护栏：剔除幻觉编号与跨 SKU 错引，重算精确命中数与占比。
5. 异常兜底：若全部证据被洗空，记录告警并按开关重试一次。
"""

from __future__ import annotations

import asyncio
import logging
import math
import re
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, TypeVar

from openai import AsyncOpenAI
from pydantic import BaseModel, Field, ValidationError, field_validator

from app.core.config import get_fast_task_extra_body
from app.pipelines.serial_baseline import (
    DEFAULT_TEMPERATURE,
    _analyze_single_competitor,
    _call_chat_completion,
    _extract_json_object,
    _LangfuseTracer,
)
from app.prompts.analysis import (
    PROMPT_VERSION,
    build_map_batch_messages,
    build_reduce_insight_messages,
    build_single_competitor_messages,
)
from app.schemas.insight import (
    CitationAudit,
    CompetitorInsight,
    MapReduceStats,
    PainPointItem,
    ProductReviewsPayload,
    ReviewRecord,
    StepMetrics,
)

logger = logging.getLogger(__name__)

# ===========================================================================
# 1. 常量与降噪/归一化规则表
# ===========================================================================

DEFAULT_MAP_REDUCE_THRESHOLD = 60
DEFAULT_BATCH_SIZE = 30
DEFAULT_MAX_BATCH_CONCURRENCY = 4

# 降噪长度上限：仅作用于 4-5 星且不含具体维度词的极短水评
DEFAULT_ZH_NOISE_MAX_CHARS = 25
DEFAULT_ZH_COMBINED_MAX_CHARS = 32
DEFAULT_EN_NOISE_MAX_WORDS = 12
DEFAULT_EN_COMBINED_MAX_WORDS = 16

T = TypeVar("T")
ModelT = TypeVar("ModelT", bound=BaseModel)

_SEVERITY_RANK: dict[str, int] = {"low": 1, "medium": 2, "high": 3}

# 常见维度同义词映射表，确保跨批次按统一维度归并
_DIMENSION_ALIASES: dict[str, str] = {
    "battery_life": "battery",
    "power": "battery",
    "charging": "battery",
    "charging_case_battery": "battery",
    "续航": "battery",
    "电池": "battery",
    "fit": "comfort",
    "wearing_comfort": "comfort",
    "ergonomics": "comfort",
    "ear_pain": "comfort",
    "佩戴": "comfort",
    "舒适度": "comfort",
    "bluetooth": "connectivity",
    "connection": "connectivity",
    "latency": "connectivity",
    "pairing": "connectivity",
    "multipoint": "connectivity",
    "蓝牙": "connectivity",
    "连接": "connectivity",
    "customer_service": "after_sales",
    "support": "after_sales",
    "warranty": "after_sales",
    "return": "after_sales",
    "refund": "after_sales",
    "售后": "after_sales",
    "客服": "after_sales",
    "logistics": "logistics_packaging",
    "shipping": "logistics_packaging",
    "delivery": "logistics_packaging",
    "packaging": "logistics_packaging",
    "物流": "logistics_packaging",
    "包装": "logistics_packaging",
    "call": "call_quality",
    "calls": "call_quality",
    "mic": "call_quality",
    "microphone": "call_quality",
    "voice_quality": "call_quality",
    "通话": "call_quality",
    "麦克风": "call_quality",
    "build": "build_quality",
    "quality": "build_quality",
    "durability": "build_quality",
    "case_quality": "build_quality",
    "hinge": "build_quality",
    "做工": "build_quality",
    "质感": "build_quality",
    "anc": "anc_noise",
    "noise_cancellation": "anc_noise",
    "noise_cancelling": "anc_noise",
    "static_noise": "anc_noise",
    "hiss": "anc_noise",
    "降噪": "anc_noise",
    "底噪": "anc_noise",
}

_CJK_RE = re.compile(r"[\u4e00-\u9fff\u3000-\u303f\uff00-\uffef]")
_NON_WORD_RE = re.compile(r"[\s\W_]+", re.UNICODE)
_EN_WORD_RE = re.compile(r"[A-Za-z0-9]+(?:'[A-Za-z]+)?")

_ZH_DIMENSION_KEYWORDS_RE = re.compile(
    r"续航|电池|充电|掉电|电量|降噪|底噪|电流|通透|隔音|"
    r"佩戴|耳塞|耳帽|耳道|耳廓|胀痛|硌耳|压耳|贴合|轻巧|轻便|"
    r"蓝牙|断连|延迟|卡顿|同步|配对|信号|"
    r"售后|客服|退货|退款|换货|质保|保修|维权|"
    r"物流|快递|清关|包装|外盒|盒子|压扁|压损|破损|气泡|泡泡纸|"
    r"通话|麦克风|收音|风噪|开会|语音|"
    r"做工|塑料|转轴|盖子|磁吸|划痕|毛刺|接缝|质感|"
    r"颜值|外观|磨砂|配色|音质|低音|低频|人声|三频|声场"
)
_EN_DIMENSION_KEYWORDS_RE = re.compile(
    r"\b("
    r"battery|batteries|charge|charging|charger|drain|runtime|hours?|"
    r"anc|noise|hiss|hissing|static|buzz|cancel(?:lation|ling|ing)?|transparency|isolation|"
    r"comfort|comfortable|fit|fitting|ear(?:s|bud|tip|canal)?|tips?|hurt|pain|sore|bulky|lightweight|featherlight|"
    r"bluetooth|connect(?:ion|ivity)?|disconnect|drop(?:out)?s?|stutter|lag|sync|pair(?:ing)?|multipoint|latency|"
    r"support|warranty|return(?:s)?|refund|seller|service|replacement|"
    r"shipping|delivery|package|packaging|parcel|box|crush(?:ed)?|dent(?:ed)?|customs|bubble|"
    r"call(?:s)?|mic|microphone|voice|wind|zoom|teams|muffled|"
    r"build|plastic|hinge|lid|magnet(?:s)?|scratch(?:es|ed)?|scuff|flimsy|sturdy|seam|"
    r"design|matte|finish|stylish|bass|vocal(?:s)?|treble|soundstage|audio"
    r")\b",
    re.IGNORECASE,
)


# ===========================================================================
# 2. 数据模型与可注入回调类型
# ===========================================================================


class BatchPainPoint(BaseModel):
    """Map 阶段单批次提取出的单个痛点条目。"""

    dimension: str = Field(..., min_length=1, description="痛点维度标识")
    summary: str = Field(..., min_length=1, description="本批该维度的痛点摘要（中文）")
    severity: Literal["high", "medium", "low"] = Field(
        default="medium", description="严重度：high / medium / low"
    )
    evidence_review_ids: list[str] = Field(
        default_factory=list, description="本批中提及该痛点的全部原始 review_id"
    )

    @field_validator("severity", mode="before")
    @classmethod
    def _normalize_severity(cls, value: object) -> object:
        return value.strip().lower() if isinstance(value, str) else value

    @field_validator("evidence_review_ids", mode="before")
    @classmethod
    def _clean_evidence_ids(cls, value: object) -> object:
        return _dedup_preserve_order(value) if isinstance(value, list) else value


class BatchAnalysisResult(BaseModel):
    """Map 阶段单批次的完整结构化输出。"""

    batch_index: int = Field(..., ge=1, description="批次序号（从 1 开始）")
    pain_points: list[BatchPainPoint] = Field(default_factory=list)
    strengths: list[str] = Field(default_factory=list)
    batch_summary: str = Field(default="", description="一句话批次口碑概览")


class ReducePolishOutput(BaseModel):
    """Reduce 阶段 LLM 归纳润色的输出结构（不覆盖 Python 精确 ID 列表）。"""

    sentiment_summary: str = Field(..., min_length=1)
    pain_point_summaries: dict[str, str] = Field(default_factory=dict)
    top_strengths: list[str] = Field(default_factory=list)


class MapReduceAnalysisResult(BaseModel):
    """`analyze_competitor_map_reduce` 的完整返回容器。"""

    insight: CompetitorInsight
    metrics: StepMetrics
    citation_audit: CitationAudit
    map_reduce_stats: MapReduceStats
    warnings: list[str] = Field(default_factory=list)


# 可注入的异步回调类型（生产默认走内置 LLM 实现，单元测试可传入 Mock 函数）
# - BatchAnalyzer:  (payload, batch_reviews, batch_index, batch_count) -> (BatchAnalysisResult/dict, StepMetrics/dict)
# - DirectAnalyzer: (payload) -> (CompetitorInsight/dict, StepMetrics/dict)（评论数 <= 阈值时的直通分析）
# - InsightReducer: (payload, merged, strengths, summaries, total) -> (ReducePolishOutput/dict, StepMetrics/dict)
BatchAnalyzer = Callable[..., Awaitable[tuple[Any, Any]]]
DirectAnalyzer = Callable[..., Awaitable[tuple[Any, Any]]]
InsightReducer = Callable[..., Awaitable[tuple[Any, Any]]]


@dataclass
class _TokenUsage:
    """内部 Token 累计器，用于把杂乱的 Token 加法移出主流程。"""

    prompt: int = 0
    completion: int = 0
    total: int = 0

    def add(self, step_metrics: StepMetrics) -> None:
        self.prompt += step_metrics.prompt_tokens
        self.completion += step_metrics.completion_tokens
        self.total += step_metrics.total_tokens


# ===========================================================================
# 3. 轻量工具函数：Token 估算、维度归一化、前置降噪、分批切分
# ===========================================================================


def estimate_tokens(text: str) -> int:
    """轻量级中英文 Token 估算（中文约 0.8 token/字，其余约 0.25 token/字符）。"""
    if not text:
        return 0
    cjk_count = len(_CJK_RE.findall(text))
    other_count = len(text) - cjk_count
    return math.ceil(cjk_count * 0.8 + other_count / 4.0)


def estimate_messages_tokens(messages: Sequence[dict[str, str]]) -> int:
    """估算整组 chat messages 的总 Prompt Token 数。"""
    return 4 + sum(6 + estimate_tokens(str(m.get("content", ""))) for m in messages)


def normalize_dimension(dimension: str) -> str:
    """将痛点维度字符串归一化为标准 snake_case 标识，便于跨批次合并。"""
    raw = dimension.strip().lower()
    if raw in _DIMENSION_ALIASES:
        return _DIMENSION_ALIASES[raw]
    slug = re.sub(r"[\s\-/]+", "_", raw)
    slug = re.sub(r"[^a-z0-9_\u4e00-\u9fff]+", "", slug).strip("_")
    return _DIMENSION_ALIASES.get(slug, slug) if slug else "other"


def constrain_dimension(
    dimension: str,
    allowed_dimensions: dict[str, str] | None = None,
) -> str:
    """归一化维度 key；存在前置规划维度表时执行严格闭合校验，表外维度统一归入 `other`。"""
    normalized = normalize_dimension(dimension)
    if not allowed_dimensions:
        return normalized
    allowed_keys = {normalize_dimension(k) for k in allowed_dimensions}
    return normalized if normalized in allowed_keys else "other"


def _constrain_insight_dimensions(
    insight: CompetitorInsight,
    allowed_dimensions: dict[str, str] | None,
) -> CompetitorInsight:
    """直通模式下的维度闭合硬护栏：将表外维度归入 `other` 并合并去重证据 ID。"""
    if not allowed_dimensions or not insight.top_pain_points:
        return insight
    grouped: dict[str, dict[str, Any]] = {}
    for pp in insight.top_pain_points:
        dim = constrain_dimension(pp.dimension, allowed_dimensions)
        bucket = grouped.setdefault(
            dim,
            {
                "dimension": dim,
                "summaries": [],
                "severity": pp.severity,
                "mention_estimate": 0,
                "evidence_review_ids": [],
            },
        )
        if pp.summary.strip():
            bucket["summaries"].append(pp.summary.strip())
        if _SEVERITY_RANK[pp.severity] > _SEVERITY_RANK[bucket["severity"]]:
            bucket["severity"] = pp.severity
        bucket["mention_estimate"] += pp.mention_estimate
        bucket["evidence_review_ids"].extend(pp.evidence_review_ids)

    constrained: list[PainPointItem] = []
    for dim, bucket in grouped.items():
        ids = _dedup_preserve_order(bucket["evidence_review_ids"])
        constrained.append(
            PainPointItem(
                dimension=dim,
                summary="；".join(_dedup_preserve_order(bucket["summaries"])) or f"{dim} 维度存在负面反馈",
                severity=bucket["severity"],
                mention_estimate=max(bucket["mention_estimate"], len(ids)),
                evidence_review_ids=ids,
            )
        )
    return insight.model_copy(update={"top_pain_points": constrained})


def _dedup_preserve_order(items: Iterable[Any]) -> list[str]:
    """删除空和重复的"""
    seen: set[str] = set()
    result: list[str] = []
    for item in items:
        text = str(item).strip()
        if text and text not in seen:
            seen.add(text)
            result.append(text)
    return result


def _is_short_noise_praise(rev: ReviewRecord) -> bool:
    """是否是4–5 星 + 不含任何具体维度关键词（如续航/蓝牙/佩戴/battery/anc 等）+ 长度极短 的纯水评（如“不错”“Great earbuds!”）"""
    if rev.rating <= 3:
        return False

    title = (rev.title or "").strip()
    content = rev.content.strip()
    combined = f"{title} {content}".strip()

    # 只要提到任何具体产品/服务维度词，就保留
    if _ZH_DIMENSION_KEYWORDS_RE.search(combined) or _EN_DIMENSION_KEYWORDS_RE.search(combined):
        return False

    lang = rev.language.strip().lower()
    is_zh = lang.startswith("zh") or len(_CJK_RE.findall(content)) > len(_EN_WORD_RE.findall(content))
    if is_zh:
        return (
            len(_NON_WORD_RE.sub("", content)) <= DEFAULT_ZH_NOISE_MAX_CHARS
            and len(_NON_WORD_RE.sub("", combined)) <= DEFAULT_ZH_COMBINED_MAX_CHARS 
        )
    return (
        len(_EN_WORD_RE.findall(content)) <= DEFAULT_EN_NOISE_MAX_WORDS 
        and len(_EN_WORD_RE.findall(combined)) <= DEFAULT_EN_COMBINED_MAX_WORDS 
    )


def filter_noise_reviews(
    reviews: Sequence[ReviewRecord],
) -> tuple[list[ReviewRecord], list[ReviewRecord]]:
    """前置轻量降噪：过滤极短且无具体维度词的 4-5 星纯水评，返回 `(保留, 过滤)`。"""
    kept: list[ReviewRecord] = []
    filtered: list[ReviewRecord] = []
    for rev in reviews:
        (filtered if _is_short_noise_praise(rev) else kept).append(rev)
    return kept, filtered


def chunk_reviews(reviews: Sequence[T], batch_size: int = DEFAULT_BATCH_SIZE) -> list[list[T]]:
    """按固定 batch_size 稳定切分评论序列，保持原始顺序不变。"""
    if batch_size < 1:
        raise ValueError(f"batch_size 必须 >= 1，当前为 {batch_size}")
    return [list(reviews[i : i + batch_size]) for i in range(0, len(reviews), batch_size)]


# ===========================================================================
# 4. 确定性 review_id 防幻觉硬护栏
# ===========================================================================


def validate_and_sanitize_citations(
    insight: CompetitorInsight,
    valid_sku_review_ids: Iterable[str],
    all_db_review_ids: Iterable[str] | None = None,
    *,
    denominator: int | None = None,
) -> tuple[CompetitorInsight, CitationAudit]:
    """确定性 review_id 硬护栏：剔除非法编号并重算精确命中数与占比。

    - 不原地修改传入的 `insight`，返回清洗后的副本。
    - `CitationAudit` 按 SKU 内去重编号统计，严格满足：
      `total_cited == valid_count + len(hallucinated_ids) + len(cross_sku_ids)`。
    """
    valid_sku_set = {str(r).strip() for r in valid_sku_review_ids if str(r).strip()}
    all_db_set = (
        {str(r).strip() for r in all_db_review_ids if str(r).strip()} | valid_sku_set
        if all_db_review_ids is not None
        else set(valid_sku_set)
    )
    denom = insight.total_reviews if denominator is None else denominator

    valid_seen: set[str] = set()
    hallucinated_seen: set[str] = set()
    cross_sku_seen: set[str] = set()
    sanitized_points: list[PainPointItem] = []

    for pp in insight.top_pain_points:
        clean_ids: list[str] = []
        for rid in _dedup_preserve_order(pp.evidence_review_ids):
            if rid in valid_sku_set:
                clean_ids.append(rid)
                valid_seen.add(rid)
            elif rid in all_db_set:
                cross_sku_seen.add(rid)
            else:
                hallucinated_seen.add(rid)

        exact_count = len(clean_ids)
        ratio = round(min(exact_count / denom, 1.0), 4) if denom > 0 else 0.0
        sanitized_points.append(
            pp.model_copy(
                update={
                    "evidence_review_ids": clean_ids,
                    "exact_mention_count": exact_count,
                    "mention_ratio": ratio,
                }
            )
        )

    hallucinated_ids = sorted(hallucinated_seen)
    cross_sku_ids = sorted(cross_sku_seen)
    valid_count = len(valid_seen)
    total_cited = valid_count + len(hallucinated_ids) + len(cross_sku_ids)
    pass_rate = round(valid_count / total_cited, 4) if total_cited > 0 else 1.0

    audit = CitationAudit(
        total_cited=total_cited,
        valid_count=valid_count,
        hallucinated_ids=hallucinated_ids,
        cross_sku_ids=cross_sku_ids,
        pass_rate=pass_rate,
    )
    return insight.model_copy(update={"top_pain_points": sanitized_points}), audit


# ===========================================================================
# 5. LLM 调用、JSON 解析重试与 Map/Reduce 内部辅助（隔离计时与埋点杂活）
# ===========================================================================


def _coerce_model(item: Any, model_cls: type[ModelT]) -> ModelT:
    return item if isinstance(item, model_cls) else model_cls.model_validate(item)


def _compute_reduction_pct(full_est: int, peak_est: int) -> float:
    return round((full_est - peak_est) / full_est, 4) if full_est > 0 else 0.0


def _validate_run_params(
    map_reduce_threshold: int, batch_size: int, max_batch_concurrency: int
) -> None:
    if map_reduce_threshold < 0:
        raise ValueError(f"map_reduce_threshold 必须 >= 0，当前为 {map_reduce_threshold}")
    if batch_size < 1:
        raise ValueError(f"batch_size 必须 >= 1，当前为 {batch_size}")
    if max_batch_concurrency < 1:
        raise ValueError(
            f"max_batch_concurrency 必须 >= 1，当前为 {max_batch_concurrency}"
        )


def _resolve_llm_reduce_flag(
    use_llm_reduce: bool | None,
    reducer: InsightReducer | None,
    client: AsyncOpenAI | None,
    batch_analyzer: BatchAnalyzer | None,
) -> bool:
    """决定 Reduce 阶段是否开 LLM 润色。未显式指定 use_llm_reduce 时：有自定义 reducer 或走真实 LLM 则开启，纯 Mock Map 则关闭。"""
    if use_llm_reduce is not None:
        return use_llm_reduce
    return reducer is not None or (client is not None and batch_analyzer is None)


async def _invoke_json_model(
    client: AsyncOpenAI,
    *,
    model: str,
    step_name: str,
    messages: list[dict[str, str]],
    response_model: type[ModelT],
    temperature: float,
    tracer: Any,
    trace_input: dict[str, Any],
    trace_metadata: dict[str, Any],
    defaults: dict[str, Any] | None = None,
) -> tuple[ModelT, StepMetrics]:
    """通用 JSON 结构化 LLM 调用：统一封装计时、Langfuse 埋点与 1 次校验失败自修复重试。"""
    usage = _TokenUsage()
    attempts = 0
    parsed: ModelT | None = None
    last_error: Exception | None = None

    t0 = time.perf_counter()
    with tracer.start_observation(
        step_name,
        as_type="generation",
        input_data=trace_input,
        model=model,
        model_parameters={"temperature": temperature},
        metadata={**trace_metadata, "prompt_version": PROMPT_VERSION},
    ) as gen:
        # Map/Reduce 痛点提取与归类属于快任务，按配置透传关闭思考参数
        fast_extra_body = get_fast_task_extra_body(model=model)
        call_messages = list(messages)
        for attempt in range(1, 3):
            attempts = attempt
            raw_text, pt, ct, tt = await _call_chat_completion(
                client,
                model=model,
                messages=call_messages,
                temperature=temperature,
                expect_json=True,
                extra_body=fast_extra_body,
            )
            usage.prompt += pt
            usage.completion += ct
            usage.total += tt
            try:
                data = _extract_json_object(raw_text)
                for key, val in (defaults or {}).items():
                    data.setdefault(key, val)
                parsed = response_model.model_validate(data)
                break
            except (ValueError, ValidationError) as exc:
                last_error = exc
                logger.warning("%s 第 %d 次 JSON 解析/校验失败: %s", step_name, attempt, exc)
                if attempt == 1:
                    call_messages = [
                        *messages,
                        {"role": "assistant", "content": raw_text},
                        {
                            "role": "user",
                            "content": (
                                f"上一次输出未能通过 JSON 校验，错误信息如下：\n{exc}\n"
                                "请仅输出修正后的严格 JSON 对象，不要包含任何解释或代码块。"
                            ),
                        },
                    ]

        duration = round(time.perf_counter() - t0, 3)
        usage_dict = {
            "input": usage.prompt,
            "output": usage.completion,
            "total": usage.total,
        }
        if parsed is None:
            gen.update(
                level="ERROR",
                status_message=str(last_error),
                usage_details=usage_dict,
                metadata={"attempts": attempts, "duration_seconds": duration},
            )
            raise RuntimeError(
                f"{step_name} 在 {attempts} 次尝试后仍无法解析为 {response_model.__name__}: {last_error}"
            )
        gen.update(
            output=parsed.model_dump(mode="json"),
            usage_details=usage_dict,
            metadata={"attempts": attempts, "duration_seconds": duration},
        )

    return parsed, StepMetrics(
        step=step_name,
        duration_seconds=duration,
        prompt_tokens=usage.prompt,
        completion_tokens=usage.completion,
        total_tokens=usage.total,
        model=model,
        attempts=attempts,
    )


def _merge_batch_results(
    batch_results: Sequence[BatchAnalysisResult],
    allowed_dimensions: dict[str, str] | None = None,
) -> tuple[list[dict[str, Any]], list[str], list[str]]:
    """Reduce 阶段之一：由 Python 确定性合并各批次痛点、优势与摘要（支持维度闭合硬护栏）。"""
    grouped: dict[str, dict[str, Any]] = {}
    all_strengths: list[str] = []
    all_summaries: list[str] = []

    for batch in sorted(batch_results, key=lambda b: b.batch_index):
        all_strengths.extend(batch.strengths)
        if batch.batch_summary.strip():
            all_summaries.append(batch.batch_summary.strip())

        for pp in batch.pain_points:
            dim = constrain_dimension(pp.dimension, allowed_dimensions)
            bucket = grouped.setdefault(
                dim,
                {
                    "dimension": dim,
                    "summaries": [],
                    "severity": pp.severity,
                    "evidence_review_ids": [],
                },
            )
            if pp.summary.strip():
                bucket["summaries"].append(pp.summary.strip())
            if _SEVERITY_RANK[pp.severity] > _SEVERITY_RANK[bucket["severity"]]:
                bucket["severity"] = pp.severity
            bucket["evidence_review_ids"].extend(pp.evidence_review_ids)

    merged: list[dict[str, Any]] = []
    for dim, bucket in grouped.items():
        dedup_ids = _dedup_preserve_order(bucket["evidence_review_ids"])
        # raw_mention_count 为跨批次去重后的原始提及数，后续经硬护栏重算精确值
        merged.append(
            {
                "dimension": dim,
                "severity": bucket["severity"],
                "summaries": _dedup_preserve_order(bucket["summaries"]),
                "evidence_review_ids": dedup_ids,
                "raw_mention_count": len(dedup_ids),
            }
        )
    # 按提及数降序、严重度降序、维度名升序稳定排序
    merged.sort(
        key=lambda x: (-x["raw_mention_count"], -_SEVERITY_RANK[x["severity"]], x["dimension"])
    )
    return merged, _dedup_preserve_order(all_strengths), _dedup_preserve_order(all_summaries)


def _build_deterministic_sentiment_summary(
    payload: ProductReviewsPayload,
    batch_summaries: Sequence[str],
    filtered_noise_count: int,  # 极短且无具体维度词的 4-5 星纯水评的数量
) -> str:
    """无 LLM Reduce 时，基于星级分布与批次概览生成确定性中文情感总结。"""
    rc = Counter(r.rating for r in payload.reviews)
    header = (
        f"共 {len(payload.reviews)} 条评论（1-2★ {rc[1] + rc[2]} 条、"
        f"3★ {rc[3]} 条、4-5★ {rc[4] + rc[5]} 条；前置降噪过滤纯水评 {filtered_noise_count} 条）。"
    )
    return f"{header} {' '.join(batch_summaries[:3])}" if batch_summaries else header


def _build_candidate_insight(
    payload: ProductReviewsPayload,
    merged: Sequence[dict[str, Any]],
    strengths: Sequence[str],
    batch_summaries: Sequence[str],
    filtered_noise_count: int,
    polish: ReducePolishOutput | None = None,
) -> CompetitorInsight:
    """Reduce 阶段之一： 将 Python 精确合并结果与可选 Reduce 润色文本组装为 CompetitorInsight。"""
    total_reviews = len(payload.reviews)  # 一开始从数据库查出来的该 SKU 总评论数
    polished_map = polish.pain_point_summaries if polish is not None else {}

    pain_points: list[PainPointItem] = []
    for item in merged:
        dim = item["dimension"]
        ids = list(item["evidence_review_ids"])
        summary = (polished_map.get(dim) or "").strip() or (
            "；".join(item["summaries"][:3]) or f"{dim} 维度存在负面反馈"
        )
        ratio = round(min(len(ids) / total_reviews, 1.0), 4) if total_reviews > 0 else 0.0
        pain_points.append(
            PainPointItem(
                dimension=dim,
                summary=summary,
                severity=item["severity"],
                mention_estimate=len(ids),
                exact_mention_count=len(ids),
                mention_ratio=ratio,
                evidence_review_ids=ids,
            )
        )

    sentiment = (
        polish.sentiment_summary.strip()
        if polish and polish.sentiment_summary.strip()
        else _build_deterministic_sentiment_summary(payload, batch_summaries, filtered_noise_count)
    )
    top_strengths = (
        _dedup_preserve_order(polish.top_strengths)
        if polish and polish.top_strengths
        else list(strengths[:4])
    )
    return CompetitorInsight(
        sku=payload.sku,
        product_name=payload.product_name,
        category=payload.category,
        platform=payload.platform,
        price=payload.price,
        total_reviews=total_reviews,
        sentiment_summary=sentiment,
        top_pain_points=pain_points,
        top_strengths=top_strengths,
    )


@dataclass
class _RunContext:
    """单次执行的内部上下文，避免在辅助函数之间反复透传十几个参数。"""

    payload: ProductReviewsPayload
    kept_reviews: list[ReviewRecord]
    filtered_noise_count: int
    full_prompt_est: int
    use_map_reduce: bool
    enable_llm_reduce: bool
    client: AsyncOpenAI | None = None
    model: str | None = None
    temperature: float = DEFAULT_TEMPERATURE
    batch_size: int = DEFAULT_BATCH_SIZE
    max_batch_concurrency: int = DEFAULT_MAX_BATCH_CONCURRENCY
    all_db_review_ids: Iterable[str] | None = None
    tracer: Any = None
    batch_analyzer: BatchAnalyzer | None = None
    direct_analyzer: DirectAnalyzer | None = None
    reducer: InsightReducer | None = None
    dimensions: dict[str, str] | None = None
    t_start: float = field(default_factory=time.perf_counter)
    usage: _TokenUsage = field(default_factory=_TokenUsage)
    warnings: list[str] = field(default_factory=list)
    valid_sku_ids: set[str] = field(init=False)

    def __post_init__(self) -> None:
        self.valid_sku_ids = {r.review_id for r in self.payload.reviews}
        if self.tracer is None:
            self.tracer = _LangfuseTracer(enabled=False, explicit_parent=True)

    @property
    def total_reviews(self) -> int:
        return len(self.payload.reviews)


async def _run_direct_pass(ctx: _RunContext) -> tuple[CompetitorInsight, MapReduceStats]:
    """直通分支：原始评论数 <= 阈值时直接单次分析，不拆分 Map-Reduce。"""
    direct_payload = ctx.payload.model_copy(update={"reviews": ctx.kept_reviews})
    direct_est = estimate_messages_tokens(
        build_single_competitor_messages(direct_payload, dimensions=ctx.dimensions)
    )

    if ctx.direct_analyzer is not None:
        raw_ins, raw_met = await ctx.direct_analyzer(direct_payload)
        candidate = _coerce_model(raw_ins, CompetitorInsight)
        step_m = _coerce_model(raw_met, StepMetrics)
    else:
        if ctx.client is None or not ctx.model:
            raise RuntimeError(
                "直通模式需要提供 AsyncOpenAI `client` 与 `model`（或注入 `direct_analyzer`）。"
            )
        candidate, step_m = await _analyze_single_competitor(
            ctx.client,
            model=ctx.model,
            payload=direct_payload,
            temperature=ctx.temperature,
            tracer=ctx.tracer,
            dimensions=ctx.dimensions,
        )

    # 无论过滤了多少水评，total_reviews 始终保持原始总评论数；按前置维度表收口表外维度
    candidate = candidate.model_copy(update={"total_reviews": ctx.total_reviews})
    candidate = _constrain_insight_dimensions(candidate, ctx.dimensions)
    ctx.usage.add(step_m)
    stats = MapReduceStats(
        used_map_reduce=False,
        total_reviews=ctx.total_reviews,
        filtered_noise_count=ctx.filtered_noise_count,
        batch_count=1,
        batch_size=ctx.batch_size,
        max_single_prompt_tokens_est=direct_est,
        full_prompt_tokens_est=ctx.full_prompt_est,
        peak_token_reduction_pct=_compute_reduction_pct(ctx.full_prompt_est, direct_est),
    )
    return candidate, stats


async def _execute_single_batch(
    ctx: _RunContext,
    batch_reviews: list[ReviewRecord],
    batch_index: int,
    batch_count: int,
    messages: list[dict[str, str]],
    semaphore: asyncio.Semaphore,
) -> tuple[BatchAnalysisResult, StepMetrics]:
    """在信号量控制下执行单个 Map 批次提取（支持自定义 Mock 或默认 LLM）。"""
    sku = ctx.payload.sku
    async with semaphore:
        if ctx.batch_analyzer is not None:
            with ctx.tracer.start_observation(
                f"map_{sku}_b{batch_index}",
                as_type="generation",
                input_data={
                    "sku": sku,
                    "batch_index": batch_index,
                    "batch_count": batch_count,
                    "review_count": len(batch_reviews),
                },
                model=ctx.model or "custom-batch-analyzer",
                model_parameters={"temperature": ctx.temperature},
                metadata={"stage": "map", "mocked": True},
            ) as gen:
                raw_res, raw_met = await ctx.batch_analyzer(
                    ctx.payload, batch_reviews, batch_index, batch_count
                )
                res_obj = _coerce_model(raw_res, BatchAnalysisResult)
                met_obj = _coerce_model(raw_met, StepMetrics)
                gen.update(
                    output=res_obj.model_dump(mode="json"),
                    usage_details={
                        "input": met_obj.prompt_tokens,
                        "output": met_obj.completion_tokens,
                        "total": met_obj.total_tokens,
                    },
                )
                return res_obj, met_obj

        if ctx.client is None or not ctx.model:
            raise RuntimeError(
                "Map-Reduce 模式需要提供 AsyncOpenAI `client` 与 `model`（或注入 `batch_analyzer`）。"
            )
        return await _invoke_json_model(
            ctx.client,
            model=ctx.model,
            step_name=f"map_{sku}_b{batch_index}",
            messages=messages,
            response_model=BatchAnalysisResult,
            temperature=ctx.temperature,
            tracer=ctx.tracer,
            trace_input={
                "sku": sku,
                "batch_index": batch_index,
                "batch_count": batch_count,
                "review_count": len(batch_reviews),
            },
            trace_metadata={
                "sku": sku,
                "stage": "map",
                "batch_index": batch_index,
                "batch_count": batch_count,
            },
            defaults={"batch_index": batch_index},
        )


async def _run_reduce_polish(
    ctx: _RunContext,
    merged: list[dict[str, Any]],
    strengths: list[str],
    batch_summaries: list[str],
    prompt_estimates: list[int],
) -> ReducePolishOutput:
    """可选 Reduce 润色阶段：在 Python 去重计数后调用 LLM 整合各批次摘要（不改 review_id）。"""
    reduce_messages = build_reduce_insight_messages(
        ctx.payload, merged, strengths, batch_summaries, ctx.total_reviews
    )
    prompt_estimates.append(estimate_messages_tokens(reduce_messages))

    if ctx.reducer is not None:
        raw_pol, raw_met = await ctx.reducer(
            ctx.payload, merged, strengths, batch_summaries, ctx.total_reviews
        )
        polish = _coerce_model(raw_pol, ReducePolishOutput)
        rmet = _coerce_model(raw_met, StepMetrics)
    else:
        if ctx.client is None or not ctx.model:
            raise RuntimeError(
                "启用 use_llm_reduce 时需要提供 AsyncOpenAI `client` 与 `model`（或注入 `reducer`）。"
            )
        polish, rmet = await _invoke_json_model(
            ctx.client,
            model=ctx.model,
            step_name=f"reduce_{ctx.payload.sku}",
            messages=reduce_messages,
            response_model=ReducePolishOutput,
            temperature=ctx.temperature,
            tracer=ctx.tracer,
            trace_input={
                "sku": ctx.payload.sku,
                "total_reviews": ctx.total_reviews,
                "dimension_count": len(merged),
            },
            trace_metadata={"sku": ctx.payload.sku, "stage": "reduce"},
        )
    ctx.usage.add(rmet)
    return polish


async def _run_map_reduce_pass(ctx: _RunContext) -> tuple[CompetitorInsight, MapReduceStats]:
    """Map-Reduce 分支：分批并发 Map 提取 -> Python 去重归并 -> 可选 Reduce 润色。"""
    batches = chunk_reviews(ctx.kept_reviews, batch_size=ctx.batch_size)
    batch_count = len(batches)
    batch_messages = [
        build_map_batch_messages(ctx.payload, batch, idx, batch_count, dimensions=ctx.dimensions)
        for idx, batch in enumerate(batches, start=1)
    ]
    prompt_estimates = [estimate_messages_tokens(msgs) for msgs in batch_messages]

    # Map：受 Semaphore 限流并发执行全部批次
    semaphore = asyncio.Semaphore(ctx.max_batch_concurrency)
    map_outputs = await asyncio.gather(
        *[
            _execute_single_batch(ctx, batch, idx, batch_count, msgs, semaphore)
            for idx, (batch, msgs) in enumerate(zip(batches, batch_messages), start=1)
        ]
    )
    batch_results: list[BatchAnalysisResult] = []
    for res_obj, met_obj in map_outputs:
        batch_results.append(res_obj)
        ctx.usage.add(met_obj)

    # Reduce：Python 先完成维度闭合归一化与 review_id 去重，再按需做 LLM 润色
    merged, strengths, batch_summaries = _merge_batch_results(
        batch_results, allowed_dimensions=ctx.dimensions
    )
    polish: ReducePolishOutput | None = None
    if ctx.enable_llm_reduce and (merged or strengths or batch_summaries):
        polish = await _run_reduce_polish(
            ctx, merged, strengths, batch_summaries, prompt_estimates
        )

    candidate = _build_candidate_insight(
        ctx.payload, merged, strengths, batch_summaries, ctx.filtered_noise_count, polish=polish
    )
    peak_est = max(prompt_estimates) if prompt_estimates else 0
    stats = MapReduceStats(
        used_map_reduce=True,
        total_reviews=ctx.total_reviews,
        filtered_noise_count=ctx.filtered_noise_count,
        batch_count=batch_count,
        batch_size=ctx.batch_size,
        max_single_prompt_tokens_est=peak_est,
        full_prompt_tokens_est=ctx.full_prompt_est,
        peak_token_reduction_pct=_compute_reduction_pct(ctx.full_prompt_est, peak_est),
    )
    return candidate, stats


def _should_retry_empty_evidence(
    ctx: _RunContext,
    insight: CompetitorInsight,
    audit: CitationAudit,
    run_idx: int,
    max_runs: int,
) -> bool:
    """检查护栏是否洗空了全部引用证据；若洗空则记录告警并返回是否继续重试。"""
    wiped = bool(insight.top_pain_points) and audit.total_cited > 0 and audit.valid_count == 0
    if not wiped:
        return False

    msg = (
        f"{ctx.payload.sku} 第 {run_idx} 次执行的全部引用证据（{audit.total_cited} 条）均被硬护栏剔除"
        f"（幻觉={len(audit.hallucinated_ids)}，跨SKU={len(audit.cross_sku_ids)}）。"
    )
    will_retry = run_idx < max_runs
    if will_retry:
        msg += " 即将自动重试一次。"
    logger.warning(msg)
    ctx.warnings.append(msg)
    return will_retry


def _pack_final_result(
    ctx: _RunContext,
    insight: CompetitorInsight,
    audit: CitationAudit,
    stats: MapReduceStats,
    attempts: int,
) -> MapReduceAnalysisResult:
    """打包最终 StepMetrics 与 MapReduceAnalysisResult。"""
    fallback_model = "custom-batch-analyzer" if ctx.use_map_reduce else "custom-analyzer"
    metrics = StepMetrics(
        step=f"analyze_{ctx.payload.sku}",
        duration_seconds=round(time.perf_counter() - ctx.t_start, 3),
        prompt_tokens=ctx.usage.prompt,
        completion_tokens=ctx.usage.completion,
        total_tokens=ctx.usage.total,
        model=ctx.model or fallback_model,
        attempts=attempts,
        citation_audit=audit,
        map_reduce_stats=stats,
    )
    return MapReduceAnalysisResult(
        insight=insight,
        metrics=metrics,
        citation_audit=audit,
        map_reduce_stats=stats,
        warnings=ctx.warnings,
    )


def _build_empty_result(ctx: _RunContext) -> MapReduceAnalysisResult:
    """兜底分支：输入评论为空或全部被判定为纯水评时，跳过 LLM 直接返回空痛点结果。"""
    empty_insight = CompetitorInsight(
        sku=ctx.payload.sku,
        product_name=ctx.payload.product_name,
        category=ctx.payload.category,
        platform=ctx.payload.platform,
        price=ctx.payload.price,
        total_reviews=ctx.total_reviews,
        sentiment_summary=_build_deterministic_sentiment_summary(
            ctx.payload, [], ctx.filtered_noise_count
        ),
        top_pain_points=[],
        top_strengths=[],
    )
    insight, audit = validate_and_sanitize_citations(
        empty_insight, ctx.valid_sku_ids, ctx.all_db_review_ids, denominator=ctx.total_reviews
    )
    stats = MapReduceStats(
        used_map_reduce=ctx.use_map_reduce,
        total_reviews=ctx.total_reviews,
        filtered_noise_count=ctx.filtered_noise_count,
        batch_count=0,
        batch_size=ctx.batch_size,
        max_single_prompt_tokens_est=0,
        full_prompt_tokens_est=ctx.full_prompt_est,
        peak_token_reduction_pct=_compute_reduction_pct(ctx.full_prompt_est, 0),
    )
    metrics = StepMetrics(
        step=f"analyze_{ctx.payload.sku}",
        duration_seconds=round(time.perf_counter() - ctx.t_start, 3),
        model=ctx.model,
        attempts=1,
        citation_audit=audit,
        map_reduce_stats=stats,
    )
    return MapReduceAnalysisResult(
        insight=insight,
        metrics=metrics,
        citation_audit=audit,
        map_reduce_stats=stats,
        warnings=[],
    )


# ===========================================================================
# 6. 主入口：扁平 5 步编排
# ===========================================================================


async def analyze_competitor_map_reduce(
    payload: ProductReviewsPayload,
    *,
    client: AsyncOpenAI | None = None,
    model: str | None = None,
    temperature: float = DEFAULT_TEMPERATURE,
    map_reduce_threshold: int = DEFAULT_MAP_REDUCE_THRESHOLD,
    batch_size: int = DEFAULT_BATCH_SIZE,
    max_batch_concurrency: int = DEFAULT_MAX_BATCH_CONCURRENCY,
    enable_noise_filter: bool = True,
    use_llm_reduce: bool | None = None,
    all_db_review_ids: Iterable[str] | None = None,
    tracer: Any | None = None,
    batch_analyzer: BatchAnalyzer | None = None,
    direct_analyzer: DirectAnalyzer | None = None,
    reducer: InsightReducer | None = None,
    dimensions: dict[str, str] | None = None,
    allow_retry_on_empty_evidence: bool = True,
) -> MapReduceAnalysisResult:
    """单竞品自适应分析执行器（直通模式 / Map-Reduce 分批模式 + 引用硬护栏）。"""
    _validate_run_params(map_reduce_threshold, batch_size, max_batch_concurrency)
    t_start = time.perf_counter()

    # 步骤 1：估算出如果不拆批的全量 Prompt Token，并过滤极短且不含维度词的 4–5 星纯水评
    full_prompt_est = estimate_messages_tokens(
        build_single_competitor_messages(payload, dimensions=dimensions)
    )
    kept_reviews, filtered_reviews = (
        filter_noise_reviews(payload.reviews) if enable_noise_filter else (list(payload.reviews), [])
    )

    # 步骤 2：自适应路由（> 阈值走 Map-Reduce；无有效评论直接兜底返回）  
    ctx = _RunContext(
        payload=payload,
        kept_reviews=kept_reviews,
        filtered_noise_count=len(filtered_reviews),
        full_prompt_est=full_prompt_est,
        use_map_reduce=len(payload.reviews) > map_reduce_threshold,
        enable_llm_reduce=_resolve_llm_reduce_flag(use_llm_reduce, reducer, client, batch_analyzer),
        client=client, model=model, temperature=temperature,
        batch_size=batch_size, max_batch_concurrency=max_batch_concurrency,
        all_db_review_ids=all_db_review_ids, tracer=tracer,
        batch_analyzer=batch_analyzer, direct_analyzer=direct_analyzer, reducer=reducer,
        dimensions=dimensions,
        t_start=t_start,
    )
    if not kept_reviews:
        return _build_empty_result(ctx)

    max_runs = 2 if allow_retry_on_empty_evidence else 1
    for run_idx in range(1, max_runs + 1):
        # 步骤 3：按路由执行直通分析 或 分批并发 Map + Reduce 归纳
        candidate, stats = await (
            _run_map_reduce_pass(ctx) if ctx.use_map_reduce else _run_direct_pass(ctx)
        )

        # 步骤 4：确定性硬护栏（剔除幻觉/跨 SKU 编号，重算精确命中数与占比）
        insight, audit = validate_and_sanitize_citations(
            candidate, ctx.valid_sku_ids, all_db_review_ids, denominator=ctx.total_reviews
        )

        # 步骤 5：检查是否“原本有引用但全被洗成 0 条”；如果是则记告警并重跑一遍（最多重试 1 次）；否则打包返回
        if not _should_retry_empty_evidence(ctx, insight, audit, run_idx, max_runs):
            # 汇总耗时、Token、citation_audit、map_reduce_stats，打包返回 MapReduceAnalysisResult。
            return _pack_final_result(ctx, insight, audit, stats, attempts=run_idx)

    raise AssertionError("unreachable")
