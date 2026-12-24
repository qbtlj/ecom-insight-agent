from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field, field_validator


class ReviewRecord(BaseModel):  # 用在llm输入的时候
    """传给分析 Prompt 的脱敏评论投影（不包含 aspect_hint）。"""

    review_id: str
    rating: int = Field(..., ge=1, le=5)  # ... 表示必填；ge / le 是数值边界校验。
    title: str | None = None
    content: str
    language: str
    helpful_votes: int = Field(..., ge=0)


class ProductReviewsPayload(BaseModel):
    """单个竞品的商品元信息及其脱敏评论列表。"""

    sku: str
    product_name: str
    brand: str
    category: str
    platform: str
    price: float
    reviews: list[ReviewRecord]


class PainPointItem(BaseModel):  # 单条痛点项，是 在LLM 结构化输出用的
    dimension: str = Field(..., min_length=1, description="痛点维度标识")
    summary: str = Field(..., min_length=1, description="痛点摘要（中文）")
    severity: Literal["high", "medium", "low"] = Field(
        ..., description="严重度：high / medium / low"
    )
    mention_estimate: int = Field(..., ge=0, description="估算提及条数")
    exact_mention_count: int | None = Field(
        default=None,
        ge=0,
        description="由 Python 对 evidence_review_ids 去重校验后计算的精确命中数",
    )
    mention_ratio: float | None = Field(
        default=None,
        ge=0.0,
        le=1.0,
        description="精确命中数占该 SKU 总评论数的比例（0~1）",
    )
    evidence_review_ids: list[str] = Field(
        default_factory=list,
        description="支撑该痛点的原始 review_id 列表",
    )

    @field_validator("severity", mode="before")  # mode="before" 表示在 Pydantic 做类型/字面量校验之前介入原始输入（即 json.loads 刚解出的 Python 值）；默认 mode="after" 则是在类型校验通过之后执行。
    @classmethod
    def _normalize_severity(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().lower()
        return value  # 若不是 str，原样返回交给 Pydantic 报错，不静默强转。

    @field_validator("evidence_review_ids", mode="before")
    @classmethod
    def _clean_evidence_ids(cls, value: object) -> object:
        if not isinstance(value, list):
            return value
        seen: set[str] = set()
        cleaned: list[str] = []
        for item in value:
            rid = str(item).strip()
            if rid and rid not in seen:
                seen.add(rid)
                cleaned.append(rid)
        return cleaned  # 是 list 时去空白、过滤空串，并用 seen + cleaned 做保序去重（不用 list(set(...))）。这里不做真伪校验，非法 ID 会原样保留给后续 audit_review_ids 统计。


class CompetitorInsight(BaseModel):  # 单竞品洞察，是 在LLM 结构化输出用的
    sku: str
    product_name: str
    category: str | None = None  # 商品品类（可选，用于汇总报告动态生成标题，向后兼容旧数据）
    platform: str
    price: float
    total_reviews: int = Field(..., ge=0)
    sentiment_summary: str = Field(..., description="整体口碑与情感概览（中文）")  # 后 3 个字段（sentiment_summary、top_pain_points、top_strengths）由模型生成
    top_pain_points: list[PainPointItem] = Field(default_factory=list)
    top_strengths: list[str] = Field(default_factory=list)


class CitationAudit(BaseModel):  # 单竞品 review_id 确定性硬护栏拦截统计
    total_cited: int = Field(..., ge=0, description="清洗前引用的去重 review_id 总数")
    valid_count: int = Field(..., ge=0, description="属于当前 SKU 的合法 review_id 数")
    hallucinated_ids: list[str] = Field(
        default_factory=list, description="数据库中完全不存在的幻觉编号"
    )
    cross_sku_ids: list[str] = Field(
        default_factory=list, description="数据库存在但属于其他 SKU 的跨商品错引编号"
    )
    pass_rate: float = Field(
        ..., ge=0.0, le=1.0, description="合法引用通过率（valid_count / total_cited）"
    )


class MapReduceStats(BaseModel):  # 单竞品 Map-Reduce 降噪与分批压缩统计
    used_map_reduce: bool = Field(..., description="是否触发了 Map-Reduce 分批模式")
    total_reviews: int = Field(..., ge=0, description="原始评论总数（降噪过滤前）")
    filtered_noise_count: int = Field(
        ..., ge=0, description="前置降噪过滤掉的水评条数"
    )
    batch_count: int = Field(..., ge=0, description="切分批次数（直通模式通常为 1）")
    batch_size: int = Field(..., ge=1, description="每批最大评论条数")
    max_single_prompt_tokens_est: int = Field(
        ..., ge=0, description="实际执行中单次 Prompt 估算最大 Token 数"
    )
    full_prompt_tokens_est: int = Field(
        ..., ge=0, description="全量评论一次性塞入时的 Prompt 估算 Token 数"
    )
    peak_token_reduction_pct: float = Field(
        ..., description="峰值 Prompt Token 压降比例（0~1 小数，如 0.85 表示压降 85%）"
    )


class StepMetrics(BaseModel):  # 单步耗时与 token
    step: str
    duration_seconds: float = Field(..., ge=0)
    prompt_tokens: int = Field(default=0, ge=0)
    completion_tokens: int = Field(default=0, ge=0)
    total_tokens: int = Field(default=0, ge=0)
    model: str | None = None  # 用于后续区分 LLM 耗时和读库耗时
    attempts: int = Field(default=1, ge=1)
    citation_audit: CitationAudit | None = None
    map_reduce_stats: MapReduceStats | None = None

"""
举例（假设只有 SKU-A、SKU-B 两个商品）
假设数据库里有 REV-A001（属 A）、REV-B001 / REV-B002（属 B）。模型输出如下：
SKU-A 洞察引用了：["REV-A001", "REV-A999", "REV-B001"]（REV-A999 不存在，REV-B001 存在但属于 B）
SKU-B 洞察引用了：["REV-B001", "REV-B002"]
最终 Markdown 报告引用了：REV-A001、REV-B001、REV-Z999

生成的 ReviewIdAudit 序列化成 JSON 就是：
{
  "total_cited": 4,
  "valid_cited": 3,
  "invalid_cited": ["REV-A999"],
  "cross_sku_cited": ["SKU-A->REV-B001"],
  "validity_rate": 0.75,
  "per_sku": [
    {
      "sku": "SKU-A",
      "total_cited": 3,
      "valid_cited": 2,
      "invalid_cited": ["REV-A999"],
      "cross_sku_cited": ["REV-B001"],
      "validity_rate": 0.6667
    },
    {
      "sku": "SKU-B",
      "total_cited": 2,
      "valid_cited": 2,
      "invalid_cited": [],
      "cross_sku_cited": [],
      "validity_rate": 1.0
    }
  ],
  "report_total_cited": 3,
  "report_valid_cited": 2,
  "report_invalid_cited": ["REV-Z999"],
  "report_validity_rate": 0.6667
}
"""
class SkuAuditDetail(BaseModel):  # 单个 SKU 的明细项、ReviewIdAudit、SkuAuditDetail这两个类共同表示一次运行的 review_id 真实性审计结果（由 audit_review_ids 生成，挂在 BaselineMetrics.review_id_audit 上，用来检测 LLM 是否编造编号
    sku: str
    total_cited: int  # 当前sku洞察引用的评论数量
    valid_cited: int  # 当前sku洞察引用的评论数量，且是数据库存在的，跨sku的也算
    invalid_cited: list[str] = Field(default_factory=list)  # 数据库没有的评论
    cross_sku_cited: list[str] = Field(default_factory=list)  # 数据库有，但是是属于其他SKU的评论。
    validity_rate: float


class ReviewIdAudit(BaseModel):  # 本次参评 SKU 的评论池，总表
    total_cited: int  # 包括了不存在于数据库的统计。
    valid_cited: int  # 数据库中存在的
    invalid_cited: list[str] = Field(default_factory=list)
    cross_sku_cited: list[str] = Field(default_factory=list)
    validity_rate: float
    per_sku: list[SkuAuditDetail] = Field(default_factory=list)
    report_total_cited: int  # md报告中引用的评论数量
    report_valid_cited: int  # md报告中有效的评论数量，即数据库存在的
    report_invalid_cited: list[str] = Field(default_factory=list)
    report_validity_rate: float


class BaselineMetrics(BaseModel):  # 整次运行的汇总元信息与指标
    pipeline: str = "serial_baseline"
    model: str
    base_url: str
    temperature: float
    prompt_version: str
    started_at: datetime
    finished_at: datetime
    steps: list[StepMetrics]
    prompt_tokens: int = Field(default=0, ge=0)
    completion_tokens: int = Field(default=0, ge=0)
    total_tokens: int = Field(default=0, ge=0)
    llm_duration_seconds: float = Field(default=0.0, ge=0)
    total_duration_seconds: float = Field(default=0.0, ge=0)
    langfuse_enabled: bool = False
    langfuse_trace_id: str | None = None
    langfuse_trace_url: str | None = None
    review_id_audit: ReviewIdAudit | None = None


class SerialBaselineResult(BaseModel):
    insights: list[CompetitorInsight]
    report_markdown: str
    metrics: BaselineMetrics
