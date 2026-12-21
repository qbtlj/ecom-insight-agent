"""原评批量溯源接口与一键快捷场景预设。"""

from __future__ import annotations

from datetime import date

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field, field_validator
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Product, Review
from app.db.session import get_db

router = APIRouter(prefix="/api", tags=["reviews"])

MAX_REVIEW_IDS_PER_QUERY = 100


class ReviewsByIdsRequest(BaseModel):
    """POST /api/reviews/by-ids 请求体（单次上限 100 条，防恶意大查询）。"""

    review_ids: list[str] = Field(
        ...,
        min_length=1,
        max_length=MAX_REVIEW_IDS_PER_QUERY,
        description="待溯源的 review_id 列表（1~100 条）",
    )

    @field_validator("review_ids")
    @classmethod
    def _clean_review_ids(cls, values: list[str]) -> list[str]:
        # 去空白并按入参顺序去重，防止全空白列表绕过非空校验
        cleaned = list(dict.fromkeys(rid.strip() for rid in values if rid and rid.strip()))
        if not cleaned:
            raise ValueError("review_ids 至少包含一个非空评论编号")
        return cleaned


class ReviewSourceItem(BaseModel):
    """单条原评溯源返回结构（显式排除离线评测字段 aspect_hint）。"""

    review_id: str
    sku: str
    product_name: str
    platform: str
    rating: int
    title: str | None = None
    content: str
    language: str
    helpful_votes: int
    review_date: date


class ReviewsByIdsResponse(BaseModel):
    """POST /api/reviews/by-ids 响应体。"""

    total: int
    items: list[ReviewSourceItem]
    missing_ids: list[str]


class PresetScenario(BaseModel):
    """一键快捷分析场景预设。"""

    id: str
    title: str
    description: str
    skus: list[str]
    focus: str


class AvailableSkuItem(BaseModel):
    """库中可用竞品 SKU 摘要信息。"""

    sku: str
    name: str
    platform: str
    price: float


class PresetsResponse(BaseModel):
    """GET /api/presets 响应体。"""

    presets: list[PresetScenario]
    available_skus: list[AvailableSkuItem]


# 对齐 scripts/seed_reviews.py 中的 4 款真实仿真竞品
AVAILABLE_SKUS: list[AvailableSkuItem] = [
    AvailableSkuItem(sku="SKU-A", name="AeroSound Pro X", platform="Amazon", price=59.99),
    AvailableSkuItem(sku="SKU-B", name="PulseBeat Air 3", platform="Amazon", price=39.99),
    AvailableSkuItem(sku="SKU-C", name="NovaBuds Studio", platform="Shopee", price=49.99),
    AvailableSkuItem(sku="SKU-D", name="ZenAudio Lite", platform="Amazon", price=29.99),
]

ANALYSIS_PRESETS: list[PresetScenario] = [
    PresetScenario(
        id="all_four_competitors",
        title="4 竞品全量横向对比",
        description="并行分析全部 4 款 TWS 降噪耳机（440 条评论），全面对比各价格带核心痛点与市场机会。",
        skus=["SKU-A", "SKU-B", "SKU-C", "SKU-D"],
        focus="综合痛点与竞品对比",
    ),
    PresetScenario(
        id="single_sku_deep_dive",
        title="单品深度痛点剖析（AeroSound Pro X）",
        description="聚焦代表机型 SKU-A（110 条评论，触发 Map-Reduce 分批压缩与引用硬护栏），深挖高频差评场景。",
        skus=["SKU-A"],
        focus="单品核心差评场景拆解与产品研发改进优先级",
    ),
    PresetScenario(
        id="battery_comfort_versus",
        title="双竞品核心续航与佩戴对比",
        description="对比 SKU-A（AeroSound Pro X）与 SKU-C（NovaBuds Studio），聚焦续航表现与长时间佩戴舒适度。",
        skus=["SKU-A", "SKU-C"],
        focus="续航虚标/掉电表现与长时间佩戴舒适度对比",
    ),
]


@router.post("/reviews/by-ids", response_model=ReviewsByIdsResponse)
async def get_reviews_by_ids(
    body: ReviewsByIdsRequest,
    db: AsyncSession = Depends(get_db),
) -> ReviewsByIdsResponse:
    """按 review_id 列表单次批量查库回溯原评（避免 N+1），并保持入参顺序返回。"""
    # 单条 JOIN + IN 批量查询，仅投影前端溯源必需字段，严禁读取 aspect_hint
    stmt = (
        select(
            Review.review_id,
            Product.sku,
            Product.name.label("product_name"),
            Product.platform,
            Review.rating,
            Review.title,
            Review.content,
            Review.language,
            Review.helpful_votes,
            Review.review_date,
        )
        .join(Product, Review.product_id == Product.id)
        .where(Review.review_id.in_(body.review_ids))
    )
    rows = (await db.execute(stmt)).mappings().all()

    # 按请求传入的 review_ids 顺序组装结果，并记录库中未命中的 ID
    by_id = {row["review_id"]: ReviewSourceItem(**dict(row)) for row in rows}
    items = [by_id[rid] for rid in body.review_ids if rid in by_id]
    missing_ids = [rid for rid in body.review_ids if rid not in by_id]

    return ReviewsByIdsResponse(total=len(items), items=items, missing_ids=missing_ids)


@router.get("/presets", response_model=PresetsResponse)
async def get_presets() -> PresetsResponse:
    """返回 3 个对齐仿真库真实 SKU 的一键快捷分析场景及可用 SKU 列表。"""
    return PresetsResponse(presets=ANALYSIS_PRESETS, available_skus=AVAILABLE_SKUS)
