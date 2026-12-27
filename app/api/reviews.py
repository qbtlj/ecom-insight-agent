"""原评批量溯源接口（支持按需中文翻译 + Redis 缓存）与动态快捷场景预设。"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import date

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field, field_validator
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_fast_task_extra_body
from app.db.models import Product, Review
from app.db.session import get_db
from app.pipelines.serial_baseline import (
    DEFAULT_TEMPERATURE,
    _call_chat_completion,
    _create_llm_client,
    _extract_json_object,
)
from app.services import redis_guard

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api", tags=["reviews"])

MAX_REVIEW_IDS_PER_QUERY = 100
TRANSLATION_CACHE_TTL_SECONDS = 7 * 24 * 3600  # 7 天
TRANSLATION_TIMEOUT_SECONDS = 30.0
TRANSLATION_BATCH_SIZE = 2
TRANSLATION_MAX_CONCURRENCY = 4

# 原评抽屉按需中文翻译——把未命中 Redis 缓存的非中文原评批量翻成中文 JSON。
TRANSLATION_SYSTEM_PROMPT = """你是一名跨境电商多语种翻译专家。
请将输入的商品评论数组（包含 review_id、title、content）批量翻译为简洁、自然的中文，以严格 JSON 输出（不要包含 Markdown 代码块或任何多余文字）。

必须严格符合以下 JSON 结构：
{
  "translations": [
    {"review_id": "原样复制 review_id", "title_zh": "中文标题（原 title 为空则填 null）", "content_zh": "中文正文译文"}
  ]
}"""


class ReviewsByIdsRequest(BaseModel):
    """POST /api/reviews/by-ids 请求体（单次上限 100 条，防恶意大查询）。"""

    review_ids: list[str] = Field(
        ...,
        min_length=1,
        max_length=MAX_REVIEW_IDS_PER_QUERY,
        description="待溯源的 review_id 列表（1~100 条）",
    )
    translate: bool = Field(default=False, description="是否按需将非中文原评批量翻译为中文")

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
    title_zh: str | None = None
    content_zh: str | None = None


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
    category: str = ""
    platform: str
    price: float


class PresetsResponse(BaseModel):
    """GET /api/presets 响应体。"""

    presets: list[PresetScenario]
    available_skus: list[AvailableSkuItem]


# 数据库为空或不可用时的兜底仿真 SKU 清单
AVAILABLE_SKUS: list[AvailableSkuItem] = [
    AvailableSkuItem(sku="SKU-A", name="AeroSound Pro X", category="TWS 主动降噪蓝牙耳机", platform="Amazon", price=59.99),
    AvailableSkuItem(sku="SKU-B", name="PulseBeat Air 3", category="TWS 主动降噪蓝牙耳机", platform="Amazon", price=39.99),
    AvailableSkuItem(sku="SKU-C", name="NovaBuds Studio", category="TWS 主动降噪蓝牙耳机", platform="Shopee", price=49.99),
    AvailableSkuItem(sku="SKU-D", name="ZenAudio Lite", category="TWS 主动降噪蓝牙耳机", platform="Amazon", price=29.99),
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


# ---------------------------------------------------------------------------
# 原评按需批量中文翻译 + Redis 7 天缓存（严格 Fail-Open）
# ---------------------------------------------------------------------------


async def _read_cached_translations(review_ids: list[str]) -> dict[str, dict[str, str | None]]:
    """批量从 Redis 读取 review_zh:{review_id} 缓存；异常时 Fail-Open 返回空字典。"""
    keys = [f"review_zh:{rid}" for rid in review_ids]
    try:
        raw_values = await redis_guard.get_redis_client().mget(keys)
    except (RedisError, OSError, TimeoutError) as exc:
        logger.warning("读取原评翻译 Redis 缓存失败，已降级直译: %s: %s", type(exc).__name__, exc)
        return {}

    result: dict[str, dict[str, str | None]] = {}
    for rid, raw in zip(review_ids, raw_values):
        if not raw:
            continue
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                result[rid] = {
                    "title_zh": parsed.get("title_zh"),
                    "content_zh": parsed.get("content_zh"),
                }
        except ValueError:
            continue
    return result


async def _write_cached_translations(translated: dict[str, dict[str, str | None]]) -> None:
    """将新译文写回 Redis（TTL 7 天）；异常时静默忽略不影响接口返回。"""
    if not translated:
        return
    try:
        client = redis_guard.get_redis_client()
        for rid, pair in translated.items():
            await client.set(
                f"review_zh:{rid}",
                json.dumps(pair, ensure_ascii=False),
                ex=TRANSLATION_CACHE_TTL_SECONDS,
            )
    except (RedisError, OSError, TimeoutError) as exc:
        logger.warning("写入原评翻译 Redis 缓存失败，已静默忽略: %s: %s", type(exc).__name__, exc)


async def _batch_translate_via_llm(
    items: list[ReviewSourceItem],
) -> dict[str, dict[str, str | None]]:
    """将未命中缓存的非中文原评打包为 1 次批量 JSON 请求翻译为中文。"""
    payload = [
        {"review_id": it.review_id, "title": it.title or "", "content": it.content}
        for it in items
    ]
    messages = [
        {"role": "system", "content": TRANSLATION_SYSTEM_PROMPT},
        {"role": "user", "content": json.dumps(payload, ensure_ascii=False)},
    ]
    client, model, _ = _create_llm_client()
    try:
        # 原评抽屉翻译属于高频快任务，按配置关闭思考模式降低延迟
        raw_text, _, _, _ = await asyncio.wait_for(
            _call_chat_completion(
                client,
                model=model,
                messages=messages,
                temperature=DEFAULT_TEMPERATURE,
                expect_json=True,
                extra_body=get_fast_task_extra_body(model=model),
            ),
            timeout=TRANSLATION_TIMEOUT_SECONDS,
        )
    finally:
        await client.close()

    parsed = _extract_json_object(raw_text)
    entries = parsed.get("translations")
    if not isinstance(entries, list):
        raise ValueError("翻译结果缺少 translations 数组")

    translated: dict[str, dict[str, str | None]] = {}
    for entry in entries:
        if not isinstance(entry, dict) or not entry.get("review_id"):
            continue
        rid = str(entry["review_id"]).strip()
        title_zh = str(entry["title_zh"]).strip() if entry.get("title_zh") else None
        content_zh = str(entry["content_zh"]).strip() if entry.get("content_zh") else None
        if title_zh or content_zh:
            translated[rid] = {"title_zh": title_zh, "content_zh": content_zh}
    return translated


async def translate_non_zh_reviews(items: list[ReviewSourceItem]) -> None:
    """对非中文原评执行 缓存查询 -> 每批2条并发翻译(Partial Success) -> 回写缓存。"""
    targets = [it for it in items if (it.language or "").strip().lower() != "zh"]
    if not targets:
        return

    # 步骤 1：优先批量读取 Redis 7 天缓存，筛出未命中条目
    cached = await _read_cached_translations([it.review_id for it in targets])
    misses: list[ReviewSourceItem] = []
    for it in targets:
        hit = cached.get(it.review_id)
        if hit:
            it.title_zh = hit.get("title_zh")
            it.content_zh = hit.get("content_zh")
        else:
            misses.append(it)
    if not misses:
        return

    # 步骤 2：每批最多 2 条切片，限流并发度 4 执行翻译，单批失败不影响其余批次
    batches = [
        misses[i : i + TRANSLATION_BATCH_SIZE]
        for i in range(0, len(misses), TRANSLATION_BATCH_SIZE)
    ]
    semaphore = asyncio.Semaphore(TRANSLATION_MAX_CONCURRENCY)

    async def _run_batch(batch: list[ReviewSourceItem]) -> dict[str, dict[str, str | None]]:
        async with semaphore:
            return await _batch_translate_via_llm(batch)

    results = await asyncio.gather(*(_run_batch(b) for b in batches), return_exceptions=True)

    # 步骤 3：汇总成功批次译文（Partial Success），失败批次仅打告警日志
    fresh: dict[str, dict[str, str | None]] = {}
    for batch, res in zip(batches, results):
        if isinstance(res, asyncio.CancelledError):
            raise res
        if isinstance(res, BaseException):
            batch_ids = [it.review_id for it in batch]
            logger.warning(
                "原评批次中文翻译失败，已静默降级 (ids=%s): %s: %s",
                batch_ids,
                type(res).__name__,
                res,
            )
            continue
        fresh.update(res)

    if not fresh:
        return

    # 步骤 4：将成功译文回填到响应对象，并写回 Redis 7 天缓存
    for it in misses:
        hit = fresh.get(it.review_id)
        if hit:
            it.title_zh = hit.get("title_zh")
            it.content_zh = hit.get("content_zh")
    await _write_cached_translations(fresh)


# ---------------------------------------------------------------------------
# 路由接口
# ---------------------------------------------------------------------------


@router.post("/reviews/by-ids", response_model=ReviewsByIdsResponse)
async def get_reviews_by_ids(
    body: ReviewsByIdsRequest,
    db: AsyncSession = Depends(get_db),
) -> ReviewsByIdsResponse:
    """按 review_id 列表单次批量查库回溯原评（避免 N+1），按需批量翻译非中文原评。"""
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

    if body.translate and items:
        await translate_non_zh_reviews(items)

    return ReviewsByIdsResponse(total=len(items), items=items, missing_ids=missing_ids)


@router.get("/presets", response_model=PresetsResponse)
async def get_presets(db: AsyncSession = Depends(get_db)) -> PresetsResponse:
    """返回 3 个固定快捷场景预设，并动态查询 products 表中全部已入库 SKU（空库回退默认清单）。"""
    dynamic_skus: list[AvailableSkuItem] = []
    try:
        stmt = select(
            Product.sku,
            Product.name,
            Product.category,
            Product.platform,
            Product.price,
        ).order_by(Product.sku.asc())
        rows = (await db.execute(stmt)).mappings().all()
        dynamic_skus = [
            AvailableSkuItem(
                sku=str(row["sku"]),
                name=str(row["name"]),
                category=str(row.get("category") or ""),
                platform=str(row["platform"]),
                price=float(row["price"]),
            )
            for row in rows
        ]
    except Exception as exc:
        logger.warning("动态查询 products 表失败，已回退默认 SKU 清单: %s: %s", type(exc).__name__, exc)

    return PresetsResponse(
        presets=ANALYSIS_PRESETS,
        available_skus=dynamic_skus or AVAILABLE_SKUS,
    )
