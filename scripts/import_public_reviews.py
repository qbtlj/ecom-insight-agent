"""公开电商评论 CSV 幂等导入脚本（与仿真评论共用 products / reviews 表，aspect_hint=None）。

用法:
    .venv/bin/python scripts/import_public_reviews.py
    .venv/bin/python scripts/import_public_reviews.py --csv data/public_sample_reviews.csv --platform Amazon-Public
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import hashlib
import re
import sys
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.db.models import Product, Review  # noqa: E402
from app.db.session import async_session_factory, dispose_engine, init_db  # noqa: E402

DEFAULT_CSV_PATH = PROJECT_ROOT / "data" / "public_sample_reviews.csv"
DEFAULT_PLATFORM = "Amazon-Public"
DEFAULT_BRAND = "Public-Audio"
DEFAULT_CATEGORY = "TWS 主动降噪蓝牙耳机"
DEFAULT_PRICE = Decimal("45.99")

_CJK_RE = re.compile(r"[\u4e00-\u9fff]")
_DATE_FORMATS = ("%Y-%m-%d", "%m %d, %Y", "%Y/%m/%d", "%m/%d/%Y")


def _pick(row: dict[str, str], keys: tuple[str, ...]) -> str:
    """按候选列名优先级读取首个非空清洗值（忽略大小写差异）。"""
    lowered = {k.strip().lower(): (v or "").strip() for k, v in row.items() if k}
    for key in keys:
        val = lowered.get(key.lower(), "")
        if val:
            return val
    return ""


def _parse_rating(raw: str) -> int | None:
    """将 1~5 分（如 '4.0'、'5'）解析为整数，越界或非法返回 None。"""
    try:
        score = int(round(float(raw)))
    except (TypeError, ValueError):
        return None
    return score if 1 <= score <= 5 else None


def _parse_date(raw: str) -> date:
    """兼容常见公开数据集日期格式（ISO 与 Amazon '08 14, 2026' 等）。"""
    text = raw.strip()
    for fmt in _DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return date.today()


def _parse_helpful_votes(raw: str) -> int:
    """解析有用数（兼容纯数字或 Amazon 公开集 '[3, 5]' 列表格式）。"""
    match = re.search(r"\d+", raw or "")
    return max(0, int(match.group(0))) if match else 0


def _parse_price(raw: str) -> Decimal:
    cleaned = re.sub(r"[^0-9.]", "", raw or "")
    try:
        return Decimal(cleaned).quantize(Decimal("0.01")) if cleaned else DEFAULT_PRICE
    except InvalidOperation:
        return DEFAULT_PRICE


def make_public_review_id(sku: str, content: str, review_date: date) -> str:
    """基于 sku + content + review_date 的 SHA-256 前 10 位生成确定性 review_id。"""
    raw = f"{sku.strip()}|{content.strip()}|{review_date.isoformat()}"
    hash10 = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:10]
    return f"PUB-{sku.strip()}-{hash10}"[:64]


def load_csv_records(
    csv_path: Path,
    default_platform: str = DEFAULT_PLATFORM,
) -> tuple[list[dict], list[dict], int]:
    """读取并清洗公开评论 CSV，返回 (商品去重列表, 评论待入库列表, 读取总行数)。"""
    products_by_sku: dict[str, dict] = {}
    reviews: list[dict] = []
    total_rows = 0

    with csv_path.open("r", encoding="utf-8-sig", newline="") as fp:
        for row in csv.DictReader(fp):
            total_rows += 1
            sku = _pick(row, ("sku", "asin", "product_id", "item_id"))
            content = _pick(row, ("content", "reviewText", "review_text", "review_body", "body", "text"))
            rating = _parse_rating(_pick(row, ("rating", "overall", "stars", "score")))
            if not sku or not content or rating is None:
                continue

            # 1. 解析平台、标题、日期、语言与确定性 review_id
            platform = _pick(row, ("platform", "marketplace", "source")) or default_platform
            title = _pick(row, ("title", "summary", "headline"))[:255] or None
            review_date = _parse_date(_pick(row, ("review_date", "reviewTime", "review_time", "date")))
            helpful_votes = _parse_helpful_votes(_pick(row, ("helpful_votes", "helpful", "votes")))
            lang = _pick(row, ("language", "lang")).lower()[:16] or (
                "zh" if _CJK_RE.search(content) else "en"
            )

            # 2. 按 SKU 收集商品元信息，评论显式置 aspect_hint=None
            products_by_sku.setdefault(
                sku,
                {
                    "sku": sku[:64],
                    "brand": (_pick(row, ("brand",)) or DEFAULT_BRAND)[:128],
                    "name": (_pick(row, ("product_name", "name", "item_name")) or f"Public Product {sku}")[:255],
                    "category": (_pick(row, ("category",)) or DEFAULT_CATEGORY)[:128],
                    "price": _parse_price(_pick(row, ("price",))),
                    "platform": platform[:64],
                },
            )
            reviews.append(
                {
                    "review_id": make_public_review_id(sku, content, review_date),
                    "sku": sku[:64],
                    "rating": rating,
                    "title": title,
                    "content": content,
                    "aspect_hint": None,  # 公开真实评论无离线真值标签，显式置空
                    "helpful_votes": helpful_votes,
                    "review_date": review_date,
                    "language": lang,
                }
            )

    return list(products_by_sku.values()), reviews, total_rows


async def import_records_to_db(
    session: AsyncSession,
    product_rows: list[dict],
    review_rows: list[dict],
) -> dict:
    """使用 PostgreSQL ON CONFLICT DO NOTHING 幂等写入 products 与 reviews 表。"""
    if not product_rows or not review_rows:
        return {"inserted": 0, "skipped": len(review_rows), "skus": []}

    # 步骤 1：幂等写入商品表，已存在的 SKU 直接跳过
    await session.execute(
        pg_insert(Product).values(product_rows).on_conflict_do_nothing(index_elements=[Product.sku])
    )

    # 步骤 2：查回本次涉及 SKU 的数据库主键 id
    skus = [p["sku"] for p in product_rows]
    id_rows = (await session.execute(select(Product.sku, Product.id).where(Product.sku.in_(skus)))).all()
    sku_to_id = {sku: pid for sku, pid in id_rows}

    # 步骤 3：组装评论行并以 review_id 冲突跳过实现幂等写入，RETURNING 精确统计新增条数
    db_reviews = [
        {
            "review_id": r["review_id"],
            "product_id": sku_to_id[r["sku"]],
            "rating": r["rating"],
            "title": r["title"],
            "content": r["content"],
            "aspect_hint": None,
            "helpful_votes": r["helpful_votes"],
            "review_date": r["review_date"],
            "language": r["language"],
        }
        for r in review_rows
        if r["sku"] in sku_to_id
    ]
    stmt = (
        pg_insert(Review)
        .values(db_reviews)
        .on_conflict_do_nothing(index_elements=[Review.review_id])
        .returning(Review.review_id)
    )
    inserted_ids = list(await session.scalars(stmt))
    await session.commit()

    inserted = len(inserted_ids)
    return {
        "inserted": inserted,
        "skipped": len(db_reviews) - inserted,
        "skus": sorted(sku_to_id.keys()),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="将公开电商评论 CSV 幂等导入 PostgreSQL。")
    parser.add_argument("--csv", type=Path, default=DEFAULT_CSV_PATH, help="输入 CSV 文件路径")
    parser.add_argument("--platform", type=str, default=DEFAULT_PLATFORM, help="CSV 缺失 platform 列时的兜底平台名")
    return parser.parse_args()


async def main() -> None:
    args = parse_args()
    product_rows, review_rows, total_rows = load_csv_records(args.csv, default_platform=args.platform)
    try:
        await init_db()
        async with async_session_factory() as session:
            stats = await import_records_to_db(session, product_rows, review_rows)
    finally:
        await dispose_engine()

    print("=" * 68)
    print(f"公开评论 CSV 导入完成: {args.csv}")
    print("-" * 68)
    print(f"读取总行数:   {total_rows}")
    print(f"有效解析条数: {len(review_rows)}")
    print(f"新入库条数:   {stats['inserted']}")
    print(f"跳过重复条数: {stats['skipped']}")
    print(f"涉及 SKU:     {', '.join(stats['skus']) or '无'}")
    print("=" * 68)


if __name__ == "__main__":
    asyncio.run(main())
