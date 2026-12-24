"""公开电商评论 CSV 导入脚本（scripts/import_public_reviews.py）单元测试。"""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.import_public_reviews import (  # noqa: E402
    DEFAULT_CSV_PATH,
    import_records_to_db,
    load_csv_records,
    make_public_review_id,
)


class _FakeSelectRows:
    def __init__(self, pairs: list[tuple[str, int]]) -> None:
        self._pairs = pairs

    def all(self) -> list[tuple[str, int]]:
        return list(self._pairs)


class _FakeIdempotentSession:
    """模拟 PostgreSQL ON CONFLICT DO NOTHING 的轻量异步会话。"""

    def __init__(self) -> None:
        self.products: dict[str, int] = {}
        self.reviews: dict[str, dict] = {}
        self.sql_log: list[str] = []
        self.committed = False

    @staticmethod
    def _extract_rows(stmt) -> list[dict]:
        """从 SQLAlchemy Insert._multi_values 中提取普通字符串键字典列表。"""
        rows: list[dict] = []
        for batch in stmt._multi_values:
            for item in batch:
                rows.append({getattr(k, "key", k): v for k, v in item.items()})
        return rows

    async def execute(self, stmt):
        sql = str(stmt)
        self.sql_log.append(sql)
        upper = sql.upper()
        if upper.startswith("INSERT INTO PRODUCTS"):
            for row in self._extract_rows(stmt):
                self.products.setdefault(row["sku"], len(self.products) + 1)
            return None
        if upper.startswith("SELECT PRODUCTS.SKU"):
            return _FakeSelectRows(list(self.products.items()))
        raise AssertionError(f"未预期的 execute 语句: {sql}")

    async def scalars(self, stmt):
        sql = str(stmt)
        self.sql_log.append(sql)
        assert "ON CONFLICT" in sql.upper() and "DO NOTHING" in sql.upper()
        inserted_ids: list[str] = []
        for row in self._extract_rows(stmt):
            rid = row["review_id"]
            if rid not in self.reviews:
                self.reviews[rid] = dict(row)
                inserted_ids.append(rid)
        return inserted_ids

    async def commit(self) -> None:
        self.committed = True


def test_csv_column_aliases_and_aspect_hint_none(tmp_path: Path) -> None:
    """验证多种公开 CSV 列名映射、日期/评分/语言解析，以及 aspect_hint 显式置 None。"""
    # 1. Amazon 公开数据集风格列名（无 platform 与 language 列，测试自动兜底）
    amazon_csv = tmp_path / "amazon_style.csv"
    amazon_csv.write_text(
        "asin,product_name,overall,summary,reviewText,reviewTime,helpful\n"
        'B09TEST1,TestBuds,4.0,Great ANC,"Blocks subway noise well.","08 14, 2026","[7, 9]"\n'
        'B09TEST1,TestBuds,2,续航短,"开降噪三小时就没电了。",2026/09/02,12\n'
        'B09TEST1,TestBuds,9,无效评分,"这条超范围评分应被过滤。",2026-09-05,0\n',
        encoding="utf-8",
    )
    products, reviews, total_rows = load_csv_records(amazon_csv, default_platform="Amazon-Public")

    assert total_rows == 3
    assert len(products) == 1
    assert products[0]["sku"] == "B09TEST1"
    assert products[0]["platform"] == "Amazon-Public"
    assert len(reviews) == 2

    en_rev, zh_rev = reviews
    assert en_rev["rating"] == 4
    assert en_rev["title"] == "Great ANC"
    assert en_rev["review_date"] == date(2026, 8, 14)
    assert en_rev["helpful_votes"] == 7
    assert en_rev["language"] == "en"
    assert en_rev["aspect_hint"] is None

    assert zh_rev["rating"] == 2
    assert zh_rev["review_date"] == date(2026, 9, 2)
    assert zh_rev["language"] == "zh"
    assert zh_rev["aspect_hint"] is None

    # 2. 标准列名格式 + 校验仓库内置 30 条样例文件完整可解析
    std_csv = tmp_path / "std_style.csv"
    std_csv.write_text(
        "sku,name,platform,rating,title,content,review_date,helpful_votes,language\n"
        'PUB-X2,Nova Buds,Shopee-Public,5,Nice,"Very comfortable fit.",2026-10-01,3,en\n',
        encoding="utf-8",
    )
    std_prods, std_revs, _ = load_csv_records(std_csv)
    assert std_prods[0]["sku"] == "PUB-X2"
    assert std_prods[0]["platform"] == "Shopee-Public"
    assert std_revs[0]["aspect_hint"] is None

    sample_prods, sample_revs, sample_total = load_csv_records(DEFAULT_CSV_PATH)
    assert sample_total == 30
    assert len(sample_revs) == 30
    assert [p["sku"] for p in sample_prods] == ["PUB-B09X1"]
    assert all(r["aspect_hint"] is None for r in sample_revs)


def test_deterministic_public_review_id() -> None:
    """验证确定性 review_id 生成：同内容同 ID，内容/日期/SKU 变化则 ID 变化。"""
    id1 = make_public_review_id("PUB-B09X1", "Battery drains fast.", date(2026, 7, 8))
    id2 = make_public_review_id(" PUB-B09X1 ", "  Battery drains fast.  ", date(2026, 7, 8))
    id_diff_date = make_public_review_id("PUB-B09X1", "Battery drains fast.", date(2026, 7, 9))
    id_diff_sku = make_public_review_id("PUB-B09X2", "Battery drains fast.", date(2026, 7, 8))

    assert id1 == id2
    assert id1.startswith("PUB-PUB-B09X1-")
    assert len(id1.rsplit("-", 1)[-1]) == 10
    assert id1 != id_diff_date
    assert id1 != id_diff_sku


@pytest.mark.asyncio
async def test_import_records_idempotency() -> None:
    """验证重复导入同一批记录时首次全部入库、二次全部跳过且无重复行。"""
    products, reviews, _ = load_csv_records(DEFAULT_CSV_PATH)
    session = _FakeIdempotentSession()

    first = await import_records_to_db(session, products, reviews)  # type: ignore[arg-type]
    second = await import_records_to_db(session, products, reviews)  # type: ignore[arg-type]

    assert first == {"inserted": 30, "skipped": 0, "skus": ["PUB-B09X1"]}
    assert second == {"inserted": 0, "skipped": 30, "skus": ["PUB-B09X1"]}
    assert len(session.products) == 1
    assert len(session.reviews) == 30
    assert session.committed is True
    assert all(row["aspect_hint"] is None for row in session.reviews.values())
