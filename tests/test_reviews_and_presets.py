"""原评批量溯源接口（POST /api/reviews/by-ids）与快捷预设（GET /api/presets）单测。"""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import httpx
import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.db.session import get_db  # noqa: E402
from app.main import app  # noqa: E402


class _FakeMappingsResult:
    def __init__(self, rows: list[dict]) -> None:
        self._rows = rows

    def mappings(self) -> _FakeMappingsResult:
        return self

    def all(self) -> list[dict]:
        return list(self._rows)


class _FakeAsyncSession:
    """轻量 Mock 异步会话：记录 SQL 执行次数并按内存样本模拟 WHERE IN 返回。"""

    def __init__(self, store: dict[str, dict]) -> None:
        self.store = store
        self.executed_sql: list[str] = []

    async def execute(self, stmt) -> _FakeMappingsResult:
        sql_text = str(stmt)
        self.executed_sql.append(sql_text)
        # 从 SQLAlchemy 编译参数中提取 IN 查询的 review_id 列表，并刻意倒序返回以验证保序逻辑
        params = stmt.compile().params
        requested: set[str] = set()
        for val in params.values():
            if isinstance(val, (list, tuple, set)):
                requested.update(str(v) for v in val)
            elif isinstance(val, str):
                requested.add(val)
        matched = [row for rid, row in reversed(list(self.store.items())) if rid in requested]
        return _FakeMappingsResult(matched)


def _sample_store() -> dict[str, dict]:
    return {
        "REV-A001": {
            "review_id": "REV-A001",
            "sku": "SKU-A",
            "product_name": "AeroSound Pro X",
            "platform": "Amazon",
            "rating": 2,
            "title": "Battery drains too fast",
            "content": "With ANC enabled the right bud dies in under 3 hours.",
            "language": "en",
            "helpful_votes": 14,
            "review_date": date(2026, 8, 12),
        },
        "REV-B002": {
            "review_id": "REV-B002",
            "sku": "SKU-B",
            "product_name": "PulseBeat Air 3",
            "platform": "Amazon",
            "rating": 1,
            "title": "蓝牙频繁断连",
            "content": "通勤坐地铁时隔几分钟就断连一次，非常影响听歌。",
            "language": "zh",
            "helpful_votes": 9,
            "review_date": date(2026, 9, 3),
        },
    }


@pytest.mark.asyncio
async def test_reviews_by_ids_batch_order_and_missing_ids() -> None:
    """验证单次批量查询、入参去重保序返回、缺失 ID 标记，且严禁暴露 aspect_hint。"""
    fake_db = _FakeAsyncSession(_sample_store())

    async def _override_get_db():
        yield fake_db

    app.dependency_overrides[get_db] = _override_get_db
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/api/reviews/by-ids",
                json={"review_ids": [" REV-A001 ", "REV-MISSING", "REV-B002", "REV-A001"]},
            )
    finally:
        app.dependency_overrides.clear()

    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 2
    assert [item["review_id"] for item in body["items"]] == ["REV-A001", "REV-B002"]
    assert body["missing_ids"] == ["REV-MISSING"]

    # 校验核心原评字段完整，且不包含离线真值 aspect_hint
    first = body["items"][0]
    assert first["sku"] == "SKU-A"
    assert first["rating"] == 2
    assert first["language"] == "en"
    assert first["review_date"] == "2026-08-12"
    assert "aspect_hint" not in first

    # 确认仅执行了 1 条 IN 批量查询（无 N+1），且 SQL 不查询 aspect_hint
    assert len(fake_db.executed_sql) == 1
    assert "IN" in fake_db.executed_sql[0].upper()
    assert "aspect_hint" not in fake_db.executed_sql[0]


@pytest.mark.asyncio
async def test_reviews_by_ids_validation_limits() -> None:
    """验证空列表、全空白列表以及超过 100 条上限时均返回 422；恰好 100 条允许通过。"""
    fake_db = _FakeAsyncSession(_sample_store())

    async def _override_get_db():
        yield fake_db

    app.dependency_overrides[get_db] = _override_get_db
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            resp_empty = await client.post("/api/reviews/by-ids", json={"review_ids": []})
            resp_blank = await client.post("/api/reviews/by-ids", json={"review_ids": ["  ", ""]})
            resp_over = await client.post(
                "/api/reviews/by-ids",
                json={"review_ids": [f"REV-A{i:03d}" for i in range(1, 102)]},
            )
            resp_exact_100 = await client.post(
                "/api/reviews/by-ids",
                json={"review_ids": [f"REV-A{i:03d}" for i in range(1, 101)]},
            )
    finally:
        app.dependency_overrides.clear()

    assert resp_empty.status_code == 422
    assert resp_blank.status_code == 422
    assert resp_over.status_code == 422
    assert resp_exact_100.status_code == 200
    assert resp_exact_100.json()["total"] == 1


@pytest.mark.asyncio
async def test_get_presets_returns_three_aligned_scenarios() -> None:
    """验证 GET /api/presets 返回 200 且包含 3 个结构完整、对齐真实 SKU 的快捷预设。"""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/api/presets")

    assert resp.status_code == 200
    body = resp.json()
    presets = body["presets"]
    available_skus = {item["sku"] for item in body["available_skus"]}

    assert available_skus == {"SKU-A", "SKU-B", "SKU-C", "SKU-D"}
    assert len(presets) == 3

    for preset in presets:
        assert preset["id"]
        assert preset["title"]
        assert preset["description"]
        assert preset["focus"]
        assert isinstance(preset["skus"], list) and len(preset["skus"]) >= 1
        assert set(preset["skus"]).issubset(available_skus)

    # 覆盖：4 竞品全量、单品深度剖析、双竞品续航与佩戴对比
    assert len(presets[0]["skus"]) == 4
    assert len(presets[1]["skus"]) == 1
    assert len(presets[2]["skus"]) == 2
