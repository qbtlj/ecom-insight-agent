"""原评批量溯源接口（POST /api/reviews/by-ids）与快捷预设（GET /api/presets）单测。"""

from __future__ import annotations

import json
import logging
import sys
from datetime import date
from pathlib import Path

import httpx
import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.api import reviews as reviews_api  # noqa: E402
from app.db.session import get_db  # noqa: E402
from app.main import app  # noqa: E402
from app.prompts.analysis import (  # noqa: E402
    MAP_BATCH_SYSTEM_PROMPT,
    REDUCE_INSIGHT_SYSTEM_PROMPT,
    SINGLE_COMPETITOR_SYSTEM_PROMPT,
    SYNTHESIS_REPORT_SYSTEM_PROMPT,
    build_synthesis_report_messages,
)
from app.schemas.insight import CompetitorInsight  # noqa: E402
from app.services import redis_guard  # noqa: E402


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

    assert {"SKU-A", "SKU-B", "SKU-C", "SKU-D"}.issubset(available_skus)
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


class _FakeProductsSession:
    """轻量 Mock 会话：按需模拟 products 表动态返回或空库。"""

    def __init__(self, product_rows: list[dict]) -> None:
        self._rows = product_rows

    async def execute(self, _stmt) -> _FakeMappingsResult:
        return _FakeMappingsResult(self._rows)


class _FakeTranslateRedis:
    """支持 mget/set 的轻量内存 Redis，用于验证 7 天原评翻译缓存。"""

    def __init__(self, initial: dict[str, str] | None = None) -> None:
        self.kv: dict[str, str] = dict(initial or {})
        self.ttls: dict[str, int] = {}

    async def mget(self, keys: list[str]) -> list[str | None]:
        return [self.kv.get(k) for k in keys]

    async def set(self, key: str, value: str, ex: int | None = None) -> bool:
        self.kv[key] = value
        if ex is not None:
            self.ttls[key] = ex
        return True


def test_multi_category_prompts_and_dynamic_report_title() -> None:
    """验证多品类/多语种 Prompt 通用化，以及汇总报告标题按品类动态生成与兜底。"""
    for prompt in (
        SINGLE_COMPETITOR_SYSTEM_PROMPT,
        MAP_BATCH_SYSTEM_PROMPT,
        REDUCE_INSIGHT_SYSTEM_PROMPT,
        SYNTHESIS_REPORT_SYSTEM_PROMPT,
    ):
        assert "TWS 主动降噪蓝牙耳机赛道" not in prompt
        assert "中英文" not in prompt

    powerbank_insight = CompetitorInsight(
        sku="B0BYNZXFM2",
        product_name="Anker Prime Powerbank 20000mAh 200W",
        category="充电宝",
        platform="Amazon-DE",
        price=84.99,
        total_reviews=95,
        sentiment_summary="高功率输出表现突出，但部分用户反馈重量与耐用性问题",
    )
    earbud_insight = CompetitorInsight(
        sku="SKU-A",
        product_name="AeroSound Pro X",
        category="TWS 主动降噪蓝牙耳机",
        platform="Amazon",
        price=59.99,
        total_reviews=110,
        sentiment_summary="降噪出色但续航缩水",
    )
    no_cat_insight = CompetitorInsight(
        sku="SKU-X",
        product_name="Generic Product",
        platform="Amazon",
        price=19.99,
        total_reviews=20,
        sentiment_summary="一般",
    )

    msg_pb_single = build_synthesis_report_messages([powerbank_insight])[1]["content"]
    msg_earbud_single = build_synthesis_report_messages([earbud_insight])[1]["content"]
    msg_fallback_single = build_synthesis_report_messages([no_cat_insight])[1]["content"]

    assert "# 充电宝 单品深度痛点报告" in msg_pb_single
    assert "# TWS 主动降噪蓝牙耳机 单品深度痛点报告" in msg_earbud_single
    assert "# 电商单品深度痛点报告" in msg_fallback_single

    # 多竞品（>= 2 款）保持竞品痛点洞察报告标题
    pb_2 = powerbank_insight.model_copy(update={"sku": "B0CXHNGDC1"})
    earbud_2 = earbud_insight.model_copy(update={"sku": "SKU-B"})
    no_cat_2 = no_cat_insight.model_copy(update={"sku": "SKU-Y"})
    assert "# 充电宝 竞品痛点洞察报告" in build_synthesis_report_messages([powerbank_insight, pb_2])[1]["content"]
    assert "# TWS 主动降噪蓝牙耳机 竞品痛点洞察报告" in build_synthesis_report_messages([earbud_insight, earbud_2])[1]["content"]
    assert "# 电商竞品痛点洞察报告" in build_synthesis_report_messages([no_cat_insight, no_cat_2])[1]["content"]


@pytest.mark.asyncio
async def test_get_presets_dynamic_db_skus_and_empty_fallback() -> None:
    """验证 GET /api/presets 动态返回 products 表中新入库的亚马逊充电宝 SKU，空库时回退默认列表。"""
    db_products = [
        {"sku": "B0BYNZXFM2", "name": "Anker Prime Powerbank 20000mAh 200W", "category": "充电宝", "platform": "Amazon-DE", "price": 84.99},
        {"sku": "SKU-A", "name": "AeroSound Pro X", "platform": "Amazon", "price": 59.99},
    ]

    async def _override_dynamic():
        yield _FakeProductsSession(db_products)

    async def _override_empty():
        yield _FakeProductsSession([])

    transport = httpx.ASGITransport(app=app)
    try:
        app.dependency_overrides[get_db] = _override_dynamic
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            resp_dyn = await client.get("/api/presets")

        app.dependency_overrides[get_db] = _override_empty
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            resp_empty = await client.get("/api/presets")
    finally:
        app.dependency_overrides.clear()

    assert resp_dyn.status_code == 200
    dyn_body = resp_dyn.json()
    assert len(dyn_body["presets"]) == 3
    assert [item["sku"] for item in dyn_body["available_skus"]] == ["B0BYNZXFM2", "SKU-A"]
    assert [item["category"] for item in dyn_body["available_skus"]] == ["充电宝", ""]

    assert resp_empty.status_code == 200
    empty_items = resp_empty.json()["available_skus"]
    assert {item["sku"] for item in empty_items} == {"SKU-A", "SKU-B", "SKU-C", "SKU-D"}
    assert all(item["category"] == "TWS 主动降噪蓝牙耳机" for item in empty_items)


@pytest.mark.asyncio
async def test_reviews_by_ids_translate_cache_batch_llm_and_fail_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 translate=True：缓存命中跳过 LLM、未命中单次批量翻译并写 7 天缓存、中文原评不翻译、异常静默降级。"""
    store = {
        "REV-DE1": {
            "review_id": "REV-DE1",
            "sku": "B0BYNZXFM2",
            "product_name": "Anker Prime Powerbank",
            "platform": "Amazon-DE",
            "rating": 5,
            "title": "Tolle Powerbank",
            "content": "Lädt Laptop und Handy sehr schnell.",
            "language": "de",
            "helpful_votes": 2,
            "review_date": date(2026, 12, 6),
        },
        "REV-FR1": {
            "review_id": "REV-FR1",
            "sku": "B0BYNZXFM2",
            "product_name": "Anker Prime Powerbank",
            "platform": "Amazon-DE",
            "rating": 1,
            "title": "Mehr laden",
            "content": "Die Powerbank lädt nicht mehr.",
            "language": "fr",
            "helpful_votes": 0,
            "review_date": date(2026, 9, 22),
        },
        "REV-ZH1": {
            "review_id": "REV-ZH1",
            "sku": "SKU-B",
            "product_name": "PulseBeat Air 3",
            "platform": "Amazon",
            "rating": 2,
            "title": "蓝牙断连",
            "content": "地铁上经常断连。",
            "language": "zh",
            "helpful_votes": 4,
            "review_date": date(2026, 8, 1),
        },
    }
    fake_db = _FakeAsyncSession(store)
    fake_redis = _FakeTranslateRedis(
        initial={
            "review_zh:REV-DE1": json.dumps(
                {"title_zh": "很棒的平板", "content_zh": "日常使用很流畅。"},
                ensure_ascii=False,
            )
        }
    )
    llm_calls: list[list[str]] = []

    async def _mock_batch_translate(missed_items):
        llm_calls.append([it.review_id for it in missed_items])
        return {
            "REV-FR1": {
                "title_zh": "无法充电",
                "content_zh": "平板已经充不进电了。",
            }
        }

    async def _override_get_db():
        yield fake_db

    monkeypatch.setattr(redis_guard, "get_redis_client", lambda: fake_redis)
    monkeypatch.setattr(reviews_api, "_batch_translate_via_llm", _mock_batch_translate)
    app.dependency_overrides[get_db] = _override_get_db

    transport = httpx.ASGITransport(app=app)
    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. 正常翻译：REV-DE1 走缓存，仅 REV-FR1 调 1 次 LLM，REV-ZH1 跳过
            resp = await client.post(
                "/api/reviews/by-ids",
                json={"review_ids": ["REV-DE1", "REV-FR1", "REV-ZH1"], "translate": True},
            )
            assert resp.status_code == 200
            by_id = {it["review_id"]: it for it in resp.json()["items"]}
            assert llm_calls == [["REV-FR1"]]
            assert by_id["REV-DE1"]["title_zh"] == "很棒的平板"
            assert by_id["REV-DE1"]["content_zh"] == "日常使用很流畅。"
            assert by_id["REV-FR1"]["title_zh"] == "无法充电"
            assert by_id["REV-FR1"]["content_zh"] == "平板已经充不进电了。"
            assert by_id["REV-ZH1"]["title_zh"] is None
            assert by_id["REV-ZH1"]["content_zh"] is None
            assert "review_zh:REV-FR1" in fake_redis.kv
            assert fake_redis.ttls["review_zh:REV-FR1"] == reviews_api.TRANSLATION_CACHE_TTL_SECONDS

            # 2. Fail-Open：Redis 故障 + LLM 超时时仍正常返回原评且译文为 None
            class _BrokenRedis:
                async def mget(self, _keys):
                    raise RedisConnectionError("redis down")

                async def set(self, *_a, **_kw):
                    raise RedisConnectionError("redis down")

            async def _failing_translate(_items):
                raise TimeoutError("simulated translate timeout")

            monkeypatch.setattr(redis_guard, "get_redis_client", lambda: _BrokenRedis())
            monkeypatch.setattr(reviews_api, "_batch_translate_via_llm", _failing_translate)

            resp_fail_open = await client.post(
                "/api/reviews/by-ids",
                json={"review_ids": ["REV-FR1"], "translate": True},
            )
    finally:
        app.dependency_overrides.clear()

    assert resp_fail_open.status_code == 200
    item = resp_fail_open.json()["items"][0]
    assert item["content"] == "Die Powerbank lädt nicht mehr."
    assert item["title_zh"] is None
    assert item["content_zh"] is None


@pytest.mark.asyncio
async def test_reviews_translate_concurrent_batches_partial_success(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """验证未命中条目按每批 2 条并发翻译：单批 TimeoutError 仅记异常类名日志，其余批次照常回填并写缓存。"""
    assert reviews_api.TRANSLATION_TIMEOUT_SECONDS == 30.0
    assert reviews_api.TRANSLATION_BATCH_SIZE == 2
    assert reviews_api.TRANSLATION_MAX_CONCURRENCY == 4

    store = {
        f"REV-DE{i}": {
            "review_id": f"REV-DE{i}",
            "sku": "B0BYNZXFM2",
            "product_name": "Anker Prime Powerbank",
            "platform": "Amazon-DE",
            "rating": 2,
            "title": f"Titel {i}",
            "content": f"Inhalt {i}",
            "language": "de",
            "helpful_votes": 1,
            "review_date": date(2026, 12, 1),
        }
        for i in range(1, 6)
    }
    fake_db = _FakeAsyncSession(store)
    fake_redis = _FakeTranslateRedis()
    batch_sizes: list[int] = []

    async def _mock_partial_translate(batch):
        batch_sizes.append(len(batch))
        ids = [it.review_id for it in batch]
        # 故意让包含 REV-DE3 的第 2 批抛出空消息 TimeoutError
        if "REV-DE3" in ids:
            raise TimeoutError()
        return {
            rid: {"title_zh": f"标题{rid}", "content_zh": f"译文{rid}"}
            for rid in ids
        }

    async def _override_get_db():
        yield fake_db

    monkeypatch.setattr(redis_guard, "get_redis_client", lambda: fake_redis)
    monkeypatch.setattr(reviews_api, "_batch_translate_via_llm", _mock_partial_translate)
    app.dependency_overrides[get_db] = _override_get_db

    transport = httpx.ASGITransport(app=app)
    try:
        with caplog.at_level(logging.WARNING):
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                resp = await client.post(
                    "/api/reviews/by-ids",
                    json={"review_ids": [f"REV-DE{i}" for i in range(1, 6)], "translate": True},
                )
    finally:
        app.dependency_overrides.clear()

    assert resp.status_code == 200
    assert sorted(batch_sizes) == [1, 2, 2]  # 5 条切成 2 + 2 + 1 共 3 批

    by_id = {it["review_id"]: it for it in resp.json()["items"]}
    # 第 1 批（DE1, DE2）与第 3 批（DE5）成功回填并写入 Redis，第 2 批（DE3, DE4）静默降级为 None
    for ok_id in ("REV-DE1", "REV-DE2", "REV-DE5"):
        assert by_id[ok_id]["content_zh"] == f"译文{ok_id}"
        assert f"review_zh:{ok_id}" in fake_redis.kv
    for failed_id in ("REV-DE3", "REV-DE4"):
        assert by_id[failed_id]["content_zh"] is None
        assert f"review_zh:{failed_id}" not in fake_redis.kv
    assert any("TimeoutError:" in rec.message for rec in caplog.records)
