"""静态单页前端入口（GET / 与 /static/app.js）基础可用性测试。"""

from __future__ import annotations

import sys
from pathlib import Path

import httpx
import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.main import app  # noqa: E402


@pytest.mark.asyncio
async def test_index_html_and_static_js_served() -> None:
    """验证 GET / 返回 200 HTML 页面，且静态脚本 /static/app.js 可正常访问。"""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp_html = await client.get("/")
        resp_js = await client.get("/static/app.js")

    assert resp_html.status_code == 200
    assert "text/html" in resp_html.headers["content-type"]
    assert "电商评论痛点挖掘与竞品洞察" in resp_html.text
    assert "echarts" in resp_html.text
    assert 'id="chart-section"' in resp_html.text
    assert 'id="evidence-drawer"' in resp_html.text
    assert "/static/app.js" in resp_html.text

    assert resp_js.status_code == 200
    assert "parseSseStream" in resp_js.text
    assert "handleSseEvent" in resp_js.text
    assert "renderPainPointChart" in resp_js.text
    assert "openEvidenceDrawer" in resp_js.text
    assert "/api/analyze/stream" in resp_js.text
    assert "/api/reviews/by-ids" in resp_js.text
