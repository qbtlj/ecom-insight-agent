"""亚马逊德国站评论 HTML 解析脚本（scripts/parse_amazon_html.py）单元测试。"""

from __future__ import annotations

import csv
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.parse_amazon_html import (  # noqa: E402
    CSV_COLUMNS,
    clean_text,
    main,
    parse_german_date,
    parse_german_helpful_votes,
    parse_german_rating,
    parse_review_language,
)


def test_german_date_helpful_rating_and_language_parsers() -> None:
    """覆盖德语月份日期、星级、有用数、语言映射与噪声清理。"""
    # 1. 覆盖全部关键德语月份（含 März / Mai / Juni / Juli / Oktober / Dezember）
    assert parse_german_date("Bewertet in Deutschland am 6. Dezember 2026") == "2026-12-06"
    assert parse_german_date("Bewertet in Frankreich am 25. November 2025") == "2025-11-25"
    assert parse_german_date("Bewertet in den Niederlanden am 24. März 2026") == "2026-03-24"
    assert parse_german_date("Bewertet in Italien am 1. Mai 2026") == "2026-05-01"
    assert parse_german_date("Bewertet in Spanien am 12. Juni 2026") == "2026-06-12"
    assert parse_german_date("Bewertet in Belgien am 19. Juli 2026") == "2026-07-19"
    assert parse_german_date("Bewertet in Deutschland am 30. Oktober 2026") == "2026-10-30"
    assert parse_german_date("无效日期") == ""

    # 2. 星级与有用数
    assert parse_german_rating("5,0 von 5 Sternen") == 5
    assert parse_german_rating("2,0 von 5 Sternen") == 2
    assert parse_german_helpful_votes("Eine Person fand dies hilfreich") == 1
    assert parse_german_helpful_votes("7 Personen fanden dies hilfreich") == 7
    assert parse_german_helpful_votes("") == 0

    # 3. 跨站语言映射与默认 de
    assert parse_review_language("Ursprüngliche Sprache: Französisch, übersetzt von Amazon") == "fr"
    assert parse_review_language("Ursprüngliche Sprache: Italienisch, übersetzt von Amazon") == "it"
    assert parse_review_language("Ursprüngliche Sprache: Spanisch, übersetzt von Amazon") == "es"
    assert parse_review_language("Ursprüngliche Sprache: Englisch, übersetzt von Amazon") == "en"
    assert parse_review_language("Ursprüngliche Sprache: Niederländisch, übersetzt von Amazon") == "nl"
    assert parse_review_language("Ursprüngliche Sprache: Schwedisch, übersetzt von Amazon") == "sv"
    assert parse_review_language("Rezensionen auf Deutsch übersetzen") == "en"
    assert parse_review_language("无语言标注的德国本土评论") == "de"

    # 4. 噪声清理
    noisy = "\u200b5,0 von 5 Sternen Super Tablet! Original anzeigen Übersetzung melden Melden"
    assert clean_text(noisy) == "Super Tablet!"


def test_parse_amazon_html_domestic_foreign_video_noise_and_dedup(tmp_path: Path) -> None:
    """验证同时抽取德本土+跨站评论、过滤内嵌视频噪声并按 (sku, content, review_date) 去重。"""
    sample_html = """<!DOCTYPE html>
    <html>
    <head>
      <link rel="canonical" href="https://www.amazon.de/Test-Tablet/portal/customer-reviews/B0TEST1234" />
      <title>Amazon.de:Kundenrezensionen: MockPad 10 Zoll Tablet</title>
    </head>
    <body>
      <a data-testid="arp-product-title-link" href="/dp/B0TEST1234">MockPad 10 Zoll Android 15</a>
      <a data-testid="arp-product-byline-link" href="/s?k=MockBrand">MockBrand</a>

      <h3>Aus Deutschland</h3>
      <article data-testid="arp-review" data-review-id="R1">
        <span data-testid="arp-review-stars"><span aria-label="5,0 von 5 Sternen"></span></span>
        <span data-testid="arp-review-title">\u200bSehr gutes Tablet</span>
        <div data-testid="arp-review-date">Bewertet in Deutschland am 6. Dezember 2026</div>
        <div data-testid="arp-review-body">
          <div class="arp-rich-review-content">Läuft flüssig.<br>Akku hält lange.</div>
        </div>
        <div class="arp-review-helpful">Eine Person fand dies hilfreich</div>
      </article>

      <h3>Aus anderen Ländern</h3>
      <article data-testid="arp-review" data-review-id="R2">
        <span data-testid="arp-review-stars"><span aria-label="2,0 von 5 Sternen"></span></span>
        <span data-testid="arp-review-title">Akku schwach</span>
        <div data-testid="arp-review-date">Bewertet in Frankreich am 24. März 2026</div>
        <div data-testid="arp-review-body">
          <div class="arp-review-inline-video"><script>var x=1;</script>Medien konnten nicht geladen werden.</div>
          <div class="arp-rich-review-content">Akku entlädt sich sehr schnell.</div>
        </div>
        <div class="arp-review-helpful">7 Personen fanden dies hilfreich</div>
        <div class="arp-review-translation">Ursprüngliche Sprache: Französisch, übersetzt von Amazon Original anzeigen</div>
      </article>

      <!-- 与 R1 同内容的重复评论，应被自动去重 -->
      <article data-testid="arp-review" data-review-id="R1_DUP">
        <span data-testid="arp-review-stars"><span aria-label="5,0 von 5 Sternen"></span></span>
        <span data-testid="arp-review-title">Sehr gutes Tablet</span>
        <div data-testid="arp-review-date">Bewertet in Deutschland am 6. Dezember 2026</div>
        <div data-testid="arp-review-body">
          <div class="arp-rich-review-content">Läuft flüssig.<br>Akku hält lange.</div>
        </div>
      </article>
    </body>
    </html>
    """
    html_file = tmp_path / "sample.html"
    out_csv = tmp_path / "out.csv"
    html_file.write_text(sample_html, encoding="utf-8")

    main(["--html", str(html_file), "--out", str(out_csv), "--price", "99.99"])

    with out_csv.open("r", encoding="utf-8", newline="") as fp:
        reader = csv.DictReader(fp)
        assert reader.fieldnames == CSV_COLUMNS
        rows = list(reader)

    assert len(rows) == 2
    r1, r2 = rows
    assert r1["sku"] == "B0TEST1234"
    assert r1["product_name"] == "MockPad 10 Zoll Android 15"
    assert r1["brand"] == "MockBrand"
    assert r1["category"] == "充电宝"
    assert r1["price"] == "99.99"
    assert r1["platform"] == "Amazon-DE"
    assert r1["rating"] == "5"
    assert r1["title"] == "Sehr gutes Tablet"
    assert r1["content"] == "Läuft flüssig. Akku hält lange."
    assert r1["review_date"] == "2026-12-06"
    assert r1["helpful_votes"] == "1"
    assert r1["language"] == "de"

    assert r2["rating"] == "2"
    assert r2["content"] == "Akku entlädt sich sehr schnell."
    assert "Medien" not in r2["content"]
    assert r2["review_date"] == "2026-03-24"
    assert r2["helpful_votes"] == "7"
    assert r2["language"] == "fr"
