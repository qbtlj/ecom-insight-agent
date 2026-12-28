"""亚马逊德国站（Amazon.de）评论页 HTML 解析脚本，输出可直接对接 import_public_reviews.py 的标准 CSV。

用法:
    .venv/bin/python scripts/parse_amazon_html.py
    .venv/bin/python scripts/parse_amazon_html.py --html "data/xxx.html" --out data/amazon_de_4_powerbanks.csv
    .venv/bin/python scripts/parse_amazon_html.py --dir data --out data/amazon_de_4_powerbanks.csv --price 59.98
"""

from __future__ import annotations

import argparse
import csv
import re
from collections import Counter
from datetime import date
from pathlib import Path

from bs4 import BeautifulSoup, Tag

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DATA_DIR = PROJECT_ROOT / "data"
DEFAULT_OUTPUT_CSV = DEFAULT_DATA_DIR / "amazon_de_4_powerbanks.csv"

CSV_COLUMNS = [
    "sku",
    "product_name",
    "brand",
    "category",
    "price",
    "platform",
    "rating",
    "title",
    "content",
    "review_date",
    "helpful_votes",
    "language",
]

# 全部 12 个德语月份名称映射
GERMAN_MONTHS: dict[str, int] = {
    "januar": 1,
    "februar": 2,
    "märz": 3,
    "maerz": 3,
    "april": 4,
    "mai": 5,
    "juni": 6,
    "juli": 7,
    "august": 8,
    "september": 9,
    "oktober": 10,
    "november": 11,
    "dezember": 12,
}

# 跨站评论 “Ursprüngliche Sprache: ...” 映射表（未标注默认 de）
LANGUAGE_MAP: dict[str, str] = {
    "deutsch": "de",
    "englisch": "en",
    "französisch": "fr",
    "franzoesisch": "fr",
    "italienisch": "it",
    "spanisch": "es",
    "niederländisch": "nl",
    "niederlaendisch": "nl",
    "schwedisch": "sv",
    "polnisch": "pl",
    "portugiesisch": "pt",
    "türkisch": "tr",
    "tuerkisch": "tr",
    "japanisch": "ja",
    "chinesisch": "zh",
}

_ZERO_WIDTH_RE = re.compile(r"[\u200b\u200c\u200d\ufeff]")
_RATING_RE = re.compile(r"(\d(?:[.,]\d)?)\s*(?:von\s*5\s*Sternen|out\s*of\s*5\s*stars)", re.I)
_STAR_CLASS_RE = re.compile(r"a-star-(?:small-)?(\d)")
_DE_DATE_RE = re.compile(r"(\d{1,2})\.\s*([A-Za-zÄÖÜäöüß]+)\s+(\d{4})")
_ORIG_LANG_RE = re.compile(r"Ursprüngliche Sprache:\s*([A-Za-zÄÖÜäöüß]+)", re.I)
_HELPFUL_NUM_RE = re.compile(r"([\d.]+)\s+Personen\s+fanden\s+dies\s+hilfreich", re.I)

# 亚马逊页面嵌套星级与按钮噪声正则
_NOISE_PATTERNS = [
    re.compile(r"\b\d(?:[.,]\d)?\s*von\s*5\s*Sternen\b", re.I),
    re.compile(r"\b\d(?:[.,]\d)?\s*out\s*of\s*5\s*stars\b", re.I),
    re.compile(r"(?:Die\s+)?Medien\s+konnten\s+nicht\s+geladen\s+werden\.?", re.I),
    re.compile(r"\bOriginal\s+anzeigen\b", re.I),
    re.compile(r"\bÜbersetzung\s+melden\b", re.I),
    re.compile(r"\bAls\s+hilfreich\s+markiert\b", re.I),
    re.compile(r"\bMelden\b"),
]


# ---------------------------------------------------------------------------
# 1. 字段清洗与解析辅助函数
# ---------------------------------------------------------------------------


def clean_text(raw: str) -> str:
    """去除零宽字符、嵌套星级文案与亚马逊页面按钮噪声，规整空白。"""
    text = _ZERO_WIDTH_RE.sub("", raw or "")
    for pat in _NOISE_PATTERNS:
        text = pat.sub("", text)
    return re.sub(r"\s+", " ", text).strip()


def parse_german_rating(raw: str, class_names: str = "") -> int | None:
    """解析德语/英语星级文案（如 '5,0 von 5 Sternen'）为 1~5 整数。"""
    match = _RATING_RE.search(raw or "")
    if match:
        score = int(round(float(match.group(1).replace(",", "."))))
        return score if 1 <= score <= 5 else None
    cls_match = _STAR_CLASS_RE.search(class_names or "")
    if cls_match:
        score = int(cls_match.group(1))
        return score if 1 <= score <= 5 else None
    return None


def parse_german_date(raw: str) -> str:
    """解析德语日期（如 'Bewertet in Deutschland am 6. Dezember 2026'）为 YYYY-MM-DD。"""
    match = _DE_DATE_RE.search(raw or "")
    if not match:
        return ""
    day, month_name, year = int(match.group(1)), match.group(2).lower(), int(match.group(3))
    month = GERMAN_MONTHS.get(month_name)
    if month is None:
        return ""
    try:
        return date(year, month, day).isoformat()
    except ValueError:
        return ""


def parse_german_helpful_votes(raw: str) -> int:
    """解析德语有用数：'Eine Person fand dies hilfreich'->1，'7 Personen...'->7，无则 0。"""
    text = (raw or "").strip()
    if not text:
        return 0
    if re.search(r"Eine\s+Person\s+fand\s+dies\s+hilfreich", text, re.I):
        return 1
    match = _HELPFUL_NUM_RE.search(text)
    if match:
        return int(match.group(1).replace(".", ""))
    return 0


def parse_review_language(raw: str) -> str:
    """从 'Ursprüngliche Sprache: ...' 提取语言码；未翻译但含德译按钮时标为 'en'，其余默认 'de'。"""
    text = raw or ""
    match = _ORIG_LANG_RE.search(text)
    if match:
        lang_name = match.group(1).strip().lower()
        return LANGUAGE_MAP.get(lang_name, "de")
    if re.search(r"auf\s+Deutsch\s+übersetzen", text, re.I):
        return "en"
    return "de"


# ---------------------------------------------------------------------------
# 2. HTML 商品元信息与评论卡片抽取
# ---------------------------------------------------------------------------


def extract_product_meta(soup: BeautifulSoup, args: argparse.Namespace) -> dict[str, str]:
    """从页面头部自动提取 ASIN、商品名与品牌，并用命令行参数覆盖或兜底。"""
    # 1. 优先从 canonical / 商品主链接提取 10 位 ASIN，避免误抓底部推荐位 ASIN
    asin = (args.sku or "").strip()
    if not asin:
        candidates: list[str] = []
        canonical = soup.find("link", rel="canonical")
        if canonical and canonical.get("href"):
            candidates.append(str(canonical["href"]))
        for tid in ("arp-product-image-link", "arp-product-title-link"):
            node = soup.find(attrs={"data-testid": tid})
            if node and node.get("href"):
                candidates.append(str(node["href"]))
        candidates.append(str(soup))
        for src in candidates:
            m = re.search(r"/(?:portal/customer-reviews|product-reviews|dp)/([A-Z0-9]{10})", src)
            if m:
                asin = m.group(1)
                break

    # 2. 提取商品标题（优先 arp-product-title-link，其次 <title>）
    title_node = soup.select_one('[data-testid="arp-product-title-link"], [data-hook="product-link"]')
    product_name = clean_text(title_node.get_text(" ", strip=True)) if title_node else ""
    if not product_name and soup.title:
        raw_title = soup.title.get_text(" ", strip=True)
        product_name = re.sub(r"^Amazon\.de\s*:\s*Kundenrezensionen\s*:\s*", "", raw_title).strip()

    # 3. 提取品牌（命令行 --brand 优先，其次自动读取 byline）
    brand_node = soup.select_one('[data-testid="arp-product-byline-link"], [data-hook="cr-product-byline"] a')
    detected_brand = clean_text(brand_node.get_text(" ", strip=True)) if brand_node else ""

    return {
        "sku": asin or "UNKNOWN-ASIN",
        "product_name": (product_name or f"Amazon DE Product {asin}")[:255],
        "brand": (args.brand or detected_brand or "Unknown")[:128],
        "category": args.category,
        "price": str(args.price),
        "platform": args.platform,
    }


def _extract_body_text(card: Tag) -> str:
    """提取评论正文：优先直取富文本节点，剥离嵌入式视频播放器脚本与控件噪声。"""
    rich = card.select_one(".arp-rich-review-content")
    target = rich or card.select_one('[data-testid="arp-review-body"], [data-hook="review-body"]')
    if target is None:
        return ""

    # 拷贝片段后再移除内嵌视频、脚本和样式，避免修改原 DOM
    fragment = BeautifulSoup(str(target), "html.parser")
    for junk in fragment.select("script, style, video, .arp-review-inline-video, .cr-video-desktop"):
        junk.decompose()
    for br in fragment.find_all("br"):
        br.replace_with(" ")
    return clean_text(fragment.get_text(" ", strip=True))


def parse_review_card(card: Tag, meta: dict[str, str]) -> dict[str, str | int] | None:
    """解析单张评论卡片（同时兼容德本土与跨站聚合卡片）。"""
    # 1. 星级：优先读 aria-label，其次读经典 a-icon-alt 与星级 class
    star_node = card.select_one('[data-testid="arp-review-stars"], [data-hook="review-star-rating"], [data-hook="cmps-review-star-rating"]')
    star_label = ""
    star_classes = ""
    if star_node:
        img_span = star_node.find(attrs={"aria-label": True})
        star_label = str(img_span["aria-label"]) if img_span else star_node.get_text(" ", strip=True)
        star_classes = " ".join(
            cls for el in star_node.find_all(class_=True) for cls in el.get("class", [])
        )
    rating = parse_german_rating(star_label, star_classes)

    # 2. 标题、正文、日期
    title_node = card.select_one('[data-testid="arp-review-title"], [data-hook="review-title"]')
    title = clean_text(title_node.get_text(" ", strip=True)) if title_node else ""
    content = _extract_body_text(card)
    date_node = card.select_one('[data-testid="arp-review-date"], [data-hook="review-date"]')
    review_date = parse_german_date(date_node.get_text(" ", strip=True) if date_node else "")

    if rating is None or not content or not review_date:
        return None

    # 3. 有用数与原始语言（仅在卡片自身有用数与翻译区块中查找，避免误匹配按钮）
    helpful_node = card.select_one('.arp-review-helpful, [data-hook="helpful-vote-statement"]')
    helpful_votes = parse_german_helpful_votes(helpful_node.get_text(" ", strip=True) if helpful_node else "")
    trans_node = card.select_one(".arp-review-translation")
    language = parse_review_language(trans_node.get_text(" ", strip=True) if trans_node else card.get_text(" ", strip=True))

    return {
        **meta,
        "rating": rating,
        "title": title[:255],
        "content": content,
        "review_date": review_date,
        "helpful_votes": helpful_votes,
        "language": language,
    }


def parse_html_file(html_path: Path, args: argparse.Namespace) -> list[dict[str, str | int]]:
    """解析单个亚马逊评论 HTML 文件，覆盖德国本土与跨站聚合两条评论列表。"""
    raw_html = html_path.read_text(encoding="utf-8", errors="replace")
    soup = BeautifulSoup(raw_html, "html.parser")
    meta = extract_product_meta(soup, args)

    # 新版 Amazon DE 统一为 article[data-testid="arp-review"]（覆盖本土与跨站）；兜底兼容旧版 data-hook="review"
    cards = soup.select('article[data-testid="arp-review"]')
    if not cards:
        cards = soup.select('[data-hook="review"]')

    rows: list[dict[str, str | int]] = []
    for card in cards:
        parsed = parse_review_card(card, meta)
        if parsed is not None:
            rows.append(parsed)
    return rows


# ---------------------------------------------------------------------------
# 3. 命令行入口与终端统计输出
# ---------------------------------------------------------------------------


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="解析亚马逊德国站评论页 HTML 为标准入库 CSV。")
    parser.add_argument("--html", type=Path, default=None, help="单个 HTML 文件路径")
    parser.add_argument("--dir", type=Path, default=None, help="批量解析目录（扫描其中全部 .html 文件）")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUTPUT_CSV, help="输出 CSV 路径")
    parser.add_argument("--sku", type=str, default="", help="手动覆盖 10 位 ASIN / SKU")
    parser.add_argument("--brand", type=str, default="", help="手动覆盖品牌名（留空自动提取）")
    parser.add_argument("--category", type=str, default="充电宝", help="商品类目（默认：充电宝）")
    parser.add_argument("--price", type=str, default="0.00", help="商品价格（默认：0.00）")
    parser.add_argument("--platform", type=str, default="Amazon-DE", help="平台标识（默认：Amazon-DE）")
    return parser.parse_args(argv)


def _print_summary(rows: list[dict[str, str | int]], out_path: Path, file_count: int, dup_count: int) -> None:
    rating_dist = Counter(r["rating"] for r in rows)
    lang_dist = Counter(r["language"] for r in rows)
    dates = sorted(str(r["review_date"]) for r in rows)
    date_range = f"{dates[0]} ~ {dates[-1]}" if dates else "N/A"

    print("=" * 76)
    print(f"Amazon.de HTML 解析完成 | 文件数: {file_count} | 输出: {out_path}")
    print("-" * 76)
    print(f"提取总条数: {len(rows)}（去重跳过: {dup_count}）")
    print("星级分布:   " + ", ".join(f"{s}★={rating_dist[s]}" for s in range(1, 6)))
    print("语言分布:   " + ", ".join(f"{k}={v}" for k, v in lang_dist.most_common()))
    print(f"日期范围:   {date_range}")
    print("-" * 76)
    samples = [("前2条", rows[:2]), ("后2条", rows[-2:] if len(rows) > 2 else [])]
    for label, subset in samples:
        print(f"【抽样：{label}】")
        for r in subset:
            preview = str(r["content"])[:70].replace("\n", " ")
            print(
                f"  [{r['sku']}] {r['rating']}★ | {r['language']} | {r['review_date']} | "
                f"helpful={r['helpful_votes']} | {r['title']} :: {preview}..."
            )
    print("=" * 76)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)

    # 步骤 1：确定待解析的 HTML 文件列表（单文件优先，否则扫描目录）
    if args.html is not None:
        html_files = [args.html]
    else:
        target_dir = args.dir or DEFAULT_DATA_DIR
        html_files = sorted(target_dir.glob("*.html"))
    if not html_files:
        raise FileNotFoundError("未找到可解析的 .html 文件，请检查 --html 或 --dir 参数。")

    # 步骤 2：逐文件解析，并按 (sku, content, review_date) 保序去重
    unique_rows: list[dict[str, str | int]] = []
    seen_keys: set[tuple[str, str, str]] = set()
    dup_count = 0
    for path in html_files:
        for row in parse_html_file(path, args):
            key = (str(row["sku"]), str(row["content"]), str(row["review_date"]))
            if key in seen_keys:
                dup_count += 1
                continue
            seen_keys.add(key)
            unique_rows.append(row)

    # 步骤 3：输出 UTF-8 标准 CSV 并打印统计抽样
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("w", encoding="utf-8", newline="") as fp:
        writer = csv.DictWriter(fp, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(unique_rows)

    _print_summary(unique_rows, args.out, len(html_files), dup_count)


if __name__ == "__main__":
    main()
