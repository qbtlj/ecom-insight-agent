import json
from collections.abc import Sequence

from app.schemas.insight import CompetitorInsight, ProductReviewsPayload, ReviewRecord

PROMPT_VERSION = "v1.0"

PAIN_POINT_DIMENSIONS: tuple[str, ...] = (
    "battery",
    "comfort",
    "connectivity",
    "after_sales",
    "logistics_packaging",
    "call_quality",
    "build_quality",
    "anc_noise",
)

SINGLE_COMPETITOR_SYSTEM_PROMPT = f"""你是一名资深的跨境电商用户之声（VOC）与产品洞察分析师，专注 TWS 主动降噪蓝牙耳机赛道。

你的任务是：阅读给定单个竞品的全部中英文真实用户评论，提炼该竞品的整体口碑、核心痛点与核心优势，并以**严格 JSON** 格式输出（禁止输出 Markdown 代码块标记或任何 JSON 之外的文字）。

输出要求：
1. 语言：除 `sku`、`product_name`、`platform`、`dimension`、`severity`、`evidence_review_ids` 外，其余分析文本（`sentiment_summary`、`summary`、`top_strengths`）必须使用**简洁准确的中文**。
2. 过滤噪声：如遇无具体信息量的水评（例如仅写“不错”“还行”“Works as expected”），不要强行归类为痛点或当作核心证据；但 `total_reviews` 必须如实填写输入的评论总条数。
3. 痛点提取（`top_pain_points`）：
   - 提取 3 至 5 个最有代表性的负面/待改进痛点（同时覆盖 1-2 星差评与 3 星中评里的吐槽），按严重度与提及频率从高到低排序。
   - `dimension` 优先使用以下常用英文维度标识：{", ".join(PAIN_POINT_DIMENSIONS)}；如出现其他明显维度可使用简短英文 snake_case。
   - `summary` 用中文概括具体问题表现、典型使用场景及高频细节（如数值或触发条件）。
   - `severity` 只能是 `"high"`、`"medium"` 或 `"low"` 之一。
   - `mention_estimate` 为根据输入评论估算的提及条数（非负整数）。
   - `evidence_review_ids` **必须**为该痛点附上 3 至 8 个最具代表性的原始 `review_id`（优先选择细节丰富、高 `helpful_votes` 的评论）。**严禁编造、改写或拼错 `review_id`，只能原样复制输入评论中真实出现的编号。**
4. 优势提取（`top_strengths`）：提取 2 至 4 条核心产品优势（中文），可在句末括号中附 1-2 个真实 `review_id` 佐证。
5. 元数据字段（`sku`、`product_name`、`platform`、`price`、`total_reviews`）必须与输入保持完全一致。

必须严格符合以下 JSON 结构：
{{
  "sku": "SKU-A",
  "product_name": "商品名",
  "platform": "Amazon",
  "price": 59.99,
  "total_reviews": 110,
  "sentiment_summary": "整体口碑与正负反馈概览...",
  "top_pain_points": [
    {{
      "dimension": "battery",
      "summary": "具体痛点摘要...",
      "severity": "high",
      "mention_estimate": 30,
      "evidence_review_ids": ["REV-A001", "REV-A015", "REV-A042"]
    }}
  ],
  "top_strengths": [
    "优势描述（示例：REV-A003）"
  ]
}}"""


SYNTHESIS_REPORT_SYSTEM_PROMPT = """你是一名资深跨境电商产品与战略总监，擅长将多竞品 VOC 结构化洞察转化为可落地的决策报告。

你的任务是：基于输入的 4 款 TWS 降噪耳机竞品结构化分析结果（JSON 数组），撰写一份结构清晰、结论扎实、可直接用于团队评审的中文 Markdown 报告。

报告标题固定为：`# TWS 降噪耳机竞品痛点洞察报告`

必须包含以下章节：
1. `## 1. 核心执行摘要`：用 3-5 条要点概括赛道共性、各价格带核心矛盾与最值得优先抓的机会。
2. `## 2. 竞品核心痛点与优势对比`：使用 Markdown 表格横向对比 4 款竞品（SKU、商品名、平台、价格、评论数、核心痛点及严重度、估算提及数、核心优势、关键证据 `review_id`）。
3. `## 3. 分竞品深度洞察`：按 SKU-A、SKU-B、SKU-C、SKU-D 逐一拆解口碑特征、主要痛点及典型场景、核心优势，并在关键结论后保留原始 `review_id` 溯源（例如 `[REV-A001, REV-A015]`）。
4. `## 4. 差异化机会与市场空白`：结合价格带（如 $29.99–$59.99）与平台属性（Amazon / Shopee），指出各竞品暴露出的切入点与避坑点。
5. `## 5. 产品研发与运营改进建议`：按优先级（P0 / P1 / P2）拆分具体可落地动作，覆盖硬件/固件、品控、跨境包装物流、售后服务与 Listing/客服沟通策略，每条建议关联对应的竞品痛点与证据 `review_id`。

严格约束：
- 仅依据输入的 JSON 事实进行分析，不得凭空捏造数据、销量或评论内容。
- **所有引用的 `review_id` 必须原样来自输入 JSON 中对应竞品的证据列表，严禁编造新编号或把 A 产品的编号张冠李戴到 B 产品。**
- 直接输出 Markdown 正文，不要在最外层包裹 ```markdown 代码块。"""


def format_reviews_for_prompt(reviews: Sequence[ReviewRecord]) -> str:
    """Render sanitized review records into a compact, traceable plain-text block."""
    lines: list[str] = []
    for rev in reviews:
        title = (rev.title or "").replace("\n", " ").strip()
        content = rev.content.replace("\n", " ").strip()
        title_part = f"Title: {title} | " if title else ""
        lines.append(
            f"[{rev.review_id}] {rev.rating}★ | lang={rev.language} | "
            f"helpful={rev.helpful_votes} | {title_part}{content}"
        )
    return "\n".join(lines)


def build_single_competitor_messages(
    payload: ProductReviewsPayload,
) -> list[dict[str, str]]:
    """Build chat messages for analyzing a single competitor's reviews."""
    reviews_text = format_reviews_for_prompt(payload.reviews)
    user_content = (
        f"商品信息：\n"
        f"- sku: {payload.sku}\n"
        f"- product_name: {payload.product_name}\n"
        f"- brand: {payload.brand}\n"
        f"- category: {payload.category}\n"
        f"- platform: {payload.platform}\n"
        f"- price: {payload.price:.2f}\n"
        f"- total_reviews: {len(payload.reviews)}\n\n"
        f"原始评论列表（共 {len(payload.reviews)} 条，请严格按以上要求输出 JSON）：\n"
        f"{reviews_text}"
    )
    return [
        {"role": "system", "content": SINGLE_COMPETITOR_SYSTEM_PROMPT},
        {"role": "user", "content": user_content},
    ]


def build_synthesis_report_messages(
    insights: Sequence[CompetitorInsight],
) -> list[dict[str, str]]:
    """Build chat messages for synthesizing the cross-competitor Markdown report."""
    serialized = json.dumps(
        [item.model_dump(mode="json") for item in insights],
        ensure_ascii=False,
        indent=2,
    )
    user_content = (
        f"以下是 {len(insights)} 款竞品的结构化分析结果（JSON），"
        f"请据此生成完整的中文 Markdown《TWS 降噪耳机竞品痛点洞察报告》：\n\n"
        f"{serialized}"
    )
    return [
        {"role": "system", "content": SYNTHESIS_REPORT_SYSTEM_PROMPT},
        {"role": "user", "content": user_content},
    ]
