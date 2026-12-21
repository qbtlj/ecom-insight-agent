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

你的任务是：基于输入的各款 TWS 降噪耳机竞品结构化分析结果（JSON 数组），撰写一份高密度精简版中文 Markdown 决策报告，直接用于团队评审。

报告标题固定为：`# TWS 降噪耳机竞品痛点洞察报告`

必须包含以下章节：
1. `## 1. 核心执行摘要`：用 3 条高密度要点概括赛道共性、核心矛盾与最值得优先抓的机会。
2. `## 2. 竞品核心痛点与优势对比`：使用精简 Markdown 表格横向对比输入中的各款竞品（SKU、商品名、平台与价格、核心痛点及严重度、关键证据 `review_id`、核心优势）。
3. `## 3. 分竞品核心洞察`：按输入中出现的 SKU 逐一用 2-3 行提炼主要痛点、核心优势，并在关键结论后附真实 `review_id` 溯源（例如 `[REV-A001, REV-A015]`）。
4. `## 4. 差异化机会与改进建议`：按优先级（P0 / P1 / P2）给出 3-5 条直接可落地的产品/品控/物流/售后与差异化切入动作，每条关联对应痛点与证据 `review_id`。

严格约束：
- **篇幅控制**：全文严格控制在 **1,000–1,400 中文字以内**，采用高密度精简表达（每个要点 1-2 句、表格单元格简洁、不写冗余铺垫），必须完整保留核心结论、各竞品 Top 痛点与真实 `review_id` 引用。
- 仅依据实际输入 JSON 中存在的竞品与事实进行分析，不得凭空捏造数据、销量、评论内容或缺失竞品。
- **所有引用的 `review_id` 必须原样来自输入 JSON 中对应竞品的证据列表，严禁编造新编号或把 A 产品的编号张冠李戴到 B 产品。**
- 直接输出 Markdown 正文，不要在最外层包裹 ```markdown 代码块。"""


def format_reviews_for_prompt(reviews: Sequence[ReviewRecord]) -> str:
    """将脱敏评论列表渲染为紧凑、可按 review_id 溯源的纯文本块。"""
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
    """构造单竞品评论分析的对话消息（system + user）。"""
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
    focus: str | None = None,
) -> list[dict[str, str]]:
    """构造跨竞品汇总 Markdown 报告的对话消息（system + user）。"""
    serialized = json.dumps(
        [item.model_dump(mode="json") for item in insights],
        ensure_ascii=False,
        indent=2,
    )
    focus_line = (
        f"本次分析侧重点：{focus.strip()}（请在结论、对比与建议中重点围绕该方向展开）。\n"
        if focus and focus.strip()
        else ""
    )
    user_content = (
        f"以下是 {len(insights)} 款竞品的结构化分析结果（JSON），\n"
        f"{focus_line}"
        f"请据此生成控制在 1,000–1,400 字以内的高密度中文 Markdown《TWS 降噪耳机竞品痛点洞察报告》：\n\n"
        f"{serialized}"
    )
    return [
        {"role": "system", "content": SYNTHESIS_REPORT_SYSTEM_PROMPT},
        {"role": "user", "content": user_content},
    ]


MAP_BATCH_SYSTEM_PROMPT = f"""你是一名资深的跨境电商用户之声（VOC）分析师，正在执行 Map-Reduce 流程中的【单批次 Map 提取】任务。

你的任务是：阅读给定单个竞品的**当前批次**中英文评论，提取本批中出现的所有负面/待改进痛点（覆盖 1-2 星差评和 3 星中评里的吐槽）以及主要正面优势，并以**严格 JSON** 格式输出（禁止输出 Markdown 代码块标记或任何多余文字）。

输出要求：
1. 语言：所有摘要文本（`summary`、`strengths`、`batch_summary`）必须使用**简洁准确的中文**。
2. 过滤噪声：无具体信息量的水评不要归类为痛点；若本批没有任何痛点，`pain_points` 返回空数组 `[]`。
3. 痛点提取（`pain_points`）：
   - `dimension` 优先使用以下标准英文维度标识：{", ".join(PAIN_POINT_DIMENSIONS)}；如确属其他维度可使用简短英文 snake_case。
   - `summary` 用中文简洁概括本批评论在该维度的具体问题表现与典型场景。
   - `severity` 只能是 `"high"`、`"medium"` 或 `"low"` 之一。
   - `evidence_review_ids` **必须列出本批次中所有提及该痛点的原始 `review_id`**（不要只挑 3 个，因为下游 Python 代码会据此做跨批次去重精确计数）。**严禁编造、改写或拼错 `review_id`，只能原样复制本批次评论中真实出现的编号。**
4. 优势提取（`strengths`）：提取本批次中 0 至 3 条有具体信息的正面优势（中文）。
5. 批次概览（`batch_summary`）：用一句话概括本批次评论的整体口碑倾向。

必须严格符合以下 JSON 结构：
{{
  "batch_index": 1,
  "pain_points": [
    {{
      "dimension": "battery",
      "summary": "本批反映开 ANC 续航约 3 小时且右耳掉电更快。",
      "severity": "high",
      "evidence_review_ids": ["REV-A001", "REV-A012", "REV-A019"]
    }}
  ],
  "strengths": ["降噪压制地铁低频效果明显"],
  "batch_summary": "本批以续航与佩戴吐槽为主，降噪表现获较多好评。"
}}"""


REDUCE_INSIGHT_SYSTEM_PROMPT = """你是一名资深的跨境电商 VOC 分析师，正在执行 Map-Reduce 流程中的【单竞品 Reduce 归纳】任务。

上游 Python 代码已经完成了跨批次痛点合并、`evidence_review_ids` 去重和精确计数。你的任务是：基于各维度的批次摘要与精确计数，润色并整合为简洁、连贯、无重复的中文结论，以**严格 JSON** 输出（禁止输出 Markdown 代码块标记或任何多余文字）。

严格约束：
- **不要**修改或增删 `dimension` 与 `evidence_review_ids`（下游 Python 会保留原始精确列表）。
- `sentiment_summary`：用 2-4 句中文概括该竞品的整体口碑、核心矛盾与主要亮点。
- `pain_point_summaries`：字典对象，键为输入的 `dimension`，值为整合去重后的简洁中文痛点摘要（保留关键数值与典型场景）。
- `top_strengths`：将各批次优势去重合并为 2-4 条简洁中文描述。

必须严格符合以下 JSON 结构：
{
  "sentiment_summary": "整体口碑概览...",
  "pain_point_summaries": {
    "battery": "整合后的续航痛点摘要...",
    "comfort": "整合后的佩戴痛点摘要..."
  },
  "top_strengths": [
    "核心优势 1",
    "核心优势 2"
  ]
}"""


def build_map_batch_messages(
    payload: ProductReviewsPayload,
    batch_reviews: Sequence[ReviewRecord],
    batch_index: int,
    batch_count: int,
) -> list[dict[str, str]]:
    """构造 Map 阶段单批次评论提取的对话消息（system + user）。"""
    reviews_text = format_reviews_for_prompt(batch_reviews)
    user_content = (
        f"商品信息：\n"
        f"- sku: {payload.sku}\n"
        f"- product_name: {payload.product_name}\n"
        f"- platform: {payload.platform}\n"
        f"- price: {payload.price:.2f}\n"
        f"- 当前批次: 第 {batch_index}/{batch_count} 批（本批共 {len(batch_reviews)} 条评论）\n\n"
        f"本批次原始评论（请列出所有命中某痛点的真实 review_id，并严格输出 JSON）：\n"
        f"{reviews_text}"
    )
    return [
        {"role": "system", "content": MAP_BATCH_SYSTEM_PROMPT},
        {"role": "user", "content": user_content},
    ]


def build_reduce_insight_messages(
    payload: ProductReviewsPayload,
    merged_pain_points: Sequence[dict[str, object]],
    batch_strengths: Sequence[str],
    batch_summaries: Sequence[str],
    total_reviews: int,
) -> list[dict[str, str]]:
    """构造 Reduce 阶段单竞品摘要归纳的对话消息（system + user）。"""
    reduce_input = {
        "sku": payload.sku,
        "product_name": payload.product_name,
        "platform": payload.platform,
        "price": payload.price,
        "total_reviews": total_reviews,
        "merged_pain_points": list(merged_pain_points),
        "batch_strengths": list(batch_strengths),
        "batch_summaries": list(batch_summaries),
    }
    serialized = json.dumps(reduce_input, ensure_ascii=False, indent=2)
    user_content = (
        f"以下是 {payload.sku}（{payload.product_name}）经 Python 跨批次去重合并后的中间结果，"
        f"请输出整合后的严格 JSON：\n\n{serialized}"
    )
    return [
        {"role": "system", "content": REDUCE_INSIGHT_SYSTEM_PROMPT},
        {"role": "user", "content": user_content},
    ]
