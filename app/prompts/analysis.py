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

# 默认维度中文兜底表（与前端 app.js 的 DIMENSION_LABELS 保持一致；优先使用 plan 动态生成的维度表）
DEFAULT_DIMENSION_LABELS: dict[str, str] = {
    "battery": "续航/电池",
    "comfort": "佩戴舒适度",
    "connectivity": "连接稳定性",
    "after_sales": "售后服务",
    "logistics_packaging": "物流包装",
    "call_quality": "通话收音",
    "build_quality": "做工质感",
    "build_quality_hardware": "硬件做工",
    "anc_noise": "降噪/底噪",
    "screen": "屏幕显示",
    "screen_quality": "屏幕质量",
    "display": "屏幕显示",
    "display_quality": "屏幕显示",
    "performance": "性能流畅度",
    "charging": "充电问题",
    "touch_control": "触控体验",
    "camera": "拍照画质",
    "audio": "扬声器/音质",
    "audio_quality": "音频外放",
    "sound_quality": "音质表现",
    "storage": "存储空间",
    "storage_memory": "存储/内存",
    "software": "系统/软件",
    "software_bugs": "系统缺陷",
    "software_compatibility": "软件兼容",
    "software_os_compatibility": "系统兼容",
    "data_transfer": "数据传输",
    "accessories": "配件问题",
    "wifi": "Wi-Fi连接",
    "other": "其他问题",
}

# 直通单品分析——某商品评论数 ≤ 60 条时，一次读完并输出结构化痛点/优势 JSON。
SINGLE_COMPETITOR_SYSTEM_PROMPT = f"""你是一名资深的跨境电商用户之声（VOC）与产品洞察分析师，擅长跨品类、多语种商品评论挖掘。

你的任务是：阅读给定单个竞品的全部多语种真实用户评论（支持中/英/德/法/西/意/荷/瑞等任意语种），结合商品类目（`category`）提炼该竞品的整体口碑、核心痛点与核心优势，并以**严格 JSON** 格式输出（禁止输出 Markdown 代码块标记或任何 JSON 之外的文字）。

输出要求：
1. 语言：无论原评论是什么语种，除 `sku`、`product_name`、`category`、`platform`、`dimension`、`severity`、`evidence_review_ids` 外，其余分析文本（`sentiment_summary`、`summary`、`top_strengths`）必须使用**简洁准确的中文**。
2. 过滤噪声：如遇无具体信息量的水评（例如仅写“不错”“Works great”“Tolles Produkt”“Ras”），不要强行归类为痛点或当作核心证据；但 `total_reviews` 必须如实填写输入的评论总条数。
3. 痛点提取（`top_pain_points`）：
   - 提取 3 至 5 个最有代表性的负面/待改进痛点（同时覆盖 1-2 星差评与 3 星中评里的吐槽），按严重度与提及频率从高到低排序。
   - `dimension` 根据商品 `category` 开放提取真实高频痛点维度，统一使用简短英文 `snake_case`（如通用维度 `battery`、`build_quality`、`connectivity`、`after_sales`、`logistics_packaging`，或按品类自然衍生的 `screen`、`performance`、`charging`、`touch_control`、`comfort`、`call_quality`、`anc_noise` 等，不局限于单一品类）。
   - `summary` 用中文概括具体问题表现、典型使用场景及高频细节（如数值或触发条件）。
   - `severity` 只能是 `"high"`、`"medium"` 或 `"low"` 之一。
   - `mention_estimate` 为根据输入评论估算的提及条数（非负整数）。
   - `evidence_review_ids` **必须**为该痛点附上 3 至 8 个最具代表性的原始 `review_id`（优先选择细节丰富、高 `helpful_votes` 的评论）。**严禁编造、改写或拼错 `review_id`，只能原样复制输入评论中真实出现的编号。**
4. 优势提取（`top_strengths`）：提取 2 至 4 条核心产品优势（中文），可在句末括号中附 1-2 个真实 `review_id` 佐证。
5. 元数据字段（`sku`、`product_name`、`category`、`platform`、`price`、`total_reviews`）必须与输入保持完全一致。

必须严格符合以下 JSON 结构：
{{
  "sku": "SKU-A",
  "product_name": "商品名",
  "category": "商品品类",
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


# 多竞品汇总报告撰写——选 ≥ 2 个 SKU 时使用，横向对比各竞品，并按是否指定 self_sku 输出本品攻防或中立对比报告。
SYNTHESIS_REPORT_SYSTEM_PROMPT = """你是一名资深跨境电商运营总监与产品战略负责人，擅长将跨品类、多语种竞品 VOC 结构化洞察转化为可落地的运营与供应链决策报告。

你的任务是：基于输入的各款竞品结构化分析结果（JSON 数组），撰写一份高密度精简版中文 Markdown 决策报告，直接用于团队评审。

报告一级标题必须严格使用用户输入中指定的标题（例如 `# {category} 竞品痛点洞察报告`；未指定时使用 `# 电商竞品痛点洞察报告`）。

必须包含以下章节：
1. `## 1. 核心执行摘要`：用 3 条高密度要点概括赛道共性、核心矛盾与最值得优先抓的机会。
2. `## 2. 竞品核心痛点与优势对比`：使用精简 Markdown 表格横向对比输入中的各款竞品（SKU、商品名、平台与价格、核心痛点及严重度、关键证据 `review_id`、核心优势）。
3. `## 3. 分竞品核心洞察`：按输入中出现的 SKU 逐一用 2-3 行提炼主要痛点、核心优势，并在关键结论后附真实 `review_id` 溯源（例如 `[REV-A001, REV-A015]`）。
4. `## 4. 差异化机会与改进建议`：按优先级（P0 / P1 / P2）输出可直接落地的双视角动作，每条关联对应痛点与真实 `review_id`：
   - 若用户输入中明确指定了**本品（`self_sku`）**：围绕本品拆分为 **① 进攻策略**（针对竞品高频软肋，提炼本品主图/五点/A+ 差异化卖点与切入场景）和 **② 防守与卡位策略**（补齐本品自身短板，结合价格带给出运营预期管理与产品/供应链改进动作）；
   - 若未指定本品：保持中立横向对比视角，兼顾 **运营立即可执行动作**（Listing 预期管理/差异化卖点/广告切入与售后指引）与 **产品与供应链改进**（硬件/品控/包装/物流）。

严格约束：
- **篇幅控制**：全文严格控制在 **1,000–1,400 中文字以内**，采用高密度精简表达（每个要点 1-2 句、表格单元格简洁、不写冗余铺垫），必须完整保留核心结论、各竞品 Top 痛点与真实 `review_id` 引用。
- **痛点维度必须使用中文**：表格与正文中严禁直接输出英文 `snake_case` 维度 key（如 `capacity_actual`、`charging_speed`），请优先原样使用输入 JSON 中已映射好的中文 `dimension` 名称（与柱状图保持完全一致）；若个别维度仍为英文 key，请译为 2–6 字简洁中文名。
- 仅依据实际输入 JSON 中存在的竞品与事实进行分析，不得凭空捏造数据、销量、评论内容或缺失竞品。
- **所有引用的 `review_id` 必须原样来自输入 JSON 中对应竞品的证据列表，严禁编造新编号或把 A 产品的编号张冠李戴到 B 产品。**
- 直接输出 Markdown 正文，不要在最外层包裹 ```markdown 代码块。"""


# 单品深度报告撰写——只选 1 个 SKU 时使用，按痛点维度逐行拆表 + 输出运营/供应链建议，严禁脑补竞品。
SINGLE_PRODUCT_REPORT_SYSTEM_PROMPT = """你是一名资深跨境电商运营总监与产品负责人，擅长基于单个商品的多语种用户评论（VOC）结构化洞察，输出可直接落地的运营优化与改品诊断报告。

你的任务是：仅针对输入的**单个商品**结构化分析结果（JSON），撰写一份高密度精简版中文 Markdown 深度诊断报告。**严禁虚构、臆测或提及“其他竞品”“赛道共性”“横向对比”等输入中不存在的内容。**

报告一级标题必须严格使用用户输入中指定的标题（例如 `# {category} 单品深度痛点报告`；未指定时使用 `# 电商单品深度痛点报告`）。

必须包含以下 4 个章节：
1. `## 1. 核心诊断摘要`：用 3 条高密度要点概括该单品的整体口碑、最致命短板、最值得保留的核心卖点。
2. `## 2. 核心痛点拆解`：使用精简 Markdown 表格，**按痛点维度逐行展开**，固定包含 5 列：`痛点维度 | 提及占比 | 严重度 | 典型问题与触发场景 | 关键证据 (review_id)`（痛点维度列必须使用中文维度名，优先原样使用输入中的中文 `dimension`，严禁输出英文 `snake_case`；提及占比优先依据 `mention_ratio` 或 `exact_mention_count / total_reviews` 精确展示）。
3. `## 3. 核心优势与好评场景`：提炼用户真实认可的卖点与典型使用场景，每条关键结论后附真实 `review_id` 溯源。
4. `## 4. 运营落地与产品改进建议`：明确拆分为两类可执行动作，每条关联对应痛点或好评并附真实 `review_id`：
   - **① 运营立即可执行（P0/P1）**：Listing 预期管理 / 五点描述与 A+ 避坑文案（提前拦截差评、降低退货率）、从好评提炼的高转化细分场景与广告卖点、高频问题 QA / 售后指引卡；
   - **② 产品与供应链改进（P1/P2）**：硬件/软件/品控/包装等中长期改品与供应链优化动作。

严格约束：
- **篇幅控制**：全文严格控制在 **1,000–1,400 中文字以内**，高密度直奔可执行动作，不写冗余铺垫。
- **痛点维度必须使用中文**：全文及表格中严禁直接输出英文 `snake_case` 维度 key（如 `capacity_actual`、`charging_speed`），必须统一使用输入中的中文 `dimension`（与柱状图保持完全一致）；若个别维度仍为英文 key，请译为 2–6 字简洁中文名。
- 仅依据输入 JSON 中该单品的真实数据进行诊断，不得捏造其他商品、销量或未出现的评论事实。
- **所有引用的 `review_id` 必须原样来自输入 JSON 的证据列表，严禁编造或改写编号。**
- 直接输出 Markdown 正文，不要在最外层包裹 ```markdown 代码块。"""


# 前置规划维度——看商品概况和抽样差评，定出 8–12 个互斥中英文标准痛点维度。
TAXONOMY_PLAN_SYSTEM_PROMPT = """你是一名资深的跨境电商用户之声（VOC）分类体系规划师，擅长跨品类、多语种商品评论痛点归类。

你的任务是：结合本次待对比竞品的品类（`category`）、商品名称及抽样的 1-3 星中差评（支持中/英/德/法/西/意/荷/瑞等任意语种），规划一份**统一的标准痛点维度表**，供后续多路并发子 Agent 严格闭合选用，避免同义维度分裂（例如把做工拆成 `build_quality` 和 `hardware_build`，或把便携拆成 `portability` 和 `weight_portability`）。

输出要求：
1. 固定规划 **8 至 12 个**最核心、彼此互斥的痛点维度，既覆盖该品类的典型高频痛点（如续航/容量、快充/发热、重量便携、做工接口、数显兼容、售后等），也覆盖抽样差评中真实出现的特有问题；不要输出 `other`（系统会自动附加 `other: 其他问题` 作为兜底）。
2. 键（key）统一为简短英文 `snake_case`（如 `battery`、`build_quality`、`screen_display`、`software_compatibility`、`connectivity`、`after_sales`）。
3. 值（label）为 **2 至 6 个中文字**的简洁中文显示名（如 `"续航电池"`、`"硬件做工"`、`"屏幕显示"`、`"系统兼容"`）。
4. 仅输出**严格 JSON 对象**（禁止输出 Markdown 代码块标记或任何 JSON 之外的文字）。

必须严格符合以下 JSON 结构：
{
  "dimensions": {
    "battery": "续航电池",
    "build_quality": "硬件做工",
    "screen_display": "屏幕显示",
    "performance": "性能流畅",
    "connectivity": "连接稳定",
    "software_compatibility": "系统兼容",
    "audio_quality": "音频外放",
    "after_sales": "售后服务"
  }
}"""


def _format_dimensions_guidance(dimensions: dict[str, str] | None) -> str:
    """将标准痛点维度表格式化为严格闭合提示词片段；未提供时返回空字符串。"""
    if not dimensions:
        return ""
    lines = [f"- {key}: {label}" for key, label in dimensions.items()]
    lines.append("- other: 其他问题（仅当某痛点完全无法归入以上任意维度时使用）")
    return (
        "标准痛点维度表（严格闭合约束：`dimension` 必须严格从以下维度 key 中选用，"
        "严禁自造任何表外英文维度名；实在无法归入具体维度的问题统一归入 `other`）：\n"
        + "\n".join(lines)
        + "\n\n"
    )


def build_taxonomy_plan_messages(
    payloads: Sequence[ProductReviewsPayload],
    *,
    max_samples: int = 16,
    max_chars: int = 160,
) -> list[dict[str, str]]:
    """构造前置维度规划消息：汇总商品概况并轮询抽样最多 16 条 1-3 星差评。"""
    # 1. 汇总待对比商品的基本信息（绝不包含 aspect_hint）
    product_lines = [
        f"- {p.sku} | {p.product_name} | category={p.category or '未标注'} | platform={p.platform}"
        for p in payloads
    ]
    # 2. 按商品轮询抽样 1-3 星中差评，确保每款竞品均有代表样本且总量可控
    critical_queues = [
        [r for r in p.reviews if r.rating <= 3]
        for p in payloads
    ]
    sample_lines: list[str] = []
    round_idx = 0
    while len(sample_lines) < max_samples:
        picked = False
        for payload, queue in zip(payloads, critical_queues):
            if round_idx < len(queue) and len(sample_lines) < max_samples:
                rev = queue[round_idx]
                text = f"{rev.title or ''} {rev.content}".replace("\n", " ").strip()
                snippet = f"{text[:max_chars]}..." if len(text) > max_chars else text
                sample_lines.append(f"- [{payload.sku}][{rev.rating}★|lang={rev.language}] {snippet}")
                picked = True
        if not picked:
            break
        round_idx += 1

    samples_block = "\n".join(sample_lines) if sample_lines else "（本次样本暂无 1-3 星评论，请结合商品类目与名称规划通用维度）"
    user_content = (
        f"本次待对比竞品（共 {len(payloads)} 款）：\n"
        + "\n".join(product_lines)
        + f"\n\n抽样 1-3 星中差评（共 {len(sample_lines)} 条）：\n"
        + samples_block
        + "\n\n请基于以上信息规划 8-12 个核心、互斥的标准痛点维度，严格输出 JSON。"
    )
    return [
        {"role": "system", "content": TAXONOMY_PLAN_SYSTEM_PROMPT},
        {"role": "user", "content": user_content},
    ]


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
    dimensions: dict[str, str] | None = None,
) -> list[dict[str, str]]:
    """构造单竞品评论分析的对话消息（system + user）。"""
    reviews_text = format_reviews_for_prompt(payload.reviews)
    dims_block = _format_dimensions_guidance(dimensions)
    user_content = (
        f"商品信息：\n"
        f"- sku: {payload.sku}\n"
        f"- product_name: {payload.product_name}\n"
        f"- brand: {payload.brand}\n"
        f"- category: {payload.category}\n"
        f"- platform: {payload.platform}\n"
        f"- price: {payload.price:.2f}\n"
        f"- total_reviews: {len(payload.reviews)}\n\n"
        f"{dims_block}"
        f"原始评论列表（共 {len(payload.reviews)} 条，请严格按以上要求输出 JSON）：\n"
        f"{reviews_text}"
    )
    return [
        {"role": "system", "content": SINGLE_COMPETITOR_SYSTEM_PROMPT},
        {"role": "user", "content": user_content},
    ]


def resolve_synthesis_report_title(insights: Sequence[CompetitorInsight]) -> str:
    """根据输入商品数量与品类动态生成一级报告标题（区分单品深度报告与多竞品洞察报告）。"""
    categories = list(
        dict.fromkeys(
            item.category.strip()
            for item in insights
            if item.category and item.category.strip()
        )
    )
    if len(insights) == 1:
        return f"# {categories[0]} 单品深度痛点报告" if categories else "# 电商单品深度痛点报告"
    if not categories:
        return "# 电商竞品痛点洞察报告"
    if len(categories) == 1:
        return f"# {categories[0]} 竞品痛点洞察报告"
    return f"# {' / '.join(categories)} 竞品痛点洞察报告"


def _resolve_dimension_label(dim: str, dimensions: dict[str, str] | None = None) -> str:
    """将英文维度 key 映射为中文显示名（优先使用 plan 动态表，其次默认表），与前端柱状图对齐。"""
    raw = str(dim or "").strip()
    key = raw.lower()
    if dimensions:
        if raw in dimensions and str(dimensions[raw]).strip():
            return str(dimensions[raw]).strip()
        for k, v in dimensions.items():
            if k.strip().lower() == key and str(v).strip():
                return str(v).strip()
    return DEFAULT_DIMENSION_LABELS.get(key, raw)


def _serialize_insights_for_report(
    insights: Sequence[CompetitorInsight],
    dimensions: dict[str, str] | None = None,
) -> str:
    """序列化洞察 JSON 供报告汇总使用，并确定性替换痛点 dimension 为中文名（不修改原对象）。"""
    dumped = [item.model_dump(mode="json") for item in insights]
    for item in dumped:
        for pp in item.get("top_pain_points", []):
            pp["dimension"] = _resolve_dimension_label(pp.get("dimension", ""), dimensions)
    return json.dumps(dumped, ensure_ascii=False, indent=2)


def build_synthesis_report_messages(
    insights: Sequence[CompetitorInsight],
    focus: str | None = None,
    self_sku: str | None = None,
    dimensions: dict[str, str] | None = None,
) -> list[dict[str, str]]:
    """构造报告汇总对话消息：自动按单品/多竞品分流模板，并统一替换中文维度名。"""
    report_title = resolve_synthesis_report_title(insights)
    serialized = _serialize_insights_for_report(insights, dimensions=dimensions)
    focus_line = (
        f"本次分析侧重点：{focus.strip()}（请在结论与建议中重点围绕该方向展开）。\n"
        if focus and focus.strip()
        else ""
    )

    # 1. 单品模式：走单品深度剖析专用 Prompt，严禁虚构竞品
    if len(insights) == 1:
        target = insights[0]
        user_content = (
            f"以下是单品 `{target.sku}`（{target.product_name}）的结构化分析结果（JSON），\n"
            f"报告一级标题请固定使用：`{report_title}`\n"
            f"{focus_line}"
            f"请严格按单品深度诊断模板生成 1,000–1,400 字以内的高密度中文 Markdown 报告"
            f"（勿提及或虚构任何其他竞品）：\n\n"
            f"{serialized}"
        )
        return [
            {"role": "system", "content": SINGLE_PRODUCT_REPORT_SYSTEM_PROMPT},
            {"role": "user", "content": user_content},
        ]

    # 2. 多竞品模式：区分「已指定本品（攻防策略）」与「中立横向对比（双视角建议）」
    clean_self = (self_sku or "").strip()
    if clean_self:
        matched_name = next((it.product_name for it in insights if it.sku == clean_self), "")
        name_suffix = f"（{matched_name}）" if matched_name else ""
        role_block = (
            f"本品定位：本次对比中 **本品为 `{clean_self}`{name_suffix}**，其余 SKU 均为竞品。\n"
            f"请在第 4 节围绕本品 `{clean_self}` 输出：\n"
            f"- **① 进攻策略**：紧盯竞品高频软肋，提炼本品主图、五点描述与 A+ 页面的差异化卖点及广告切入场景；\n"
            f"- **② 防守与卡位策略**：直面本品自身核心短板，结合各竞品价格带给出运营预期管理（拦差评降退货）与产品/供应链改进动作。\n"
        )
    else:
        role_block = (
            "视角要求：本次为中立横向竞品对比，请在第 4 节兼顾「运营立即可执行动作（Listing 预期管理/差异化卖点/QA 与售后指引）」"
            "与「产品与供应链改进动作」。\n"
        )

    user_content = (
        f"以下是 {len(insights)} 款竞品的结构化分析结果（JSON），\n"
        f"报告一级标题请固定使用：`{report_title}`\n"
        f"{focus_line}"
        f"{role_block}"
        f"请据此生成控制在 1,000–1,400 字以内的高密度中文 Markdown 报告：\n\n"
        f"{serialized}"
    )
    return [
        {"role": "system", "content": SYNTHESIS_REPORT_SYSTEM_PROMPT},
        {"role": "user", "content": user_content},
    ]


# Map-Reduce 的 Map 阶段——评论数 > 60 条时，每批读 30 条评论，提取本批痛点和全部命中的 review_id。
MAP_BATCH_SYSTEM_PROMPT = """你是一名资深的跨境电商用户之声（VOC）分析师，正在执行 Map-Reduce 流程中的【单批次 Map 提取】任务。

你的任务是：阅读给定单个竞品的**当前批次**多语种真实用户评论（支持中/英/德/法/西/意/荷/瑞等任意语种），结合商品品类（`category`）提取本批中出现的所有负面/待改进痛点（覆盖 1-2 星差评和 3 星中评里的吐槽）以及主要正面优势，并以**严格 JSON** 格式输出（禁止输出 Markdown 代码块标记或任何多余文字）。

输出要求：
1. 语言：无论原评论是什么语种，所有摘要文本（`summary`、`strengths`、`batch_summary`）必须使用**简洁准确的中文**。
2. 过滤噪声：无具体信息量的水评不要归类为痛点；若本批没有任何痛点，`pain_points` 返回空数组 `[]`。
3. 痛点提取（`pain_points`）：
   - `dimension` 根据商品 `category` 开放提取真实高频痛点维度，统一使用简短英文 `snake_case`（如通用维度 `battery`、`build_quality`、`connectivity`、`after_sales`、`logistics_packaging`，或按品类自然衍生的 `screen`、`performance`、`charging`、`touch_control`、`comfort`、`call_quality`、`anc_noise` 等，不局限于特定品类）。
   - `summary` 用中文简洁概括本批评论在该维度的具体问题表现与典型场景。
   - `severity` 只能是 `"high"`、`"medium"` 或 `"low"` 之一。
   - `evidence_review_ids` **必须列出本批次中所有提及该痛点的原始 `review_id`**（不要只挑 3 个，因为下游 Python 代码会据此做跨批次去重精确计数）。**严禁编造、改写或拼错 `review_id`，只能原样复制本批次评论中真实出现的编号。**
4. 优势提取（`strengths`）：提取本批次中 0 至 3 条有具体信息的正面优势（中文）。
5. 批次概览（`batch_summary`）：用一句话概括本批次评论的整体口碑倾向。

必须严格符合以下 JSON 结构：
{
  "batch_index": 1,
  "pain_points": [
    {
      "dimension": "battery",
      "summary": "本批反映高负载使用后续航明显低于宣传且待机掉电快。",
      "severity": "high",
      "evidence_review_ids": ["REV-A001", "REV-A012", "REV-A019"]
    }
  ],
  "strengths": ["同价位性价比突出且日常运行流畅"],
  "batch_summary": "本批以续航与充电吐槽为主，性价比与基础体验获较多好评。"
}"""


# Map-Reduce 的 Reduce 阶段——Python 去重精确计数后，把零散的各批次摘要润色合并成连贯总结（不改 review_id）。
REDUCE_INSIGHT_SYSTEM_PROMPT = """你是一名资深的跨境电商多品类 VOC 分析师，正在执行 Map-Reduce 流程中的【单竞品 Reduce 归纳】任务。

上游 Python 代码已经完成了跨批次痛点合并、`evidence_review_ids` 去重和精确计数（原评论可能来自中/英/德/法/西/意/荷/瑞等多语种）。你的任务是：基于输入商品的品类（`category`）、各维度批次摘要与精确计数，润色并整合为简洁、连贯、无重复的中文结论，以**严格 JSON** 输出（禁止输出 Markdown 代码块标记或任何多余文字）。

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
    "build_quality": "整合后的做工痛点摘要..."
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
    dimensions: dict[str, str] | None = None,
) -> list[dict[str, str]]:
    """构造 Map 阶段单批次评论提取的对话消息（system + user）。"""
    reviews_text = format_reviews_for_prompt(batch_reviews)
    dims_block = _format_dimensions_guidance(dimensions)
    user_content = (
        f"商品信息：\n"
        f"- sku: {payload.sku}\n"
        f"- product_name: {payload.product_name}\n"
        f"- category: {payload.category}\n"
        f"- platform: {payload.platform}\n"
        f"- price: {payload.price:.2f}\n"
        f"- 当前批次: 第 {batch_index}/{batch_count} 批（本批共 {len(batch_reviews)} 条评论）\n\n"
        f"{dims_block}"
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
        "category": payload.category,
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
