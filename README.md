# Ecom-Insight-Agent — 跨境电商评论痛点挖掘与竞品洞察 Multi-Agent 平台

> 定位：**跨境电商评论痛点挖掘与竞品洞察 Multi-Agent 平台（准生产级沙箱）**  
> 数据来源：**多竞品脱敏仿真环境 + 真实 Amazon.de 4 款充电宝德英双语离线评论解析 + 公开格式 CSV 解耦导入**

- **线上沙箱 / 在线体验**：http://124.221.36.113:8080/
<img width="1508" height="789" alt="cdb" src="https://github.com/user-attachments/assets/761a0c6b-81bc-44e7-bcd6-13d700cd546f" />

- **90s 演示视频**：

https://github.com/user-attachments/assets/c392daa2-81c3-41d4-a272-b60bfe821e1c

---

## 1. 项目简介与解决的核心工程痛点

跨境电商选品、Listing 优化与品控复盘高度依赖多语种用户评论（VOC）挖掘。在实际工程落地中，直接用单次大模型调用分析多竞品海量评论存在四类典型瓶颈，本项目围绕这四个核心痛点进行架构设计与量化验证：

1. **多竞品串行耗时过长**：逐款串行调用 LLM 分析 4 款竞品耗时长、首屏等待体验差。项目基于 **LangGraph `Send` 动态扇出 / `operator.add` 扇入** 实现并发编排，配合 `asyncio.Semaphore` 限流与单路超时降级（Partial Success）。
2. **海量长评论上下文超窗与“中间遗忘”**：单品数百条长评一次性塞入 Prompt 易触发上下文膨胀、注意力衰减与长尾延迟。项目实现 **前置轻量水评降噪 + 自适应 Map-Reduce 分批并发压缩**，显著压降单次请求 Token 峰值。
3. **大模型计数不准与编造引用幻觉**：依赖 LLM 估算痛点提及条数误差大，且易编造不存在的评论编号或发生跨商品错引。项目采用 **LLM 语义打标 + Python 集合去重精确计数 + `review_id` 确定性硬护栏**，确保每条结论与图表数据 100% 可回溯至数据库真实原评。
4. **跨品类、多语种真实评论适配与维度分裂**：多路并发子 Agent 自由命名容易把同类痛点拆成多个同义维度（如做工、系统兼容分裂），且欧洲站评论常混杂 7 种以上语言。项目引入 **前置 `plan` 动态痛点维度规划**、**多品类/单品/本品攻防 Prompt 分流**，以及 **原评抽屉快慢路径懒翻译**。

---

## 2. 系统架构

```mermaid
flowchart TB
    subgraph Client["浏览器端（零构建单页前端）"]
        UI["Tailwind CSS 交互控制栏｜品类视觉分组 / 跨品类软提醒 / 本品点选"]
        SSEClient["fetch + ReadableStream｜跨 Chunk SSE 拆帧 / AbortController 停止"]
        Viz["ECharts 痛点对比图 + marked.js 实时打字机"]
        Drawer["原评溯源抽屉（快慢路径分离）｜translate=false 秒出原文 → translate=true 后台补译文"]
    end

    subgraph API["FastAPI 网关与生产治理层"]
        Guard["Redis IP 限流（Fail-Open）｜结果缓存与 self_sku Key 隔离 / 防 Partial Success 污染"]
        StreamEP["POST /api/analyze/stream｜SSE 多阶段推送 / is_disconnected 与 CancelledError 断连止损"]
        ReviewEP["POST /api/reviews/by-ids & GET /api/presets｜WHERE IN 批量溯源 / 7 天 Redis mget 译文缓存"]
    end

    subgraph Engine["LangGraph Multi-Agent 状态图引擎"]
        LoadPlan["load_reviews_node｜脱敏列投影（零读 aspect_hint）+ 前置 plan 动态维度规划（15s Fail-Open）"]
        FanOut["fan_out_competitors｜Send 动态扇出（共享标准维度表）"]
        Worker["analyze_competitor_node × N｜Semaphore 并发 + 单路 wait_for 超时 Partial Success"]
        MR["自适应 Map-Reduce + review_id 硬护栏｜水评过滤 → 分批 Map → Python 去重计数 → 幻觉/跨 SKU 拦截"]
        Synth["synthesize_report_node（operator.add 归并后触发）｜单品 / 多竞品 / 本品攻防模板分流 + 逐字流式 report_chunk"]
    end

    subgraph Infra["持久化、模型与可观测性"]
        PG[("PostgreSQL｜products / reviews")]
        Redis[("Redis DB 1｜限流 / 分析缓存 / 译文缓存")]
        LLM["DeepSeek-V3.2｜OpenAI 兼容异步接口"]
        Langfuse["Langfuse｜父子 Trace 并发瀑布流与 Token 追踪"]
    end

    UI --> SSEClient
    SSEClient -->|"POST /api/analyze/stream"| Guard
    Guard --> StreamEP
    StreamEP -->|"SSE 事件流"| SSEClient
    SSEClient --> Viz
    Viz -->|"点击柱子 / 报告 review_id 胶囊"| Drawer
    Drawer -->|"POST /api/reviews/by-ids"| ReviewEP

    StreamEP --> LoadPlan
    LoadPlan --> FanOut
    FanOut --> Worker
    Worker --> MR
    MR --> Synth
    Synth --> StreamEP

    LoadPlan --> PG
    ReviewEP --> PG
    Guard --> Redis
    ReviewEP --> Redis
    LoadPlan -.->|"轻量维度规划"| LLM
    MR --> LLM
    Synth --> LLM
    ReviewEP -.->|"每批 2 条并发懒翻译"| LLM
    Engine -.-> Langfuse
```

---

## 3. 核心量化实测结果

所有对比实验均在同一模型（`deepseek-ai/DeepSeek-V3.2`）、相同 `temperature=0.1`、相同 Prompt 模板与全链路零传入离线标签 `aspect_hint` 的口径下完成。

### 表 1：串行基线 vs LangGraph `Send` 4 路并行

> 测试集：4 款竞品共 440 条中英文评论（`SKU-A` ~ `SKU-D`），模型 `DeepSeek-V3.2`，`temperature=0.1`。

| 指标 | 单线程串行基线 | LangGraph `Send` 4 路并行 | 变化 / 收益 |
| --- | --- | --- | --- |
| 竞品分析段墙钟耗时 | `198.48s` | **`55.96s`** | 节省 `142.51s`，**加速 `3.55x`** |
| 端到端总耗时（含汇总报告） | `367.24s` | **`217.29s`** | 节省 `149.95s`（`-40.8%`），**总体加速 `1.69x`** |
| 总 Token 消耗 | `67,503` | `67,211` | `-0.4%`（同口径零缩水） |
| `review_id` 真实性抽检 | — | 结构化 **`98/98`** · 报告 **`50/50`** | **`100%`** 真实存在，0 幻觉、0 跨 SKU 错引 |

### 表 2：330 条海量长评论 Map-Reduce 压缩与硬护栏实测

> 测试集：单品 330 条长评论（含 45 条极短纯水评，保留离线真值 `aspect_hint` 仅用于最终验算、严禁传入模型），`DeepSeek-V3.2` / `batch_size=30` / `concurrency=3`。

| 验证维度 | 实测指标 | 结果说明 |
| --- | --- | --- |
| 单次请求上下文峰值压降 | `39,851` → **`4,746` tokens** | 单次上下文峰值压降 **`-88.1%`**，前置降噪精准过滤 `44/45` 条纯水评（保留总评论数 330 作占比分母） |
| LLM 打标 + Python 去重计数准确度 | `battery` **`99/99 (30.0%)`**<br/>`comfort` **`88 vs 87 (26.7% vs 26.4%)`**<br/>`call_quality` **`6/6`** · `after_sales` **`5/5`** | 零传入 `aspect_hint` 条件下，跨批次去重后的精确命中数与离线真值高度一致 |
| `review_id` 确定性硬护栏审计 | **`215/215`（`100.0%`）** | 100% 真实存在于本 SKU 评论集，**0 幻觉假编号、0 跨 SKU 错引** |

---

## 4. 核心工程亮点

1. **真实多语种跨品类适配（数据层与 Agent 零耦合）**
   - 内置亚马逊德国站离线 HTML 解析器（`scripts/parse_amazon_html.py`），兼容新 DOM（`arp-review`）德国本土与跨站聚合评论，自动解析 12 个德语月份、有用数与多语种标注（`de/en/fr/it/es/nl/sv` 等），剥离内嵌视频播放器噪声并去重，已实战接入 4 款真实 Amazon.de 20000mAh 快充充电宝（Anker / Baseus / INIU / UGREEN，共 371 条德英真实评论）。
   - 提供公开格式 CSV 幂等导入工具（`scripts/import_public_reviews.py`），兼容多种公开数据集列名别名，按内容哈希生成确定性 `review_id` 并通过 PostgreSQL `INSERT ... ON CONFLICT DO NOTHING` 实现幂等入库；Prompt 全量去除品类硬编码，前端支持按品类视觉分组与跨品类勾选软防呆提醒。

2. **前置 `plan` 动态维度规划（消除并发同义维度分裂）**
   - 在 `load_reviews_node` 加载完评论后、并发扇出前，轮询抽样各商品 1–3 星中差评（总量上限 12 条，短截断）调用 1 次轻量 LLM，动态规划 8–10 个互斥的 `snake_case -> 中文名` 标准痛点维度表。
   - 维度表通过 `WorkerState` 透传给全部并行子 Agent（软约束优先选用、允许按需补充特有维度），并随 `plan` SSE 事件下发前端统一图表/Tooltip/抽屉中文展示；严格配置 15s 超时与 Fail-Open 降级，且 Redis 缓存回放完整保留 `plan.dimensions`。

3. **LangGraph `Send` 并行 + 自适应 Map-Reduce + 确定性硬护栏**
   - **双层并发与容错**：外层通过 LangGraph `Send` 动态扇出任意数量 SKU 并受 `Semaphore` 控流，单路用 `asyncio.wait_for` 施加硬超时（默认 `150s`），单路失败降级为 `status="failed"` 不拖垮其余竞品与报告生成（Partial Success）。
   - **长评防爆与精确计数**：单品评论数 `<= 60` 直通、`> 60` 自动走 Map-Reduce；Reduce 阶段由 Python 完成维度归一化与 `evidence_review_ids` 去重计数，最后经 `validate_and_sanitize_citations` 集合硬护栏剔除幻觉假编号与跨 SKU 错引并重算精确提及数和占比。

4. **全栈流式交互 + 原评抽屉快慢路径懒翻译**
   - **多阶段 SSE 与断连止损**：`POST /api/analyze/stream` 依次推送 `plan` → `agent_start` → `agent_done` → `synthesis_start` → `report_chunk`（逐字打字机，兼容 `stream_options={"include_usage": True}` 降级）→ `report_done` → `done`；配置 `X-Accel-Buffering: no`，每次迭代校验 `request.is_disconnected()` 并透传 `asyncio.CancelledError` 即时中止在途协程，杜绝客户端断开后后台空烧 Token。
   - **证据级溯源 + 快慢路径懒翻译**：点击 ECharts 柱状图或报告正文中的 `review_id` 胶囊按钮即可打开右侧原评抽屉；前端采用快慢路径分离——先发 `translate=false` 秒开原始评论，再对非中文原评后台发 `translate=true` 原地补齐中文参考译文；后端通过 Redis `mget` 复用 7 天译文缓存（`review_zh:{review_id}`），未命中条目按每批 2 条 + `Semaphore(4)` 并发翻译（30s 超时、Partial Success + Fail-Open）。

5. **业务视角分流与生产级治理**
   - **单品 / 多竞品 / 本品攻防分流**：`len(insights) == 1` 自动切换单品深度诊断模板（严禁虚构竞品），按痛点维度逐行拆解并输出「运营立即可执行（Listing 避坑/卖点/QA）」与「产品及供应链改进」双视角建议；`len(insights) >= 2` 支持前端点选本品（`self_sku`），汇总报告自动切换为围绕本品的「进攻策略 + 防守与卡位策略」。
   - **Redis 防护与缓存治理**：基于 `redis.asyncio` 实现 IP 滑动窗口限流（超限返回 `429`，Redis 故障 Fail-Open 放行）；缓存 Key 对 `skus` 去重排序、`focus` 去空白，并将非空 `self_sku` 纳入 SHA-256 防串缓存（`self_sku=None` 保持向后兼容）；仅全流程无失败 SKU 且未断连时写入缓存，彻底杜绝 Partial Success 污染缓存。

---

## 5. 项目目录结构

```text
ecom-insight-agent/
├── app/
│   ├── main.py                      # FastAPI 入口、静态页面托管与 /health 健康检查
│   ├── core/config.py               # pydantic-settings 配置管理（DB / Redis / LLM / Langfuse）
│   ├── db/
│   │   ├── models.py                # SQLAlchemy 异步 ORM 模型（products / reviews）
│   │   └── session.py               # 异步引擎、会话工厂与建表入口
│   ├── schemas/insight.py           # CompetitorInsight / PainPointItem / CitationAudit / MapReduceStats
│   ├── prompts/analysis.py          # 维度规划、单竞品、Map/Reduce、单品深度与多竞品攻防 Prompt
│   ├── pipelines/
│   │   ├── serial_baseline.py       # 单线程串行基线、LLM 异步/流式调用与 Langfuse 追踪封装
│   │   └── map_reduce.py            # 降噪过滤、分批并发 Map-Reduce 与 review_id 确定性硬护栏
│   ├── graphs/competitor_graph.py   # LangGraph Send 并行状态图、前置维度规划与 SSE 事件发射
│   ├── services/redis_guard.py      # Fail-Open IP 限流与归一化分析缓存（含 self_sku 隔离）
│   ├── api/
│   │   ├── analyze.py               # POST /api/analyze/stream（限流、缓存秒回放、断连止损）
│   │   └── reviews.py               # POST /api/reviews/by-ids（批量溯源 + 懒翻译）与 GET /api/presets
│   └── static/
│       ├── index.html               # 左右分栏页面骨架、ECharts 容器与原评溯源抽屉
│       └── app.js                   # ReadableStream SSE 解析、图表交互、本品点选与快慢路径抽屉
├── scripts/
│   ├── init_db.py                   # 初始化 PostgreSQL 数据表
│   ├── seed_reviews.py              # 生成并幂等入库 4 竞品 440 条脱敏仿真评论集（seed=42）
│   ├── parse_amazon_html.py         # 亚马逊德国站评论页 HTML 离线解析器（输出标准 CSV）
│   ├── import_public_reviews.py     # 公开电商评论 CSV 幂等导入脚本（ON CONFLICT DO NOTHING）
│   ├── run_serial_baseline.py       # 串行基线实测脚本
│   ├── run_parallel_graph.py        # LangGraph Send 4 路并行对比实测脚本
│   └── run_map_reduce_benchmark.py  # 330 条海量长评论 Map-Reduce 压降与护栏实测脚本
├── data/                            # 公开格式样例 CSV 与 Amazon.de 充电宝离线评论样本
├── tests/                           # 11 个测试模块，共 40 项自动化单元测试
├── requirements.txt
└── .env.example
```

### 核心接口一览

| 方法与路径 | 说明 |
| --- | --- |
| `GET /` | 托管前端工作台页面（`app/static/index.html`） |
| `GET /health` | 服务存活与 PostgreSQL 数据库连通性检查 |
| `GET /api/presets` | 返回 3 组快捷场景预设，并动态查询 `products` 表中全部已入库 SKU（含 `category`） |
| `POST /api/analyze/stream` | 多阶段 SSE 流式分析接口，支持 `skus`、`focus`、可选 `self_sku`、`use_cache` |
| `POST /api/reviews/by-ids` | 原评批量溯源（单次上限 100 条、单条 `WHERE IN` 保序返回），支持 `translate=true` 按需懒翻译 |

---

## 6. 本地快速启动与验证

### 6.1 环境准备与依赖安装

- Python `3.11+`
- PostgreSQL `14+`（需先创建数据库 `ecom_insight`）
- Redis `6+`（可选，未启动或故障时限流与缓存均自动 Fail-Open 降级，不阻断主流程）

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

复制环境变量模板并按本地配置填写 `DATABASE_URL`、`REDIS_URL` 与 `LLM_*`（兼容 DeepSeek / SiliconFlow / OpenAI 协议；`LANGFUSE_*` 可选）：

```bash
cp .env.example .env
```

### 6.2 初始化数据表与导入评论数据

```bash
# 1. 创建 products 与 reviews 表
.venv/bin/python scripts/init_db.py

# 2. 写入 4 竞品 440 条脱敏仿真评论集（幂等，可重复执行）
.venv/bin/python scripts/seed_reviews.py

# 3. 幂等导入公开格式样例 CSV（数据与 Agent 零耦合）
.venv/bin/python scripts/import_public_reviews.py --csv data/public_sample_reviews.csv

# 4. （可选）离线解析 Amazon.de 评论页 HTML 为标准 CSV 并幂等入库
.venv/bin/python scripts/parse_amazon_html.py --dir data --out data/amazon_de_4_powerbanks.csv
.venv/bin/python scripts/import_public_reviews.py --csv data/amazon_de_4_powerbanks.csv
```

### 6.3 启动服务与访问工作台

```bash
.venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8000
```

- 健康检查：`curl http://127.0.0.1:8000/health`
- 打开工作台：浏览器访问 `http://127.0.0.1:8000/`

### 6.4 运行全量自动化单测

项目测试套件完全基于异步 Mock 与内存替身，无需消耗外部 LLM Token 即可验证全部核心链路（LangGraph 并发扇出/信号量、Map-Reduce 与硬护栏、前置维度规划、单品/本品分流、SSE 流式吐字与断连止损、Redis 限流/缓存防污染、原评溯源与并发懒翻译、HTML/CSV 解析导入）：

```bash
.venv/bin/pytest tests/ -v
```

当前实测结果：**`40 passed`**（覆盖 `tests/` 下全部 11 个测试模块，全部通过）。

### 6.5 复现基准对照实测（需配置真实 LLM Key）

```bash
.venv/bin/python scripts/run_serial_baseline.py
.venv/bin/python scripts/run_parallel_graph.py
.venv/bin/python scripts/run_map_reduce_benchmark.py
```
