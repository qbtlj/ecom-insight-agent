"""基于 LangGraph Send API 的竞品分析并行 Multi-Agent 状态图。

直接复用 Day 9 串行基线的 AsyncOpenAI 客户端配置、Prompt（app/prompts/analysis.py）、
Pydantic 模型（app/schemas/insight.py）、数据库投影查询、JSON 解析/重试逻辑与
Langfuse 追踪器，确保并行版与串行基线在模型、Prompt 和 temperature=0.1 上完全一致。
"""

from __future__ import annotations

import asyncio
import logging
import operator
import time
from collections.abc import Awaitable, Callable, Iterator, Sequence
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Annotated, Any, Literal, NotRequired, TypedDict

from langgraph.config import get_stream_writer
from langgraph.graph import END, START, StateGraph
from langgraph.graph.state import CompiledStateGraph
from langgraph.types import Send
from openai import AsyncOpenAI

from app.core.config import settings
from app.pipelines.map_reduce import (
    DEFAULT_BATCH_SIZE,
    DEFAULT_MAP_REDUCE_THRESHOLD,
    DEFAULT_MAX_BATCH_CONCURRENCY,
    BatchAnalyzer,
    InsightReducer,
    analyze_competitor_map_reduce,
    normalize_dimension,
)
from app.pipelines.serial_baseline import (
    DEFAULT_TEMPERATURE,
    TARGET_SKUS,
    _analyze_single_competitor,
    _call_chat_completion,
    _create_llm_client,
    _extract_json_object,
    _LangfuseTracer,
    _synthesize_report,
    audit_review_ids,
    load_competitor_reviews,
)
from app.prompts.analysis import PROMPT_VERSION, build_taxonomy_plan_messages
from app.schemas.insight import (
    BaselineMetrics,
    CompetitorInsight,
    ProductReviewsPayload,
    ReviewRecord,
    SerialBaselineResult,
    StepMetrics,
)

logger = logging.getLogger(__name__)

DEFAULT_MAX_CONCURRENCY = 4
DEFAULT_ANALYSIS_FOCUS = "综合痛点与竞品对比"
PARALLEL_TRACE_NAME = "parallel_competitor_graph"
TAXONOMY_PLAN_TIMEOUT_SECONDS = 15.0
MAX_PLANNED_DIMENSIONS = 10

ReviewsLoader = Callable[[Sequence[str]], Awaitable[list[ProductReviewsPayload]]]
CompetitorAnalyzer = Callable[
    ["WorkerState"],
    Awaitable[tuple[dict[str, Any] | CompetitorInsight, dict[str, Any] | StepMetrics]],
]
ReportSynthesizer = Callable[
    [list[CompetitorInsight]],
    Awaitable[tuple[str, dict[str, Any] | StepMetrics]],
]


class CompetitorGraphState(TypedDict):
    """在加载、扇出归并与汇总节点之间共享的主图状态。"""

    skus: list[str]
    focus: NotRequired[str]  # 可选分析侧重点，默认 "综合痛点与竞品对比"
    self_sku: NotRequired[str | None]  # 可选本品 SKU，用于多竞品攻防视角报告
    dimensions: NotRequired[dict[str, str]]  # 前置 plan 阶段动态规划的标准痛点维度表（key -> 中文名）
    competitor_payloads: list[dict[str, Any]]  # 存放待扇出的列表，WorkerState对象列表
    insights: Annotated[list[dict[str, Any]], operator.add]  # 用 Annotated + operator.add 声明 Reducer, 表示这个字段每次更新时不要覆盖，而是把新列表拼接到旧列表后面
    step_metrics: Annotated[list[dict[str, Any]], operator.add]
    failed_skus: NotRequired[Annotated[list[dict[str, Any]], operator.add]]  # 记录单路失败 SKU，支持 Partial Success
    report_markdown: str
    synthesis_metrics: dict[str, Any]


class WorkerState(TypedDict):
    """通过 Send 派发给每个并行 analyze_competitor 工作节点的私有输入状态。"""

    sku: str
    product: dict[str, Any]  # 该竞品的商品元信息字典，固定包含以下 6 个键：sku、product_name、brand、category、platform、price
    reviews: list[dict[str, Any]]
    dimensions: NotRequired[dict[str, str]]  # 所有并发子 Agent 共享的标准痛点维度表


class _BoundTracer:
    """为追踪器绑定固定的父级 trace_context，用于将并发 Send 分支挂载到同一父 Trace。"""

    def __init__(
        self,
        tracer: Any,
        trace_context: dict[str, str] | None = None,
    ) -> None:
        self._tracer = tracer
        self._trace_context = trace_context

    @property
    def enabled(self) -> bool:
        return bool(getattr(self._tracer, "enabled", False))

    @property
    def trace_id(self) -> str | None:
        return getattr(self._tracer, "trace_id", None)

    @property
    def trace_url(self) -> str | None:
        return getattr(self._tracer, "trace_url", None)

    @contextmanager
    def start_observation(
        self,
        name: str,
        *,
        as_type: Literal["span", "generation"] = "span",
        input_data: Any = None,
        model: str | None = None,
        model_parameters: dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
        trace_context: dict[str, str] | None = None,
    ) -> Iterator[Any]:
        effective_ctx = (
            trace_context
            if trace_context is not None
            else (
                self._trace_context
                if self._trace_context is not None
                else getattr(self._tracer, "root_trace_context", None)
            )
        )
        with self._tracer.start_observation(
            name,
            as_type=as_type,
            input_data=input_data,
            model=model,
            model_parameters=model_parameters,
            metadata=metadata,
            trace_context=effective_ctx,
        ) as obs:
            yield obs


def _emit_stream_event(event: str, data: dict[str, Any]) -> None:
    """安全发射 LangGraph 自定义流事件；非流式或无 writer 时静默忽略。"""
    try:
        writer = get_stream_writer()
        if writer is not None:
            writer({"event": event, "data": data})
    except RuntimeError:
        return


def payload_to_worker_state(payload: ProductReviewsPayload) -> WorkerState:
    """将脱敏的 ProductReviewsPayload 转换为可序列化的 WorkerState 字典。"""
    return {
        "sku": payload.sku,
        "product": {
            "sku": payload.sku,
            "product_name": payload.product_name,
            "brand": payload.brand,
            "category": payload.category,
            "platform": payload.platform,
            "price": payload.price,
        },
        "reviews": [review.model_dump(mode="json") for review in payload.reviews],
    }


def worker_state_to_payload(state: WorkerState) -> ProductReviewsPayload:
    """将 WorkerState 还原为经过校验的 ProductReviewsPayload（自动丢弃多余键）。"""
    prod = state["product"]
    return ProductReviewsPayload(
        sku=state["sku"],
        product_name=str(prod.get("product_name") or prod["name"]),
        brand=str(prod.get("brand", "")),
        category=str(prod.get("category", "")),
        platform=str(prod["platform"]),
        price=float(prod["price"]),
        reviews=[ReviewRecord.model_validate(r) for r in state["reviews"]],
    )


def fan_out_competitors(state: CompetitorGraphState) -> list[Send]:  # 🔺 扇出
    """动态扇出：为每个竞品负载生成一个 Send 任务。"""
    payloads = state.get("competitor_payloads", [])
    # payloads 有几条，就构造几个指向 "analyze_competitor" 的 Send
    # Send("analyze_competitor", payload) 送去给analyze_competitor这个目标节点名，WorkState对象
    return [Send("analyze_competitor", payload) for payload in payloads]  


def _to_insight_dict(item: dict[str, Any] | CompetitorInsight) -> dict[str, Any]:
    if isinstance(item, CompetitorInsight):
        return item.model_dump(mode="json")
    return CompetitorInsight.model_validate(item).model_dump(mode="json")


def _to_metrics_dict(item: dict[str, Any] | StepMetrics) -> dict[str, Any]:
    if isinstance(item, StepMetrics):
        return item.model_dump(mode="json")
    return StepMetrics.model_validate(item).model_dump(mode="json")


async def _plan_dimensions(
    payloads: Sequence[ProductReviewsPayload],
    client: AsyncOpenAI | None,
    model: str | None,
    temperature: float = DEFAULT_TEMPERATURE,
) -> dict[str, str]:
    """🔺 前置轻量规划标准痛点维度表（最多 10 个，超时 15s，任何异常 Fail-Open 返回空字典）。"""
    if not payloads or client is None or not model:
        return {}
    messages = build_taxonomy_plan_messages(payloads)
    try:
        raw_text, *_ = await asyncio.wait_for(
            _call_chat_completion(
                client,
                model=model,
                messages=messages,
                temperature=temperature,
                expect_json=True,
            ),
            timeout=TAXONOMY_PLAN_TIMEOUT_SECONDS,
        )
        parsed = _extract_json_object(raw_text)
        raw_dims = parsed.get("dimensions")
        if not isinstance(raw_dims, dict) or not raw_dims:
            return {}
        # 清洗并归一化维度 key，确保与下游 Map-Reduce 命名一致，最多保留 10 个维度
        cleaned: dict[str, str] = {}
        for raw_key, raw_label in raw_dims.items():
            key = normalize_dimension(str(raw_key))
            label = str(raw_label).strip()
            if key and key != "other" and label and key not in cleaned:
                cleaned[key] = label
                if len(cleaned) >= MAX_PLANNED_DIMENSIONS:
                    break
        return cleaned
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.warning(
            "前置痛点维度规划失败，已降级为空维度表（Fail-Open）: %s: %s",
            type(exc).__name__,
            exc,
        )
        return {}


def build_competitor_graph(
    *,
    client: AsyncOpenAI | None = None,
    model: str | None = None,
    temperature: float = DEFAULT_TEMPERATURE,
    max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
    tracer: Any | None = None,
    parent_trace_context: dict[str, str] | None = None,
    reviews_loader: ReviewsLoader | None = None,
    analyzer: CompetitorAnalyzer | None = None,
    synthesizer: ReportSynthesizer | None = None,
    use_map_reduce: bool = False,
    map_reduce_threshold: int = DEFAULT_MAP_REDUCE_THRESHOLD,
    batch_size: int = DEFAULT_BATCH_SIZE,
    max_batch_concurrency: int = DEFAULT_MAX_BATCH_CONCURRENCY,
    enable_noise_filter: bool = True,
    use_llm_reduce: bool | None = None,
    batch_analyzer: BatchAnalyzer | None = None,
    reducer: InsightReducer | None = None,
    allow_retry_on_empty_evidence: bool = True,
    stream_report: bool = False,
    agent_timeout_sec: float | None = None,
) -> CompiledStateGraph[Any, Any, Any, Any]:
    """构建并编译用于并行竞品分析的 LangGraph StateGraph。

    Args:
        client: 复用的 AsyncOpenAI 客户端。调用真实 LLM 节点时需要提供
            （除非像单元测试那样同时注入了 `analyzer` 和 `synthesizer`）；
            若在真实调用时未传，则会从 `.env` 懒加载初始化。
        model: 与 `client` 匹配的模型名（若 `client` 懒加载则默认取 settings.LLM_MODEL）。
        temperature: 采样温度（默认 0.1，与串行基线保持一致）。
        max_concurrency: 通过 `asyncio.Semaphore` 限制 `analyze_competitor` 并行上限（默认 4）。
        tracer: 可选的 Langfuse 追踪器（需提供 `start_observation(...)`，如
            `_LangfuseTracer(explicit_parent=True)`），默认使用空实现追踪器。
        parent_trace_context: 可选的 `{"trace_id": ..., "parent_span_id": ...}` 字典，
            用于将所有节点观测记录挂载到同一父级 Langfuse Trace 下。
        reviews_loader: 可选的异步评论加载函数（用于单元测试）；
            默认复用 `load_competitor_reviews`（显式列投影，排除 aspect_hint）。
        analyzer: 可选的异步单竞品分析函数（用于单元测试注入 Mock）。
        synthesizer: 可选的异步报告汇总函数（用于单元测试注入 Mock）。
        🔺 use_map_reduce: 是否在 `analyze_competitor_node` 中启用自适应 Map-Reduce
            与 `review_id` 确定性硬护栏（默认 False，完全兼容 Day 10 原有逻辑）。
        map_reduce_threshold: 触发 Map-Reduce 的评论条数阈值（默认 60）。
        batch_size: Map 阶段每批最大评论条数（默认 30）。
        max_batch_concurrency: 单个 SKU 内 Map 批次的并发上限（默认 4）。
        enable_noise_filter: 是否启用 4-5 星极短水评前置降噪（默认 True）。
        use_llm_reduce: Reduce 阶段是否调用 LLM 润色（None 时自动判断）。
        batch_analyzer: 可选的 Map 单批次分析函数（用于单元测试注入 Mock）。
        reducer: 可选的 Reduce 归纳函数（用于单元测试注入 Mock）。
        allow_retry_on_empty_evidence: 当全部引用证据被护栏洗空时是否允许重试一次。
    """
    if max_concurrency < 1:
        raise ValueError(f"max_concurrency 必须 >= 1，当前为 {max_concurrency}")

    effective_timeout = (
        settings.AGENT_TIMEOUT_SECONDS if agent_timeout_sec is None else agent_timeout_sec
    )
    if effective_timeout <= 0:
        raise ValueError(f"agent_timeout_sec 必须 > 0，当前为 {effective_timeout}")

    base_tracer = (
        tracer
        if tracer is not None
        else _LangfuseTracer(enabled=False, explicit_parent=True)
    )
    bound_tracer = _BoundTracer(base_tracer, parent_trace_context)
    semaphore = asyncio.Semaphore(max_concurrency)
    loader = reviews_loader if reviews_loader is not None else load_competitor_reviews
    # 记录本次加载的全部 SKU 评论 ID，供硬护栏区分跨 SKU 错引与幻觉编号
    all_loaded_review_ids: set[str] = set()

    llm_client = client
    llm_model = model

    def _get_llm() -> tuple[AsyncOpenAI, str]:
        nonlocal llm_client, llm_model
        if llm_client is None:
            created_client, created_model, _ = _create_llm_client()
            llm_client = created_client
            if not llm_model:
                llm_model = created_model
        elif not llm_model:
            env_model = settings.LLM_MODEL.strip()
            if not env_model:
                raise RuntimeError("缺少必要的 LLM 配置: LLM_MODEL。")
            llm_model = env_model
        return llm_client, llm_model

    async def _maybe_plan_dimensions(
        payloads: Sequence[ProductReviewsPayload],
    ) -> dict[str, str]:
        """仅在真实 LLM 模式（未注入 mock analyzer/batch_analyzer）下执行 1 次维度规划。"""
        if not payloads or analyzer is not None or batch_analyzer is not None:
            return {}
        plan_client, plan_model = llm_client, llm_model
        if plan_client is None or not plan_model:
            try:
                plan_client, plan_model = _get_llm()
            except Exception as exc:
                logger.warning("初始化维度规划 LLM 失败，已降级跳过: %s: %s", type(exc).__name__, exc)
                return {}
        with bound_tracer.start_observation(
            "plan_dimensions",
            as_type="generation",
            input_data={"skus": [p.sku for p in payloads]},
            model=plan_model,
            model_parameters={"temperature": temperature},
        ) as plan_gen:
            dims = await _plan_dimensions(payloads, plan_client, plan_model, temperature)
            plan_gen.update(output={"dimensions": dims, "count": len(dims)})
            return dims

    async def load_reviews_node(
        state: CompetitorGraphState,
    ) -> dict[str, Any]:
        skus = list(state.get("skus") or TARGET_SKUS)
        focus = str(state.get("focus") or DEFAULT_ANALYSIS_FOCUS)
        t0 = time.perf_counter()
        with bound_tracer.start_observation(
            "load_reviews",
            as_type="span",
            input_data={"skus": skus},
        ) as span:
            payloads = await loader(skus)
            worker_payloads = [payload_to_worker_state(p) for p in payloads]
            all_loaded_review_ids.clear()
            for wp in worker_payloads:
                all_loaded_review_ids.update(r["review_id"] for r in wp["reviews"])
            duration = round(time.perf_counter() - t0, 3)
            total_reviews = sum(len(wp["reviews"]) for wp in worker_payloads)
            span.update(
                output={
                    "competitor_count": len(worker_payloads),
                    "total_reviews": total_reviews,
                },
                metadata={"duration_seconds": duration},
            )
        logger.info(
            "Loaded %d reviews across %d SKUs in %.2fs.",
            total_reviews,
            len(worker_payloads),
            duration,
        )
        # 前置规划统一标准痛点维度表，注入每个并行分支并随 plan 事件推送前端
        dimensions = await _maybe_plan_dimensions(payloads)
        for wp in worker_payloads:
            wp["dimensions"] = dimensions
        _emit_stream_event(
            "plan",
            {
                "skus": [wp["sku"] for wp in worker_payloads],
                "total_skus": len(worker_payloads),
                "focus": focus,
                "dimensions": dimensions,
            },
        )
        return {"competitor_payloads": worker_payloads, "dimensions": dimensions}

    async def _run_single_sku(state: WorkerState) -> tuple[dict[str, Any], dict[str, Any]]:
        """执行单个 SKU 的实际分析逻辑（Map-Reduce / 自定义 Mock / 默认直通）。"""
        sku = state["sku"]
        dimensions = state.get("dimensions") or None
        if use_map_reduce:
            payload = worker_state_to_payload(state)
            needs_llm_for_sku = (
                (len(payload.reviews) > map_reduce_threshold and batch_analyzer is None)  
                or (len(payload.reviews) <= map_reduce_threshold and analyzer is None)
                or (use_llm_reduce is True and reducer is None)  # batch_analyzer、analyzer、reducer这3个是单元测试时用到
            )
            active_client: AsyncOpenAI | None = llm_client
            active_model: str | None = llm_model
            if needs_llm_for_sku and (active_client is None or not active_model):
                active_client, active_model = _get_llm()

            async def _wrapped_direct(
                direct_payload: ProductReviewsPayload,
            ) -> tuple[dict[str, Any] | CompetitorInsight, dict[str, Any] | StepMetrics]:
                assert analyzer is not None
                return await analyzer(payload_to_worker_state(direct_payload))
            """
            use_map_reduce设为True时，走analyze_competitor_map_reduce
            当 SKU 的原始评论数 > map_reduce_threshold, 才走Map-Reduce 分批模式，否则走直通模式
            这里的Map-Reduce 分批模式不是指原先的分析竞品节点的Map和归并，
            而是评论分批，分得n批，大模型n次去分析带有对应批次评论的sku，得到n个BatchAnalysisResult，这是Map阶段。
            把 Map 产出的 N 份分散局部结果，浓缩成 1 份全局最终结果，这是Reduce阶段。
            """
            mr_result = await analyze_competitor_map_reduce(
                payload,
                client=active_client,
                model=active_model,
                temperature=temperature,
                map_reduce_threshold=map_reduce_threshold,
                batch_size=batch_size,
                max_batch_concurrency=max_batch_concurrency,
                enable_noise_filter=enable_noise_filter,
                use_llm_reduce=use_llm_reduce,
                all_db_review_ids=set(all_loaded_review_ids)
                if all_loaded_review_ids
                else None,
                tracer=bound_tracer,
                batch_analyzer=batch_analyzer,
                direct_analyzer=_wrapped_direct if analyzer is not None else None,
                reducer=reducer,
                dimensions=dimensions,
                allow_retry_on_empty_evidence=allow_retry_on_empty_evidence,
            )
            return (
                mr_result.insight.model_dump(mode="json"),
                mr_result.metrics.model_dump(mode="json"),
            )

        if analyzer is not None:
            t0 = time.perf_counter()
            with bound_tracer.start_observation(
                f"analyze_{sku}",
                as_type="generation",
                input_data={"sku": sku, "review_count": len(state["reviews"])},
                model=llm_model or "custom-analyzer",
                model_parameters={"temperature": temperature},
                metadata={"sku": sku, "mocked": True},
            ) as gen:
                raw_insight, raw_metric = await analyzer(state)
                insight_dict = _to_insight_dict(raw_insight)
                metric_dict = _to_metrics_dict(raw_metric)
                gen.update(
                    output=insight_dict,
                    usage_details={
                        "input": metric_dict["prompt_tokens"],
                        "output": metric_dict["completion_tokens"],
                        "total": metric_dict["total_tokens"],
                    },
                    metadata={
                        "duration_seconds": round(time.perf_counter() - t0, 3),
                        "pain_point_count": len(insight_dict.get("top_pain_points", [])),
                    },
                )
            return insight_dict, metric_dict

        payload = worker_state_to_payload(state)
        active_client, active_model = _get_llm()
        logger.info(
            "[parallel] Analyzing %s (%s, %d reviews)...",
            payload.sku,
            payload.product_name,
            len(payload.reviews),
        )
        insight_obj, metric_obj = await _analyze_single_competitor(
            active_client,
            model=active_model,
            payload=payload,
            temperature=temperature,
            tracer=bound_tracer,  # type: ignore[arg-type]
            dimensions=dimensions,
        )
        logger.info(
            "[parallel] Finished %s in %.2fs (tokens=%d: in=%d, out=%d).",
            metric_obj.step,
            metric_obj.duration_seconds,
            metric_obj.total_tokens,
            metric_obj.prompt_tokens,
            metric_obj.completion_tokens,
        )
        return insight_obj.model_dump(mode="json"), metric_obj.model_dump(mode="json")

    def _handle_agent_failure(sku: str, t_agent: float, error_msg: str) -> dict[str, Any]:
        """单路子 Agent 超时或异常时统一降级，不影响其他竞品与最终汇总（Partial Success）。"""
        elapsed_sec = round(time.perf_counter() - t_agent, 3)
        logger.warning("[parallel] %s 分析失败并降级跳过 (%.2fs): %s", sku, elapsed_sec, error_msg)
        _emit_stream_event(
            "agent_done",
            {
                "sku": sku,
                "status": "failed",
                "elapsed_sec": elapsed_sec,
                "result": None,
                "error": error_msg,
            },
        )
        return {
            "insights": [],
            "step_metrics": [],
            "failed_skus": [{"sku": sku, "error": error_msg}],
        }

    async def analyze_competitor_node(
        state: WorkerState,  # LangGraph 自动把每个 Send 携带的 WorkerState 传入
    ) -> dict[str, Any]:
        sku = state["sku"]
        review_count = len(state["reviews"])
        mode = (
            "map_reduce"
            if (use_map_reduce and review_count > map_reduce_threshold)
            else "direct"
        )
        # 有N个sku要分析，就会有N个Send，就会有N个analyze_competitor_node要跑，N太大，那并发就会很大
        # 为了避免并发太大，所以加了 asyncio.Semaphore(max_concurrency)来设置并发上限
        async with semaphore:
            t_agent = time.perf_counter()
            _emit_stream_event(
                "agent_start",
                {"sku": sku, "review_count": review_count, "mode": mode},
            )
            try:
                # 对单路子 Agent 施加硬超时，防止单点慢请求拖死整条并发链路
                insight_dict, metric_dict = await asyncio.wait_for(
                    _run_single_sku(state),
                    timeout=effective_timeout,
                )
            except asyncio.CancelledError:
                # 客户端断连取消时必须向上透传，立刻停止该子 Agent
                raise
            except TimeoutError:
                return _handle_agent_failure(sku, t_agent, "timeout")
            except Exception as exc:
                return _handle_agent_failure(sku, t_agent, str(exc))

            elapsed_sec = round(time.perf_counter() - t_agent, 3)
            _emit_stream_event(
                "agent_done",
                {
                    "sku": sku,
                    "status": "ok",
                    "elapsed_sec": elapsed_sec,
                    "result": insight_dict,
                    "error": None,
                },
            )

        return {  # 返回单元素列表 {"insights": [insight_dict], "step_metrics": [metric_dict]}，交由 operator.add 拼接回主状态。
            "insights": [insight_dict],
            "step_metrics": [metric_dict],
        }

    async def synthesize_report_node(
        state: CompetitorGraphState,
    ) -> dict[str, Any]:
        raw_insights = state.get("insights", [])
        failed_list = state.get("failed_skus", [])
        focus = str(state.get("focus") or DEFAULT_ANALYSIS_FOCUS)
        raw_self_sku = state.get("self_sku")
        self_sku = str(raw_self_sku).strip() if raw_self_sku and str(raw_self_sku).strip() else None
        sorted_insights = [
            CompetitorInsight.model_validate(item)
            for item in sorted(raw_insights, key=lambda x: str(x["sku"]))
        ]

        # 通知前端进入最终汇总阶段，汇报成功与失败竞品数
        _emit_stream_event(
            "synthesis_start",
            {"completed_skus": len(sorted_insights), "failed_skus": len(failed_list)},
        )
        t_synth = time.perf_counter()

        if not sorted_insights:
            report_md = "# 电商竞品痛点洞察报告\n\n本次所有竞品分析均失败，未能生成对比报告。"
            metric_dict = StepMetrics(step="synthesize_report", duration_seconds=0.0).model_dump(
                mode="json"
            )
        elif synthesizer is not None:
            t0 = time.perf_counter()
            with bound_tracer.start_observation(
                "synthesize_report",
                as_type="generation",
                input_data={
                    "competitor_count": len(sorted_insights),
                    "skus": [item.sku for item in sorted_insights],
                },
                model=llm_model or "custom-synthesizer",
                model_parameters={"temperature": temperature},
                metadata={"mocked": True},
            ) as gen:
                report_md, raw_metric = await synthesizer(sorted_insights)
                metric_dict = _to_metrics_dict(raw_metric)
                gen.update(
                    output=report_md,
                    usage_details={
                        "input": metric_dict["prompt_tokens"],
                        "output": metric_dict["completion_tokens"],
                        "total": metric_dict["total_tokens"],
                    },
                    metadata={
                        "duration_seconds": round(time.perf_counter() - t0, 3),
                        "report_chars": len(report_md),
                    },
                )
        else:
            active_client, active_model = _get_llm()
            logger.info(
                "[parallel] Synthesizing report for %d competitors (%s)...",
                len(sorted_insights),
                ", ".join(item.sku for item in sorted_insights),
            )
            # 流式接口场景下逐块推送 report_chunk，供前端实时打字机渲染
            delta_cb = (
                (lambda delta: _emit_stream_event("report_chunk", {"delta": delta}))
                if stream_report
                else None
            )
            report_md, metric_obj = await _synthesize_report(
                active_client,
                model=active_model,
                insights=sorted_insights,
                temperature=temperature,
                tracer=bound_tracer,  # type: ignore[arg-type]
                focus=focus,
                self_sku=self_sku,
                on_delta=delta_cb,
            )
            metric_dict = metric_obj.model_dump(mode="json")
            logger.info(
                "[parallel] Finished synthesize_report in %.2fs (tokens=%d: in=%d, out=%d).",
                metric_obj.duration_seconds,
                metric_obj.total_tokens,
                metric_obj.prompt_tokens,
                metric_obj.completion_tokens,
            )

        elapsed_sec = round(time.perf_counter() - t_synth, 3)
        _emit_stream_event(
            "report_done",
            {"report_markdown": report_md, "elapsed_sec": elapsed_sec},
        )
        return {
            "report_markdown": report_md,
            "synthesis_metrics": metric_dict,
        }

    builder: StateGraph[Any] = StateGraph(CompetitorGraphState)
    builder.add_node("load_reviews", load_reviews_node)
    builder.add_node("analyze_competitor", analyze_competitor_node)
    builder.add_node("synthesize_report", synthesize_report_node)

    builder.add_edge(START, "load_reviews")
    """
    🔺 fan_out_competitors 如何用 Send 实现动态扇出与并发？
    Send(node, arg) 只有两个参数：
    -node：目标节点名（这里是 "analyze_competitor"）。
    -arg：只发给这一次调用的私有输入（这里是单个 SKU 的 WorkerState，而不是整份主状态）。

    结合 competitor_graph.py，按  3 个 superstep 走一遍：
    Step 1（Superstep 1）：load_reviews 准备数据
    load_reviews_node 查库后，把每个 SKU 转成符合 WorkerState 的字典 {"sku": ..., "product": ..., "reviews": [...]}，写入 state["competitor_payloads"]。N 在这一步才真正确定。

    Step 2（路由阶段）：fan_out_competitors 返回 N 个 Send
    把 fan_out_competitors 注册为 load_reviews 的条件边：
        builder.add_conditional_edges(
            "load_reviews",
            fan_out_competitors,
            ["analyze_competitor"],  # 声明可能的目标节点，供 get_graph() 绘图与拓扑校验使用
        )
    load_reviews 返回后，LangGraph 调用 fan_out_competitors：
        def fan_out_competitors(state: CompetitorGraphState) -> list[Send]:
            payloads = state.get("competitor_payloads", [])
            return [Send("analyze_competitor", payload) for payload in payloads]
    运行期有 4 个 SKU，就返回 4 个独立的 Send：
        [
            Send("analyze_competitor", {"sku": "SKU-A", "product": {...}, "reviews": [...]}),
            Send("analyze_competitor", {"sku": "SKU-B", "product": {...}, "reviews": [...]}),
            Send("analyze_competitor", {"sku": "SKU-C", "product": {...}, "reviews": [...]}),
            Send("analyze_competitor", {"sku": "SKU-D", "product": {...}, "reviews": [...]}),
        ]

    Step 3（Superstep 2）：并发执行 N 个 worker 任务 + 隔离输入
    LangGraph 看到 list[Send] 后，会在同一个 superstep 里为每个 Send 生成一个独立 task，全部指向同一个 analyze_competitor_node 函数：
        -输入隔离：每个 task 收到的 state 参数直接是对应 Send 的 arg（WorkerState），不是 CompetitorGraphState——所以 SKU-A 的 worker 根本看不到 SKU-B 的评论。
        -异步并发：因为 analyze_competitor_node 是 async def，在 graph.ainvoke(...) 下调度器会在同一事件循环中同时启动这 N 个协程
        -并发上限：在 analyze_competitor_node 内部加了 asyncio.Semaphore(max_concurrency)，防止 N 很大时打爆模型接口限流。
    
    Step 4（Superstep 2 → 3）：归并
        -私有输入，写回主状态：每个 worker 返回 {"insights": [insight_dict], "step_metrics": [metric_dict]}，LangGraph 会把这些更新写回主状态 CompetitorGraphState。 
        -归并： 配了 Annotated[list[dict], operator.add] 后，框架会把 N 个单元素列表合并成长度为 N 的列表。
        -显式排序：为了不依赖并发分支的完成或归并顺序，synthesize_report_node 在拼 Prompt 前显式按 sku 升序排序（单测里就是 D -> C -> B -> A 倒序完成，但汇总收到 A, B, C, D）。
    """
    builder.add_conditional_edges(
        "load_reviews",
        fan_out_competitors,  # 🔺 扇出
        ["analyze_competitor"],  # 声明可能的目标节点
    )
    builder.add_edge("analyze_competitor", "synthesize_report")
    builder.add_edge("synthesize_report", END)

    return builder.compile()


async def run_competitor_graph(
    skus: Sequence[str] = TARGET_SKUS,
    *,
    temperature: float = DEFAULT_TEMPERATURE,
    max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
    enable_langfuse: bool = True,
    use_map_reduce: bool = False,
    map_reduce_threshold: int = DEFAULT_MAP_REDUCE_THRESHOLD,
    batch_size: int = DEFAULT_BATCH_SIZE,
    max_batch_concurrency: int = DEFAULT_MAX_BATCH_CONCURRENCY,
    enable_noise_filter: bool = True,
) -> SerialBaselineResult:
    """端到端执行编译后的并行 LangGraph 工作流，并记录追踪与指标。"""
    client, model, safe_base_url = _create_llm_client()
    tracer = _LangfuseTracer(enabled=enable_langfuse, explicit_parent=True)

    started_at = datetime.now(timezone.utc)
    t_total = time.perf_counter()

    try:
        with tracer.start_trace(
            PARALLEL_TRACE_NAME,
            input_data={
                "skus": list(skus),
                "temperature": temperature,
                "max_concurrency": max_concurrency,
            },
            metadata={
                "pipeline": PARALLEL_TRACE_NAME,
                "execution_mode": "parallel",
                "max_concurrency": max_concurrency,
                "model": model,
                "base_url": safe_base_url,
                "temperature": temperature,
                "prompt_version": PROMPT_VERSION,
                "skus": list(skus),
            },
            tags=["parallel", "langgraph", "send", "day10"],
        ) as root_span:
            graph = build_competitor_graph(
                client=client,
                model=model,
                temperature=temperature,
                max_concurrency=max_concurrency,
                tracer=tracer,
                parent_trace_context=tracer.root_trace_context,
                use_map_reduce=use_map_reduce,
                map_reduce_threshold=map_reduce_threshold,
                batch_size=batch_size,
                max_batch_concurrency=max_batch_concurrency,
                enable_noise_filter=enable_noise_filter,
            )
            final_state = await graph.ainvoke(
                {
                    "skus": list(skus),
                    "competitor_payloads": [],
                    "insights": [],
                    "step_metrics": [],
                    "report_markdown": "",
                    "synthesis_metrics": {},
                }
            )

            insights = [
                CompetitorInsight.model_validate(item)
                for item in sorted(
                    final_state["insights"], key=lambda x: str(x["sku"])
                )
            ]
            worker_steps = [
                StepMetrics.model_validate(item)
                for item in sorted(
                    final_state["step_metrics"], key=lambda x: str(x["step"])
                )
            ]
            synth_step = StepMetrics.model_validate(final_state["synthesis_metrics"])
            steps = [*worker_steps, synth_step]
            report_md = str(final_state["report_markdown"])

            sku_to_valid_ids = {
                wp["sku"]: {r["review_id"] for r in wp["reviews"]}
                for wp in final_state["competitor_payloads"]
            }
            audit = audit_review_ids(insights, report_md, sku_to_valid_ids)

            total_duration = round(time.perf_counter() - t_total, 3)
            llm_duration = round(
                sum(s.duration_seconds for s in steps if s.model is not None), 3
            )
            total_prompt = sum(s.prompt_tokens for s in steps)
            total_completion = sum(s.completion_tokens for s in steps)
            total_tokens = sum(s.total_tokens for s in steps)

            root_span.update(
                output={
                    "report_chars": len(report_md),
                    "total_tokens": total_tokens,
                    "total_duration_seconds": total_duration,
                    "cumulative_llm_duration_seconds": llm_duration,
                    "insight_validity_rate": audit.validity_rate,
                    "report_validity_rate": audit.report_validity_rate,
                },
                metadata={
                    "max_concurrency": max_concurrency,
                    "prompt_tokens": total_prompt,
                    "completion_tokens": total_completion,
                    "total_tokens": total_tokens,
                },
            )
    finally:
        await client.close()
        tracer.flush_and_shutdown()

    metrics = BaselineMetrics(
        pipeline=PARALLEL_TRACE_NAME,
        model=model,
        base_url=safe_base_url,
        temperature=temperature,
        prompt_version=PROMPT_VERSION,
        started_at=started_at,
        finished_at=datetime.now(timezone.utc),
        steps=steps,
        prompt_tokens=total_prompt,
        completion_tokens=total_completion,
        total_tokens=total_tokens,
        llm_duration_seconds=llm_duration,
        total_duration_seconds=total_duration,
        langfuse_enabled=tracer.enabled,
        langfuse_trace_id=tracer.trace_id,
        langfuse_trace_url=tracer.trace_url,
        review_id_audit=audit,
    )
    return SerialBaselineResult(
        insights=insights,
        report_markdown=report_md,
        metrics=metrics,
    )
