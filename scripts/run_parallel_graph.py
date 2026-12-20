"""运行 LangGraph Send 4 路并行实测，并与 Day 9 串行基线做对比。

保持与 Day 9 串行基线完全相同的 4 个 SKU（440 条评论）、同模型、同 Prompt、
同 temperature=0.1，直接复用 `app/graphs/competitor_graph.py` 与 Day 9 审计口径。

用法:
    .venv/bin/python scripts/run_parallel_graph.py
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
import time
import unicodedata
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.db.session import dispose_engine  # noqa: E402
from app.graphs.competitor_graph import build_competitor_graph  # noqa: E402
from app.pipelines.serial_baseline import (  # noqa: E402
    DEFAULT_TEMPERATURE,
    TARGET_SKUS,
    _create_llm_client,
    _LangfuseTracer,
    audit_review_ids,
)
from app.prompts.analysis import PROMPT_VERSION  # noqa: E402
from app.schemas.insight import CompetitorInsight, ReviewIdAudit, StepMetrics  # noqa: E402

TRACE_NAME = "parallel_send_graph"
MAX_CONCURRENCY = 4
# 仅放宽单次 HTTP 超时上限（Day 9 汇总段耗时 168.4s 接近 180s），不改变模型/Prompt/temperature
PARALLEL_HTTP_TIMEOUT_SECONDS = 300.0

OUTPUTS_DIR = PROJECT_ROOT / "outputs"
BASELINE_METRICS_PATH = OUTPUTS_DIR / "serial_baseline_metrics.json"
REPORT_PATH = OUTPUTS_DIR / "parallel_graph_report.md"
METRICS_PATH = OUTPUTS_DIR / "parallel_graph_metrics.json"

logger = logging.getLogger(__name__)


class _TimingTracer:
    """包装 Langfuse 追踪器，在不改动节点代码的前提下记录各步骤相对起止时间。"""

    def __init__(self, inner: _LangfuseTracer, t_origin: float) -> None:
        self._inner = inner
        self._t0 = t_origin
        self.timings: dict[str, tuple[float, float]] = {}

    @property
    def enabled(self) -> bool:
        return self._inner.enabled

    @property
    def trace_id(self) -> str | None:
        return self._inner.trace_id

    @property
    def trace_url(self) -> str | None:
        return self._inner.trace_url

    @property
    def root_trace_context(self) -> dict[str, str] | None:
        return self._inner.root_trace_context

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
        start_offset = round(time.perf_counter() - self._t0, 3)
        try:
            with self._inner.start_observation(
                name,
                as_type=as_type,
                input_data=input_data,
                model=model,
                model_parameters=model_parameters,
                metadata=metadata,
                trace_context=trace_context,
            ) as obs:
                yield obs
        finally:
            end_offset = round(time.perf_counter() - self._t0, 3)
            self.timings[name] = (start_offset, end_offset)


def _configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%H:%M:%S",
    )
    for noisy in (
        "httpx",
        "httpcore",
        "httpx2",
        "httpcore2",
        "openai",
        "opentelemetry",
    ):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def _display_width(text: str) -> int:
    return sum(2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1 for ch in text)


def _lpad(text: str, width: int) -> str:
    return " " * max(0, width - _display_width(text)) + text


def _rpad(text: str, width: int) -> str:
    return text + " " * max(0, width - _display_width(text))


def _load_serial_baseline() -> dict[str, Any] | None:
    if not BASELINE_METRICS_PATH.exists():
        return None
    try:
        data = json.loads(BASELINE_METRICS_PATH.read_text(encoding="utf-8"))
        metrics = data.get("metrics")
        if not isinstance(metrics, dict):
            return None
        return metrics
    except Exception as exc:
        logger.warning("读取串行基线指标失败（%s），将跳过对照表。", exc)
        return None


def _build_comparison(
    parallel_metrics: dict[str, Any],
    serial_metrics: dict[str, Any] | None,
) -> dict[str, Any] | None:
    if serial_metrics is None:
        return None

    serial_steps = serial_metrics.get("steps", [])
    serial_analysis_wall = round(
        sum(
            float(s.get("duration_seconds", 0.0))
            for s in serial_steps
            if str(s.get("step", "")).startswith("analyze_")
        ),
        3,
    )
    serial_synth = round(
        sum(
            float(s.get("duration_seconds", 0.0))
            for s in serial_steps
            if str(s.get("step", "")) == "synthesize_report"
        ),
        3,
    )
    serial_total = round(float(serial_metrics.get("total_duration_seconds", 0.0)), 3)
    serial_prompt = int(serial_metrics.get("prompt_tokens", 0))
    serial_completion = int(serial_metrics.get("completion_tokens", 0))
    serial_tokens = int(serial_metrics.get("total_tokens", 0))

    par_analysis_wall = float(parallel_metrics["parallel_analysis_wall_seconds"])
    par_synth = float(parallel_metrics["synthesize_duration_seconds"])
    par_total = float(parallel_metrics["total_duration_seconds"])
    par_prompt = int(parallel_metrics["prompt_tokens"])
    par_completion = int(parallel_metrics["completion_tokens"])
    par_tokens = int(parallel_metrics["total_tokens"])

    analysis_speedup = (
        round(serial_analysis_wall / par_analysis_wall, 3)
        if par_analysis_wall > 0
        else None
    )
    total_speedup = round(serial_total / par_total, 3) if par_total > 0 else None
    saved_seconds = round(serial_total - par_total, 3)
    saved_pct = round(saved_seconds / serial_total, 4) if serial_total > 0 else None
    token_delta = par_tokens - serial_tokens
    token_delta_pct = round(token_delta / serial_tokens, 4) if serial_tokens > 0 else None

    return {
        "serial_trace_id": serial_metrics.get("langfuse_trace_id"),
        "serial_model": serial_metrics.get("model"),
        "serial_prompt_version": serial_metrics.get("prompt_version"),
        "serial_temperature": serial_metrics.get("temperature"),
        "config_matched": (
            serial_metrics.get("model") == parallel_metrics.get("model")
            and serial_metrics.get("prompt_version")
            == parallel_metrics.get("prompt_version")
            and serial_metrics.get("temperature") == parallel_metrics.get("temperature")
        ),
        "analysis_stage": {
            "serial_seconds": serial_analysis_wall,
            "parallel_wall_seconds": par_analysis_wall,
            "saved_seconds": round(serial_analysis_wall - par_analysis_wall, 3),
            "speedup": analysis_speedup,
        },
        "synthesis_stage": {
            "serial_seconds": serial_synth,
            "parallel_seconds": par_synth,
            "delta_seconds": round(par_synth - serial_synth, 3),
        },
        "end_to_end": {
            "serial_seconds": serial_total,
            "parallel_seconds": par_total,
            "saved_seconds": saved_seconds,
            "saved_pct": saved_pct,
            "speedup": total_speedup,
        },
        "tokens": {
            "serial_prompt": serial_prompt,
            "parallel_prompt": par_prompt,
            "serial_completion": serial_completion,
            "parallel_completion": par_completion,
            "serial_total": serial_tokens,
            "parallel_total": par_tokens,
            "delta_total": token_delta,
            "delta_pct": token_delta_pct,
        },
    }


async def run_parallel_benchmark(
    skus: Sequence[str] = TARGET_SKUS,
    *,
    temperature: float = DEFAULT_TEMPERATURE,
    max_concurrency: int = MAX_CONCURRENCY,
) -> tuple[dict[str, Any], list[CompetitorInsight], str, ReviewIdAudit]:
    """执行 LangGraph Send 4 路并行实测并返回完整指标、洞察、报告与审计结果。"""
    base_client, model, safe_base_url = _create_llm_client()
    client = base_client.with_options(timeout=PARALLEL_HTTP_TIMEOUT_SECONDS)

    # 在主计时器之前初始化 Langfuse，避免 auth_check 延迟污染端到端耗时
    tracer = _LangfuseTracer(enabled=True, explicit_parent=True)

    started_at = datetime.now(timezone.utc)
    t_total = time.perf_counter()
    timing_tracer = _TimingTracer(tracer, t_total)

    logger.info(
        "启动并行实测: trace=%s | model=%s | temperature=%s | max_concurrency=%d | timeout=%.0fs",
        TRACE_NAME,
        model,
        temperature,
        max_concurrency,
        PARALLEL_HTTP_TIMEOUT_SECONDS,
    )

    try:
        with tracer.start_trace(
            TRACE_NAME,
            input_data={
                "skus": list(skus),
                "temperature": temperature,
                "max_concurrency": max_concurrency,
            },
            metadata={
                "pipeline": TRACE_NAME,
                "execution_mode": "parallel",
                "max_concurrency": max_concurrency,
                "model": model,
                "base_url": safe_base_url,
                "temperature": temperature,
                "prompt_version": PROMPT_VERSION,
                "skus": list(skus),
            },
            tags=["parallel", "langgraph", "send", "day10", "benchmark"],
        ) as root_span:
            graph = build_competitor_graph(
                client=client,
                model=model,
                temperature=temperature,
                max_concurrency=max_concurrency,
                tracer=timing_tracer,
                parent_trace_context=tracer.root_trace_context,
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
            worker_models = [
                StepMetrics.model_validate(item)
                for item in sorted(
                    final_state["step_metrics"], key=lambda x: str(x["step"])
                )
            ]
            synth_model = StepMetrics.model_validate(final_state["synthesis_metrics"])
            report_md = str(final_state["report_markdown"])

            sku_to_valid_ids = {
                wp["sku"]: {r["review_id"] for r in wp["reviews"]}
                for wp in final_state["competitor_payloads"]
            }
            audit = audit_review_ids(insights, report_md, sku_to_valid_ids)

            total_duration = round(time.perf_counter() - t_total, 3)

            def _attach_window(step_dict: dict[str, Any]) -> dict[str, Any]:
                window = timing_tracer.timings.get(step_dict["step"])
                if window is not None:
                    step_dict["start_offset_seconds"] = window[0]
                    step_dict["end_offset_seconds"] = window[1]
                else:
                    step_dict["start_offset_seconds"] = None
                    step_dict["end_offset_seconds"] = None
                return step_dict

            load_window = timing_tracer.timings.get("load_reviews")
            load_duration = (
                round(load_window[1] - load_window[0], 3) if load_window else 0.0
            )
            load_step = _attach_window(
                StepMetrics(
                    step="load_reviews",
                    duration_seconds=load_duration,
                ).model_dump(mode="json")
            )
            worker_steps = [
                _attach_window(m.model_dump(mode="json")) for m in worker_models
            ]
            synth_step = _attach_window(synth_model.model_dump(mode="json"))
            steps = [load_step, *worker_steps, synth_step]

            worker_windows = [
                (s["step"], s["start_offset_seconds"], s["end_offset_seconds"])
                for s in worker_steps
                if s["start_offset_seconds"] is not None
                and s["end_offset_seconds"] is not None
            ]
            if worker_windows:
                parallel_start = min(w[1] for w in worker_windows)
                parallel_end = max(w[2] for w in worker_windows)
                parallel_wall = round(parallel_end - parallel_start, 3)
                all_overlapped = max(w[1] for w in worker_windows) < min(
                    w[2] for w in worker_windows
                )
                completion_order = [
                    w[0].removeprefix("analyze_")
                    for w in sorted(worker_windows, key=lambda item: item[2])
                ]
            else:
                parallel_start = 0.0
                parallel_end = 0.0
                parallel_wall = 0.0
                all_overlapped = False
                completion_order = []

            parallel_sum = round(
                sum(float(s["duration_seconds"]) for s in worker_steps), 3
            )
            internal_speedup = (
                round(parallel_sum / parallel_wall, 3) if parallel_wall > 0 else None
            )

            all_llm_models = [*worker_models, synth_model]
            cumulative_llm_duration = round(
                sum(m.duration_seconds for m in all_llm_models), 3
            )
            total_prompt = sum(m.prompt_tokens for m in all_llm_models)
            total_completion = sum(m.completion_tokens for m in all_llm_models)
            total_tokens = sum(m.total_tokens for m in all_llm_models)

            root_span.update(
                output={
                    "report_chars": len(report_md),
                    "total_tokens": total_tokens,
                    "total_duration_seconds": total_duration,
                    "parallel_analysis_wall_seconds": parallel_wall,
                    "parallel_analysis_sum_seconds": parallel_sum,
                    "parallel_analysis_internal_speedup": internal_speedup,
                    "cumulative_llm_duration_seconds": cumulative_llm_duration,
                    "all_workers_overlapped": all_overlapped,
                    "worker_completion_order": completion_order,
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
        if base_client is not client:
            await base_client.close()
        tracer.flush_and_shutdown()

    metrics: dict[str, Any] = {
        "pipeline": TRACE_NAME,
        "execution_mode": "parallel",
        "max_concurrency": max_concurrency,
        "model": model,
        "base_url": safe_base_url,
        "temperature": temperature,
        "prompt_version": PROMPT_VERSION,
        "http_timeout_seconds": PARALLEL_HTTP_TIMEOUT_SECONDS,
        "started_at": started_at.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "steps": steps,
        "load_duration_seconds": load_duration,
        "parallel_analysis_start_offset_seconds": parallel_start,
        "parallel_analysis_end_offset_seconds": parallel_end,
        "parallel_analysis_wall_seconds": parallel_wall,
        "parallel_analysis_sum_seconds": parallel_sum,
        "parallel_analysis_internal_speedup": internal_speedup,
        "all_workers_overlapped": all_overlapped,
        "worker_completion_order": completion_order,
        "synthesize_duration_seconds": round(synth_model.duration_seconds, 3),
        "llm_duration_seconds": cumulative_llm_duration,
        "total_duration_seconds": total_duration,
        "prompt_tokens": total_prompt,
        "completion_tokens": total_completion,
        "total_tokens": total_tokens,
        "langfuse_enabled": tracer.enabled,
        "langfuse_trace_id": tracer.trace_id,
        "langfuse_trace_url": tracer.trace_url,
        "review_id_audit": audit.model_dump(mode="json"),
    }
    return metrics, insights, report_md, audit


def _save_outputs(
    metrics: dict[str, Any],
    comparison: dict[str, Any] | None,
    insights: Sequence[CompetitorInsight],
    report_md: str,
) -> None:
    OUTPUTS_DIR.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(report_md + "\n", encoding="utf-8")
    payload = {
        "metrics": metrics,
        "comparison_vs_serial": comparison,
        "insights": [item.model_dump(mode="json") for item in insights],
    }
    METRICS_PATH.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


def _fmt_window(step: dict[str, Any]) -> str:
    s = step.get("start_offset_seconds")
    e = step.get("end_offset_seconds")
    if s is None or e is None:
        return "N/A"
    return f"+{s:6.2f}s ~ +{e:6.2f}s"


def _print_report(
    metrics: dict[str, Any],
    comparison: dict[str, Any] | None,
    insights: Sequence[CompetitorInsight],
    audit: ReviewIdAudit,
    report_chars: int,
) -> None:
    bar = "=" * 92
    sub = "-" * 92

    print("\n" + bar)
    print(f"LangGraph Send 并行实测完成 ({metrics['pipeline']})")
    print(sub)
    print(
        f"模型: {metrics['model']} | Base URL: {metrics['base_url']} | "
        f"temperature: {metrics['temperature']} | max_concurrency: {metrics['max_concurrency']}"
    )
    print(
        f"Prompt 版本: {metrics['prompt_version']} | "
        f"HTTP 超时上限: {metrics['http_timeout_seconds']:.0f}s"
    )
    if metrics["langfuse_enabled"]:
        print(f"Langfuse: 已启用 | trace_id={metrics['langfuse_trace_id']}")
        if metrics["langfuse_trace_url"]:
            print(f"Langfuse URL: {metrics['langfuse_trace_url']}")
    else:
        print("Langfuse: 未启用或已降级（不影响主流程）")

    print("\n" + bar)
    print("1. 分步骤相对时间轴、耗时与 Token 统计")
    print(sub)
    print(
        f"{'Step':<20} {'Window':<20} {'Duration(s)':>11} "
        f"{'Prompt':>10} {'Completion':>11} {'Total':>10} {'Try':>4}"
    )
    for s in metrics["steps"]:
        print(
            f"{s['step']:<20} {_fmt_window(s):<20} {s['duration_seconds']:>11.2f} "
            f"{s['prompt_tokens']:>10,} {s['completion_tokens']:>11,} "
            f"{s['total_tokens']:>10,} {s['attempts']:>4}"
        )
    print(sub)
    speedup_txt = (
        f"{metrics['parallel_analysis_internal_speedup']:.2f}x"
        if metrics["parallel_analysis_internal_speedup"] is not None
        else "N/A"
    )
    print(
        f"并行分析阶段墙钟耗时: {metrics['parallel_analysis_wall_seconds']:.2f}s "
        f"(+{metrics['parallel_analysis_start_offset_seconds']:.2f}s ~ "
        f"+{metrics['parallel_analysis_end_offset_seconds']:.2f}s) | "
        f"4 子 Agent 累计之和: {metrics['parallel_analysis_sum_seconds']:.2f}s | "
        f"分析段理论加速比: {speedup_txt}"
    )
    print(
        f"4 路全部横向重叠:     {metrics['all_workers_overlapped']} | "
        f"完成顺序: {' -> '.join(metrics['worker_completion_order'])}"
    )
    print(
        f"LLM 累计耗时合计:     {metrics['llm_duration_seconds']:.2f}s | "
        f"Token 合计: {metrics['total_tokens']:,} "
        f"(in={metrics['prompt_tokens']:,}, out={metrics['completion_tokens']:,})"
    )
    print(f"端到端总耗时:         {metrics['total_duration_seconds']:.2f}s")

    print("\n" + bar)
    print("2. 【串行基线 vs LangGraph Send 并行】对照表")
    print(sub)
    if comparison is None:
        print(f"未找到有效基线文件 {BASELINE_METRICS_PATH}，跳过对比。")
    else:
        match_note = (
            "一致"
            if comparison["config_matched"]
            else (
                f"存在差异 (基线: {comparison['serial_model']} / "
                f"{comparison['serial_prompt_version']} / temp={comparison['serial_temperature']})"
            )
        )
        print(
            f"基线来源: {BASELINE_METRICS_PATH.name} "
            f"(trace_id={comparison['serial_trace_id']}) | 对照配置校验: {match_note}"
        )
        print(sub)
        print(
            f"{_rpad('指标项', 24)} {_lpad('串行基线', 14)} "
            f"{_lpad('Send 并行', 14)} {_lpad('变化 / 加速比', 32)}"
        )
        a = comparison["analysis_stage"]
        sy = comparison["synthesis_stage"]
        e = comparison["end_to_end"]
        tk = comparison["tokens"]

        a_spd = f"{a['speedup']:.2f}x" if a["speedup"] is not None else "N/A"
        e_spd = f"{e['speedup']:.2f}x" if e["speedup"] is not None else "N/A"
        e_pct = f"{e['saved_pct']:.1%}" if e["saved_pct"] is not None else "N/A"
        t_pct = f"{tk['delta_pct']:+.1%}" if tk["delta_pct"] is not None else "N/A"

        rows = [
            (
                "竞品分析段墙钟耗时",
                f"{a['serial_seconds']:.2f}s",
                f"{a['parallel_wall_seconds']:.2f}s",
                f"省 {a['saved_seconds']:+.2f}s | 加速 {a_spd}",
            ),
            (
                "汇总报告段耗时",
                f"{sy['serial_seconds']:.2f}s",
                f"{sy['parallel_seconds']:.2f}s",
                f"差值 {sy['delta_seconds']:+.2f}s",
            ),
            (
                "端到端总耗时",
                f"{e['serial_seconds']:.2f}s",
                f"{e['parallel_seconds']:.2f}s",
                f"省 {e['saved_seconds']:+.2f}s ({e_pct}) | 加速 {e_spd}",
            ),
            (
                "Prompt Token",
                f"{tk['serial_prompt']:,}",
                f"{tk['parallel_prompt']:,}",
                f"{tk['parallel_prompt'] - tk['serial_prompt']:+,}",
            ),
            (
                "Completion Token",
                f"{tk['serial_completion']:,}",
                f"{tk['parallel_completion']:,}",
                f"{tk['parallel_completion'] - tk['serial_completion']:+,}",
            ),
            (
                "总 Token 消耗",
                f"{tk['serial_total']:,}",
                f"{tk['parallel_total']:,}",
                f"{tk['delta_total']:+,} ({t_pct})",
            ),
        ]
        for label, s_val, p_val, note in rows:
            print(
                f"{_rpad(label, 24)} {_lpad(s_val, 14)} "
                f"{_lpad(p_val, 14)} {_lpad(note, 32)}"
            )

    print("\n" + bar)
    print("3. 各竞品核心痛点概览（结构化输出）")
    print(sub)
    for insight in insights:
        pp_text = ", ".join(
            f"{pp.dimension}({pp.severity}, ~{pp.mention_estimate}, 证据{len(pp.evidence_review_ids)}条)"
            for pp in insight.top_pain_points
        )
        print(f"[{insight.sku}] {insight.product_name}: {pp_text}")

    print("\n" + bar)
    print("4. review_id 真实性抽检（与 Day 9 同口径，对照 PostgreSQL 真实编号）")
    print(sub)
    print(
        f"结构化洞察（去重）: {audit.valid_cited}/{audit.total_cited} 真实存在 "
        f"({audit.validity_rate:.1%})"
    )
    print(f"  - 不存在编号: {audit.invalid_cited if audit.invalid_cited else '无'}")
    print(f"  - 跨 SKU 错引: {audit.cross_sku_cited if audit.cross_sku_cited else '无'}")
    for d in audit.per_sku:
        extra = []
        if d.invalid_cited:
            extra.append(f"无效={d.invalid_cited}")
        if d.cross_sku_cited:
            extra.append(f"跨SKU={d.cross_sku_cited}")
        suffix = f" ({'; '.join(extra)})" if extra else ""
        print(
            f"  * {d.sku}: {d.valid_cited}/{d.total_cited} ({d.validity_rate:.1%}){suffix}"
        )
    print(
        f"汇总报告（去重）:   {audit.report_valid_cited}/{audit.report_total_cited} 真实存在 "
        f"({audit.report_validity_rate:.1%})"
    )
    print(
        f"  - 不存在编号: {audit.report_invalid_cited if audit.report_invalid_cited else '无'}"
    )

    print("\n" + bar)
    print("5. 输出文件与追踪链接")
    print(sub)
    print(f"完整报告:     {REPORT_PATH} ({report_chars} 字符)")
    print(f"指标与对比:   {METRICS_PATH}")
    if metrics["langfuse_trace_url"]:
        print(f"Langfuse URL: {metrics['langfuse_trace_url']}")
    print(bar)


async def main() -> int:
    _configure_logging()
    try:
        metrics, insights, report_md, audit = await run_parallel_benchmark()
        serial_metrics = _load_serial_baseline()
        comparison = _build_comparison(metrics, serial_metrics)
        _save_outputs(metrics, comparison, insights, report_md)
        _print_report(metrics, comparison, insights, audit, len(report_md))
        return 0
    except RuntimeError as exc:
        print(f"\n[ERROR] {exc}", file=sys.stderr)
        return 1
    finally:
        await dispose_engine()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
