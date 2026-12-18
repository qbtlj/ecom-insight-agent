"""Run the single-threaded serial baseline pipeline and persist artifacts.

Usage:
    .venv/bin/python scripts/run_serial_baseline.py
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.db.session import dispose_engine  # noqa: E402
from app.pipelines.serial_baseline import run_serial_baseline  # noqa: E402
from app.schemas.insight import SerialBaselineResult  # noqa: E402

OUTPUTS_DIR = PROJECT_ROOT / "outputs"
REPORT_PATH = OUTPUTS_DIR / "serial_baseline_report.md"
METRICS_PATH = OUTPUTS_DIR / "serial_baseline_metrics.json"


def _configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%H:%M:%S",
    )
    for noisy in ("httpx", "httpcore", "httpx2", "httpcore2", "openai", "opentelemetry"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def _save_outputs(result: SerialBaselineResult) -> None:
    OUTPUTS_DIR.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(result.report_markdown + "\n", encoding="utf-8")
    payload = {
        "metrics": result.metrics.model_dump(mode="json"),
        "insights": [item.model_dump(mode="json") for item in result.insights],
    }
    METRICS_PATH.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


def _print_summary(result: SerialBaselineResult) -> None:
    m = result.metrics
    audit = m.review_id_audit

    print("\n" + "=" * 78)
    print("串行基线 Pipeline 运行完成 (serial_baseline_pipeline)")
    print("-" * 78)
    print(f"模型: {m.model} | Base URL: {m.base_url} | temperature: {m.temperature}")
    print(f"Prompt 版本: {m.prompt_version}")
    if m.langfuse_enabled:
        print(f"Langfuse: 已启用 | trace_id={m.langfuse_trace_id}")
        if m.langfuse_trace_url:
            print(f"Langfuse URL: {m.langfuse_trace_url}")
    else:
        print("Langfuse: 未启用或已降级（不影响主流程）")

    print("\n" + "=" * 78)
    print("1. 分步骤耗时与 Token 统计")
    print("-" * 78)
    print(
        f"{'Step':<22} {'Duration(s)':>12} {'Prompt':>10} {'Completion':>12} {'Total':>10}"
    )
    for s in m.steps:
        print(
            f"{s.step:<22} {s.duration_seconds:>12.2f} "
            f"{s.prompt_tokens:>10,} {s.completion_tokens:>12,} {s.total_tokens:>10,}"
        )
    print("-" * 78)
    print(
        f"{'LLM 合计':<22} {m.llm_duration_seconds:>12.2f} "
        f"{m.prompt_tokens:>10,} {m.completion_tokens:>12,} {m.total_tokens:>10,}"
    )
    print(f"{'端到端总耗时':<22} {m.total_duration_seconds:>12.2f} s")

    print("\n" + "=" * 78)
    print("2. 各竞品核心痛点概览（结构化输出）")
    print("-" * 78)
    for insight in result.insights:
        pp_text = ", ".join(
            f"{pp.dimension}({pp.severity}, ~{pp.mention_estimate}, 证据{len(pp.evidence_review_ids)}条)"
            for pp in insight.top_pain_points
        )
        print(f"[{insight.sku}] {insight.product_name}: {pp_text}")

    if audit is not None:
        print("\n" + "=" * 78)
        print("3. review_id 真实性抽检（对照 PostgreSQL 真实编号）")
        print("-" * 78)
        print(
            f"结构化洞察（去重）: {audit.valid_cited}/{audit.total_cited} 真实存在 "
            f"({audit.validity_rate:.1%})"
        )
        print(
            f"  - 不存在编号: {audit.invalid_cited if audit.invalid_cited else '无'}"
        )
        print(
            f"  - 跨 SKU 错引: {audit.cross_sku_cited if audit.cross_sku_cited else '无'}"
        )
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

    print("\n" + "=" * 78)
    print("4. 输出文件")
    print("-" * 78)
    print(f"完整报告:   {REPORT_PATH} ({len(result.report_markdown)} 字符)")
    print(f"指标与结果: {METRICS_PATH}")
    print("=" * 78)


async def main() -> int:
    _configure_logging()
    try:
        result = await run_serial_baseline()
        _save_outputs(result)
        _print_summary(result)
        return 0
    except RuntimeError as exc:
        print(f"\n[ERROR] {exc}", file=sys.stderr)
        return 1
    finally:
        await dispose_engine()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
