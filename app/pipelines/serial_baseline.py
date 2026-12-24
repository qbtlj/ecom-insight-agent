"""严格单线程串行基线 Pipeline（支持可选的 Langfuse 追踪）。

刻意不引入 LangGraph 和并发原语（不使用 asyncio.gather / create_task），
使耗时与 Token 指标能够作为后续并行 Pipeline 的公平对照基线。
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
import re
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Literal
from urllib.parse import urlsplit, urlunsplit

from langfuse import Langfuse, propagate_attributes
from openai import AsyncOpenAI, BadRequestError, RateLimitError
from pydantic import ValidationError
from sqlalchemy import select

from app.core.config import settings
from app.db.models import Product, Review
from app.db.session import async_session_factory
from app.prompts.analysis import (
    PROMPT_VERSION,
    build_single_competitor_messages,
    build_synthesis_report_messages,
)
from app.schemas.insight import (
    BaselineMetrics,
    CompetitorInsight,
    ProductReviewsPayload,
    ReviewIdAudit,
    ReviewRecord,
    SerialBaselineResult,
    SkuAuditDetail,
    StepMetrics,
)

logger = logging.getLogger(__name__)

TARGET_SKUS: tuple[str, ...] = ("SKU-A", "SKU-B", "SKU-C", "SKU-D")
DEFAULT_TEMPERATURE = 0.1
TRACE_NAME = "serial_baseline_pipeline"
LLM_TIMEOUT_SECONDS = 180.0
LANGFUSE_TIMEOUT_SECONDS = 8

_THINK_TAG_RE = re.compile(r"<think>.*?</think>", re.DOTALL | re.IGNORECASE)
_CODE_FENCE_RE = re.compile(
    r"^```(?:json|markdown|md)?\s*\n?(.*?)\n?```$", re.DOTALL | re.IGNORECASE
)
_REVIEW_ID_RE = re.compile(r"\bREV-[A-Z]\d+\b")


class _NoOpObservation:  # Null Object 模式。Langfuse 关闭、鉴权失败或打开 span 异常时返回它。
    def update(self, **_: Any) -> None:
        return None


class _SafeObservation:  # （容错代理）：包住原生 span/generation 对象，把 update(**kwargs) 放进 try/except，失败只打 WARNING。
    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def update(self, **kwargs: Any) -> None:
        try:
            self._inner.update(**kwargs)
        except Exception as exc:
            logger.warning("Langfuse observation update failed (ignored): %s", exc)


class _LangfuseTracer:
    """对 Langfuse v5 SDK 的轻量封装，发生未配置、鉴权失败或网络异常时优雅降级。"""

    def __init__(self, *, enabled: bool = True, explicit_parent: bool = False) -> None:
        self.client: Langfuse | None = None
        self.enabled: bool = False
        self.trace_id: str | None = None
        self.root_span_id: str | None = None
        self.trace_url: str | None = None
        self._explicit_parent: bool = explicit_parent

        if not enabled:
            return

        public_key = settings.LANGFUSE_PUBLIC_KEY.strip()
        secret_key = settings.LANGFUSE_SECRET_KEY.strip()
        base_url = settings.LANGFUSE_BASE_URL.strip() or "https://cloud.langfuse.com"

        if not public_key or not secret_key:
            logger.info("Langfuse keys not configured; tracing disabled.")
            return

        try:
            client = Langfuse(
                public_key=public_key,
                secret_key=secret_key,
                base_url=base_url,
                environment=settings.APP_ENV,
                timeout=LANGFUSE_TIMEOUT_SECONDS, 
            )
            if not client.auth_check():
                logger.warning(
                    "Langfuse auth_check failed (check LANGFUSE_PUBLIC_KEY/SECRET_KEY "
                    "and LANGFUSE_BASE_URL=%s); continuing without tracing.",
                    base_url,
                )
                try:
                    client.shutdown()
                except Exception:
                    pass
                return
            self.client = client
            self.enabled = True
            logger.info("Langfuse tracing enabled (%s).", base_url)
        except Exception as exc:
            logger.warning(
                "Langfuse initialization unavailable (%s); continuing without tracing.",
                exc,
            )

    @contextmanager
    def start_trace(
        self,
        name: str,
        *,
        input_data: Any = None,
        metadata: dict[str, Any] | None = None,
        tags: list[str] | None = None,
    ) -> Iterator[_SafeObservation | _NoOpObservation]:
        if not self.enabled or self.client is None:
            yield _NoOpObservation()
            return

        span_cm: Any = None
        prop_cm: Any = None
        try:
            span_cm = self.client.start_as_current_observation(
                name=name,
                as_type="span",
                input=input_data,
                metadata=metadata,
            )
            raw_span = span_cm.__enter__()
            prop_meta = (
                {k: str(v) for k, v in metadata.items() if v is not None}
                if metadata
                else None
            )
            prop_cm = propagate_attributes(  # propagate_attributes：Langfuse v5 基于 OpenTelemetry，父 span 通过上下文（contextvars）自动关联内部子 span；propagate_attributes 负责把 trace_name、tags 和字符串化后的 metadata（L143–L147 用 str(v) 转换，满足传播属性的字符串约束）附着到整棵 trace。finally 按 LIFO（后进先出） 顺序先退 prop_cm 再退 span_cm。
                trace_name=name,
                tags=tags,
                metadata=prop_meta,
            )
            prop_cm.__enter__()
            try:
                self.trace_id = (
                    getattr(raw_span, "trace_id", None)
                    or self.client.get_current_trace_id()
                )
                self.root_span_id = (
                    getattr(raw_span, "id", None)
                    or self.client.get_current_observation_id()
                )
                self.trace_url = self.client.get_trace_url(trace_id=self.trace_id)
            except Exception:
                pass
            obs: _SafeObservation | _NoOpObservation = _SafeObservation(raw_span)
        except Exception as exc:
            logger.warning("Failed to open Langfuse root trace (ignored): %s", exc)
            self._safe_exit(prop_cm)
            self._safe_exit(span_cm)
            prop_cm = None
            span_cm = None
            obs = _NoOpObservation()

        try:
            yield obs
        finally:
            self._safe_exit(prop_cm)
            self._safe_exit(span_cm)

    @property
    def root_trace_context(self) -> dict[str, str] | None:
        if not self.enabled or not self.trace_id:
            return None
        ctx: dict[str, str] = {"trace_id": self.trace_id}
        if self.root_span_id:
            ctx["parent_span_id"] = self.root_span_id
        return ctx

    @contextmanager
    def start_observation(
        self,
        name: str,
        *,
        as_type: Literal["span", "generation"] = "span",  # 为span时，无额外支持的字段，仅记录起止耗时、input / output、metadata、父子层级。为generation，有额外支持的字段：model、model_parameters（如 temperature）、usage_details（token）、cost_details、prompt、completion_start_time
        input_data: Any = None,
        model: str | None = None,
        model_parameters: dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
        trace_context: dict[str, str] | None = None,
    ) -> Iterator[_SafeObservation | _NoOpObservation]:
        if not self.enabled or self.client is None:
            yield _NoOpObservation()
            return

        effective_ctx = (
            trace_context
            if trace_context is not None
            else (self.root_trace_context if self._explicit_parent else None)
        )

        kwargs: dict[str, Any] = {
            "name": name,
            "as_type": as_type,
            "input": input_data,
            "metadata": metadata,
        }
        if as_type == "generation":
            if model is not None:
                kwargs["model"] = model
            if model_parameters is not None:
                kwargs["model_parameters"] = model_parameters

        if effective_ctx is not None:
            raw_obs: Any = None
            try:
                raw_obs = self.client.start_observation(
                    trace_context=effective_ctx,  # type: ignore[arg-type]
                    **kwargs,
                )
                obs: _SafeObservation | _NoOpObservation = _SafeObservation(raw_obs)
            except Exception as exc:
                logger.warning(
                    "Failed to open Langfuse observation %s (ignored): %s", name, exc
                )
                raw_obs = None
                obs = _NoOpObservation()

            try:
                yield obs
            finally:
                if raw_obs is not None:
                    try:
                        raw_obs.end()
                    except Exception as exc:
                        logger.warning(
                            "Langfuse observation end failed (ignored): %s", exc
                        )
            return

        cm: Any = None
        try:
            cm = self.client.start_as_current_observation(**kwargs)
            obs = _SafeObservation(cm.__enter__())
        except Exception as exc:
            logger.warning(
                "Failed to open Langfuse observation %s (ignored): %s", name, exc
            )
            cm = None
            obs = _NoOpObservation()

        try:
            yield obs
        finally:
            self._safe_exit(cm)

    @staticmethod
    def _safe_exit(cm: Any) -> None:
        if cm is None:
            return
        try:
            cm.__exit__(None, None, None)
        except Exception as exc:
            logger.warning("Langfuse context exit failed (ignored): %s", exc)

    def flush_and_shutdown(self) -> None:
        if self.client is None:
            return
        try:
            self.client.flush()
            self.client.shutdown()
        except Exception as exc:
            logger.warning("Langfuse flush/shutdown failed (ignored): %s", exc)


def _sanitize_base_url(url: str) -> str:
    parts = urlsplit(url)
    host = parts.hostname or ""
    if parts.port:
        host = f"{host}:{parts.port}"
    return urlunsplit((parts.scheme, host, parts.path, "", ""))


def _create_llm_client() -> tuple[AsyncOpenAI, str, str]:
    missing: list[str] = []
    if not settings.LLM_API_KEY.strip():
        missing.append("LLM_API_KEY")
    if not settings.LLM_BASE_URL.strip():
        missing.append("LLM_BASE_URL")
    if not settings.LLM_MODEL.strip():
        missing.append("LLM_MODEL")
    if missing:
        raise RuntimeError(
            f"缺少必要的 LLM 配置: {', '.join(missing)}。"
            f"请在项目根目录 .env 中补全（可参考 .env.example）。"
        )

    base_url = settings.LLM_BASE_URL.strip()
    model = settings.LLM_MODEL.strip()
    client = AsyncOpenAI(
        api_key=settings.LLM_API_KEY.strip(),
        base_url=base_url,
        timeout=LLM_TIMEOUT_SECONDS,
        max_retries=2,
    )
    return client, model, _sanitize_base_url(base_url)


async def load_competitor_reviews(
    skus: Sequence[str] = TARGET_SKUS,
) -> list[ProductReviewsPayload]:
    """按指定 SKU 加载商品元信息与脱敏评论（严禁查询 aspect_hint）。"""
    async with async_session_factory() as session:
        product_stmt = select(
            Product.id,
            Product.sku,
            Product.name,
            Product.brand,
            Product.category,
            Product.platform,
            Product.price,
        ).where(Product.sku.in_(list(skus)))
        product_rows = (await session.execute(product_stmt)).mappings().all()

        by_sku = {row["sku"]: row for row in product_rows}
        missing_skus = [sku for sku in skus if sku not in by_sku]
        if missing_skus:
            raise ValueError(
                f"数据库中缺少目标竞品: {', '.join(missing_skus)}。"
                f"请先运行 scripts/seed_reviews.py。"
            )

        payloads: list[ProductReviewsPayload] = []
        # 严格按 SKU 顺序逐个查询，显式排除 Review.aspect_hint
        for sku in skus:
            prow = by_sku[sku]
            review_stmt = (
                select(
                    Review.review_id,
                    Review.rating,
                    Review.title,
                    Review.content,
                    Review.language,
                    Review.helpful_votes,
                )
                .where(Review.product_id == prow["id"])
                .order_by(Review.review_id.asc())
            )
            rrows = (await session.execute(review_stmt)).mappings().all()
            reviews = [ReviewRecord(**dict(r)) for r in rrows]
            payloads.append(
                ProductReviewsPayload(
                    sku=prow["sku"],
                    product_name=prow["name"],
                    brand=prow["brand"],
                    category=prow["category"],
                    platform=prow["platform"],
                    price=float(prow["price"]),
                    reviews=reviews,
                )
            )
    return payloads


def _extract_usage_tokens(usage: Any) -> tuple[int, int, int]:
    """从 OpenAI 响应或流式尾帧提取 (prompt, completion, total) Token 数。"""
    prompt_tokens = int(getattr(usage, "prompt_tokens", 0) or 0) if usage else 0
    completion_tokens = int(getattr(usage, "completion_tokens", 0) or 0) if usage else 0
    total_tokens = (
        int(getattr(usage, "total_tokens", 0) or 0)
        if usage
        else prompt_tokens + completion_tokens
    )
    if total_tokens == 0 and (prompt_tokens or completion_tokens):
        total_tokens = prompt_tokens + completion_tokens
    return prompt_tokens, completion_tokens, total_tokens


async def _sleep_for_rate_limit(exc: RateLimitError, rl_retries: int, max_retries: int) -> None:
    """按 Retry-After 或指数退避等待上游 429 限流恢复。"""
    headers = getattr(getattr(exc, "response", None), "headers", {}) or {}
    retry_after_hdr = headers.get("retry-after") or headers.get("Retry-After")
    try:
        base_wait = float(retry_after_hdr) if retry_after_hdr else 0.0
    except (TypeError, ValueError):
        base_wait = 0.0
    wait_seconds = max(base_wait, min(15.0 * rl_retries, 60.0)) + random.uniform(0.5, 3.0)
    logger.warning(
        "触发上游 429 限流（第 %d/%d 次退避重试），等待 %.1fs 后继续...",
        rl_retries,
        max_retries,
        wait_seconds,
    )
    await asyncio.sleep(wait_seconds)


async def _call_chat_completion(
    client: AsyncOpenAI,
    *,
    model: str,
    messages: list[dict[str, str]],
    temperature: float,
    expect_json: bool = False,
) -> tuple[str, int, int, int]:
    kwargs: dict[str, Any] = {
        "model": model,
        "messages": messages,
        "temperature": temperature,
    }
    if expect_json:
        kwargs["response_format"] = {"type": "json_object"}

    # 遇到上游 429 RPM/TPM 限流时做退避重试，避免并发 Map 批次被短窗口打挂
    rl_retries = 0
    max_rate_limit_retries = 6
    while True:
        try:
            response = await client.chat.completions.create(**kwargs)
            break
        except BadRequestError as exc:
            if expect_json and "response_format" in kwargs:
                logger.warning(
                    "Model %s rejected response_format=json_object (%s); retrying without it.",
                    model,
                    exc,
                )
                kwargs.pop("response_format", None)
                continue
            raise
        except RateLimitError as exc:
            rl_retries += 1
            if rl_retries > max_rate_limit_retries:
                raise
            await _sleep_for_rate_limit(exc, rl_retries, max_rate_limit_retries)

    content = (response.choices[0].message.content or "").strip()
    pt, ct, tt = _extract_usage_tokens(response.usage)
    return content, pt, ct, tt


async def _call_chat_completion_stream(
    client: AsyncOpenAI,
    *,
    model: str,
    messages: list[dict[str, str]],
    temperature: float,
    on_delta: Callable[[str], None] | None = None,
) -> tuple[str, int, int, int]:
    """流式调用 Chat Completions，逐块回调非空文本增量，断连取消时立即关闭底层流。"""
    kwargs: dict[str, Any] = {
        "model": model,
        "messages": messages,
        "temperature": temperature,
        "stream": True,
        "stream_options": {"include_usage": True},
    }
    rl_retries = 0
    max_rate_limit_retries = 6
    while True:
        try:
            stream = await client.chat.completions.create(**kwargs)
            break
        except BadRequestError as exc:
            # 若上游不支持 stream_options，移除该参数后平滑降级
            if "stream_options" in kwargs:
                logger.warning("Model %s rejected stream_options (%s); retrying without it.", model, exc)
                kwargs.pop("stream_options", None)
                continue
            raise
        except RateLimitError as exc:
            rl_retries += 1
            if rl_retries > max_rate_limit_retries:
                raise
            await _sleep_for_rate_limit(exc, rl_retries, max_rate_limit_retries)

    parts: list[str] = []
    usage: Any = None
    try:
        async for chunk in stream:
            if getattr(chunk, "usage", None) is not None:
                usage = chunk.usage
            choices = getattr(chunk, "choices", None) or []
            delta = getattr(choices[0].delta, "content", None) or "" if choices else ""
            if delta:
                parts.append(delta)
                if on_delta is not None:
                    on_delta(delta)
    finally:
        # 无论正常结束还是客户端断连触发 CancelledError，立即关闭流防止空烧 Token
        close_fn = getattr(stream, "close", None) or getattr(stream, "aclose", None)
        if callable(close_fn):
            res = close_fn()
            if asyncio.iscoroutine(res):
                await res

    pt, ct, tt = _extract_usage_tokens(usage)
    return "".join(parts), pt, ct, tt


def _extract_json_object(raw_text: str) -> dict[str, Any]:
    cleaned = _THINK_TAG_RE.sub("", raw_text).strip()
    fence_match = _CODE_FENCE_RE.match(cleaned)
    if fence_match:
        cleaned = fence_match.group(1).strip()

    try:
        parsed = json.loads(cleaned)
        if isinstance(parsed, dict):
            return parsed
    except json.JSONDecodeError:
        pass

    decoder = json.JSONDecoder()
    for idx, ch in enumerate(cleaned):
        if ch == "{":
            try:
                parsed, _ = decoder.raw_decode(cleaned, idx)
                if isinstance(parsed, dict):
                    return parsed
            except json.JSONDecodeError:
                continue
    raise ValueError(f"无法从模型输出中解析合法 JSON 对象（前 300 字符）: {cleaned[:300]!r}")


def _parse_competitor_insight(
    raw_text: str, payload: ProductReviewsPayload
) -> CompetitorInsight:
    data = _extract_json_object(raw_text)
    # 若模型遗漏确定性商品元信息，则用输入值兜底补齐
    data.setdefault("sku", payload.sku)
    data.setdefault("product_name", payload.product_name)
    data.setdefault("category", payload.category)
    data.setdefault("platform", payload.platform)
    data.setdefault("price", payload.price)
    data.setdefault("total_reviews", len(payload.reviews))
    return CompetitorInsight.model_validate(data)


async def _analyze_single_competitor(
    client: AsyncOpenAI,
    *,
    model: str,
    payload: ProductReviewsPayload,
    temperature: float,
    tracer: _LangfuseTracer,
    dimensions: dict[str, str] | None = None,
) -> tuple[CompetitorInsight, StepMetrics]:
    """🔺 评论 ≤ 60 条（设置的阈值）， 1 次读完该 SKU 全部评论，输出结构化痛点、优势和 review_id（JSON）"""
    step_name = f"analyze_{payload.sku}"
    messages = build_single_competitor_messages(payload, dimensions=dimensions)
    trace_input = {
        "sku": payload.sku,
        "product_name": payload.product_name,
        "platform": payload.platform,
        "price": payload.price,
        "total_reviews": len(payload.reviews),
        "messages": messages,
    }

    prompt_tokens = 0
    completion_tokens = 0
    total_tokens = 0
    attempts = 0
    last_error: Exception | None = None
    insight: CompetitorInsight | None = None

    t0 = time.perf_counter()
    with tracer.start_observation(
        step_name,
        as_type="generation",
        input_data=trace_input,
        model=model,
        model_parameters={"temperature": temperature},
        metadata={
            "sku": payload.sku,
            "platform": payload.platform,
            "review_count": len(payload.reviews),
            "prompt_version": PROMPT_VERSION,
        },
    ) as gen:
        call_messages = list(messages)
        for attempt in range(1, 3):
            attempts = attempt
            raw_text, pt, ct, tt = await _call_chat_completion(
                client,
                model=model,
                messages=call_messages,
                temperature=temperature,
                expect_json=True,
            )
            prompt_tokens += pt
            completion_tokens += ct
            total_tokens += tt
            try:
                insight = _parse_competitor_insight(raw_text, payload)
                break
            except (ValueError, ValidationError) as exc:
                last_error = exc
                logger.warning(
                    "%s JSON parse/validation failed on attempt %d: %s",
                    step_name,
                    attempt,
                    exc,
                )
                if attempt == 1:
                    call_messages = [
                        *messages,
                        {"role": "assistant", "content": raw_text},
                        {
                            "role": "user",
                            "content": (
                                "上一次输出未能通过 JSON 校验，错误信息如下：\n"
                                f"{exc}\n"
                                "请仅输出修正后的严格 JSON 对象，不要包含任何解释或代码块。"
                            ),
                        },
                    ]

        duration = time.perf_counter() - t0
        if insight is None:
            gen.update(
                level="ERROR",
                status_message=str(last_error),
                usage_details={
                    "input": prompt_tokens,
                    "output": completion_tokens,
                    "total": total_tokens,
                },
                metadata={"attempts": attempts, "duration_seconds": round(duration, 3)},
            )
            raise RuntimeError(
                f"{step_name} 在 {attempts} 次尝试后仍无法解析为 CompetitorInsight: {last_error}"
            )

        gen.update(
            output=insight.model_dump(mode="json"),
            usage_details={
                "input": prompt_tokens,
                "output": completion_tokens,
                "total": total_tokens,
            },
            metadata={
                "attempts": attempts,
                "duration_seconds": round(duration, 3),
                "pain_point_count": len(insight.top_pain_points),
            },
        )

    metrics = StepMetrics(
        step=step_name,
        duration_seconds=round(duration, 3),
        prompt_tokens=prompt_tokens,
        completion_tokens=completion_tokens,
        total_tokens=total_tokens,
        model=model,
        attempts=attempts,
    )
    return insight, metrics


async def _synthesize_report(
    client: AsyncOpenAI,
    *,
    model: str,
    insights: Sequence[CompetitorInsight],
    temperature: float,
    tracer: _LangfuseTracer,
    focus: str | None = None,
    self_sku: str | None = None,
    on_delta: Callable[[str], None] | None = None,
) -> tuple[str, StepMetrics]:
    """
    🔺 所有子 Agent 归并后调 1 次，逐字流式生成 1,000–1,400 字的中文 Markdown 报告。
    根据 SKU 数量和是否指定 self_sku，自动分流为「单品深度诊断」「多竞品中立对比」或「本品攻防策略」。
    """
    step_name = "synthesize_report"
    messages = build_synthesis_report_messages(insights, focus=focus, self_sku=self_sku)
    trace_input = {
        "competitor_count": len(insights),
        "skus": [item.sku for item in insights],
        "messages": messages,
    }

    t0 = time.perf_counter()
    with tracer.start_observation(
        step_name,
        as_type="generation",
        input_data=trace_input,
        model=model,
        model_parameters={"temperature": temperature},
        metadata={
            "competitor_count": len(insights),
            "prompt_version": PROMPT_VERSION,
        },
    ) as gen:
        # 仅当调用方传入增量回调时开启流式吐字，非流式脚本走原路径完全不受影响
        if on_delta is not None:
            raw_md, pt, ct, tt = await _call_chat_completion_stream(
                client,
                model=model,
                messages=messages,
                temperature=temperature,
                on_delta=on_delta,
            )
        else:
            raw_md, pt, ct, tt = await _call_chat_completion(
                client,
                model=model,
                messages=messages,
                temperature=temperature,
                expect_json=False,
            )
        report_md = _THINK_TAG_RE.sub("", raw_md).strip()
        fence_match = _CODE_FENCE_RE.match(report_md)
        if fence_match:
            report_md = fence_match.group(1).strip()
        duration = time.perf_counter() - t0
        gen.update(
            output=report_md,
            usage_details={"input": pt, "output": ct, "total": tt},
            metadata={
                "duration_seconds": round(duration, 3),
                "report_chars": len(report_md),
            },
        )

    metrics = StepMetrics(
        step=step_name,
        duration_seconds=round(duration, 3),
        prompt_tokens=pt,
        completion_tokens=ct,
        total_tokens=tt,
        model=model,
        attempts=1,
    )
    return report_md, metrics


def audit_review_ids(
    insights: Sequence[CompetitorInsight],
    report_md: str,
    sku_to_valid_ids: dict[str, set[str]],
) -> ReviewIdAudit:
    """审计结构化洞察与最终 Markdown 报告中引用的 review_id 真实性。"""
    all_valid_ids: set[str] = set()
    for ids in sku_to_valid_ids.values():
        all_valid_ids.update(ids)

    all_cited_unique: set[str] = set()
    all_invalid_unique: set[str] = set()
    all_cross_sku: list[str] = []
    per_sku: list[SkuAuditDetail] = []

    for insight in insights:
        sku_valid = sku_to_valid_ids.get(insight.sku, set())
        cited_unique: set[str] = set()
        for pp in insight.top_pain_points:
            cited_unique.update(pp.evidence_review_ids)

        valid_in_db = cited_unique & all_valid_ids
        invalid = sorted(cited_unique - all_valid_ids)
        cross_sku = sorted(valid_in_db - sku_valid)

        all_cited_unique.update(cited_unique)
        all_invalid_unique.update(invalid)
        for rid in cross_sku:
            all_cross_sku.append(f"{insight.sku}->{rid}")

        total_n = len(cited_unique)
        valid_n = len(valid_in_db)
        per_sku.append(
            SkuAuditDetail(
                sku=insight.sku,
                total_cited=total_n,
                valid_cited=valid_n,
                invalid_cited=invalid,
                cross_sku_cited=cross_sku,
                validity_rate=round(valid_n / total_n, 4) if total_n else 1.0,
            )
        )

    total_cited = len(all_cited_unique)
    valid_cited = len(all_cited_unique - all_invalid_unique)

    report_ids = set(_REVIEW_ID_RE.findall(report_md))
    report_invalid = sorted(report_ids - all_valid_ids)
    report_total = len(report_ids)
    report_valid = report_total - len(report_invalid)

    return ReviewIdAudit(
        total_cited=total_cited,
        valid_cited=valid_cited,
        invalid_cited=sorted(all_invalid_unique),
        cross_sku_cited=sorted(all_cross_sku),
        validity_rate=round(valid_cited / total_cited, 4) if total_cited else 1.0,
        per_sku=per_sku,
        report_total_cited=report_total,
        report_valid_cited=report_valid,
        report_invalid_cited=report_invalid,
        report_validity_rate=(
            round(report_valid / report_total, 4) if report_total else 1.0
        ),
    )


async def run_serial_baseline(
    skus: Sequence[str] = TARGET_SKUS,
    temperature: float = DEFAULT_TEMPERATURE,
) -> SerialBaselineResult:
    """针对指定 SKU 执行完整的串行基线 Pipeline。"""
    client, model, safe_base_url = _create_llm_client()
    # 在主计时器之前初始化 Langfuse，避免 auth_check 网络延迟污染基线耗时
    tracer = _LangfuseTracer()

    started_at = datetime.now(timezone.utc)
    t_total = time.perf_counter()
    steps: list[StepMetrics] = []
    insights: list[CompetitorInsight] = []

    try:
        with tracer.start_trace(
            TRACE_NAME,
            input_data={"skus": list(skus), "temperature": temperature},
            metadata={
                "pipeline": "serial_baseline",
                "execution_mode": "serial",
                "model": model,
                "base_url": safe_base_url,
                "temperature": temperature,
                "prompt_version": PROMPT_VERSION,
                "skus": list(skus),
            },
            tags=["baseline", "serial", "step3"],
        ) as root_span:
            # 1. 从 PostgreSQL 加载脱敏评论（绝不读取 aspect_hint）
            t_load = time.perf_counter()
            with tracer.start_observation(
                "load_reviews",
                as_type="span",
                input_data={"skus": list(skus)},
            ) as load_span:
                payloads = await load_competitor_reviews(skus)
                load_dur = time.perf_counter() - t_load
                total_loaded = sum(len(p.reviews) for p in payloads)
                load_span.update(
                    output={
                        "competitor_count": len(payloads),
                        "total_reviews": total_loaded,
                    },
                    metadata={"duration_seconds": round(load_dur, 3)},
                )
            steps.append(
                StepMetrics(
                    step="load_reviews",
                    duration_seconds=round(load_dur, 3),
                )
            )
            logger.info(
                "Loaded %d reviews across %d SKUs in %.2fs.",
                total_loaded,
                len(payloads),
                load_dur,
            )

            # 2. 严格串行循环：依次分析 SKU-A -> SKU-B -> SKU-C -> SKU-D
            for payload in payloads:
                logger.info(
                    "Analyzing %s (%s, %d reviews)...",
                    payload.sku,
                    payload.product_name,
                    len(payload.reviews),
                )
                insight, step_metric = await _analyze_single_competitor(
                    client,
                    model=model,
                    payload=payload,
                    temperature=temperature,
                    tracer=tracer,
                )
                insights.append(insight)
                steps.append(step_metric)
                logger.info(
                    "Finished %s in %.2fs (tokens=%d: in=%d, out=%d).",
                    step_metric.step,
                    step_metric.duration_seconds,
                    step_metric.total_tokens,
                    step_metric.prompt_tokens,
                    step_metric.completion_tokens,
                )

            # 3. 生成最终跨竞品汇总 Markdown 报告
            logger.info("Synthesizing cross-competitor Markdown report...")
            report_md, synth_metric = await _synthesize_report(
                client,
                model=model,
                insights=insights,
                temperature=temperature,
                tracer=tracer,
            )
            steps.append(synth_metric)
            logger.info(
                "Finished synthesize_report in %.2fs (tokens=%d: in=%d, out=%d).",
                synth_metric.duration_seconds,
                synth_metric.total_tokens,
                synth_metric.prompt_tokens,
                synth_metric.completion_tokens,
            )

            # 4. 对照数据库真实编号审计 review_id 真实性
            sku_to_valid_ids = {
                p.sku: {r.review_id for r in p.reviews} for p in payloads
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
                    "insight_validity_rate": audit.validity_rate,
                    "report_validity_rate": audit.report_validity_rate,
                },
                metadata={
                    "llm_duration_seconds": llm_duration,
                    "prompt_tokens": total_prompt,
                    "completion_tokens": total_completion,
                    "total_tokens": total_tokens,
                },
            )
    finally:
        await client.close()
        tracer.flush_and_shutdown()

    metrics = BaselineMetrics(
        pipeline="serial_baseline",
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
