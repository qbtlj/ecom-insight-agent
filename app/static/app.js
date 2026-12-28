/**
 * 电商评论痛点挖掘前端控制逻辑（SSE 实时事件流 + 子 Agent 进度卡片 + Markdown 报告渲染）
 */

// 全局前端状态（缓存 agentResults 与 reportMarkdown，供后续图表与溯源弹窗直接复用）
const state = {
  presets: [],
  availableSkus: [],
  skuMetaMap: {},
  agents: {},         // sku -> { sku, status, reviewCount, mode, elapsedSec, painCount, error }
  agentOrder: [],     // 保持 plan 下发的 SKU 展示顺序
  agentResults: {},   // sku -> 成功返回的 CompetitorInsight 结构化对象
  currentDimensionLabels: {}, // plan 阶段动态规划的标准维度中文映射表
  selfSku: null,      // 多竞品对比时用户点选的「本品」SKU（仅选中数 >= 2 时有效）
  isSingleProduct: false, // 当前任务是否为单品深度剖析（total_skus === 1）
  reportMarkdown: "",
  reportRafId: null,  // requestAnimationFrame 节流句柄，避免高频 chunk 重复重绘
  chartInstance: null,
  drawerRequestSeq: 0, // 防止快速连续点击柱子时旧请求覆盖新结果
  drawerAbortController: null, // 切换柱子或关闭抽屉时立即中止旧查库/翻译请求，释放浏览器并发连接
  abortController: null,
  isRunning: false,
};
window.__APP_STATE__ = state;

// 痛点维度中文友好映射（覆盖耳机、平板与通用跨境电商高频维度）
const DIMENSION_LABELS = {
  battery: "续航/电池",
  comfort: "佩戴舒适度",
  connectivity: "连接稳定性",
  after_sales: "售后服务",
  logistics_packaging: "物流包装",
  call_quality: "通话收音",
  build_quality: "做工质感",
  build_quality_hardware: "硬件做工",
  anc_noise: "降噪/底噪",
  screen: "屏幕显示",
  screen_quality: "屏幕质量",
  display: "屏幕显示",
  display_quality: "屏幕显示",
  performance: "性能流畅度",
  charging: "充电问题",
  touch_control: "触控体验",
  camera: "拍照画质",
  audio: "扬声器/音质",
  audio_quality: "音频外放",
  sound_quality: "音质表现",
  storage: "存储空间",
  storage_memory: "存储/内存",
  software: "系统/软件",
  software_bugs: "系统缺陷",
  software_compatibility: "软件兼容",
  software_os_compatibility: "系统兼容",
  data_transfer: "数据传输",
  accessories: "配件问题",
  wifi: "Wi-Fi连接",
  other: "其他问题",
};

const CHART_COLORS = ["#2563eb", "#0ea5e9", "#f59e0b", "#10b981", "#8b5cf6", "#ec4899"];

// 常用 DOM 节点引用
const dom = {
  presets: document.getElementById("presets-container"),
  skuOptions: document.getElementById("sku-options"),
  skuSelectedCount: document.getElementById("sku-selected-count"),
  clearSkusBtn: document.getElementById("clear-skus-btn"),
  crossCategoryWarning: document.getElementById("cross-category-warning"),
  focusInput: document.getElementById("focus-input"),
  startBtn: document.getElementById("start-btn"),
  stopBtn: document.getElementById("stop-btn"),
  progressSection: document.getElementById("progress-section"),
  progressStopBtn: document.getElementById("progress-stop-btn"),
  planSummary: document.getElementById("plan-summary"),
  statusBanner: document.getElementById("status-banner"),
  agentCards: document.getElementById("agent-cards"),
  chartSection: document.getElementById("chart-section"),
  chartTitle: document.getElementById("chart-title"),
  chartContainer: document.getElementById("chart-container"),
  chartMeta: document.getElementById("chart-meta"),
  reportTitle: document.getElementById("report-title"),
  reportMeta: document.getElementById("report-meta"),
  reportPlaceholder: document.getElementById("report-placeholder"),
  reportContent: document.getElementById("report-content"),
  drawerRoot: document.getElementById("evidence-drawer-root"),
  drawerOverlay: document.getElementById("evidence-drawer-overlay"),
  drawerCloseBtn: document.getElementById("drawer-close-btn"),
  drawerTitle: document.getElementById("drawer-title"),
  drawerSubtitle: document.getElementById("drawer-subtitle"),
  drawerBody: document.getElementById("drawer-body"),
  tooltip: document.getElementById("custom-tooltip"),
};

function escapeHtml(text) {
  return String(text ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

// ============================================================================
// 1. 初始化加载预设与可用 SKU
// ============================================================================

async function loadPresets() {
  try {
    const resp = await fetch("/api/presets");
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    const data = await resp.json();

    state.presets = data.presets || [];
    state.availableSkus = data.available_skus || [];
    state.skuMetaMap = Object.fromEntries(state.availableSkus.map((item) => [item.sku, item]));

    renderPresets();
    renderSkuOptions();
  } catch (err) {
    dom.presets.innerHTML = `<div class="text-xs text-rose-600">加载预设失败：${escapeHtml(err.message)}</div>`;
    dom.skuOptions.innerHTML = `<div class="text-xs text-rose-600">加载 SKU 列表失败</div>`;
  }
}

function renderPresets() {
  dom.presets.innerHTML = state.presets
    .map(
      (p) => `
      <button
        type="button"
        data-preset-id="${escapeHtml(p.id)}"
        class="preset-btn w-full text-left p-3 rounded-lg border border-slate-200 hover:border-blue-400 hover:bg-blue-50/40 disabled:opacity-50 disabled:cursor-not-allowed transition group"
      >
        <div class="flex items-center justify-between gap-2">
          <span class="text-xs font-semibold text-slate-900 group-hover:text-blue-700">${escapeHtml(p.title)}</span>
          <span class="text-[11px] px-1.5 py-0.5 rounded bg-slate-100 text-slate-600 shrink-0">${p.skus.length} 款</span>
        </div>
        <p class="text-xs text-slate-500 mt-1 leading-relaxed">${escapeHtml(p.description)}</p>
      </button>`
    )
    .join("");

  // 绑定快捷预设点击：自动勾选 SKU、填入 focus 并立即启动分析
  dom.presets.querySelectorAll(".preset-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      const preset = state.presets.find((item) => item.id === btn.dataset.presetId);
      if (preset && !state.isRunning) applyPresetAndRun(preset);
    });
  });
}

function formatPrice(price, platform) {
  // 德国/欧洲站按欧元展示，其余站点默认美元
  const p = String(platform || "").toUpperCase();
  const symbol = p.includes("DE") || p.includes("EU") ? "€" : "$";
  return `${symbol}${Number(price).toFixed(2)}`;
}

function buildSkuRowHtml(item) {
  return `
    <div data-sku-row="${escapeHtml(item.sku)}" data-tooltip="${escapeHtml(item.name)}" class="flex items-center justify-between gap-2 px-3 py-2 rounded-lg border border-slate-200 hover:bg-slate-50 text-xs transition">
      <label class="flex items-center gap-2 min-w-0 flex-1 cursor-pointer">
        <input type="checkbox" name="sku" value="${escapeHtml(item.sku)}" class="rounded border-slate-300 text-blue-600 focus:ring-blue-500 shrink-0" />
        <span class="font-semibold text-slate-800 shrink-0">${escapeHtml(item.sku)}</span>
        <span class="text-slate-500 truncate">${escapeHtml(item.name)}</span>
      </label>
      <span class="flex items-center gap-1.5 shrink-0">
        <span class="text-[11px] text-slate-400">${escapeHtml(item.platform)} · ${formatPrice(item.price, item.platform)}</span>
        <button
          type="button"
          data-self-sku-btn="${escapeHtml(item.sku)}"
          class="self-sku-btn hidden text-[11px] px-1.5 py-0.5 rounded-full border font-medium whitespace-nowrap transition"
        >
          设为本品
        </button>
      </span>
    </div>`;
}

function renderSkuOptions() {
  // 按品类分组展示（缺省归入「未分类」），首次进入默认不勾选，避免跨品类被误全选
  const groups = new Map();
  for (const item of state.availableSkus) {
    const category = (item.category || "").trim() || "未分类";
    if (!groups.has(category)) groups.set(category, []);
    groups.get(category).push(item);
  }

  dom.skuOptions.innerHTML = Array.from(groups.entries())
    .map(
      ([category, items]) => `
      <div class="space-y-1.5">
        <div class="flex items-center gap-2 px-0.5">
          <span class="text-[11px] font-semibold text-slate-500">${escapeHtml(category)} (${items.length})</span>
          <span class="flex-1 h-px bg-slate-100"></span>
        </div>
        <div class="space-y-1.5">
          ${items.map(buildSkuRowHtml).join("")}
        </div>
      </div>`
    )
    .join("");
  updateSelectedSkuCount();
}

function getSelectedSkus() {
  return Array.from(dom.skuOptions.querySelectorAll('input[name="sku"]:checked')).map((el) => el.value);
}

function updateCrossCategoryWarning(selectedSkus) {
  if (!dom.crossCategoryWarning) return;
  // 统计当前已勾选 SKU 去重后的非空品类；包含 >= 2 个品类时温和提示但不禁用分析按钮
  const categories = [];
  for (const sku of selectedSkus) {
    const cat = (state.skuMetaMap[sku]?.category || "").trim();
    if (cat && !categories.includes(cat)) categories.push(cat);
  }
  if (categories.length >= 2) {
    dom.crossCategoryWarning.textContent =
      `提示：当前勾选了多个品类（${categories.join("、")}），横向痛点对比可能不够聚焦，建议优先选择同品类商品。`;
    dom.crossCategoryWarning.classList.remove("hidden");
  } else {
    dom.crossCategoryWarning.textContent = "";
    dom.crossCategoryWarning.classList.add("hidden");
  }
}

function syncSelfSkuUi(selectedSkus) {
  const selectedSet = new Set(selectedSkus);
  // 仅勾选数 >= 2 且原 selfSku 仍在勾选中才保留，否则自动清空
  if (selectedSkus.length < 2 || (state.selfSku && !selectedSet.has(state.selfSku))) {
    state.selfSku = null;
  }
  const allowSelfPicker = selectedSkus.length >= 2;
  dom.skuOptions.querySelectorAll(".self-sku-btn").forEach((btn) => {
    const sku = btn.dataset.selfSkuBtn;
    const visible = allowSelfPicker && selectedSet.has(sku);
    const isSelf = visible && state.selfSku === sku;
    btn.classList.toggle("hidden", !visible);
    btn.disabled = state.isRunning;
    if (isSelf) {
      btn.textContent = "本品";
      btn.className = "self-sku-btn text-[11px] px-2 py-0.5 rounded-full bg-blue-600 text-white border border-blue-600 font-semibold whitespace-nowrap transition disabled:opacity-60";
    } else if (visible) {
      btn.textContent = "设为本品";
      btn.className = "self-sku-btn text-[11px] px-1.5 py-0.5 rounded-full bg-white hover:bg-blue-50 text-slate-500 hover:text-blue-700 border border-slate-300 hover:border-blue-300 font-medium whitespace-nowrap transition disabled:opacity-50";
    }
    const row = btn.closest("[data-sku-row]");
    if (row) {
      row.classList.toggle("border-blue-300", isSelf);
      row.classList.toggle("bg-blue-50/30", isSelf);
      row.classList.toggle("border-slate-200", !isSelf);
    }
  });
}

function updateSelectedSkuCount() {
  const selected = getSelectedSkus();
  const count = selected.length;
  if (dom.skuSelectedCount) {
    dom.skuSelectedCount.textContent = `已选 ${count} 项`;
  }
  if (dom.clearSkusBtn) {
    dom.clearSkusBtn.disabled = state.isRunning || count === 0;
  }
  syncSelfSkuUi(selected);
  updateCrossCategoryWarning(selected);
}

function clearSelectedSkus() {
  state.selfSku = null;
  dom.skuOptions.querySelectorAll('input[name="sku"]').forEach((checkbox) => {
    checkbox.checked = false;
  });
  updateSelectedSkuCount();
}

function applyPresetAndRun(preset) {
  // 点击快捷场景时重置本品标记，避免上次手动指定的 self_sku 残留
  state.selfSku = null;
  const targetSet = new Set(preset.skus);
  dom.skuOptions.querySelectorAll('input[name="sku"]').forEach((checkbox) => {
    checkbox.checked = targetSet.has(checkbox.value);
  });
  updateSelectedSkuCount();
  dom.focusInput.value = preset.focus;
  startAnalysis();
}

function updateAnalysisModeTitles(totalSkus) {
  // 按任务 SKU 数量自适应切换图表与报告卡片标题（单品 vs 多竞品）
  state.isSingleProduct = totalSkus === 1;
  if (dom.chartTitle) {
    dom.chartTitle.textContent = state.isSingleProduct ? "单品痛点提及率分布" : "竞品痛点提及率对比";
  }
  if (dom.reportTitle) {
    dom.reportTitle.textContent = state.isSingleProduct ? "单品深度痛点报告" : "竞品痛点洞察报告";
  }
}

// ============================================================================
// 2. 核心 SSE 流式请求与带缓冲区拆包解析
// ============================================================================

async function startAnalysis() {
  const skus = getSelectedSkus();
  if (skus.length === 0) {
    setStatusBanner("请至少勾选 1 个分析商品（SKU）。", "error");
    return;
  }
  const focus = dom.focusInput.value.trim() || "综合痛点与竞品对比";

  resetRunState(skus);
  // 分析启动后将进度卡片置顶并平滑回到顶部，实现「左侧并行进度 + 右侧图表/报告」同屏展示
  if (dom.progressSection) {
    dom.progressSection.classList.add("order-first");
  }
  window.scrollTo({ top: 0, behavior: "smooth" });
  setRunningUI(true);
  setStatusBanner("正在建立 SSE 流式连接并加载评论数据...", "info");

  state.abortController = new AbortController();
  const reqBody = { skus, focus };
  if (skus.length >= 2 && state.selfSku && skus.includes(state.selfSku)) {
    reqBody.self_sku = state.selfSku;
  }
  try {
    const response = await fetch("/api/analyze/stream", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(reqBody),
      signal: state.abortController.signal,
    });
    if (!response.ok || !response.body) {
      throw new Error(`请求失败（HTTP ${response.status}）`);
    }
    await parseSseStream(response.body, handleSseEvent);
  } catch (err) {
    if (err.name === "AbortError") {
      // 用户主动点击「停止分析」触发 AbortController，同时后端感知断连止损
      cancelPendingReportRender();
      markUnfinishedAgentsStopped();
      setStatusBanner("已手动停止分析（后端连接已断开止损）", "warning");
      dom.planSummary.textContent = "已停止";
      dom.reportMeta.textContent = "已手动停止";
      if (!state.reportMarkdown) {
        renderReportPlaceholder("stopped", "已手动停止分析", "你可以重新点击「开始分析」或调整商品后再试");
      }
    } else {
      setStatusBanner(`分析流异常中断：${err.message}`, "error");
      dom.reportMeta.textContent = "分析异常中断";
      if (!state.reportMarkdown) {
        renderReportPlaceholder("error", "分析流异常中断", err.message || "请检查后端日志后重试");
      }
    }
  } finally {
    state.abortController = null;
    setRunningUI(false);
  }
}

function stopAnalysis() {
  if (state.abortController) {
    state.abortController.abort();
  }
}

/**
 * 读取 ReadableStream 并按 SSE 协议（\n\n / \r\n\r\n）拆帧，安全处理跨 chunk 拆包。
 */
async function parseSseStream(readableStream, onEvent) {
  const reader = readableStream.getReader();
  const decoder = new TextDecoder("utf-8");
  let buffer = "";

  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;

      // 统一将 \r\n 归一化为 \n，同时兼容 \r\n\r\n 与 \n\n 帧边界
      buffer += decoder.decode(value, { stream: true }).replace(/\r\n/g, "\n");
      const frames = buffer.split("\n\n");
      buffer = frames.pop() || ""; // 末尾可能是不完整的半帧，留给下个 chunk 拼接

      for (const frame of frames) {
        dispatchRawFrame(frame, onEvent);
      }
    }
    // 冲刷解码器残留字节与缓冲区尾帧
    buffer += decoder.decode().replace(/\r\n/g, "\n");
    if (buffer.trim()) dispatchRawFrame(buffer, onEvent);
  } finally {
    reader.releaseLock();
  }
}

function dispatchRawFrame(frame, onEvent) {
  let eventName = "message";
  const dataLines = [];

  for (const line of frame.split("\n")) {
    if (line.startsWith("event:")) {
      eventName = line.slice(6).trim();
    } else if (line.startsWith("data:")) {
      dataLines.push(line.slice(5).trim());
    }
  }
  if (dataLines.length === 0) return;

  try {
    onEvent(eventName, JSON.parse(dataLines.join("\n")));
  } catch (err) {
    console.error("SSE JSON 解析失败:", frame, err);
  }
}

// ============================================================================
// 3. 多阶段 SSE 事件分发与 UI 渲染
// ============================================================================

function handleSseEvent(eventName, data) {
  switch (eventName) {
    case "plan": {
      // 保存本次动态规划的标准痛点维度表，并根据 total_skus 切换单品/多竞品标题
      state.currentDimensionLabels =
        data.dimensions && typeof data.dimensions === "object" ? data.dimensions : {};
      state.agentOrder = data.skus || [];
      const totalSkus = Number(data.total_skus || state.agentOrder.length);
      updateAnalysisModeTitles(totalSkus);
      state.agents = {};
      for (const sku of state.agentOrder) {
        state.agents[sku] = { sku, status: "queued" };
      }
      dom.planSummary.textContent = state.isSingleProduct ? "单品深度分析" : `共 ${totalSkus} 个竞品`;
      const selfHint = !state.isSingleProduct && state.selfSku ? ` · 本品：${state.selfSku}` : "";
      setStatusBanner(
        state.isSingleProduct
          ? `任务已规划：单品深度剖析（侧重：${data.focus}）`
          : `任务已规划：并发分析 ${totalSkus} 个竞品（侧重：${data.focus}${selfHint}）`,
        "info"
      );
      renderAgentCards();
      updateReportWaitingProgress();
      break;
    }

    case "agent_start":
      state.agents[data.sku] = {
        ...(state.agents[data.sku] || { sku: data.sku }),
        status: "running",
        reviewCount: data.review_count,
        mode: data.mode,
      };
      renderAgentCards();
      updateReportWaitingProgress();
      break;

    case "agent_done": {
      const painCount = data.result?.top_pain_points?.length ?? 0;
      if (data.status === "ok" && data.result) {
        state.agentResults[data.sku] = data.result;
      }
      state.agents[data.sku] = {
        ...(state.agents[data.sku] || { sku: data.sku }),
        status: data.status === "ok" ? "ok" : "failed",
        elapsedSec: data.elapsed_sec,
        painCount,
        error: data.error,
      };
      renderAgentCards();
      updateReportWaitingProgress();
      // 首个及后续子 Agent 成功完成时，增量刷新痛点对比柱状图
      if (data.status === "ok" && data.result) {
        renderPainPointChart();
      }
      break;
    }

    case "synthesis_start":
      state.reportMarkdown = "";
      setStatusBanner(
        state.isSingleProduct
          ? "正在汇总生成单品深度诊断报告…"
          : `正在汇总生成对比报告…（已完成 ${data.completed_skus} 个，失败降级 ${data.failed_skus} 个）`,
        "info"
      );
      setReportGeneratingHint();
      renderReportPlaceholder(
        "loading",
        state.isSingleProduct ? "正在撰写单品深度痛点报告…" : "正在汇总撰写竞品痛点洞察报告…",
        state.isSingleProduct
          ? "已提取核心痛点与证据原评，即将开始逐字流式输出运营与改进建议"
          : `已归并 ${data.completed_skus} 个竞品的结构化洞察，即将开始逐字流式输出`
      );
      break;

    case "report_chunk":
      // 逐块追加增量文本，并通过 requestAnimationFrame 合并高频重绘实现打字机效果
      if (data.delta) {
        state.reportMarkdown += data.delta;
        setReportGeneratingHint();
        scheduleReportRender();
      }
      break;

    case "report_done":
      // 用后端最终清洗后的完整 Markdown 做兜底渲染，并移除生成中提示
      cancelPendingReportRender();
      state.reportMarkdown = data.report_markdown || "";
      renderReport(state.reportMarkdown, data.elapsed_sec);
      break;

    case "done": {
      const secText = Number(data.total_elapsed_sec).toFixed(2);
      const cacheTag = data.cached === true ? "（命中 Redis 缓存 · 0 Token）" : "";
      setStatusBanner(`全部分析已完成，端到端总耗时 ${secText}s${cacheTag}`, "success");
      dom.planSummary.textContent = data.cached === true ? `总耗时 ${secText}s · 命中缓存` : `总耗时 ${secText}s`;
      break;
    }

    case "error":
      setStatusBanner(`服务端异常：${data.error || "未知错误"}`, "error");
      dom.reportMeta.textContent = "服务端异常";
      if (!state.reportMarkdown) {
        renderReportPlaceholder("error", "报告生成失败", data.error || "服务端发生未知异常");
      }
      break;

    default:
      break;
  }
}

function resetRunState(skus) {
  cancelPendingReportRender();
  closeEvidenceDrawer();
  clearPainPointChart();
  state.agents = {};
  state.agentOrder = [...skus];
  state.agentResults = {};
  state.currentDimensionLabels = {};
  state.reportMarkdown = "";
  updateAnalysisModeTitles(skus.length);

  dom.planSummary.textContent = "初始化中...";
  setReportMetaRunning("规划痛点维度中...");
  dom.reportPlaceholder.classList.remove("hidden");
  renderReportPlaceholder(
    "loading",
    "正在加载评论并规划统一痛点维度…",
    state.isSingleProduct
      ? "即将深度拆解该单品核心痛点、优势与运营落地建议"
      : `即将并发启动 ${skus.length} 个竞品子 Agent，完成后自动生成对比报告`
  );
  dom.reportContent.classList.add("hidden");
  dom.reportContent.innerHTML = "";

  for (const sku of skus) {
    state.agents[sku] = { sku, status: "queued" };
  }
  renderAgentCards();
}

function markUnfinishedAgentsStopped() {
  for (const sku of state.agentOrder) {
    const item = state.agents[sku];
    if (item && (item.status === "queued" || item.status === "running")) {
      item.status = "stopped";
    }
  }
  renderAgentCards();
}

function setRunningUI(running) {
  state.isRunning = running;
  dom.startBtn.disabled = running;
  dom.stopBtn.disabled = !running;
  if (dom.progressStopBtn) {
    dom.progressStopBtn.classList.toggle("hidden", !running);
  }
  if (dom.progressSection) {
    dom.progressSection.classList.toggle("border-blue-300", running);
    dom.progressSection.classList.toggle("border-slate-200", !running);
  }
  dom.focusInput.disabled = running;
  dom.skuOptions.querySelectorAll('input[name="sku"]').forEach((el) => {
    el.disabled = running;
  });
  dom.presets.querySelectorAll(".preset-btn").forEach((btn) => {
    btn.disabled = running;
  });
  updateSelectedSkuCount();
}

function setStatusBanner(message, level) {
  const styles = {
    info: "bg-blue-50 text-blue-700 border border-blue-200",
    success: "bg-emerald-50 text-emerald-700 border border-emerald-200",
    warning: "bg-amber-50 text-amber-800 border border-amber-200",
    error: "bg-rose-50 text-rose-700 border border-rose-200",
  };
  dom.statusBanner.className = `mb-3 rounded-lg px-3 py-2 text-xs font-medium ${styles[level] || styles.info}`;
  dom.statusBanner.textContent = message;
}

function renderAgentCards() {
  if (state.agentOrder.length === 0) return;

  dom.agentCards.innerHTML = state.agentOrder
    .map((sku) => {
      const item = state.agents[sku] || { sku, status: "queued" };
      const meta = state.skuMetaMap[sku];
      const title = meta ? `${sku} · ${meta.name}` : sku;
      return buildAgentCardHtml(title, item);
    })
    .join("");
}

function buildAgentCardHtml(title, item) {
  const modeTag = item.mode
    ? `<span class="text-[11px] px-1.5 py-0.5 rounded bg-indigo-50 text-indigo-700 font-mono">${escapeHtml(item.mode)}</span>`
    : "";
  const countTag = item.reviewCount != null
    ? `<span class="text-[11px] text-slate-500">${item.reviewCount} 条评论</span>`
    : "";

  let badgeHtml = `<span class="shrink-0 whitespace-nowrap inline-flex items-center text-[11px] px-2.5 py-0.5 rounded-full bg-slate-100 text-slate-600 font-medium">排队中</span>`;
  let borderClass = "border-slate-200 bg-white";
  let detailHtml = "";

  if (item.status === "running") {
    borderClass = "border-blue-300 bg-blue-50/30";
    badgeHtml = `
      <span class="shrink-0 whitespace-nowrap inline-flex items-center gap-1.5 text-[11px] px-2.5 py-0.5 rounded-full bg-blue-50 text-blue-700 border border-blue-200/80 font-medium">
        <span class="w-3 h-3 rounded-full border-2 border-blue-600 border-t-transparent animate-spin shrink-0"></span>
        分析中
      </span>`;
  } else if (item.status === "ok") {
    borderClass = "border-emerald-200 bg-emerald-50/25";
    badgeHtml = `<span class="shrink-0 whitespace-nowrap inline-flex items-center text-[11px] px-2.5 py-0.5 rounded-full bg-emerald-100 text-emerald-700 font-medium">已完成</span>`;
    detailHtml = `<div class="text-xs text-slate-600 mt-1.5">耗时 <strong>${Number(item.elapsedSec).toFixed(2)}s</strong> · 提取痛点 <strong>${item.painCount}</strong> 类</div>`;
  } else if (item.status === "stopped") {
    borderClass = "border-amber-200 bg-amber-50/40";
    badgeHtml = `<span class="shrink-0 whitespace-nowrap inline-flex items-center text-[11px] px-2.5 py-0.5 rounded-full bg-amber-100 text-amber-800 font-medium">已停止</span>`;
  } else if (item.status === "failed") {
    borderClass = "border-rose-300 bg-rose-50/60";
    badgeHtml = `<span class="shrink-0 whitespace-nowrap inline-flex items-center text-[11px] px-2.5 py-0.5 rounded-full bg-rose-100 text-rose-700 font-semibold">失败降级</span>`;
    detailHtml = `<div class="text-xs text-rose-700 mt-1.5 break-all">耗时 ${Number(item.elapsedSec ?? 0).toFixed(2)}s · ${escapeHtml(item.error || "执行异常")}</div>`;
  }

  const selfBadge = !state.isSingleProduct && state.selfSku === item.sku
    ? `<span class="shrink-0 text-[10px] px-1.5 py-0.5 rounded bg-blue-600 text-white font-semibold">本品</span>`
    : "";

  return `
    <div class="rounded-lg border ${borderClass} p-3 transition">
      <div class="flex items-center justify-between gap-2.5">
        <span class="min-w-0 flex-1 flex items-center gap-1.5">
          ${selfBadge}
          <span data-tooltip="${escapeHtml(title)}" class="min-w-0 truncate text-xs font-semibold text-slate-900">${escapeHtml(title)}</span>
        </span>
        ${badgeHtml}
      </div>
      ${(countTag || modeTag) ? `<div class="flex items-center gap-2 mt-1.5">${countTag}${modeTag}</div>` : ""}
      ${detailHtml}
    </div>`;
}

function setReportMetaRunning(label) {
  // 报告卡片右上角动态加载徽章，替代静态灰字
  dom.reportMeta.innerHTML =
    '<span class="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full bg-blue-50 text-blue-700 border border-blue-200/80 font-medium whitespace-nowrap">' +
    '<span class="w-3 h-3 rounded-full border-2 border-blue-600 border-t-transparent animate-spin shrink-0"></span>' +
    `${escapeHtml(label)}</span>`;
}

function updateReportWaitingProgress() {
  if (state.reportMarkdown) return;
  const total = state.agentOrder.length;
  if (!total) return;
  const finished = state.agentOrder.filter((sku) => {
    const st = state.agents[sku]?.status;
    return st === "ok" || st === "failed";
  }).length;
  setReportMetaRunning(`并发分析中 ${finished}/${total}`);
  renderReportPlaceholder(
    "loading",
    `并行子 Agent 分析中（已完成 ${finished} / ${total}）`,
    "全部竞品分析完成后，系统将自动汇总并实时流式输出 Markdown 洞察报告"
  );
}

function renderReportPlaceholder(mode, title, subtitle) {
  if (mode === "loading") {
    dom.reportPlaceholder.innerHTML = `
      <div class="max-w-md mx-auto space-y-5">
        <div class="flex flex-col items-center gap-2.5">
          <span class="w-8 h-8 rounded-full border-[3px] border-blue-600/20 border-t-blue-600 animate-spin"></span>
          <p class="text-sm font-semibold text-slate-700">${escapeHtml(title)}</p>
          <p class="text-xs text-slate-400 leading-relaxed">${escapeHtml(subtitle)}</p>
        </div>
        <div class="space-y-2.5 pt-2 text-left animate-pulse">
          <div class="h-3.5 bg-slate-200/80 rounded-full w-2/5"></div>
          <div class="h-2.5 bg-slate-100 rounded-full w-full"></div>
          <div class="h-2.5 bg-slate-100 rounded-full w-11/12"></div>
          <div class="h-2.5 bg-slate-100 rounded-full w-4/5"></div>
        </div>
      </div>`;
    return;
  }
  const titleColor = mode === "error" ? "text-rose-600" : "text-slate-600";
  dom.reportPlaceholder.innerHTML = `
    <p class="text-sm font-medium ${titleColor}">${escapeHtml(title)}</p>
    <p class="text-xs text-slate-400">${escapeHtml(subtitle)}</p>`;
}

function setReportGeneratingHint() {
  dom.reportMeta.innerHTML =
    '<span class="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full bg-blue-50 text-blue-700 border border-blue-200/80 font-medium whitespace-nowrap">' +
    '<span class="w-2 h-2 rounded-full bg-blue-500 animate-pulse shrink-0"></span>正在实时生成中...</span>';
}

function scheduleReportRender() {
  if (state.reportRafId !== null) return;
  state.reportRafId = requestAnimationFrame(() => {
    state.reportRafId = null;
    renderReportMarkdown(state.reportMarkdown);
  });
}

function cancelPendingReportRender() {
  if (state.reportRafId !== null) {
    cancelAnimationFrame(state.reportRafId);
    state.reportRafId = null;
  }
}

const SINGLE_REVIEW_ID_RE = /\b(?:PUB-[A-Za-z0-9_-]+|REV-[A-Za-z0-9_-]+)\b/g;
// 优先匹配整组括号包裹的编号列表（如 [ID1, ID2]），吃掉外层中括号与逗号；同时也兼容裸露单编号
const REVIEW_CITATION_TOKEN_RE =
  /\[\s*(?:(?:PUB|REV)-[A-Za-z0-9_-]+(?:\s*[,，、;；]\s*(?:PUB|REV)-[A-Za-z0-9_-]+)*)\s*\]|\b(?:PUB|REV)-[A-Za-z0-9_-]+\b/g;

function createReviewChipButton(rid) {
  const btn = document.createElement("button");
  btn.type = "button";
  btn.className = "review-id-chip";
  btn.dataset.reviewId = rid;
  btn.title = "点击查看原始评论与中文译文";
  btn.textContent = rid;
  return btn;
}

/**
 * 遍历报告 DOM 纯文本节点，将 review_id（及外层 [ID1, ID2]）转为干净的可点击胶囊按钮。
 */
function linkifyReviewIdsInElement(rootEl) {
  const walker = document.createTreeWalker(rootEl, NodeFilter.SHOW_TEXT);
  const textNodes = [];
  let node;
  while ((node = walker.nextNode())) {
    const parent = node.parentElement;
    if (!parent || parent.closest(".review-id-chip, script, style")) continue;
    if (SINGLE_REVIEW_ID_RE.test(node.nodeValue || "")) {
      textNodes.push(node);
    }
    SINGLE_REVIEW_ID_RE.lastIndex = 0;
  }

  for (const textNode of textNodes) {
    const text = textNode.nodeValue || "";
    const frag = document.createDocumentFragment();
    let lastIndex = 0;
    REVIEW_CITATION_TOKEN_RE.lastIndex = 0;
    let match;
    while ((match = REVIEW_CITATION_TOKEN_RE.exec(text)) !== null) {
      if (match.index > lastIndex) {
        frag.appendChild(document.createTextNode(text.slice(lastIndex, match.index)));
      }
      const token = match[0];
      const ids = token.match(SINGLE_REVIEW_ID_RE) || [];
      if (token.startsWith("[") && ids.length > 0) {
        const group = document.createElement("span");
        group.className = "review-id-group";
        ids.forEach((rid) => group.appendChild(createReviewChipButton(rid)));
        frag.appendChild(group);
      } else if (ids.length === 1) {
        frag.appendChild(createReviewChipButton(ids[0]));
      }
      lastIndex = match.index + token.length;
    }
    if (lastIndex < text.length) {
      frag.appendChild(document.createTextNode(text.slice(lastIndex)));
    }
    textNode.parentNode.replaceChild(frag, textNode);
  }

  // 兼容模型用反引号写 [`ID1`, `ID2`] 的情况：去掉多余 <code> 包装与胶囊间孤立的 [ , ]
  rootEl.querySelectorAll("code").forEach((codeEl) => {
    if (codeEl.childNodes.length === 1 && codeEl.firstElementChild?.classList.contains("review-id-chip")) {
      codeEl.replaceWith(codeEl.firstElementChild);
    }
  });
  cleanupBracketTextAroundChips(rootEl);
}

function cleanupBracketTextAroundChips(rootEl) {
  const isChipNode = (n) =>
    n && n.nodeType === Node.ELEMENT_NODE && (n.classList.contains("review-id-chip") || n.classList.contains("review-id-group"));

  rootEl.querySelectorAll(".review-id-chip, .review-id-group").forEach((chip) => {
    const prev = chip.previousSibling;
    const next = chip.nextSibling;
    if (prev && prev.nodeType === Node.TEXT_NODE && /\[\s*$/.test(prev.nodeValue || "")) {
      // 仅当同一段右侧紧随闭合 ]（允许中间间隔逗号和其他胶囊）时才移除开闭括号
      let cursor = chip.nextSibling;
      while (cursor) {
        if (isChipNode(cursor)) {
          cursor = cursor.nextSibling;
          continue;
        }
        if (cursor.nodeType === Node.TEXT_NODE && /^[\s,，、;；]+$/.test(cursor.nodeValue || "")) {
          cursor = cursor.nextSibling;
          continue;
        }
        if (cursor.nodeType === Node.TEXT_NODE && /^\s*\]/.test(cursor.nodeValue || "")) {
          prev.nodeValue = prev.nodeValue.replace(/\[\s*$/, "");
          cursor.nodeValue = cursor.nodeValue.replace(/^\s*\]/, "");
        }
        break;
      }
    }
    if (next && next.nodeType === Node.TEXT_NODE && /^[\s,，、;；]+$/.test(next.nodeValue || "") && isChipNode(next.nextSibling)) {
      next.nodeValue = " ";
    }
  });
}

function renderReportMarkdown(markdown) {
  dom.reportPlaceholder.classList.add("hidden");
  dom.reportContent.classList.remove("hidden");

  if (window.marked && typeof window.marked.parse === "function") {
    dom.reportContent.innerHTML = window.marked.parse(markdown, { gfm: true, breaks: true });
    linkifyReviewIdsInElement(dom.reportContent);
  } else {
    // 若 CDN 加载失败，优雅降级为纯文本展示
    dom.reportContent.textContent = markdown;
  }
}

function renderReport(markdown, elapsedSec) {
  dom.reportMeta.textContent = `汇总耗时 ${Number(elapsedSec ?? 0).toFixed(2)}s`;
  renderReportMarkdown(markdown);
}

// ============================================================================
// 4. ECharts 痛点占比对比柱状图（增量渲染 + 点击柱子溯源）
// ============================================================================

const MAX_CHART_ASPECTS = 12;

function getAspectLabel(aspect) {
  const raw = String(aspect || "").trim();
  const key = raw.toLowerCase();
  // 优先使用 plan 阶段动态下发的标准中文维度名，彻底统一图表 X 轴、Tooltip 与抽屉标题
  if (state.currentDimensionLabels[raw]) return state.currentDimensionLabels[raw];
  if (state.currentDimensionLabels[key]) return state.currentDimensionLabels[key];
  if (DIMENSION_LABELS[key]) return DIMENSION_LABELS[key];
  // 常见英文复合维度的轻量中文兜底，避免 X 轴出现超长蛇形英文
  if (key.startsWith("build_quality")) return "硬件做工";
  if (key.startsWith("screen") || key.startsWith("display")) return "屏幕显示";
  if (key.startsWith("audio") || key.startsWith("sound") || key.startsWith("speaker")) return "音频外放";
  if (key.includes("compat")) return "系统兼容";
  if (key.startsWith("software") || key.startsWith("os_")) return "系统/软件";
  if (key.startsWith("battery") || key.startsWith("charg")) return "续航/充电";
  return raw;
}

function formatXAxisLabel(label) {
  // 不使用省略号截断；若仍为较长的未知英文下划线标签，则按 '_' 折成两行完整展示
  const s = String(label || "");
  if (s.includes("_") && s.length > 12) {
    const parts = s.split("_");
    const mid = Math.ceil(parts.length / 2);
    return `${parts.slice(0, mid).join("_")}\n${parts.slice(mid).join("_")}`;
  }
  return s;
}

function truncateText(text, maxLen) {
  const s = String(text || "");
  return s.length > maxLen ? `${s.slice(0, maxLen)}...` : s;
}

function formatShortSeriesName(sku, productName) {
  // ECharts 图例与系列名使用短标题，避免超长亚马逊商品名遮挡顶部与 Y 轴
  return productName ? `${sku} · ${truncateText(productName, 18)}` : sku;
}

function clearPainPointChart() {
  dom.chartSection.classList.add("hidden");
  if (state.chartInstance) {
    state.chartInstance.clear();
  }
}

function getCompletedSkusInOrder() {
  const ordered = state.agentOrder.filter((sku) => Boolean(state.agentResults[sku]));
  for (const sku of Object.keys(state.agentResults)) {
    if (!ordered.includes(sku)) ordered.push(sku);
  }
  return ordered;
}

function extractPainMetric(insight, painPoint) {
  // 对齐 CompetitorInsight / PainPointItem：优先取 Python 护栏精确值，缺失时平滑兜底
  const reviewIds = Array.isArray(painPoint.evidence_review_ids) ? painPoint.evidence_review_ids : [];
  const count = painPoint.exact_mention_count ?? reviewIds.length ?? painPoint.mention_estimate ?? 0;
  let ratioPct = 0;
  if (painPoint.mention_ratio != null) {
    ratioPct = Number((Number(painPoint.mention_ratio) * 100).toFixed(1));
  } else if (insight.total_reviews > 0) {
    ratioPct = Number(((count / insight.total_reviews) * 100).toFixed(1));
  }
  return { value: ratioPct, count, review_ids: reviewIds };
}

function renderPainPointChart() {
  const skus = getCompletedSkusInOrder();
  if (skus.length === 0 || !window.echarts) return;

  // 1. 合并各竞品痛点维度，按维度在所有竞品中的最高提及率降序，超过 12 个默认取 Top 12
  const aspectMaxRatio = {};
  const skuPainMap = {};
  for (const sku of skus) {
    const insight = state.agentResults[sku];
    skuPainMap[sku] = {};
    for (const pp of insight.top_pain_points || []) {
      const aspect = pp.dimension;
      const metric = extractPainMetric(insight, pp);
      skuPainMap[sku][aspect] = { ...metric, summary: pp.summary || "" };
      aspectMaxRatio[aspect] = Math.max(aspectMaxRatio[aspect] || 0, metric.value);
    }
  }
  // 按最高提及率降序排列，并将兜底维度 "other"（其他问题）固定排在最右侧
  const allAspects = Object.keys(aspectMaxRatio).sort((a, b) => {
    if (a === "other" && b !== "other") return 1;
    if (b === "other" && a !== "other") return -1;
    return aspectMaxRatio[b] - aspectMaxRatio[a];
  });
  if (allAspects.length === 0) return;

  const totalAspectCount = allAspects.length;
  const aspects = allAspects.slice(0, MAX_CHART_ASPECTS);

  // 2. 先解除容器隐藏再初始化/刷新图表，避免隐藏态宽度为 0
  dom.chartSection.classList.remove("hidden");
  const metaPrefix = state.isSingleProduct ? "当前单品" : `已更新 ${skus.length} 个竞品`;
  dom.chartMeta.textContent =
    totalAspectCount > MAX_CHART_ASPECTS
      ? `${metaPrefix} · 展示 Top ${MAX_CHART_ASPECTS} / 共 ${totalAspectCount} 个痛点维度`
      : `${metaPrefix} · ${totalAspectCount} 个痛点维度`;
  if (!state.chartInstance) {
    state.chartInstance = window.echarts.init(dom.chartContainer);
    state.chartInstance.on("click", (params) => {
      if (params?.data && params.data.count > 0) {
        openEvidenceDrawer(params.data);
      }
    });
  }

  // 3. 构造柱状图系列（短标题用于图例，完整商品名保留在映射中供悬停查看）
  const fullNameBySeries = {};
  const series = skus.map((sku, idx) => {
    const insight = state.agentResults[sku];
    const fullName = insight.product_name ? `${sku} · ${insight.product_name}` : sku;
    const shortName = formatShortSeriesName(sku, insight.product_name);
    fullNameBySeries[shortName] = fullName;
    return {
      name: shortName,
      type: "bar",
      barMaxWidth: skus.length === 1 ? 42 : 24,
      itemStyle: { borderRadius: [4, 4, 0, 0], color: CHART_COLORS[idx % CHART_COLORS.length] },
      cursor: "pointer",
      data: aspects.map((aspect) => {
        const hit = skuPainMap[sku][aspect];
        return {
          value: hit ? hit.value : 0,
          sku,
          aspect,
          count: hit ? hit.count : 0,
          summary: hit ? hit.summary : "",
          review_ids: hit ? hit.review_ids : [],
          fullProductName: fullName,
        };
      }),
    };
  });

  state.chartInstance.setOption(
    {
      tooltip: {
        trigger: "item",
        confine: true,
        extraCssText: "max-width: 340px; white-space: normal; word-break: break-word;",
        formatter: (params) => {
          const d = params.data || {};
          const fullTitle = d.fullProductName || fullNameBySeries[params.seriesName] || params.seriesName;
          const label = getAspectLabel(d.aspect || params.name);
          const hint = d.count > 0
            ? '<div style="margin-top:4px;color:#2563eb;font-size:11px;">点击柱子查看原始评论</div>'
            : '<div style="margin-top:4px;color:#94a3b8;font-size:11px;">该维度未命中差评</div>';
          return (
            `<div style="font-weight:600;margin-bottom:3px;line-height:1.4;">${escapeHtml(fullTitle)}</div>` +
            `<div>痛点维度：${escapeHtml(label)}</div>` +
            `<div>提及率：<strong>${Number(d.value ?? 0).toFixed(1)}%</strong>（命中 <strong>${d.count ?? 0}</strong> 条原评）</div>` +
            hint
          );
        },
      },
      legend: {
        show: skus.length > 1,
        type: "scroll",
        top: 4,
        textStyle: { fontSize: 12, color: "#475569" },
        tooltip: {
          show: true,
          formatter: (p) => escapeHtml(fullNameBySeries[p.name] || p.name),
        },
      },
      grid: { left: 16, right: 16, top: skus.length > 1 ? 46 : 20, bottom: 12, containLabel: true },
      xAxis: {
        type: "category",
        data: aspects.map(getAspectLabel),
        axisLabel: {
          color: "#475569",
          fontSize: 12,
          interval: 0,
          rotate: aspects.length > 6 ? 25 : 0,
          formatter: (value) => formatXAxisLabel(value),
        },
        axisLine: { lineStyle: { color: "#cbd5e1" } },
      },
      yAxis: {
        type: "value",
        axisLabel: { color: "#64748b", fontSize: 11, formatter: "{value}%" },
        splitLine: { lineStyle: { color: "#f1f5f9" } },
      },
      series,
    },
    true
  );
  state.chartInstance.resize();
}

// ============================================================================
// 5. 右侧滑出原评溯源抽屉（首屏秒开原文 + 后台异步补译文）
// ============================================================================

function abortDrawerRequests() {
  if (state.drawerAbortController) {
    state.drawerAbortController.abort();
    state.drawerAbortController = null;
  }
}

async function openEvidenceDrawer(barData) {
  const { sku, aspect, count, summary, review_ids: rawIds = [], customTitle = "" } = barData;
  const aspectLabel = aspect ? getAspectLabel(aspect) : "";
  const meta = sku ? state.skuMetaMap[sku] : null;
  const skuDisplay = meta ? `${sku} · ${meta.name}` : sku;

  // 切换柱子时立刻中止上一次尚未返回的查库/翻译请求，避免占满浏览器 HTTP/1.1 并发连接槽
  abortDrawerRequests();

  // 打开抽屉并展示首屏查库加载态
  dom.drawerTitle.textContent =
    customTitle || `${sku} · ${aspectLabel} · 共 ${rawIds.length || count} 条溯源原评`;
  dom.drawerSubtitle.textContent = summary && skuDisplay
    ? `${skuDisplay}｜${summary}`
    : (summary || skuDisplay || "");
  dom.drawerRoot.classList.remove("hidden");
  dom.drawerRoot.setAttribute("aria-hidden", "false");

  if (!rawIds.length) {
    dom.drawerBody.innerHTML = `<div class="text-xs text-slate-500 text-center py-10">该痛点暂无可回溯的 review_id 证据。</div>`;
    return;
  }

  // 后端单次上限 100 条，超限时截断并明确提示
  const queryIds = rawIds.slice(0, 100);
  const reqSeq = ++state.drawerRequestSeq;
  const controller = new AbortController();
  state.drawerAbortController = controller;
  dom.drawerBody.innerHTML = `
    <div class="flex items-center justify-center gap-2 py-12 text-xs text-slate-500">
      <span class="w-4 h-4 rounded-full border-2 border-blue-600 border-t-transparent animate-spin"></span>
      正在从数据库检索 ${queryIds.length} 条原始评论...
    </div>`;

  try {
    // 第 1 步：translate=false 秒拉原文并立即渲染，避免首屏干等 LLM 翻译
    const resp = await fetch("/api/reviews/by-ids", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ review_ids: queryIds, translate: false }),
      signal: controller.signal,
    });
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    const payload = await resp.json();
    if (reqSeq !== state.drawerRequestSeq) return; // 已切换查看其他柱子，丢弃旧响应

    // 若为报告正文单条点击溯源，回填对应商品副标题
    if (customTitle && payload.items?.length === 1) {
      const only = payload.items[0];
      dom.drawerSubtitle.textContent = `${only.sku} · ${only.product_name} (${only.platform})`;
    }

    const nonZhIds = (payload.items || [])
      .filter((it) => (it.language || "").toLowerCase() !== "zh")
      .map((it) => it.review_id);

    renderEvidenceCards(payload, rawIds.length > 100 ? rawIds.length : 0, nonZhIds.length > 0);

    // 第 2 步：若含非中文评论，后台静默请求 translate=true 并原地补全译文区
    if (nonZhIds.length > 0) {
      loadDrawerTranslationsAsync(nonZhIds, reqSeq, controller.signal);
    }
  } catch (err) {
    if (err?.name === "AbortError" || reqSeq !== state.drawerRequestSeq) return;
    dom.drawerBody.innerHTML = `<div class="rounded-lg border border-rose-200 bg-rose-50 p-3 text-xs text-rose-700">加载原始评论失败：${escapeHtml(err.message)}</div>`;
  }
}

async function loadDrawerTranslationsAsync(nonZhIds, reqSeq, signal) {
  try {
    const resp = await fetch("/api/reviews/by-ids", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ review_ids: nonZhIds, translate: true }),
      signal,
    });
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    const payload = await resp.json();
    if (reqSeq !== state.drawerRequestSeq) return;

    const translatedById = Object.fromEntries((payload.items || []).map((it) => [it.review_id, it]));
    dom.drawerBody.querySelectorAll(".translation-slot").forEach((slot) => {
      const item = translatedById[slot.dataset.reviewId];
      if (item && (item.title_zh || item.content_zh)) {
        slot.outerHTML = buildTranslationBlockHtml(item.title_zh, item.content_zh);
      } else {
        slot.remove();
      }
    });
  } catch (err) {
    if (err?.name === "AbortError" || reqSeq !== state.drawerRequestSeq) return;
    // 翻译降级失败时静默移除加载占位，保留已展示的原文卡片
    dom.drawerBody.querySelectorAll(".translation-slot").forEach((slot) => slot.remove());
  }
}

function renderEvidenceCards(payload, truncatedTotal, expectAsyncTranslation = false) {
  const parts = [];
  if (truncatedTotal > 0) {
    parts.push(`<div class="rounded-lg border border-blue-200 bg-blue-50 px-3 py-2 text-xs text-blue-700">该痛点共关联 ${truncatedTotal} 条原评，当前展示前 100 条。</div>`);
  }
  if (Array.isArray(payload.missing_ids) && payload.missing_ids.length > 0) {
    parts.push(
      `<div class="rounded-lg border border-amber-200 bg-amber-50 px-3 py-2 text-xs text-amber-800">` +
        `注意：以下 ${payload.missing_ids.length} 条编号未在数据库中找到：<code>${escapeHtml(payload.missing_ids.join(", "))}</code>` +
      `</div>`
    );
  }

  const items = payload.items || [];
  if (items.length === 0) {
    parts.push(`<div class="text-xs text-slate-500 text-center py-8">未查到匹配的原始评论记录。</div>`);
  } else {
    for (const rev of items) {
      parts.push(buildEvidenceCardHtml(rev, expectAsyncTranslation));
    }
  }
  dom.drawerBody.innerHTML = parts.join("");
}

function buildTranslationBlockHtml(titleZh, contentZh) {
  return `
    <div class="mt-2 rounded-lg bg-slate-50 border border-slate-200/80 px-3 py-2 space-y-1">
      <div class="text-[11px] font-medium text-slate-400">中文参考译文</div>
      ${titleZh ? `<div class="text-xs font-medium text-slate-700">${escapeHtml(titleZh)}</div>` : ""}
      ${contentZh ? `<p class="text-xs text-slate-600 leading-relaxed whitespace-pre-line">${escapeHtml(contentZh)}</p>` : ""}
    </div>`;
}

function buildEvidenceCardHtml(rev, expectAsyncTranslation = false) {
  const ratingColor = rev.rating <= 2
    ? "bg-rose-100 text-rose-700"
    : rev.rating === 3
      ? "bg-amber-100 text-amber-800"
      : "bg-emerald-100 text-emerald-700";

  const isNonZh = (rev.language || "").toLowerCase() !== "zh";
  let translationBlock = "";
  if (isNonZh && (rev.title_zh || rev.content_zh)) {
    translationBlock = buildTranslationBlockHtml(rev.title_zh, rev.content_zh);
  } else if (isNonZh && expectAsyncTranslation) {
    translationBlock = `
      <div class="translation-slot mt-2 rounded-lg bg-slate-50 border border-dashed border-slate-200 px-3 py-2 text-[11px] text-slate-400 flex items-center gap-1.5" data-review-id="${escapeHtml(rev.review_id)}">
        <span class="w-3 h-3 rounded-full border-2 border-slate-400 border-t-transparent animate-spin shrink-0"></span>
        正在生成中文参考译文...
      </div>`;
  }

  return `
    <article class="rounded-xl border border-slate-200 bg-white p-4 shadow-sm space-y-2">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <div class="flex flex-wrap items-center gap-1.5">
          <span class="px-2 py-0.5 rounded bg-blue-50 text-blue-700 border border-blue-200 font-mono text-xs font-semibold">${escapeHtml(rev.review_id)}</span>
          <span class="px-2 py-0.5 rounded-full text-[11px] font-semibold ${ratingColor}">★ ${rev.rating}/5</span>
          <span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-600 text-[11px] uppercase">${escapeHtml(rev.language)}</span>
        </div>
        <span class="text-[11px] text-slate-400">${escapeHtml(rev.review_date)} · 有用 ${rev.helpful_votes}</span>
      </div>
      <div class="text-[11px] text-slate-500">${escapeHtml(rev.product_name)} (${escapeHtml(rev.sku)}) · ${escapeHtml(rev.platform)}</div>
      ${rev.title ? `<h4 class="text-xs font-semibold text-slate-900">${escapeHtml(rev.title)}</h4>` : ""}
      <p class="text-xs text-slate-700 leading-relaxed whitespace-pre-line">${escapeHtml(rev.content)}</p>
      ${translationBlock}
    </article>`;
}

function closeEvidenceDrawer() {
  // 关闭抽屉时递增序号并中止在途查库/翻译请求，避免后台继续占用连接
  state.drawerRequestSeq++;
  abortDrawerRequests();
  if (!dom.drawerRoot) return;
  dom.drawerRoot.classList.add("hidden");
  dom.drawerRoot.setAttribute("aria-hidden", "true");
}

// ============================================================================
// 6. 150ms 自定义浮层 Tooltip（统一替代原生慢速 title 弹窗）
// ============================================================================

function initCustomTooltip() {
  const tip = dom.tooltip;
  if (!tip) return;
  let timer = null;
  let activeEl = null;

  const hide = () => {
    clearTimeout(timer);
    timer = null;
    activeEl = null;
    tip.classList.remove("opacity-100");
    tip.classList.add("opacity-0", "hidden");
  };

  const show = (el) => {
    const text = el.dataset.tooltip;
    if (!text) return;
    tip.textContent = text;
    tip.classList.remove("hidden");
    const rect = el.getBoundingClientRect();
    const tipRect = tip.getBoundingClientRect();
    // 优先贴在目标元素上方，上方空间不足时自动翻到下方，左右不超出视口
    let top = rect.top - tipRect.height - 8;
    if (top < 8) top = rect.bottom + 8;
    const left = Math.min(Math.max(12, rect.left), window.innerWidth - tipRect.width - 12);
    tip.style.top = `${top}px`;
    tip.style.left = `${left}px`;
    tip.classList.remove("opacity-0");
    tip.classList.add("opacity-100");
  };

  document.addEventListener("mouseover", (event) => {
    const target = event.target.closest("[data-tooltip]");
    if (target === activeEl) return;
    hide();
    if (!target) return;
    activeEl = target;
    timer = setTimeout(() => {
      if (activeEl === target && document.contains(target)) show(target);
    }, 150);
  });

  document.addEventListener("mouseout", (event) => {
    if (activeEl && !activeEl.contains(event.relatedTarget)) hide();
  });
  document.addEventListener("mousedown", hide);
  window.addEventListener("scroll", hide, true);
}

initCustomTooltip();

// 绑定操作按钮、SKU 选择联动、报告正文溯源委托、图表自适应与抽屉关闭事件
dom.startBtn.addEventListener("click", startAnalysis);
dom.stopBtn.addEventListener("click", stopAnalysis);
if (dom.progressStopBtn) {
  dom.progressStopBtn.addEventListener("click", stopAnalysis);
}
dom.skuOptions.addEventListener("change", updateSelectedSkuCount);
dom.skuOptions.addEventListener("click", (event) => {
  const btn = event.target.closest(".self-sku-btn");
  if (!btn || state.isRunning) return;
  const sku = btn.dataset.selfSkuBtn;
  state.selfSku = state.selfSku === sku ? null : sku;
  syncSelfSkuUi(getSelectedSkus());
});
if (dom.clearSkusBtn) {
  dom.clearSkusBtn.addEventListener("click", clearSelectedSkus);
}
dom.reportContent.addEventListener("click", (event) => {
  const chip = event.target.closest(".review-id-chip");
  if (!chip) return;
  const reviewId = chip.dataset.reviewId;
  if (reviewId) {
    openEvidenceDrawer({
      sku: "",
      aspect: "",
      count: 1,
      summary: "来自洞察报告正文引用",
      review_ids: [reviewId],
      customTitle: `原评溯源 · ${reviewId}`,
    });
  }
});
dom.drawerCloseBtn.addEventListener("click", closeEvidenceDrawer);
dom.drawerOverlay.addEventListener("click", closeEvidenceDrawer);
document.addEventListener("keydown", (event) => {
  if (event.key === "Escape") closeEvidenceDrawer();
});
window.addEventListener("resize", () => {
  if (state.chartInstance) state.chartInstance.resize();
});
document.addEventListener("DOMContentLoaded", loadPresets);
