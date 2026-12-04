/* 时序演练页前端：轮询 /api/state，渲染两组卡片、共享探针池与增量事件流。 */
"use strict";

const POLL_MS = 700;
const DEFAULT_CONFIG = {
  probe_concurrency: 2,
  probe_interval: 0.5,
  probe_latency: 0.4,
  sidecar_ready_delay: 0.6,
  init_duration: 0.7,
};
const LATE_PRESET = {
  probe_concurrency: 1,
  probe_interval: 0.5,
  probe_latency: 3.2,
  sidecar_ready_delay: 0.6,
  init_duration: 0.6,
};

let lastEventId = 0;
let booted = false;
let polling = false;
let toastTimer = null;

const $ = (id) => document.getElementById(id);

function esc(value) {
  return String(value ?? "").replace(/[&<>"']/g, (ch) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[ch]));
}

function fmtSec(v, digits = 2) {
  return v === null || v === undefined ? "—" : `${Number(v).toFixed(digits)}s`;
}

function toast(message, kind = "ok") {
  const el = $("toast");
  el.textContent = message;
  el.className = `toast ${kind}`;
  el.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { el.hidden = true; }, 4200);
}

async function api(path, options = {}) {
  const resp = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  let data = null;
  try { data = await resp.json(); } catch (_) { /* 非 JSON */ }
  if (!resp.ok || (data && data.ok === false)) {
    throw new Error((data && data.error) || `HTTP ${resp.status}`);
  }
  return data;
}

/* ------------------------------------------------------------------ config */

function readConfigForm() {
  const num = (id, fallback) => {
    const v = parseFloat($(id).value);
    return Number.isFinite(v) ? v : fallback;
  };
  return {
    probe_concurrency: parseInt($("cfgCap").value, 10) || DEFAULT_CONFIG.probe_concurrency,
    probe_interval: num("cfgInterval", DEFAULT_CONFIG.probe_interval),
    probe_latency: num("cfgLatency", DEFAULT_CONFIG.probe_latency),
    sidecar_ready_delay: num("cfgReady", DEFAULT_CONFIG.sidecar_ready_delay),
    init_duration: num("cfgInit", DEFAULT_CONFIG.init_duration),
  };
}

function fillConfigForm(cfg) {
  $("cfgCap").value = cfg.probe_concurrency;
  $("cfgLatency").value = cfg.probe_latency;
  $("cfgInterval").value = cfg.probe_interval;
  $("cfgReady").value = cfg.sidecar_ready_delay;
  $("cfgInit").value = cfg.init_duration;
}

async function applyConfig(showToast = true) {
  const cfg = readConfigForm();
  if (cfg.probe_concurrency < 1 || cfg.probe_concurrency > 8) {
    toast("并发探针上限需在 1–8 之间", "err");
    return null;
  }
  const data = await api("/api/config", { method: "POST", body: JSON.stringify(cfg) });
  if (showToast) toast(`参数已应用：共享上限 ${data.config.probe_concurrency}（即时生效）`);
  return data;
}

/* -------------------------------------------------------------------- pool */

function renderPool(pool) {
  $("poolSummary").textContent =
    `上限 ${pool.limit} · 在途 ${pool.active} · 排队 ${pool.waiting} · 空位 ${pool.free}`;
  const slots = [];
  for (let i = 0; i < pool.limit; i += 1) {
    if (i < pool.active) {
      slots.push(`<div class="slot slot-active" title="在途探针占用">占槽</div>`);
    } else {
      slots.push(`<div class="slot" title="空位">空</div>`);
    }
  }
  for (let i = 0; i < Math.min(pool.waiting, 6); i += 1) {
    slots.push(`<div class="slot slot-queued" title="等待槽位的探针">排队</div>`);
  }
  if (pool.waiting > 6) {
    slots.push(`<div class="slot slot-queued">+${pool.waiting - 6}</div>`);
  }
  $("poolSlots").innerHTML = slots.join("");
}

/* --------------------------------------------------------------- group card */

const PHASE_TEXT = {
  idle: "空闲",
  sidecar_starting: "边车启动中",
  waiting_probe: "等待当前代次探针通过",
  init_running: "普通 init 执行中",
  main_starting: "init 完成，启动主进程",
  main_running: "主进程运行中",
  error: "异常",
};

function verdictText(v) {
  return {
    accepted: ['放行', "verdict-accepted"],
    failed: ['未通过', "verdict-failed"],
    stale: ['迟到丢弃', "verdict-stale"],
    null: ['在途/排队', "verdict-pending"],
    undefined: ['在途/排队', "verdict-pending"],
  }[v] || ['在途/排队', "verdict-pending"];
}

function renderSteps(g) {
  const byKey = new Map((g.order || []).map((o) => [o.key, o]));
  const initRunning = g.init.status === "running";
  const initDone = g.init.status === "succeeded";
  const mainRunning = g.main.status === "running";

  const defs = [
    { key: "sidecar", label: "常驻 init 边车实例启动", state: g.sidecar ? "done" : "todo" },
    {
      key: "gate",
      label: `当前代次启动探针通过（闸门）`,
      state: g.gate.open ? "done" : (g.started ? "active" : "todo"),
    },
    {
      key: "init",
      label: `普通 init 启动（第 ${g.init.run_count || 1} 次）`,
      state: initDone ? "done" : initRunning ? "active" : "todo",
    },
    {
      key: "init_done",
      label: "普通 init 成功退出",
      state: initDone ? "done" : "todo",
    },
    {
      key: "main",
      label: "主进程启动并常驻",
      state: mainRunning ? "done" : (initDone ? "active" : "todo"),
    },
  ];

  return `<ol class="steps">${defs.map((d, idx) => {
    const ord = byKey.get(d.key);
    const cls = d.state === "done" ? "done" : d.state === "active" ? "active" : "";
    const node = d.state === "done" ? "✓" : d.state === "active" ? "●" : idx + 1;
    const at = ord && ord.at != null ? `<span class="step-at">+${Number(ord.at).toFixed(2)}s</span>` : "";
    const detail = ord ? esc(ord.detail) : (d.key === "gate" && g.sidecar
      ? `gen${g.sidecar.generation} / ${esc(g.sidecar.instance_id)}` : "等待中");
    return `
      <li class="step ${cls}">
        <span class="step-node">${node}</span>
        <span class="step-body">
          <span class="step-label">${esc(d.label)}</span>
          <span class="step-meta" style="display:block">${detail}</span>
        </span>
        ${at}
      </li>`;
  }).join("")}</ol>`;
}

function renderProbeTable(g) {
  const probes = (g.probes || []).slice().reverse().slice(0, 12);
  if (!probes.length) {
    return `<div class="probe-empty">尚无探针记录 —— 开始演练后这里显示每次探针的代次、排队/耗时与判定。</div>`;
  }
  const rows = probes.map((p) => {
    const [vText, vCls] = verdictText(p.verdict);
    const status = p.http_status === null || p.http_status === undefined
      ? (p.error ? "ERR" : "…")
      : p.http_status;
    const queue = p.queue_ms === null || p.queue_ms === undefined ? "—" : `${p.queue_ms}ms`;
    const run = p.run_ms === null || p.run_ms === undefined ? "—" : `${p.run_ms}ms`;
    const obs = p.observed_instance && p.observed_instance !== p.instance_id
      ? ` ⚠观测${esc(p.observed_instance.slice(0, 4))}` : "";
    return `<tr>
      <td>#${p.seq}</td>
      <td>gen${p.epoch}</td>
      <td class="num">${queue}</td>
      <td class="num">${run}</td>
      <td class="num">${status}${obs}</td>
      <td><span class="verdict ${vCls}">${vText}</span></td>
    </tr>`;
  }).join("");
  return `<div class="probe-wrap">
    <table class="probe-table">
      <thead><tr><th>探针</th><th>代次</th><th class="num">排队</th><th class="num">在途</th><th class="num">HTTP</th><th>判定</th></tr></thead>
      <tbody>${rows}</tbody>
    </table>
  </div>`;
}

function renderLogBlock(title, logs, empty) {
  const text = (logs || []).length ? esc(logs.join("\n")) : empty;
  return `<div class="log-block"><h4><span>${title}</span></h4><pre>${text}</pre></div>`;
}

function renderGroupCard(g) {
  const wait = g.init.wait_to_start_seconds;
  const st = g.stats;
  const restartLabel = g.restart_in_progress ? "重启中…" : `重启 ${g.id} 边车`;
  const restartDisabled = !g.started || g.restart_in_progress;
  const sidecarInfo = g.sidecar
    ? `gen${g.sidecar.generation} · ${esc(g.sidecar.instance_id)} · pid ${g.sidecar.pid} · :${g.sidecar.port} · 已重启 ${g.restart_count} 次`
    : "边车尚未启动";
  const initInfo = g.init.pid ? `init pid ${g.init.pid}（历史 ${g.init.pid_history.length} 个）` : "init 未启动";
  const mainInfo = g.main.pid ? `main pid ${g.main.pid}${g.main.status === "exited" ? "（已退出）" : " 运行中"}` : "主进程未启动";

  return `
  <article class="group-card g-${g.id}" data-group="${g.id}">
    <div class="group-head">
      <h3>Pod 组 ${g.id} <span class="phase-pill p-${g.phase}">${PHASE_TEXT[g.phase] || g.phase}</span></h3>
      <span class="group-elapsed">组内计时 +${g.elapsed_seconds ?? "0.0"}s</span>
    </div>

    ${renderSteps(g)}

    <div class="metrics">
      <div class="metric highlight">
        <label>⏱ 本组等到普通 init 启动的时间</label>
        <div class="value">${fmtSec(wait)}</div>
        <div class="sub">init 启动点 = 组开始后 ${g.init.started_at_rel != null ? fmtSec(g.init.started_at_rel) : "—"}</div>
      </div>
      <div class="metric">
        <label>探针次数（派发 / 通过 / 失败 / 迟到丢弃 / 在途）</label>
        <div class="probe-counts">
          <span class="chip">派 <b>${st.dispatched}</b></span>
          <span class="chip chip-ok">过 <b>${st.success}</b></span>
          <span class="chip chip-fail">败 <b>${st.failed}</b></span>
          <span class="chip chip-stale">迟到丢 <b>${st.stale}</b></span>
          <span class="chip chip-live">在途 <b>${st.in_flight}</b></span>
        </div>
        <div class="sub" style="margin-top:6px">${esc(sidecarInfo)}</div>
      </div>
    </div>

    ${renderProbeTable(g)}

    <div class="logs">
      ${renderLogBlock(`边车子进程输出（最近 40 行）`, g.sidecar ? g.sidecar.logs : [], "边车启动后此处显示真实 stdout，包括慢探针请求与优雅排空日志。")}
      ${renderLogBlock(`主进程输出（最近 15 行心跳）`, g.main.logs, "主进程启动后此处显示真实心跳；边车重启后 PID 与心跳持续。")}
    </div>

    <div class="card-actions">
      <button class="btn btn-restart" data-restart="${g.id}" ${restartDisabled ? "disabled" : ""}>🔄 ${restartLabel}</button>
      <span class="spacer"></span>
      <span class="pid-line">${esc(initInfo)} ｜ ${esc(mainInfo)}</span>
    </div>
  </article>`;
}

function renderGroups(state) {
  $("groups").innerHTML = state.groups.map(renderGroupCard).join("");
}

function renderGlobalBadge(state) {
  const groups = state.groups;
  const badge = $("globalBadge");
  let cls = "badge-idle";
  let text = "引擎就绪 · 未开始";
  if (groups.some((g) => g.phase === "error")) { cls = "badge-error"; text = "演练出现异常"; }
  else if (groups.some((g) => g.restart_in_progress)) { cls = "badge-restart"; text = "边车重启 / 旧探针返回中"; }
  else if (groups.every((g) => g.started && g.main.status === "running")) { cls = "badge-running"; text = "两组主进程均运行中 · 放行链路已验证"; }
  else if (groups.some((g) => g.started)) { cls = "badge-waiting"; text = "演练进行中（探针/init 时序推进）"; }
  badge.className = `badge ${cls}`;
  badge.textContent = text;
}

/* ---------------------------------------------------------------- timeline */

function appendEvents(events) {
  const tl = $("timeline");
  const frag = document.createDocumentFragment();
  for (const e of events) {
    const row = document.createElement("div");
    row.className = `tl-event level-${e.level} ev-${e.type.replace(/\./g, "-")}`;
    const groupCls = e.group ? `tl-group-g-${e.group}` : "tl-group-g-SYS";
    const groupText = e.group ? `组 ${e.group}` : "系统";
    row.innerHTML = `
      <span class="tl-time" title="引擎启动后秒数 / 墙钟 ${esc(e.wall)}">+${Number(e.t).toFixed(2)}s</span>
      <span class="tl-group ${groupCls}">${groupText}</span>
      <span class="tl-msg">${esc(e.message)}</span>`;
    frag.appendChild(row);
  }
  tl.appendChild(frag);
  while (tl.childNodes.length > 600) tl.removeChild(tl.firstChild);
  if ($("chkAutoscroll").checked) tl.scrollTop = tl.scrollHeight;
}

/* -------------------------------------------------------------------- poll */

async function poll() {
  if (polling) return;
  polling = true;
  try {
    const state = await api(`/api/state?since=${lastEventId}`);
    if (!booted) {
      fillConfigForm(state.config);
      booted = true;
    }
    renderPool(state.pool);
    renderGroups(state);
    renderGlobalBadge(state);
    appendEvents(state.events || []);
    if (state.last_event_id > lastEventId) lastEventId = state.last_event_id;
    $("clockLine").textContent = `服务器时序基准 +${state.server_mono.toFixed(1)}s · 本地 ${new Date().toLocaleTimeString("zh-CN", { hour12: false })}`;
    $("pollInfo").textContent = `轮询正常 · 事件游标 #${lastEventId} · ${new Date().toLocaleTimeString("zh-CN", { hour12: false })}`;
  } catch (err) {
    $("pollInfo").textContent = `轮询失败: ${err.message}`;
  } finally {
    polling = false;
  }
}

/* ------------------------------------------------------------------ events */

$("btnApplyConfig").addEventListener("click", () => applyConfig());

$("btnPresetNormal").addEventListener("click", async () => {
  fillConfigForm(DEFAULT_CONFIG);
  await applyConfig(false);
  toast("已填入标准参数并应用：cap=2、探针 0.4s、就绪 0.6s、init 0.7s");
});

$("btnPresetLate").addEventListener("click", async () => {
  fillConfigForm(LATE_PRESET);
  await applyConfig(false);
  toast("已填入迟到探针参数并应用：共享上限 1、探针慢响应 3.2s —— 开始后请在 ~1s 重启 A");
});

$("btnStart").addEventListener("click", async () => {
  try {
    const cfg = readConfigForm();
    await api("/api/config", { method: "POST", body: JSON.stringify(cfg) });
    await api("/api/start", { method: "POST" });
    toast("两组演练已启动，观察边车探针闸门与 init 顺序");
    poll();
  } catch (err) {
    toast(err.message, "err");
  }
});

$("btnReset").addEventListener("click", async () => {
  try {
    await api("/api/reset", { method: "POST" });
    toast("已重置：所有子进程回收，组状态与探针记录清空（事件历史保留）");
    poll();
  } catch (err) {
    toast(err.message, "err");
  }
});

$("btnScenario").addEventListener("click", async () => {
  try {
    await api("/api/scenario/late-probe", {
      method: "POST",
      body: JSON.stringify({ restart_delay: 1.6 }),
    });
    toast("🎬 自动编排已启动：cap=1、A 首次慢探针在途时，1.6s 后自动重启 A 边车");
    poll();
  } catch (err) {
    toast(err.message, "err");
  }
});

$("btnClearView").addEventListener("click", () => {
  $("timeline").innerHTML = "";
});

$("groups").addEventListener("click", async (ev) => {
  const btn = ev.target.closest("button[data-restart]");
  if (!btn || btn.disabled) return;
  const gid = btn.dataset.restart;
  btn.disabled = true;
  btn.textContent = "重启中…";
  try {
    const data = await api(`/api/groups/${gid}/restart-sidecar`, { method: "POST" });
    toast(`组 ${gid} 边车重启已发起：gen${data.restart.old_generation} → gen${data.restart.new_generation}；旧探针迟到结果将被丢弃`);
    setTimeout(poll, 250);
    poll();
  } catch (err) {
    toast(`重启失败: ${err.message}`, "err");
    poll();
  }
});

/* ------------------------------------------------------------------- start */
poll();
setInterval(poll, POLL_MS);
setInterval(() => {
  const badge = $("globalBadge");
  if (badge.classList.contains("badge-running")) {
    badge.style.opacity = badge.style.opacity === "0.75" ? "1" : "0.75";
  } else {
    badge.style.opacity = "1";
  }
}, 600);
