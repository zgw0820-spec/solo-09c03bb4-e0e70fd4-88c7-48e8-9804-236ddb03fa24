/* 维修值班台双分机试拨页：轮询会话快照与分机信令，渲染时间线/信令面板。 */
"use strict";

const $ = (sel) => document.querySelector(sel);
const $$ = (sel) => Array.from(document.querySelectorAll(sel));

const EXT_LABEL = { ext1: "分机一 1001", ext2: "分机二 1002" };

const PRESETS = {
  backup: {
    second_dial_delay: 2.5, total_timeout: 10,
    ext1: { mode: "ring", delay: 0.0, reject_code: 486, late_delay: 0.8 },
    ext2: { mode: "auto", delay: 0.4, reject_code: 486, late_delay: 0.8 },
  },
  rejectA: {
    second_dial_delay: 3.0, total_timeout: 10,
    ext1: { mode: "reject", delay: 0.3, reject_code: 486, late_delay: 0.8 },
    ext2: { mode: "delay_answer", delay: 1.0, reject_code: 486, late_delay: 0.8 },
  },
  rejectB: {
    second_dial_delay: 1.5, total_timeout: 10,
    ext1: { mode: "delay_answer", delay: 3.0, reject_code: 486, late_delay: 0.8 },
    ext2: { mode: "reject", delay: 0.3, reject_code: 486, late_delay: 0.8 },
  },
  bothReject: {
    second_dial_delay: 2.0, total_timeout: 8,
    ext1: { mode: "reject", delay: 0.3, reject_code: 486, late_delay: 0.8 },
    ext2: { mode: "reject", delay: 0.3, reject_code: 603, late_delay: 0.8 },
  },
  timeout: {
    second_dial_delay: 1.5, total_timeout: 4.0,
    ext1: { mode: "ring", delay: 0.0, reject_code: 486, late_delay: 0.8 },
    ext2: { mode: "ring", delay: 0.0, reject_code: 486, late_delay: 0.8 },
  },
  lateCancel: {
    second_dial_delay: 1.5, total_timeout: 10,
    ext1: { mode: "delay_answer", delay: 3.0, reject_code: 486, late_delay: 0.8 },
    ext2: { mode: "answer_after_cancel", delay: 0.6, reject_code: 486, late_delay: 0.6 },
  },
  race: {
    second_dial_delay: 1.0, total_timeout: 8,
    ext1: { mode: "race_answer", delay: 2.0, reject_code: 486, late_delay: 0.8 },
    ext2: { mode: "race_answer", delay: 1.0, reject_code: 486, late_delay: 0.8 },
  },
  lateDeadline: {
    second_dial_delay: 1.0, total_timeout: 3.0,
    ext1: { mode: "answer_after_cancel", delay: 0.5, reject_code: 486, late_delay: 0.5 },
    ext2: { mode: "ring", delay: 0.0, reject_code: 486, late_delay: 0.8 },
  },
};

let currentId = null;
let lastTimelineSeq = 0;
let activeTab = "web";
let sigData = { web: [], ext1: [], ext2: [] };
let sigSignature = "";
let sigStick = true;
let timelineStick = true;
let burstId = null;
let webLogOwner = "dial";   // 本端 SIP 栈标签页当前展示哪类会话：dial / burst

const timelineEl = $("#timeline");
const sigView = $("#sigView");

/* ---------------- 工具 ---------------- */
function esc(s) {
  return String(s == null ? "" : s)
    .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
}

function toast(msg, kind = "error") {
  const el = document.createElement("div");
  el.className = `toast ${kind}`;
  el.textContent = msg;
  document.body.appendChild(el);
  requestAnimationFrame(() => el.classList.add("show"));
  setTimeout(() => { el.classList.remove("show"); setTimeout(() => el.remove(), 300); }, 4200);
}

function highlightSip(text) {
  const safe = esc(text);
  const idx = safe.indexOf("\r\n");
  const nl = idx >= 0 ? idx : safe.indexOf("\n");
  if (nl < 0) return `<span class="sig-start">${safe}</span>`;
  return `<span class="sig-start">${safe.slice(0, nl)}</span>${safe.slice(nl)}`;
}

/* ---------------- 表单 ---------------- */
function extPayload(block) {
  const mode = block.querySelector('[data-field="mode"]').value;
  const delay = parseFloat(block.querySelector('[data-field="delay"]').value) || 0;
  const reject_code = parseInt(block.querySelector('[data-field="reject_code"]').value, 10) || 486;
  return { mode, delay, reject_code, late_delay: delay };
}

function buildPayload() {
  return {
    second_dial_delay: parseFloat($("#secondDelay").value) || 0,
    total_timeout: parseFloat($("#totalTimeout").value) || 12,
    ext1: extPayload(document.querySelector('.ext-config[data-ext="ext1"]')),
    ext2: extPayload(document.querySelector('.ext-config[data-ext="ext2"]')),
  };
}

function applyPresetToForm(name) {
  const p = PRESETS[name];
  if (!p) return;
  $("#secondDelay").value = p.second_dial_delay;
  $("#totalTimeout").value = p.total_timeout;
  for (const [key, cfg] of [["ext1", p.ext1], ["ext2", p.ext2]]) {
    const block = document.querySelector(`.ext-config[data-ext="${key}"]`);
    block.querySelector('[data-field="mode"]').value = cfg.mode;
    block.querySelector('[data-field="delay"]').value = cfg.delay;
    block.querySelector('[data-field="reject_code"]').value = cfg.reject_code;
  }
}

/* ---------------- 拨号 / 挂断 ---------------- */
async function startDial(payload) {
  const dialBtn = $("#dialBtn");
  dialBtn.disabled = true;
  try {
    const r = await fetch("/api/dial", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    if (!r.ok) {
      let detail = `HTTP ${r.status}`;
      try { const e = await r.json(); detail = e.detail || detail; } catch (_) { /* ignore */ }
      throw new Error(detail);
    }
    const data = await r.json();
    currentId = data.session_id;
    webLogOwner = "dial";
    lastTimelineSeq = 0;
    timelineEl.innerHTML = "";
    sigData.web = [];
    sigSignature = "";
    setBanner("running", "试拨进行中…", `会话 ${currentId}`);
    $("#sessionId").textContent = currentId;
    $("#hangupBtn").disabled = false;
    switchTab("web");
    await pollSession();
  } catch (err) {
    toast(`发起试拨失败：${err.message}`);
  } finally {
    dialBtn.disabled = false;
  }
}

async function hangup() {
  if (!currentId) return;
  $("#hangupBtn").disabled = true;
  try {
    await fetch(`/api/sessions/${currentId}/hangup`, { method: "POST" });
    await pollSession();
  } catch (err) {
    toast(`挂断失败：${err.message}`);
  } finally {
    $("#hangupBtn").disabled = false;
  }
}

/* ---------------- 会话渲染 ---------------- */
const OUTCOME_TEXT = {
  connected_ext1: "接通：一号分机 1001（首个接听应答）",
  connected_ext2: "接通：二号分机 1002（首个接听应答）",
  no_answer_both_rejected: "未接通：两路分机均拒接",
  no_answer_timeout: "未接通：总时限内无人接听",
  hung_up: "通话已由值班台挂断",
};

function setBanner(cls, text, outcome) {
  const banner = $("#statusBanner");
  banner.className = `status-banner ${cls}`;
  $("#statusText").textContent = text;
  $("#outcomeText").textContent = outcome || "";
}

function renderSession(s) {
  $("#elapsed").textContent = `${s.elapsed.toFixed(1)}s`;
  $("#sessionId").textContent = s.id;

  // 横幅
  if (s.status === "connected") {
    const winnerName = s.winner === "A" ? "一号分机 1001" : "二号分机 1002";
    setBanner("connected", `✅ 已接通 ${winnerName}`, OUTCOME_TEXT[s.outcome] || "");
    $("#hangupBtn").disabled = false;
  } else if (s.status === "failed") {
    setBanner("failed", "⛔ 未接通", OUTCOME_TEXT[s.outcome] || "");
    $("#hangupBtn").disabled = true;
  } else if (s.status === "ended") {
    setBanner("ended", "📴 已结束", OUTCOME_TEXT[s.outcome] || "");
    $("#hangupBtn").disabled = true;
  } else {
    setBanner("running", "📞 试拨进行中…",
      `补拨时点 ${s.params.second_dial_delay}s · 总时限 ${s.params.total_timeout}s`);
    $("#hangupBtn").disabled = false;
  }

  // 路状态 chips
  for (const slot of ["A", "B"]) {
    const leg = s.legs[slot];
    const chip = $(`#chip-${slot}`);
    chip.className = `leg-chip s-${leg.state}`;
    chip.querySelector(".leg-state").textContent =
      leg.state_label + (leg.status ? ` ${leg.status}` : "");
  }

  // 时间线增量追加
  const stick = timelineStick;
  for (const ev of s.timeline) {
    if (ev.seq <= lastTimelineSeq) continue;
    lastTimelineSeq = ev.seq;
    const li = document.createElement("li");
    li.className = `tl-item level-${ev.level} kind-${ev.kind}`;
    const slotCell = ev.slot
      ? `<span class="tl-slot ${ev.slot}">${ev.slot}路</span>`
      : `<span class="tl-slot"></span>`;
    li.innerHTML =
      `<span class="tl-t">+${Number(ev.t).toFixed(2)}s</span>${slotCell}` +
      `<span class="tl-text">${esc(ev.text)}</span>`;
    timelineEl.appendChild(li);
  }
  if (stick) timelineEl.scrollTop = timelineEl.scrollHeight;

  // 本端 SIP 日志（若当前由并发会话占用展示，则跳过）
  if (webLogOwner === "dial") {
    sigData.web = s.sip_log || [];
    $("#count-web").textContent = sigData.web.length;
    renderSigIfChanged();
  }
}

async function pollSession() {
  if (!currentId) return;
  try {
    const r = await fetch(`/api/sessions/${currentId}`);
    if (r.ok) renderSession(await r.json());
  } catch (_) { /* 轮询容错 */ }
}

/* ---------------- 分机信令 ---------------- */
async function pollExtension(key) {
  try {
    const r = await fetch(`/api/extensions/${key}/signaling?limit=400`);
    if (!r.ok) return;
    const data = await r.json();
    sigData[key] = data.events || [];
    $(`#count-${key}`).textContent = sigData[key].length;
    renderSigIfChanged();
  } catch (_) { /* 轮询容错 */ }
}

function sigSignatureForTab() {
  const entries = sigData[activeTab] || [];
  const last = entries[entries.length - 1];
  return `${activeTab}|${entries.length}|${last ? (last.id ?? last.t) + ":" + (last.text || "").length : 0}`;
}

function renderSigIfChanged() {
  const sig = sigSignatureForTab();
  if (sig === sigSignature) return;
  sigSignature = sig;
  renderSig();
}

function renderSig() {
  const entries = sigData[activeTab] || [];
  if (!entries.length) {
    sigView.innerHTML = `<div class="sig-empty">暂无信令报文。<br/>发起试拨后，这里会实时显示${activeTab === "web" ? "本端 SIP 栈收发" : EXT_LABEL[activeTab] + "实收/实发"}的完整报文。</div>`;
    return;
  }
  const stick = sigStick;
  const shown = entries.slice(-80);
  sigView.innerHTML = shown.map((e) => {
    const time = activeTab === "web" ? `+${Number(e.t).toFixed(2)}s` : esc(e.time || "");
    const note = e.note ? `<span class="sig-note">${esc(e.note)}</span>` : "";
    return `<div class="sig-msg dir-${e.dir}">` +
      `<div class="sig-head">` +
      `<span class="dir-tag">${e.dir === "send" ? "发送 →" : "← 接收"}</span>` +
      `<span class="sig-time">${time}</span>` +
      `<span class="sig-peer">${esc(e.peer || "")}</span>${note}` +
      `</div><pre class="sig-raw">${highlightSip(e.text || "")}</pre></div>`;
  }).join("");
  if (stick) sigView.scrollTop = sigView.scrollHeight;
}

function switchTab(tab) {
  activeTab = tab;
  sigSignature = "";
  $$(".sig-tab").forEach((b) => b.classList.toggle("active", b.dataset.tab === tab));
  renderSig();
}

/* ---------------- 并发试拨（共享调度演示） ---------------- */
const BURST_PRESETS = {
  delayPartial: {
    count: 8, cancel_count: 3, cancel_delay: 1.0,
    behavior: { mode: "delay_answer", delay: 2.5, reject_code: 486, late_delay: 0.8 },
  },
  cancelAnswer: {
    count: 6, cancel_count: 6, cancel_delay: 0.8,
    behavior: { mode: "answer_after_cancel", delay: 0.5, reject_code: 486, late_delay: 1.2 },
  },
  full20: {
    count: 20, cancel_count: 0, cancel_delay: 1.0,
    behavior: { mode: "auto", delay: 1.5, reject_code: 486, late_delay: 0.8 },
  },
  rejectBurst: {
    count: 6, cancel_count: 2, cancel_delay: 0.8,
    behavior: { mode: "reject", delay: 1.5, reject_code: 486, late_delay: 0.8 },
  },
};

function burstPayload() {
  const delay = parseFloat($("#burstDelay").value) || 0;
  return {
    count: parseInt($("#burstCount").value, 10) || 2,
    cancel_count: parseInt($("#burstCancelCount").value, 10) || 0,
    cancel_delay: parseFloat($("#burstCancelDelay").value) || 0,
    behavior: {
      mode: $("#burstMode").value,
      delay,
      reject_code: parseInt($("#burstRejectCode").value, 10) || 486,
      late_delay: delay,
    },
  };
}

function applyBurstPreset(name) {
  const p = BURST_PRESETS[name];
  if (!p) return;
  $("#burstCount").value = p.count;
  $("#burstCancelCount").value = p.cancel_count;
  $("#burstCancelDelay").value = p.cancel_delay;
  $("#burstMode").value = p.behavior.mode;
  $("#burstDelay").value = p.behavior.delay;
  $("#burstRejectCode").value = p.behavior.reject_code;
}

async function startBurst(payload) {
  const btn = $("#burstBtn");
  btn.disabled = true;
  try {
    const r = await fetch("/api/bursts", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    if (!r.ok) {
      let detail = `HTTP ${r.status}`;
      try { const e = await r.json(); detail = e.detail || detail; } catch (_) { /* ignore */ }
      throw new Error(detail);
    }
    const data = await r.json();
    burstId = data.session_id;
    webLogOwner = "burst";
    $("#burstPanel").hidden = false;
    $("#burstLegs").innerHTML = "";
    switchTab("web");
    await pollBurst();
  } catch (err) {
    toast(`发起并发试拨失败：${err.message}`);
  } finally {
    btn.disabled = false;
  }
}

async function pollBurst() {
  if (!burstId) return;
  try {
    const r = await fetch(`/api/bursts/${burstId}`);
    if (r.ok) renderBurst(await r.json());
  } catch (_) { /* 轮询容错 */ }
}

function fmtRel(t) {
  return t == null ? "—" : `+${Number(t).toFixed(3)}s`;
}

function renderBurst(s) {
  const p = s.params;
  const sched = s.scheduler || {};
  $("#burstStatus").textContent =
    `${s.status === "done" ? "✅ 已结束" : "📞 进行中"} · ${p.mode_label} · ` +
    `${p.count} 路并发 · ${p.cancel_count} 路提前撤销 · 会话 ${s.id}`;

  // 调度指标：等待线程峰值是本次演示的核心证据
  $("#mWaitPeak").textContent = sched.waiting_threads_peak ?? "—";
  $("#mWaitNow").textContent = sched.waiting_threads_now ?? "—";
  $("#mTimerPeak").textContent = sched.timers_peak ?? "—";
  $("#mTimerNow").textContent = sched.timers_pending ?? "—";
  $("#mTasks").textContent = sched.tasks_executed ?? "—";
  const hero = document.querySelector(".metric.hero .metric-value");
  if (hero && sched.waiting_threads_peak != null) {
    hero.classList.toggle("ok", sched.waiting_threads_peak <= 1);
    hero.classList.toggle("bad", sched.waiting_threads_peak > 1);
  }

  const sum = s.summary || {};
  $("#burstSummary").textContent =
    `终态 ${sum.final ?? 0}/${sum.total ?? 0} 路 · 接听(200) ${sum.answered ?? 0} · ` +
    `撤销(487) ${sum.canceled ?? 0} · 拒接 ${sum.rejected ?? 0}` +
    (s.ext_error ? ` · ⚠ 分机指标读取失败：${s.ext_error}` : "");

  const rows = (s.legs || []).map((leg) => {
    const plan = leg.will_cancel ? `撤销@${p.cancel_delay}s` : "不撤销";
    const finalCode = leg.final_code ?? "…";
    const extSent = leg.ext_final_sent_clock
      ? `<span class="mono">${leg.ext_final_sent_clock}</span> <span class="dim">(${fmtRel(leg.ext_final_sent_t)})</span>`
      : "—";
    return `<tr class="st-${leg.state}">` +
      `<td>${leg.i}</td>` +
      `<td class="mono">${esc(leg.call_id_short)}</td>` +
      `<td>${plan}</td>` +
      `<td>${esc(leg.state_label)}</td>` +
      `<td class="mono">${finalCode}</td>` +
      `<td>${extSent}</td>` +
      `<td class="mono">${fmtRel(leg.final_t)}</td>` +
      `<td class="mono">${fmtRel(leg.cancel_t)}</td>` +
      `</tr>`;
  }).join("");
  $("#burstLegs").innerHTML = rows;

  // 本端 SIP 栈标签页跟随并发会话
  if (webLogOwner === "burst") {
    sigData.web = s.sip_log || [];
    $("#count-web").textContent = sigData.web.length;
    renderSigIfChanged();
  }
}

$("#burstBtn").addEventListener("click", () => startBurst(burstPayload()));
$$("[data-burst-preset]").forEach((b) => b.addEventListener("click", () => {
  applyBurstPreset(b.dataset.burstPreset);
  startBurst(burstPayload());
}));

/* ---------------- 初始化 ---------------- */
async function loadState() {
  try {
    const r = await fetch("/api/state");
    const st = await r.json();
    $("#sipListen").textContent = `SIP/UDP ${st.sip_listen}`;
    for (const ext of st.extensions) {
      const el = $(`#target-${ext.key}`);
      if (el) el.textContent = `${ext.number} @ ${ext.sip_target}`;
    }
  } catch (_) {
    $("#sipListen").textContent = "SIP 状态未知";
  }
}

async function healthCheck() {
  try {
    const r = await fetch("/api/healthz");
    const ok = r.ok;
    const el = $("#webHealth");
    el.textContent = ok ? "Web 在线" : "Web 异常";
    el.classList.toggle("ok", ok);
  } catch (_) {
    const el = $("#webHealth");
    el.textContent = "Web 离线";
    el.classList.remove("ok");
  }
}

$("#dialBtn").addEventListener("click", () => startDial(buildPayload()));
$("#hangupBtn").addEventListener("click", hangup);
$$(".sig-tab").forEach((b) => b.addEventListener("click", () => switchTab(b.dataset.tab)));
$$("[data-preset]").forEach((b) => b.addEventListener("click", () => {
  applyPresetToForm(b.dataset.preset);
  startDial(buildPayload());
}));
sigView.addEventListener("scroll", () => {
  sigStick = sigView.scrollTop + sigView.clientHeight >= sigView.scrollHeight - 80;
});
timelineEl.addEventListener("scroll", () => {
  timelineStick = timelineEl.scrollTop + timelineEl.clientHeight >= timelineEl.scrollHeight - 40;
});

loadState();
healthCheck();
setInterval(pollSession, 700);
setInterval(pollBurst, 700);
setInterval(() => { pollExtension("ext1"); pollExtension("ext2"); }, 1200);
pollExtension("ext1");
pollExtension("ext2");
