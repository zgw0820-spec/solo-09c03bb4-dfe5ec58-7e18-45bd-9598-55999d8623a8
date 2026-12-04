/* QPACK drill page — vanilla JS, no build step.
 * All QPACK work happens server-side via pylsqpack; this file only drives
 * the session API and renders snapshots.
 */
"use strict";

const $ = (sel) => document.querySelector(sel);
const $$ = (sel) => Array.from(document.querySelectorAll(sel));

let state = null;
let busy = false;
let guidedStop = false;
let selectedCap = 2;
let compareScript = "encoder_hold";
let logClearedAfter = 0;
let compareData = null;

const PHASE_TEXT = {
  pending: "待发送",
  wait_cap: "编码端等名额",
  sent: "已发送",
  blocked: "接收端阻塞",
  decoded: "已解码 ✓",
  failed: "失败",
};
const LEVEL_TEXT = {
  info: "连接", enc: "编码流", decoder: "接收端", stream: "响应流",
  gate: "闸门", cap: "流控", feedback: "反馈", ack: "确认", block: "阻塞",
  ok: "完成", error: "错误", verify: "核对",
};

function esc(s) {
  return String(s ?? "").replace(/[&<>"']/g, (c) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[c]));
}

async function api(path, options = {}) {
  const resp = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  if (!resp.ok) {
    let detail = resp.statusText;
    try { const body = await resp.json(); detail = body.detail || detail; } catch (_) {}
    throw new Error(detail);
  }
  return resp.json();
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/* ------------------------------------------------------------------ samples */
async function loadSamples() {
  try {
    const data = await api("/api/samples");
    $("#batchTotals").innerHTML =
      `原始字段 <b>${data.totals.raw_field_bytes}B</b> · 模拟 HTTP/1.x 线格式 <b>${data.totals.raw_http1_wire_bytes}B</b>`;
    $("#sampleStrip").innerHTML = data.samples.map((s) => `
      <div class="sample-chip ${s.kind}">
        <div class="sc-top">
          <span class="sc-id">${esc(s.id)}</span>
          <span class="sc-sid">stream ${s.stream_id}</span>
        </div>
        <div class="sc-title">${esc(s.title)}</div>
        <div class="sc-meta">原始 ${s.raw_field_bytes}B（H1 线 ${s.http1_wire_bytes}B）· ${s.headers.length} 个头</div>
        <div class="sc-blurb">${esc(s.blurb)}</div>
      </div>`).join("");
    const health = await api("/api/health");
    $("#healthBadges").innerHTML =
      `<span class="badge badge-ok">pylsqpack ${esc(health.pylsqpack_version)}</span>
       <span class="badge badge-muted">FastAPI · 本地演练</span>
       <span class="badge badge-muted">RFC 9204 QPACK</span>`;
  } catch (e) {
    $("#batchTotals").textContent = "样例加载失败：" + e.message;
  }
}

/* ----------------------------------------------------------------- session */
async function createSession(cap, holdEnc, holdFb) {
  state = await api("/api/sessions", {
    method: "POST",
    body: JSON.stringify({ cap, hold_encoder: holdEnc, hold_feedback: holdFb }),
  });
  logClearedAfter = 0;
  render();
  return state;
}

async function doStep() {
  if (busy || !state) return;
  busy = true; setButtonsBusy(true);
  try {
    state = await api(`/api/sessions/${state.id}/step`, { method: "POST" });
    render();
  } catch (e) { showError(e); }
  finally { busy = false; setButtonsBusy(false); }
}

async function doRun() {
  if (busy || !state) return;
  busy = true; setButtonsBusy(true);
  try {
    state = await api(`/api/sessions/${state.id}/run`, { method: "POST" });
    render();
  } catch (e) { showError(e); }
  finally { busy = false; setButtonsBusy(false); }
}

async function toggleGate(channel) {
  if (busy || !state) return;
  const current = channel === "encoder" ? state.gates.encoder.held : state.gates.feedback.held;
  busy = true; setButtonsBusy(true);
  try {
    state = await api(`/api/sessions/${state.id}/gate`, {
      method: "POST",
      body: JSON.stringify({ channel, held: !current }),
    });
    render();
  } catch (e) { showError(e); }
  finally { busy = false; setButtonsBusy(false); }
}

async function guidedDemo() {
  if (busy) return;
  busy = true; guidedStop = false; setButtonsBusy(true);
  try {
    const holdEnc = $("#initHoldEnc").checked;
    const holdFb = $("#initHoldFb").checked;
    await createSession(selectedCap, holdEnc, holdFb);
    await sleep(450);

    // Phase A: advance until the scheduler has no more progress under current gates.
    for (let i = 0; i < 40 && !guidedStop; i++) {
      state = await api(`/api/sessions/${state.id}/step`, { method: "POST" });
      render();
      await sleep(620);
      if (state.status === "settled" || state.status === "done") break;
    }

    // Phase B: release whichever lane the script started detained.
    if (!guidedStop && state.status !== "done") {
      const encHeld = state.gates.encoder.held;
      const fbHeld = state.gates.feedback.held;
      if (encHeld) {
        setNarration("🔓 放行<b>编码流</b>：扣住的表更新指令按序送达接收端，pylsqpack 解除 D2/D3… 的 StreamBlocked，续解并回送 ACK。");
        await sleep(1100);
        state = await api(`/api/sessions/${state.id}/gate`, {
          method: "POST", body: JSON.stringify({ channel: "encoder", held: false }),
        });
        render();
        await sleep(800);
      }
      if (fbHeld) {
        setNarration("🔓 放行<b>解码反馈流</b>：积压的 Section ACK 送达编码端，潜在阻塞计数下降，被上限挡住的流获得名额。");
        await sleep(1100);
        state = await api(`/api/sessions/${state.id}/gate`, {
          method: "POST", body: JSON.stringify({ channel: "feedback", held: false }),
        });
        render();
        await sleep(800);
      }
    }

    // Phase C: drain remaining scheduled streams.
    for (let i = 0; i < 40 && !guidedStop; i++) {
      state = await api(`/api/sessions/${state.id}/step`, { method: "POST" });
      render();
      await sleep(520);
      if (state.status === "done" || state.status === "settled") break;
    }
    if (state && state.status === "done") {
      setNarration("✅ 本轮完成：5 条响应全部由 pylsqpack 解出且响应头逐一核对一致。可换上限后点「开始新一轮」，或在下方对比表查看同批样例在 0–4 上限下的实测差异。");
    }
  } catch (e) {
    showError(e);
  } finally {
    busy = false; setButtonsBusy(false);
  }
}

function setButtonsBusy(b) {
  $("#btnStep").disabled = b || !state;
  $("#btnRun").disabled = b || !state;
  $("#btnNew").disabled = b;
  $("#btnGuided").disabled = b;
  $("#btnStop").disabled = !b;
  $("#gateEncBtn").disabled = b || !state;
  $("#gateFbBtn").disabled = b || !state;
  // 保存只读导出、在会话锁内完成，自动推进途中也允许保存。
  $("#btnSave").disabled = !state;
}

function showError(e) {
  setNarration("❌ 请求失败：" + esc(e.message));
  console.error(e);
}

function setNarration(html) { $("#narration").innerHTML = html; }

/* ----------------------------------------------------------------- render */
function render() {
  if (!state) return;
  renderMeta();
  renderGates();
  renderBudget();
  renderLanes();
  renderStreams();
  renderStats();
  renderLog();
  updateNarration();
  setButtonsBusy(busy);
}

function renderMeta() {
  $("#sessionMeta").textContent =
    `session ${state.id} · cap=${state.cap} · tick=${state.tick} · status=${state.status}` +
    (state.restored_from ? ` · 恢复自现场 ${state.restored_from}` : "");
}

function renderGates() {
  const enc = state.gates.encoder, fb = state.gates.feedback;
  const encState = $("#gateEncState"), fbState = $("#gateFbState");
  encState.textContent = enc.held ? "扣住中" : "放行中";
  encState.className = "gate-state " + (enc.held ? "held" : "open");
  fbState.textContent = fb.held ? "扣住中" : "放行中";
  fbState.className = "gate-state " + (fb.held ? "held" : "open");

  const encBtn = $("#gateEncBtn"), fbBtn = $("#gateFbBtn");
  encBtn.textContent = enc.held ? "▶ 放行编码流" : "⏸ 扣住编码流";
  encBtn.className = "gate-btn " + (enc.held ? "release" : "hold");
  fbBtn.textContent = fb.held ? "▶ 放行反馈" : "⏸ 扣住反馈";
  fbBtn.className = "gate-btn " + (fb.held ? "release" : "hold");

  $("#gateEncQueue").innerHTML = enc.queue_chunks
    ? `队列 ${enc.queue_chunks} 块 / ${enc.queue_bytes}B：` +
      state.chunks.filter((c) => c.channel === "encoder" && !c.delivered)
        .map((c) => `<span class="qchip enc">${c.seq}# ${esc(c.label)} · ${c.bytes}B</span>`).join("")
    : "队列空";
  $("#gateFbQueue").innerHTML = fb.queue_chunks
    ? `队列 ${fb.queue_chunks} 块 / ${fb.queue_bytes}B：` +
      state.chunks.filter((c) => c.channel === "feedback" && !c.delivered)
        .map((c) => `<span class="qchip fb">${c.seq}# ACK stream ${c.origin_sid} · ${c.bytes}B</span>`).join("")
    : "队列空";
}

function renderBudget() {
  const p = state.potential_blocked, cap = state.cap;
  const pct = cap > 0 ? Math.min(100, (p / cap) * 100) : (p > 0 ? 100 : 0);
  $("#budgetFill").style.width = pct + "%";
  $("#budgetText").innerHTML = cap === 0
    ? `cap=0：pylsqpack 编码端按设置不冒险引用动态表，块全部自包含（潜在计数恒为 0）`
    : `潜在阻塞 <b>${p}</b> / 上限 ${cap}　·　已收 ACK 流：[${state.acked_sids.join(", ")}]　·　历史峰值 ${state.max_potential}`;
}

function chunkChip(c, channel) {
  const pending = !c.delivered;
  const hexPreview = c.hex && c.hex.length <= 40 ? c.hex : (c.hex ? c.hex.slice(0, 40) + "…" : "");
  return `<span class="chunk-chip ${channel} ${pending ? "pending" : ""}" title="${esc(c.label)}">
    #${c.seq} ${esc(c.label)} · ${c.bytes}B${pending ? "（未下发）" : " ✓已下发"}
    <span class="chunk-hex">${esc(hexPreview)}</span>
  </span>`;
}

function renderLanes() {
  const encChunks = state.chunks.filter((c) => c.channel === "encoder");
  const fbChunks = state.chunks.filter((c) => c.channel === "feedback");
  $("#encLane").innerHTML = encChunks.length
    ? encChunks.map((c) => chunkChip(c, "enc")).join("")
    : `<span class="muted" style="font-size:12px">编码流尚无字节（会话初始化的容量通告也会出现在这里）</span>`;
  $("#fbLane").innerHTML = fbChunks.length
    ? fbChunks.map((c) => chunkChip(c, "fb")).join("")
    : `<span class="muted" style="font-size:12px">接收端尚未产生反馈（静态/字面量块不产生 ACK）</span>`;
}

function repDescription(rep) {
  switch (rep.kind) {
    case "indexed_static": return `静态索引 #${rep.index}${rep.label ? " → " + esc(rep.label) : ""}`;
    case "indexed_dynamic": return `动态相对索引 #${rep.relative_index}（base=${rep.base}${rep.absolute_hint != null ? "，绝对≈" + rep.absolute_hint : ""}）`;
    case "indexed_post_base": return `Post-Base 索引 #${rep.post_base_index}（绝对≈${rep.absolute_hint}）`;
    case "literal_name_ref_static": return `字面量+静态名引用 #${rep.name_index}${rep.name_label ? "（" + esc(rep.name_label) + "）" : ""}，值 ${rep.value.length}B${rep.value.huffman ? " Huffman" : ""}`;
    case "literal_name_ref_dynamic": return `字面量+动态名引用 相对#${rep.relative_name_index}，值 ${rep.value.length}B`;
    case "literal_name_ref_post_base": return `Post-Base 名引用 #${rep.post_base_name_index}，值 ${rep.value.length}B`;
    case "literal": return `全新字面量头：名 ${rep.name.length}B${rep.name.huffman ? " Huffman" : ""}，值 ${rep.value.length}B${rep.value.huffman ? " Huffman" : ""}`;
    default: return esc(rep.kind);
  }
}

function streamCard(s) {
  const cls = s.phase === "blocked" ? "is-blocked"
    : s.phase === "decoded" ? "is-decoded"
    : s.phase === "wait_cap" ? "is-waitcap" : "";
  const headersRows = (s.expected_headers || []).map((h, i) => {
    const got = s.decoded_headers ? s.decoded_headers[i] : null;
    const mismatch = got && (got[0] !== h[0] || got[1] !== h[1]);
    return `<tr class="${mismatch ? "mismatch" : ""}">
      <td class="k">${esc(h[0])}</td><td class="v">${esc(h[1])}</td>
      ${s.decoded_headers ? `<td class="k">${got ? (got[0] === h[0] && got[1] === h[1] ? "✓" : "✗ " + esc(got[0] + ": " + got[1])) : "—"}</td>` : "<td></td>"}
    </tr>`;
  }).join("");

  let parsedBlock = "";
  if (s.block_structure && !s.block_structure.parse_error) {
    const bs = s.block_structure;
    parsedBlock = `<div class="parsed">
      前缀 RIC=${bs.required_insert_count}，ΔBase=${bs.delta_base_sign}${bs.delta_base} → Base=${bs.base}；
      ${bs.representations.length} 个表示：
      ${bs.representations.map((r) => `<span class="rep">· ${repDescription(r)}</span>`).join("")}
    </div>`;
  } else if (s.block_structure && s.block_structure.parse_error) {
    parsedBlock = `<div class="parsed" style="color:var(--block)">结构解析失败：${esc(s.block_structure.parse_error)}</div>`;
  }

  const encDetail = s.enc_structure && s.enc_structure.length
    ? `<div class="parsed">${s.enc_structure.map((i) => {
        if (i.kind === "set_dynamic_table_capacity") return `<span class="rep">· Set Capacity=${i.capacity}（${i.bytes}B）</span>`;
        if (i.kind === "insert_name_ref_static") return `<span class="rep">· 插入（静态名 #${i.name_index} ${esc(i.name_label || "")}）值 ${i.value.length}B</span>`;
        if (i.kind === "insert_name_ref_dynamic") return `<span class="rep">· 插入（动态名相对 #${i.relative_name_index}）值 ${i.value.length}B</span>`;
        if (i.kind === "insert_literal") return `<span class="rep">· 插入全新名 ${i.name.length}B / 值 ${i.value.length}B</span>`;
        if (i.kind === "duplicate") return `<span class="rep">· Duplicate 相对 #${i.relative_index}</span>`;
        return "";
      }).join("")}</div>`
    : (s.enc_update_bytes === 0 && s.phase !== "pending" ? `<div class="parsed">本次编码无编码流指令（复用已有表项/纯静态）</div>` : "");

  return `<div class="stream-card ${s.kind} ${cls}" id="card-${s.sample_id}">
    <div class="sc-head">
      <span class="sc-id">${esc(s.sample_id)}</span>
      <span class="sc-sid">stream ${s.sid}</span>
      <span class="phase-pill phase-${s.phase}">${PHASE_TEXT[s.phase] || s.phase}</span>
    </div>
    <div class="sc-title">${esc(s.title)}</div>
    <div class="sc-metrics">
      <span class="metric">原始 <b>${s.raw_field_bytes}B</b></span>
      <span class="metric m-block">头块 <b>${s.block_bytes}B</b></span>
      <span class="metric m-enc">表更新 <b>${s.enc_update_bytes}B</b></span>
      ${s.feedback_bytes ? `<span class="metric">反馈 ${s.feedback_bytes}B</span>` : ""}
      ${s.decode_order ? `<span class="metric m-order">解码序 #${s.decode_order}</span>` : ""}
      ${s.verified === true ? `<span class="verify-ok">✓ 头核对一致</span>` : ""}
      ${s.verified === false ? `<span class="verify-bad">✗ 不一致</span>` : ""}
    </div>
    <div class="sc-details">
      <details>
        <summary>解出的响应头 / 线字节 / QPACK 结构</summary>
        <table class="htable">
          <thead><tr><th>头字段（样例）</th><th>样例值</th><th>pylsqpack 解出</th></tr></thead>
          <tbody>${headersRows}</tbody>
        </table>
        ${parsedBlock}
        <div class="hexblock">HEADER BLOCK ${s.block_bytes}B<br>${esc(s.block_hex || "（尚未编码）")}</div>
        ${s.enc_hex ? `<div class="hexblock">ENCODER STREAM +${s.enc_update_bytes}B<br>${esc(s.enc_hex)}</div>${encDetail}` : ""}
        ${s.feedback_hex ? `<div class="hexblock" style="background:#500724;color:#fbcfe8">FEEDBACK ${s.feedback_bytes}B<br>${esc(s.feedback_hex)}</div>` : ""}
      </details>
    </div>
  </div>`;
}

function renderStreams() {
  $("#streamGrid").innerHTML = state.streams.map(streamCard).join("");
}

function renderStats() {
  const st = state.stats;
  const max = Math.max(st.raw_field_bytes, st.qpack_total_bytes, 1);
  const bar = (label, bytes, cls, note) => `
    <div class="bar-row">
      <div class="bar-label"><span>${label}</span><span class="num">${bytes}B ${note || ""}</span></div>
      <div class="bar-track"><div class="bar-fill ${cls}" style="width:${Math.max(2, (bytes / max) * 100)}%"></div></div>
    </div>`;
  $("#statsPanel").innerHTML = `
    <div class="stat-hero">
      <div class="big">${st.saving_pct_vs_field}<small>%</small></div>
      <div class="cap">QPACK 全量线字节 ${st.qpack_total_bytes}B vs 原始头字段 ${st.raw_field_bytes}B（按 HTTP/1.x 线格式 ${st.raw_http1_wire_bytes}B 计节省 ${st.saving_pct_vs_wire}%）</div>
    </div>
    ${bar("原始头字段（样例定义）", st.raw_field_bytes, "bf-raw")}
    ${bar("QPACK 头块合计", st.header_block_bytes, "bf-block")}
    ${bar("动态表更新（编码流）", st.table_update_bytes, "bf-enc")}
    ${bar("解码反馈", st.feedback_bytes, "bf-fb")}
    <div class="stat-grid">
      <div class="stat-cell"><div class="k">头块字节</div><div class="v">${st.header_block_bytes}</div></div>
      <div class="stat-cell"><div class="k">表更新字节</div><div class="v">${st.table_update_bytes}</div></div>
      <div class="stat-cell"><div class="k">容量设置字节</div><div class="v">${st.settings_bytes}</div></div>
      <div class="stat-cell"><div class="k">反馈字节</div><div class="v">${st.feedback_bytes}</div></div>
      <div class="stat-cell"><div class="k">编码流已下发</div><div class="v">${st.encoder_delivered_bytes}</div></div>
      <div class="stat-cell"><div class="k">反馈已送达</div><div class="v">${st.feedback_delivered_bytes}</div></div>
    </div>
    <div class="save-line">相对原始字段省 <b>${st.saved_field_bytes}B</b>；相对模拟 HTTP/1.x 头线省 <b>${st.saved_wire_bytes}B</b>。
      表更新是连接级一次性成本：D2 付出 548B 后，D3/D4 的重复长头各只需 12B 引用块。</div>`;
}

function renderLog() {
  const box = $("#logConsole");
  const nearBottom = box.scrollHeight - box.scrollTop - box.clientHeight < 60;
  const events = state.events.filter((e) => e.id > logClearedAfter);
  box.innerHTML = events.map((e) => `
    <div class="log-line lvl-${esc(e.level)}">
      <span class="lt">+${(e.elapsed_ms / 1000).toFixed(2)}s</span>
      <span class="lc lc-${esc(e.channel)}">${esc(LEVEL_TEXT[e.channel] || e.channel)}</span>
      <span class="lm">${esc(e.message)}</span>
    </div>`).join("");
  if (nearBottom) box.scrollTop = box.scrollHeight;
}

function updateNarration() {
  if (busy) return; // guided script owns narration
  const blocked = state.streams.filter((s) => s.phase === "blocked").map((s) => s.sample_id);
  const waitcap = state.cap_deferred_ids;
  const decoded = state.decode_order_ids;
  if (state.status === "done") {
    setNarration(`✅ 本轮完成：解码顺序 <b>[${decoded.join(" → ")}]</b>（发送顺序 D1→D2→D3→D4→M）；全部响应头核对一致。` +
      (blocked.length ? ` 曾阻塞流：${blocked.join(", ")}。` : "") +
      (waitcap.length ? ` 曾被上限排队：${waitcap.join(", ")}。` : ""));
  } else if (blocked.length) {
    setNarration(`⏸ <b>${blocked.join("、")}</b> 的头块已到接收端，但引用的动态表项还在被扣住的编码流里 → pylsqpack 抛 StreamBlocked，这些流等待；清单 M 与 D1 这类自包含块照常解码。点「放行编码流」观察接续。`);
  } else if (waitcap.length && state.gates.feedback.held) {
    setNarration(`⏸ 接收端其实已解出预算内的下载流，但<b>解码反馈被扣住</b>，编码端只按已收到的 ACK 计数：潜在阻塞 ${state.potential_blocked}/${state.cap}，<b>${waitcap.join("、")}</b> 在编码端等名额。放行反馈即可续跑。`);
  } else if (waitcap.length) {
    setNarration(`⏸ 编码端按已收确认计算的潜在阻塞达到上限 ${state.cap}，<b>${waitcap.join("、")}</b> 暂不编码发送；推进/放行相关通道后继续。`);
  } else if (state.status === "settled") {
    setNarration(`当前调度已无可推进动作（status=settled）。可切换闸门、单步推进，或新建一轮换上限。`);
  } else if (state.tick > 0) {
    setNarration(`演练进行中… 解码顺序：[${decoded.join(" → ")}]。`);
  }
}

/* ---------------------------------------------------------------- compare */
async function loadCompare() {
  const body = $("#compareBody");
  body.innerHTML = `<tr><td colspan="13" class="muted">正在用 pylsqpack 逐上限实跑（${compareScript}）…</td></tr>`;
  try {
    const data = await api(`/api/compare?caps=0,1,2,3,4&script=${compareScript}`);
    compareData = data.rows;
    renderCompare();
  } catch (e) {
    body.innerHTML = `<tr><td colspan="13" style="color:var(--block)">对比运行失败：${esc(e.message)}</td></tr>`;
  }
}

function pillList(ids, cls) {
  if (!ids || !ids.length) return `<span class="pill none">无</span>`;
  return ids.map((x) => `<span class="pill ${cls}">${esc(x)}</span>`).join(" ");
}

function renderCompare() {
  $("#compareBody").innerHTML = compareData.map((r) => {
    const mid = r.mid || {};
    return `<tr>
      <td><b>${r.cap}</b></td>
      <td class="num">${r.header_block_bytes}</td>
      <td class="num">${r.table_update_bytes}</td>
      <td class="num">${r.settings_bytes}</td>
      <td class="num">${r.feedback_bytes}</td>
      <td class="num"><b>${r.qpack_total_bytes}</b></td>
      <td class="num save">−${r.saved_field_bytes}B<br>(${r.saving_pct_vs_field}%)</td>
      <td>${pillList(r.receiver_blocked_ids, "block")}</td>
      <td>${pillList(r.cap_deferred_ids, "cap")}</td>
      <td class="order-seq">${(mid.decode_order_ids || []).join(" → ") || "—"}</td>
      <td class="order-seq">${r.decode_order_ids.join(" → ")}</td>
      <td>${r.all_verified ? `<span class="pill ok">✓ 全一致</span>` : `<span class="pill block">✗</span>`}</td>
      <td><button class="btn btn-mini row-open" data-cap-open="${r.cap}">用此上限开一轮</button></td>
    </tr>`;
  }).join("");
  $$("#compareBody [data-cap-open]").forEach((btn) => {
    btn.addEventListener("click", async () => {
      selectedCap = Number(btn.dataset.capOpen);
      syncCapSeg();
      await createSession(selectedCap, $("#initHoldEnc").checked, $("#initHoldFb").checked);
      window.scrollTo({ top: 0, behavior: "smooth" });
    });
  });
}

/* --------------------------------------------------------------- snapshots */
let snapshotList = [];

function snapLink(id) {
  return `${location.origin}/?restore=${id}`;
}

function snapSummary(m) {
  const bits = [];
  bits.push(`cap=${m.cap} · tick=${m.tick} · ${m.status}`);
  if (m.decode_order_ids && m.decode_order_ids.length) {
    bits.push(`已解 [${m.decode_order_ids.join("→")}]`);
  }
  if (m.receiver_blocked_ids && m.receiver_blocked_ids.length) {
    bits.push(`阻塞 ${m.receiver_blocked_ids.join(",")}`);
  }
  if (m.cap_deferred_ids && m.cap_deferred_ids.length) {
    bits.push(`等名额 ${m.cap_deferred_ids.join(",")}`);
  }
  const encQ = m.gates && m.gates.encoder, fbQ = m.gates && m.gates.feedback;
  const q = [];
  if (encQ && encQ.queue_chunks) q.push(`编码流扣 ${encQ.queue_chunks}块/${encQ.queue_bytes}B`);
  if (fbQ && fbQ.queue_chunks) q.push(`反馈扣 ${fbQ.queue_chunks}块/${fbQ.queue_bytes}B`);
  if (q.length) bits.push(q.join("，"));
  bits.push(`潜在 ${m.potential_blocked}/${m.cap}`);
  return bits.join(" · ");
}

async function saveSnapshot() {
  if (!state) return;
  try {
    const resp = await api(`/api/sessions/${state.id}/snapshots`, {
      method: "POST",
      body: JSON.stringify({ label: "" }),
    });
    await loadSnapshots();
    const link = snapLink(resp.snapshot_id);
    setNarration(`💾 已保存当前现场（tick=${state.tick}，含闸门队列与确认记账）。恢复链接：<code>${esc(link)}</code> —— 发给同事即可从这一刻继续；此后本轮怎么操作都不会改动这份进度。`);
  } catch (e) { showError(e); }
}

async function loadSnapshots() {
  try {
    const data = await api("/api/snapshots");
    snapshotList = data.snapshots || [];
    renderSnapshots();
  } catch (e) {
    $("#snapBody").innerHTML = `<tr><td colspan="4" style="color:var(--block)">列表加载失败：${esc(e.message)}</td></tr>`;
  }
}

function renderSnapshots() {
  const body = $("#snapBody");
  if (!snapshotList.length) {
    body.innerHTML = `<tr><td colspan="4" class="muted">尚无已保存的现场；点上方「💾 保存现场」生成第一个链接。</td></tr>`;
    return;
  }
  body.innerHTML = snapshotList.map((m) => {
    const when = m.created_at ? new Date(m.created_at).toLocaleString() : "—";
    return `<tr>
      <td class="num" style="white-space:nowrap">${esc(when)}<br><span class="muted" style="font-size:10.5px">${esc(m.id)}</span></td>
      <td>${m.label ? `<b>${esc(m.label)}</b><br>` : ""}<span class="order-seq">${esc(snapSummary(m))}</span><br>
        <span class="muted" style="font-size:11px">来源 session ${esc(m.source_session || "?")} · ${m.ops} 个操作</span></td>
      <td><code class="snap-link">${esc(snapLink(m.id))}</code></td>
      <td style="white-space:nowrap">
        <button class="btn-mini" data-snap-copy="${esc(m.id)}">复制链接</button>
        <button class="btn-mini" data-snap-restore="${esc(m.id)}">恢复</button>
        <button class="btn-mini" data-snap-delete="${esc(m.id)}">删除</button>
      </td>
    </tr>`;
  }).join("");
  $$("#snapBody [data-snap-copy]").forEach((b) => b.addEventListener("click", () => copySnapLink(b.dataset.snapCopy, b)));
  $$("#snapBody [data-snap-restore]").forEach((b) => b.addEventListener("click", () => restoreSnapshot(b.dataset.snapRestore).catch(showError)));
  $$("#snapBody [data-snap-delete]").forEach((b) => b.addEventListener("click", () => deleteSnapshot(b.dataset.snapDelete)));
}

async function copySnapLink(id, btn) {
  const link = snapLink(id);
  try {
    await navigator.clipboard.writeText(link);
  } catch (_) {
    const ta = document.createElement("textarea");
    ta.value = link;
    document.body.appendChild(ta);
    ta.select();
    document.execCommand("copy");
    ta.remove();
  }
  if (btn) {
    const old = btn.textContent;
    btn.textContent = "已复制 ✓";
    setTimeout(() => { btn.textContent = old; }, 1200);
  }
}

async function restoreSnapshot(id) {
  // 恢复失败时留在当前轮：只有成功返回后才替换 state；异常向上抛出，
  // 由调用方决定如何提示（当前轮保持原样）。
  const restored = await api(`/api/snapshots/${id}/restore`, { method: "POST" });
  state = restored;
  logClearedAfter = 0;
  history.replaceState(null, "", `/?restore=${id}`);
  render();
  setNarration(`🔁 已从现场 <code>${esc(id)}</code> 恢复出独立新轮（session ${esc(restored.id)}）：阻塞流、已收确认、闸门队列与字节统计均按保存时刻重建。可继续单步/切换闸门；这些操作只影响本轮，不改写已保存的进度。`);
  window.scrollTo({ top: 0, behavior: "smooth" });
}

async function deleteSnapshot(id) {
  try {
    await api(`/api/snapshots/${id}`, { method: "DELETE" });
    await loadSnapshots();
  } catch (e) { showError(e); }
}

/* ------------------------------------------------------------------ wiring */
function syncCapSeg() {
  $$("#capSeg button").forEach((b) => b.classList.toggle("active", Number(b.dataset.cap) === selectedCap));
}

$("#capSeg").addEventListener("click", (e) => {
  const btn = e.target.closest("button[data-cap]");
  if (!btn) return;
  selectedCap = Number(btn.dataset.cap);
  syncCapSeg();
});
$("#btnNew").addEventListener("click", () => createSession(selectedCap, $("#initHoldEnc").checked, $("#initHoldFb").checked).catch(showError));
$("#btnStep").addEventListener("click", doStep);
$("#btnRun").addEventListener("click", doRun);
$("#btnGuided").addEventListener("click", guidedDemo);
$("#btnStop").addEventListener("click", () => { guidedStop = true; });
$("#gateEncBtn").addEventListener("click", () => toggleGate("encoder"));
$("#gateFbBtn").addEventListener("click", () => toggleGate("feedback"));
$("#btnClearLog").addEventListener("click", () => { logClearedAfter = state ? state.events.length : 0; renderLog(); });
$("#btnReloadCompare").addEventListener("click", loadCompare);
$("#btnSave").addEventListener("click", saveSnapshot);
$("#btnReloadSnapshots").addEventListener("click", loadSnapshots);
$("#compareScript").addEventListener("click", (e) => {
  const btn = e.target.closest("button[data-script]");
  if (!btn) return;
  compareScript = btn.dataset.script;
  $$("#compareScript button").forEach((b) => b.classList.toggle("active", b === btn));
  loadCompare();
});

async function boot() {
  loadSamples();
  loadCompare();
  loadSnapshots();
  const restoreId = new URLSearchParams(location.search).get("restore");
  if (restoreId) {
    // 打开分享链接：先尝试恢复；失败则留在（新建的）当前轮。
    try {
      await restoreSnapshot(restoreId);
      return;
    } catch (e) {
      await createSession(2, true, false).catch((err) => setNarration("初始会话创建失败：" + esc(err.message)));
      setNarration(`❌ 快照链接 ${esc(restoreId)} 恢复失败：${esc(e.message)}。已留在当前轮（新建默认轮），已保存的进度未被改动。`);
      return;
    }
  }
  // Auto-open a default round so the page is alive on first paint.
  createSession(2, true, false).catch((e) => { setNarration("初始会话创建失败：" + esc(e.message)); });
}

boot();
