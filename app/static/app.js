"use strict";

const $ = (id) => document.getElementById(id);

let state = null;
let lastSample = null;
let lookupRows = [];

const REASON_TEXT = {
  queue_full: "镜像队列满",
  leftover_in_queue: "封存时仍在队列",
  sealed_not_recorded: "封存时未记下",
  pending: "待抓包端读取",
};

function fmtTime(ts) {
  if (!ts) return "-";
  const d = new Date(ts * 1000);
  return d.toLocaleTimeString("zh-CN", { hour12: false }) +
    "." + String(Math.floor((ts % 1) * 1000)).padStart(3, "0");
}

async function api(path, options) {
  const resp = await fetch(path, options);
  let body = {};
  try { body = await resp.json(); } catch (_) { /* ignore */ }
  if (!resp.ok) {
    const msg = body && body.error ? body.error : resp.statusText;
    throw new Error(msg || ("HTTP " + resp.status));
  }
  return body;
}

function postJSON(path, payload) {
  return api(path, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload || {}),
  });
}

// ---------------------------------------------------------------- controls
$("round-form").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const port = Number($("source-port").value);
  try {
    const res = await postJSON("/api/round/start", { source_port: port });
    $("sample-result").textContent =
      `已开第 ${res.round_id} 轮（令牌 ${res.round_token}，源端口 ${res.source_port}）。`;
    await refresh();
  } catch (err) {
    alert("开轮失败：" + err.message);
  }
});

$("seal-btn").addEventListener("click", async () => {
  try {
    const res = await postJSON("/api/seal", {});
    $("sample-result").textContent = `已封存第 ${res.round_id} 轮。`;
    await refresh();
  } catch (err) {
    alert("封存失败：" + err.message);
  }
});

$("pause-btn").addEventListener("click", async () => {
  const next = !(state && state.paused);
  try {
    await postJSON("/api/pause", { paused: next });
    await refresh();
  } catch (err) {
    alert("切换暂停失败：" + err.message);
  }
});

$("compress-btn").addEventListener("click", async () => {
  const next = !((state && state.console && state.console.compression
    && state.console.compression.enabled));
  try {
    await postJSON("/api/compression", { enabled: next });
    await refresh();
  } catch (err) {
    alert("切换压缩失败：" + err.message);
  }
});

$("sample-form").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  if (!state || !state.current_round) {
    alert("请先开一轮");
    return;
  }
  const payload = {
    count: Number($("count").value),
    payload_bytes: Number($("payload-bytes").value),
    payload_pattern: $("payload-pattern").value,
    gap_ms: Number($("gap-ms").value),
    skip_every: Number($("skip-every").value),
  };
  const btn = ev.submitter;
  if (btn) btn.disabled = true;
  try {
    const rec = await postJSON("/api/samples", payload);
    lastSample = rec;
    $("sample-result").textContent =
      `批次 ${rec.sample_id}：生成 ${rec.generated_ids.length} 条，` +
      `实发 ${rec.sent_ids.length} 条，模拟上游不发 ${rec.skipped_ids.length} 条。`;
    $("lookup-ids").value = rangeText(rec.generated_ids);
    await refresh();
    // 稍等抓包线程取完本批，再自动对照，避免整批显示“待读”。
    setTimeout(() => { doLookup(rec.generated_ids); }, 400);
  } catch (err) {
    alert("发送失败：" + err.message);
  } finally {
    if (btn) btn.disabled = false;
  }
});

$("lookup-form").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  let ids;
  try {
    ids = parseIds($("lookup-ids").value);
  } catch (err) {
    alert(err.message);
    return;
  }
  if (!ids.length) { alert("请输入报文编号"); return; }
  await doLookup(ids);
});

$("lookup-all-btn").addEventListener("click", async () => {
  let ids = [];
  if (lastSample) {
    ids = lastSample.generated_ids;
  } else {
    const agg = await api("/api/agent/samples");
    const samples = (agg.samples || []);
    if (!samples.length) { alert("还没有样例批次"); return; }
    ids = samples[0].generated_ids || [];
  }
  $("lookup-ids").value = rangeText(ids);
  await doLookup(ids);
});

// ---------------------------------------------------------------- lookup
function parseIds(text) {
  const out = [];
  const parts = String(text).split(/[\s,，;；]+/).filter(Boolean);
  for (const part of parts) {
    const m = part.match(/^(\d+)\s*[-~]\s*(\d+)$/);
    if (m) {
      let a = Number(m[1]); let b = Number(m[2]);
      if (a > b) [a, b] = [b, a];
      if (b - a > 5000) throw new Error("范围过大");
      for (let i = a; i <= b; i++) out.push(i);
    } else if (/^\d+$/.test(part)) {
      out.push(Number(part));
    } else {
      throw new Error("无法识别的编号：" + part);
    }
  }
  return [...new Set(out)].slice(0, 2000);
}

function rangeText(ids) {
  if (!ids || !ids.length) return "";
  const sorted = [...ids].sort((a, b) => a - b);
  const parts = [];
  let start = sorted[0]; let prev = sorted[0];
  for (let i = 1; i <= sorted.length; i++) {
    const cur = sorted[i];
    if (i < sorted.length && cur === prev + 1) { prev = cur; continue; }
    parts.push(start === prev ? `${start}` : `${start}-${prev}`);
    start = prev = cur;
  }
  return parts.join(", ");
}

async function doLookup(ids) {
  let res;
  try {
    res = await api("/api/lookup?ids=" + encodeURIComponent(ids.join(",")));
  } catch (err) {
    alert("对照失败：" + err.message);
    return;
  }
  lookupRows = res.items || [];
  renderLookup(res);
}

function renderLookup(res) {
  const tbody = $("lookup-table").querySelector("tbody");
  tbody.innerHTML = "";
  let loss = 0, miss = 0, ok = 0, outScope = 0, mirrorOnly = 0;
  for (const item of lookupRows) {
    const receipt = item.receipt;
    const rounds = item.rounds || [];
    const caughtAny = rounds.some((r) => r.caught);
    const pendingAny = rounds.some((r) => r.reason === "pending");
    let verdict;
    let chipClass;
    if (!receipt) {
      if (rounds.length) {
        // 镜像侧见到、业务侧没收到：业务/上游丢包，不是漏抓。
        verdict = "业务未收到（镜像侧见到，业务丢包）";
        chipClass = "loss";
        mirrorOnly++;
      } else {
        verdict = "业务未收到（遥测丢包）";
        chipClass = "loss";
        loss++;
      }
    } else if (!receipt.in_scope) {
      verdict = "业务收到 · 非本轮源端口，未进对照";
      chipClass = "pending";
      outScope++;
    } else if (caughtAny) {
      verdict = "业务收到 · 已抓到";
      chipClass = "caught";
      ok++;
    } else if (pendingAny) {
      verdict = "业务收到 · 待抓包端读取";
      chipClass = "pending";
    } else if (!rounds.length) {
      verdict = "业务收到 · 无对照轮次（轮次已过期）";
      chipClass = "pending";
      outScope++;
    } else {
      verdict = "业务收到 · 漏抓";
      chipClass = "miss";
      miss++;
    }

    const roundCell = rounds.length
      ? rounds.map((r) =>
          `<span class="chip ${r.caught ? "caught" : "miss"}" title="${REASON_TEXT[r.reason] || r.reason || ""}">`
          + `R${r.round_id}·${r.caught ? "抓到" : (REASON_TEXT[r.reason] || r.reason)}</span>`).join(" ")
      : "<span class='chip pending'>—</span>";

    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td class="num">${item.business_id}</td>
      <td class="num">${receipt ? receipt.sample_id : "-"}</td>
      <td>${receipt ? (receipt.in_scope ? "是" : "是（端口不符）") : "<span class='chip loss'>否</span>"}</td>
      <td>${receipt ? fmtTime(receipt.received_at) : "-"}</td>
      <td>${roundCell}</td>
      <td><span class="chip ${chipClass}">${verdict}</span></td>`;
    tbody.appendChild(tr);
  }
  const sink = res.sink || {};
  $("lookup-summary").innerHTML =
    `共对照 <strong>${lookupRows.length}</strong> 条：` +
    `<span class="t-ok">业务收到且抓到 ${ok}</span> · ` +
    `<span class="t-miss">业务收到但漏抓 ${miss}</span> · ` +
    `<span class="t-loss">业务未收到（遥测丢包）${loss}</span>` +
    (mirrorOnly ? ` · 镜像见到但业务未收 ${mirrorOnly}` : "") +
    ` · 待读 ${lookupRows.filter((i) => (i.rounds || []).some((r) => r.reason === "pending")).length}` +
    (outScope ? ` · 未进对照 ${outScope}` : "") +
    `。转发落地端已收 ${sink.received ?? "-"} 条。`;
}

// ---------------------------------------------------------------- refresh
async function refresh() {
  let s;
  try {
    s = await api("/api/state");
  } catch (err) {
    $("console-state").textContent = "拉取状态失败：" + err.message;
    return;
  }
  state = s;
  const paused = !!s.paused;
  $("pause-btn").textContent = paused ? "恢复抓包端读包" : "暂停抓包端读包";
  const badge = $("pause-state");
  badge.textContent = paused ? "已暂停（业务转发不受影响）" : "读包中";
  badge.className = "badge " + (paused ? "on" : "ok");

  renderRounds(s);
  renderCompression(s);
  renderConsole(s);
}

function renderCompression(s) {
  const c = (s.console && s.console.compression) || {};
  const enabled = !!c.enabled;
  const btn = $("compress-btn");
  btn.textContent = enabled ? "关闭压缩" : "开启压缩";
  const badge = $("compress-state");
  badge.textContent = enabled
    ? "压缩开启：新报文先试压缩（20ms 预算）"
    : "压缩关闭：新报文按原格式转发";
  badge.className = "badge " + (enabled ? "on" : "ok");

  const sink = (s.agent && s.agent.sink) || {};
  const totalEgressPkts = (c.compressed_packets || 0)
    + (c.original_packets || 0);
  const totalEgressBytes = (c.compressed_udp_bytes || 0)
    + (c.original_udp_bytes || 0);
  const saved = totalEgressBytes
    ? (totalEgressBytes - ((sink.compressed_udp_bytes || 0)
        + (sink.original_udp_bytes || 0)))
    : 0;
  const cardData = [
    ["出口实发总包数", totalEgressPkts],
    ["出口压缩包数", c.compressed_packets || 0],
    ["出口原包数", c.original_packets || 0],
    ["出口压缩载荷字节", c.compressed_udp_bytes || 0],
    ["出口原包载荷字节", c.original_udp_bytes || 0],
    ["超时发原包", c.timeout_count || 0],
    ["没变短发原包", c.not_shorter_count || 0],
    ["压缩失败", c.failed_count || 0],
    ["迟到结果作废", c.late_results || 0],
    ["收包→发出最长 μs", c.max_wait_us ?? "-"],
    ["落地实收总包数", sink.received ?? "-"],
    ["落地压缩包 / 原包",
      `${sink.compressed_packets ?? "-"} / ${sink.original_packets ?? "-"}`],
    ["落地压缩 / 原包字节",
      `${sink.compressed_udp_bytes ?? "-"} / ${sink.original_udp_bytes ?? "-"}`],
    ["还原失败", sink.restore_errors ?? "-"],
  ];
  const cards = $("compress-cards");
  cards.innerHTML = "";
  for (const [k, v] of cardData) {
    const div = document.createElement("div");
    div.className = "card";
    div.innerHTML = `<div class="k">${k}</div><div class="v">${v}</div>`;
    cards.appendChild(div);
  }
  if (totalEgressBytes && saved !== 0) {
    const note = document.createElement("p");
    note.className = "hint";
    note.textContent = `注：出口与落地 UDP 载荷字节差 ${saved}（通常为在途/统计时差）；稳定后两侧应相等。`;
    cards.appendChild(note);
  }
}

function renderRounds(s) {
  const cards = $("round-summary");
  cards.innerHTML = "";
  const cur = (s.rounds || []).find((r) => r.id === s.current_round);
  const cardData = [
    ["当前轮", cur ? `R${cur.id}` : "未开轮"],
    ["源端口", cur ? cur.source_port : "-"],
    ["镜像队列", `${s.queue_depth} / ${s.queue_capacity}`],
    ["在途旧副本丢弃", s.late_copy_drops],
    ["未知令牌副本", s.unknown_mirror_drops],
    ["业务转发", (s.console && s.console.business)
      ? s.console.business.forwarded : "-"],
  ];
  for (const [k, v] of cardData) {
    const div = document.createElement("div");
    div.className = "card";
    div.innerHTML = `<div class="k">${k}</div><div class="v">${v}</div>`;
    cards.appendChild(div);
  }

  const tbody = $("round-table").querySelector("tbody");
  tbody.innerHTML = "";
  for (const r of s.rounds || []) {
    const stateText = r.sealed ? "已封存" : "进行中";
    const missedCell = r.sealed
      ? `<span class="chip ${r.missed_total ? "miss" : "caught"}">${r.missed_total}</span>`
      : `<span class="chip pending">未结算</span>`;
    const lateAfter = r.sealed
      ? ((s.late_by_round || {})[r.id] || 0) : "-";
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td class="num">R${r.id}</td>
      <td class="num">${r.source_port}</td>
      <td>${stateText}</td>
      <td class="num">${r.business_received}</td>
      <td class="num">${r.caught}</td>
      <td class="num">${r.dropped_full}</td>
      <td class="num">${r.leftover}</td>
      <td class="num">${missedCell}</td>
      <td class="num">${lateAfter}</td>`;
    tr.style.cursor = "pointer";
    tr.title = "点击查看本轮逐编号明细";
    tr.addEventListener("click", () => showRound(r.id));
    tbody.appendChild(tr);
  }
}

async function showRound(roundId) {
  try {
    const detail = await api("/api/rounds/" + roundId);
    const rows = detail.rows || [];
    $("lookup-ids").value = rangeText(rows.map((r) => r.business_id));
    await doLookup(rows.map((r) => r.business_id));
  } catch (err) {
    alert("读取轮次失败：" + err.message);
  }
}

function renderConsole(s) {
  const c = s.console || {};
  const b = c.business || {};
  const m = c.mirror || {};
  const agent = s.agent || {};
  $("console-state").textContent =
    "业务接收: " + JSON.stringify({
      received: b.received,
      forwarded: b.forwarded,
      forward_errors: b.forward_errors,
      parse_errors: b.parse_errors,
      max_forward_us: b.max_forward_us,
      last_source_port: b.last_source_port,
    }) + "\n" +
    "镜像接收: " + JSON.stringify({
      received: m.received,
      parse_errors: m.parse_errors,
      outcomes: m.outcomes,
      last_source_port: m.last_source_port,
    });
  $("agent-state").textContent =
    "内置收发端: " + JSON.stringify(agent) + "\n" +
    "落地端分格式: " + JSON.stringify(agent.sink || {});
}

refresh();
setInterval(refresh, 1500);
