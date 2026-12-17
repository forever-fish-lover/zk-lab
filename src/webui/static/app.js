// ZooKeeper 實驗控制台：輪詢 /api/cluster（每秒）與 /api/run（實驗中每 0.5 秒）
const $ = (s) => document.querySelector(s);
const TL_LEN = 90;
let since = 0, busy = false;
let runKey = null, resultShown = false;   // which run the log on screen belongs to

const CELL = { LEADER: "leader", FOLLOWER: "follower", DOWN: "down" };
const ROLE_TEXT = { LEADER: "LEADER", FOLLOWER: "Follower", DOWN: "已停止", NOT_SERVING: "不提供服務", UNREACHABLE: "連不到", UNKNOWN: "?" };
const esc = (s) => String(s ?? "").replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));

class NeedLogin extends Error {}

// Admin-only endpoints redirect to the Cloudflare Access login page when the browser has no
// admin session; fetch must not follow that (it is cross-origin), so we detect it instead.
async function api(path, opts) {
  let r;
  try {
    r = await fetch(path, { ...opts, redirect: "manual" });
  } catch (e) {
    offline(true);
    throw e;
  }
  if (r.type === "opaqueredirect" || r.status === 401 || r.status === 403) {
    offline(false);
    setAdmin(null);
    throw new NeedLogin();
  }
  try {
    const d = await r.json();
    offline(false);
    return d;
  } catch (e) {
    offline(true);
    throw e;
  }
}

// Wraps an admin action: a missing login becomes a clear prompt, not an "offline" banner.
async function adminApi(path, opts) {
  try {
    return await api(path, opts);
  } catch (e) {
    if (e instanceof NeedLogin) {
      alert("這個操作需要管理員權限。請按右上角「管理員登入」，用管理員信箱登入後再試一次。");
      return null;
    }
    throw e;
  }
}

function setAdmin(info) {
  const a = $("#admin");
  if (!a) return;
  if (info) {
    a.textContent = info.email ? `管理員：${info.email}` : "管理員（本機）";
    a.className = "pill ok";
    a.removeAttribute("href");
  } else {
    a.textContent = "管理員登入";
    a.className = "pill idle";
    a.href = "/api/run/login";
  }
}

async function checkAdmin() {
  try { setAdmin(await api("/api/run/whoami")); } catch { /* setAdmin(null) already ran for NeedLogin */ }
}

// Banner shown while the Flask server cannot be reached, so a dead server never looks like a stuck run.
function offline(on) {
  let b = document.getElementById("offline");
  if (!on) { if (b) b.remove(); return; }
  if (b) return;
  b = document.createElement("div");
  b.id = "offline";
  b.textContent = "連不到控制台伺服器（程序可能已停止）。畫面上的狀態不再更新；請重新啟動 uv run python -m src.webui，並檢查 ZooKeeper 是否需要手動恢復。";
  document.body.prepend(b);
}

// ---------- cluster ----------
async function pollCluster() {
  let d;
  const h = $("#health");             // optional element: the template may leave it out
  try { d = await api("/api/cluster"); } catch { if (h) h.textContent = "連不到控制台"; return; }
  busy = d.busy;
  if (h) {
    h.textContent = d.healthy ? `健康 · Leader = zk${d.leader}` : "不健康";
    h.className = "pill " + (d.healthy ? "ok" : "bad");
  }

  $("#nodes").innerHTML = d.nodes.map((n) => {
    const zxid = n.zxid ? `<b>${esc(n.zxid.slice(0, n.zxid.length - 8))}</b>${esc(n.zxid.slice(-8))}` : "—";
    return `<div class="node ${esc(n.role)}">
      <div class="top"><span class="name">${esc(n.container)}</span><span class="badge ${esc(n.role)}">${esc(ROLE_TEXT[n.role] || n.role)}</span></div>
      <dl class="kv">
        <dt>ZAB 階段</dt><dd>${esc(n.zab || "—")}</dd>
        <dt>last zxid</dt><dd>${zxid}</dd>
        <dt>epoch</dt><dd>${esc(n.epoch ?? "—")}</dd>
        <dt>程序</dt><dd>${n.running ? "PID " + esc(n.pid) : "已停止"}</dd>
        <dt>client</dt><dd>${esc(n.client)}</dd>
      </dl>
      <div class="btns">
        <button class="danger" data-kill="${n.sid}" ${!n.running || busy ? "disabled" : ""}>SIGKILL</button>
        <button class="ghost" data-start="${n.sid}" ${n.running || busy ? "disabled" : ""}>啟動（保留資料）</button>
      </div></div>`;
  }).join("");

  // the server samples once a second and keeps the last 90 s, so a reload keeps the history
  $("#timeline").innerHTML = d.nodes.map((n) => {
    const t = (d.timeline[n.sid] || []).slice(-TL_LEN);
    return `<div class="trow"><span class="lbl">zk${n.sid}</span><span class="cells">${
      Array.from({ length: TL_LEN }, (_, i) => {
        const r = t[i - (TL_LEN - t.length)];
        return `<i class="${r === undefined ? "" : CELL[r] || "ns"}"></i>`;
      }).join("")}</span></div>`;
  }).join("");

  $("#kill-leader").disabled = busy || !d.leader;
  document.querySelectorAll("button.run").forEach((b) => (b.disabled = busy));
}

document.addEventListener("click", async (e) => {
  const b = e.target.closest("button");
  if (!b) return;
  let r;
  if (b.dataset.kill) r = await adminApi(`/api/node/${b.dataset.kill}/kill`, { method: "POST" });
  else if (b.dataset.start) r = await adminApi(`/api/node/${b.dataset.start}/start`, { method: "POST" });
  else if (b.id === "kill-leader") r = await adminApi("/api/kill-leader", { method: "POST" });
  else if (b.classList.contains("run")) return startRun(b.dataset.s);
  else return;
  if (!r) return;
  $("#manual-msg").textContent = r.ok
    ? (r.signal_to_dead_ms !== undefined ? `已對 zk${r.sid} 送出 SIGKILL，${r.signal_to_dead_ms} ms 後確認停止` : `zk${r.sid} 已啟動（PID ${r.pid}）`)
    : `失敗：${r.error}`;
  pollCluster();
});

// ---------- experiments ----------
async function startRun(s) {
  const r = await adminApi(`/api/run/${s}`, { method: "POST" });
  if (!r) return;
  if (!r.ok) { alert(r.error); return; }
  pollRun();          // the loop below would pick it up anyway; this just makes it instant
}

function eventLine(e) {
  const d = Object.entries(e.detail).filter(([, v]) => v !== null && v !== "").map(([k, v]) => `${k}=${v}`).join(" ");
  let cls = "";
  if (["KILLED", "t_signal_sent", "t_quorum_lost", "RESTARTED"].includes(e.name)) cls = "hl";
  if (["t_role_seen", "t_stable_ok", "t_quorum_restored_seen", "PREFLIGHT_OK"].includes(e.name)) cls = "good";
  if (e.name === "CHECK") cls = e.detail.ok === true ? "good" : e.detail.ok === false ? "badl" : "hl";
  if (e.name === "AUDIT" || e.name === "RESULT") cls = e.detail.result === "PASS" ? "good" : "badl";
  return `<div><span class="t">${e.t.toFixed(3)}s</span><span class="${cls}">${esc(e.name)}</span> <span class="d">${esc(d)}</span></div>`;
}

// Every open tab polls the run state, not only the one that pressed "run": viewers (students)
// see the log, writers and result live. A new run is detected by its start time.
async function pollRun() {
  let d;
  const sent = since;
  try { d = await api(`/api/run?since=${sent}`); } catch { return; }
  const st = $("#run-state");
  if (!d.scenario) { st.textContent = "閒置"; st.className = "pill idle"; return; }

  if (d.started !== runKey) {
    runKey = d.started;
    since = 0;
    resultShown = false;
    $("#log").innerHTML = "";
    $("#writers").innerHTML = "";
    $("#result").innerHTML = '<p class="hint">實驗進行中…</p>';
    if (sent !== 0) return;      // events were read from an offset of the previous run; refetch from 0
  }

  $("#run-id").textContent = d.run_id || "";
  st.textContent = d.running ? `${d.scenario.toUpperCase()} 執行中 · ${d.elapsed}s` : (d.result || "完成");
  st.className = "pill " + (d.running ? "running" : d.result === "PASS" ? "ok" : "bad");
  if (d.events.length) {
    const log = $("#log");
    const atBottom = log.scrollHeight - log.scrollTop - log.clientHeight < 40;
    log.insertAdjacentHTML("beforeend", d.events.map(eventLine).join(""));
    if (atBottom) log.scrollTop = log.scrollHeight;     // don't yank a viewer who scrolled up to read
    since = d.next;
  }
  $("#writers").innerHTML = d.writers.map((w) =>
    `<div class="writer">${esc(w.id)}：成功 <b>${w.acked}</b> · 不明 <b>${w.unknown}</b>${w.reconciled ? ` · 查證存在 <b>${w.reconciled}</b>` : ""} · ${w.closed ? "已關閉" : w.connected ? "已連線" : "未連線"}</div>`).join("");
  if (!d.running && d.summary && !resultShown) {
    resultShown = true;
    renderResult(d.summary);
    loadHistory();
  }
}

// 0.5 s while something is running, 1 s otherwise; never two requests in flight.
async function runLoop() {
  await pollRun();
  setTimeout(runLoop, busy ? 500 : 1000);
}

function renderResult(s) {
  const mark = (ok) => ok === true ? '<span class="c-ok">通過</span>' : ok === false ? '<span class="c-no">失敗</span>' : '<span class="c-na">不確定</span>';
  $("#result").innerHTML = `
    <p class="big ${esc(s.result)}">${esc(s.result)}</p>
    <div class="metrics">${s.metrics.map((m) => `<div class="metric"><div class="v">${esc(m.value)}</div><div class="l">${esc(m.label)}</div></div>`).join("")}</div>
    <table>${Object.entries(s.checks).map(([k, c]) => `<tr><td>${mark(c.ok)}</td><td><b>${esc(k)}</b><br><span class="hint">${esc(c.detail)}</span></td></tr>`).join("")}</table>`;
}

async function loadHistory() {
  const table = $("#history");        // optional element
  if (!table) return;
  const d = await api("/api/history");
  table.innerHTML = "<tr><th>run</th><th>實驗</th><th>結果</th><th>kill→Leader</th><th>kill→穩定寫入</th></tr>" +
    d.rows.map((r) => `<tr><td>${esc(r.run_id.slice(0, 15))}</td><td>${esc(r.scenario.toUpperCase())}</td><td class="${r.result === "PASS" ? "c-ok" : "c-no"}">${esc(r.result)}</td><td>${r.kill_to_leader_ms ?? "—"}</td><td>${r.kill_to_stable_ms ?? "—"}</td></tr>`).join("");
}

pollCluster();
setInterval(pollCluster, 1000);
checkAdmin();
runLoop();
loadHistory();
