const CONTROL_BASE = ""; // dashboard is served BY the control server, so relative paths work
const POLL_MS = 700;

let nodeList = [];       // [{id, port, address, processAlive}]
let latestStatus = {};   // id -> status json (or null if unreachable)
let partitioned = false;

async function fetchJson(url, opts) {
  const res = await fetch(url, opts);
  if (!res.ok && res.status !== 409) throw new Error("HTTP " + res.status);
  return res.json();
}

async function refreshNodeList() {
  const data = await fetchJson(CONTROL_BASE + "/control/nodes");
  nodeList = data.nodes;
}

async function refreshStatuses() {
  await Promise.all(nodeList.map(async n => {
    try {
      const s = await fetchJson(n.address + "/status");
      latestStatus[n.id] = s;
    } catch (e) {
      latestStatus[n.id] = null; // unreachable -- either killed or partitioned away
    }
  }));
}

function currentLeaderStatus() {
  for (const n of nodeList) {
    const s = latestStatus[n.id];
    if (s && s.role === "LEADER") return s;
  }
  return null;
}

function anyReachableStatus() {
  for (const n of nodeList) {
    const s = latestStatus[n.id];
    if (s) return s;
  }
  return null;
}

// ---------------- Cluster view ----------------

function renderNodes() {
  const container = document.getElementById("nodes");
  container.innerHTML = "";
  for (const n of nodeList) {
    const s = latestStatus[n.id];
    const alive = n.processAlive;
    const card = document.createElement("div");
    card.className = "node-card" + (s && s.role === "LEADER" ? " leader" : "") + (!alive ? " dead" : "");
    if (s && s.blockedPeers && s.blockedPeers.length > 0) card.classList.add("partitioned");

    const role = !alive ? "DEAD" : (s ? s.role : "UNREACHABLE");
    const crown = s && s.role === "LEADER" ? '<span class="node-crown">&#128081;</span>' : "";
    const snapshotIndex = s ? (s.snapshotIndex || 0) : 0;
    const snapshotLine = snapshotIndex > 0
      ? `<div class="node-snapshot-badge" title="Log entries up to this index have been compacted into a snapshot and are no longer stored raw">compacted to idx ${snapshotIndex}</div>`
      : "";

    card.innerHTML = `
      ${crown}
      <div class="node-id">${n.id}</div>
      <span class="node-role role-${role}">${role}</span>
      <div class="node-meta">
        term: <b>${s ? s.term : "-"}</b><br/>
        log size: <b>${s ? s.logSize : "-"}</b><br/>
        commit idx: <b>${s ? s.commitIndex : "-"}</b><br/>
        port: <b>${n.port}</b>
      </div>
      ${snapshotLine}
      <div class="node-action">${alive ? "click to kill" : "click to restart"}</div>
    `;
    card.onclick = () => toggleNode(n.id, alive);
    container.appendChild(card);
  }
}

async function toggleNode(id, alive) {
  const action = alive ? "kill" : "start";
  await fetchJson(`${CONTROL_BASE}/control/${action}/${id}`, { method: "POST" });
  setStatusLine(`${action === "kill" ? "Killed" : "Restarted"} ${id} (real process ${action}).`);
}

// ---------------- Log visualization ----------------

function renderLogs() {
  const container = document.getElementById("logRows");
  container.innerHTML = "";
  for (const n of nodeList) {
    const s = latestStatus[n.id];
    const row = document.createElement("div");
    row.className = "log-row";
    const cellsHtml = s ? (s.recentEntries || []).map(e =>
      `<div class="log-cell ${e.index <= s.commitIndex ? "committed" : "uncommitted"}" title="idx ${e.index} term ${e.term}"></div>`
    ).join("") : "";
    row.innerHTML = `<div class="label">${n.id}</div><div class="log-cells">${cellsHtml}</div>`;
    container.appendChild(row);
  }
}

// ---------------- Job board ----------------

async function refreshJobs() {
  const s = currentLeaderStatus() ? null : null;
  // Fetch full job list from whichever node is reachable (all nodes converge to the same
  // committed state -- that's the whole point -- so any reachable node's view is valid).
  for (const n of nodeList) {
    if (!latestStatus[n.id]) continue;
    try {
      const data = await fetchJson(n.address + "/jobs");
      renderJobs(data.jobs || []);
      return;
    } catch (e) { /* try next node */ }
  }
}

function renderJobs(jobs) {
  const columns = ["PENDING", "ASSIGNED", "RUNNING", "COMPLETED", "FAILED"];
  for (const col of columns) document.getElementById("col-" + col).innerHTML = "";
  jobs.sort((a, b) => (b.updatedAt || 0) - (a.updatedAt || 0));
  for (const j of jobs) {
    const el = document.getElementById("col-" + j.state);
    if (!el) continue;
    const card = document.createElement("div");
    card.className = "job-card";
    card.innerHTML = `
      <div class="job-payload">${escapeHtml(j.payload || "")}</div>
      <div class="job-meta">${j.assignedWorker ? "worker: " + j.assignedWorker : "unassigned"}${j.version ? " · v" + j.version : ""}</div>
      <div class="job-meta">${j.id.slice(0, 8)}</div>
    `;
    el.appendChild(card);
  }
}

function escapeHtml(s) {
  return s.replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

// ---------------- Workers ----------------

function renderWorkers() {
  const container = document.getElementById("workers");
  container.innerHTML = "";
  let workers = {};
  for (const n of nodeList) {
    const s = latestStatus[n.id];
    if (s && s.workers && Object.keys(s.workers).length > 0) { workers = s.workers; break; }
  }
  const ids = Object.keys(workers);
  if (ids.length === 0) {
    container.innerHTML = '<span class="job-meta">No workers registered yet -- start one with run-worker.sh</span>';
    return;
  }
  for (const id of ids) {
    const w = workers[id];
    const chip = document.createElement("div");
    chip.className = "worker-chip";
    chip.innerHTML = `<span class="worker-dot ${w.alive ? "" : "dead"}"></span> ${id}`;
    container.appendChild(chip);
  }
}

// ---------------- Chaos controls ----------------

document.getElementById("submitJobBtn").onclick = async () => {
  const input = document.getElementById("jobPayload");
  const payload = input.value.trim() || ("job-" + Math.random().toString(36).slice(2, 8));
  const leader = currentLeaderStatus();
  const target = leader ? nodeList.find(n => n.id === leader.id) : nodeList.find(n => latestStatus[n.id]);
  if (!target) { setStatusLine("No reachable node to submit to."); return; }
  try {
    await fetchJson(target.address + "/jobs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ payload })
    });
    setStatusLine(`Submitted job "${payload}".`);
    input.value = "";
  } catch (e) {
    setStatusLine("Submit failed: " + e);
  }
};

document.getElementById("partitionBtn").onclick = async () => {
  if (nodeList.length < 4) return;
  const half = Math.floor(nodeList.length / 2);
  const groupA = nodeList.slice(0, half).map(n => n.id);
  const groupB = nodeList.slice(half).map(n => n.id);
  await Promise.all(nodeList.map(n => {
    const blocked = groupA.includes(n.id) ? groupB : groupA;
    return fetchJson(n.address + "/admin/partition", {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ blockedPeers: blocked })
    }).catch(() => {});
  }));
  partitioned = true;
  document.getElementById("partitionBtn").disabled = true;
  document.getElementById("healBtn").disabled = false;
  setStatusLine(`Partitioned into {${groupA.join(",")}} vs {${groupB.join(",")}}. Minority side should stall.`);
};

document.getElementById("healBtn").onclick = async () => {
  await Promise.all(nodeList.map(n => fetchJson(n.address + "/admin/heal", { method: "POST" }).catch(() => {})));
  partitioned = false;
  document.getElementById("partitionBtn").disabled = false;
  document.getElementById("healBtn").disabled = true;
  setStatusLine("Partition healed. Minority side should catch up.");
};

function setStatusLine(msg) {
  document.getElementById("statusLine").textContent = msg + "  (" + new Date().toLocaleTimeString() + ")";
}

// ---------------- Main loop ----------------

async function tick() {
  try {
    await refreshNodeList();
    await refreshStatuses();
    renderNodes();
    renderLogs();
    renderWorkers();
    await refreshJobs();
    if (!document.getElementById("statusLine").dataset.userSet) {
      const leader = currentLeaderStatus();
      setStatusLine(leader ? `Leader: ${leader.id} (term ${leader.term})` : "No leader currently elected...");
    }
  } catch (e) {
    setStatusLine("Dashboard error: " + e);
  }
}

tick();
setInterval(tick, POLL_MS);
