const STORAGE_KEYS = {
  apiBase: "dag_cp_api_base",
  lastRunId: "dag_cp_last_run_id",
  dagDraft: "dag_cp_dag_draft",
  authToken: "dag_auth_token",
  authUser: "dag_auth_user",
};

const apiBaseInput = document.getElementById("apiBaseInput");
const saveApiBtn = document.getElementById("saveApiBtn");
const refreshAllBtn = document.getElementById("refreshAllBtn");
const refreshPolicyBtn = document.getElementById("refreshPolicyBtn");
const openAuthBtn = document.getElementById("openAuthBtn");
const closeAuthBtn = document.getElementById("closeAuthBtn");
const logoutBtn = document.getElementById("logoutBtn");
const authModal = document.getElementById("authModal");
const modalTabLogin = document.getElementById("modalTabLogin");
const modalTabSignup = document.getElementById("modalTabSignup");
const modalAuthForm = document.getElementById("modalAuthForm");
const modalAuthSubmit = document.getElementById("modalAuthSubmit");
const modalAuthError = document.getElementById("modalAuthError");
const hostPolicyBar = document.getElementById("hostPolicyBar");
const templateButtons = document.getElementById("templateButtons");
const dagJsonInput = document.getElementById("dagJsonInput");
const registerDagBtn = document.getElementById("registerDagBtn");
const loadSampleBtn = document.getElementById("loadSampleBtn");
const clearDraftBtn = document.getElementById("clearDraftBtn");
const dagSearchInput = document.getElementById("dagSearchInput");
const dagCountBadge = document.getElementById("dagCountBadge");
const statusMessage = document.getElementById("statusMessage");
const dagsList = document.getElementById("dagsList");
const runIdInput = document.getElementById("runIdInput");
const inspectRunBtn = document.getElementById("inspectRunBtn");
const runStatusBadge = document.getElementById("runStatusBadge");
const dagGraphView = document.getElementById("dagGraphView");
const taskDetailPanel = document.getElementById("taskDetailPanel");
const runJsonView = document.getElementById("runJsonView");
const workersList = document.getElementById("workersList");
const workerCountBadge = document.getElementById("workerCountBadge");

let isRefreshing = false;
let cachedDags = [];
let currentRunData = null;
let selectedTaskId = null;
let authMode = "login";

const DAG_TEMPLATES = {
  etl: {
    label: "ETL Pipeline",
    dag: {
      dag_id: "etl_pipeline",
      description: "Extract, transform, validate, and load pipeline",
      cron: null,
      enabled: true,
      tasks: [
        { task_id: "extract", handler: "echo", depends_on: [], payload: { source: "api" }, max_retries: 3 },
        { task_id: "transform", handler: "sleep_job", depends_on: ["extract"], payload: { seconds: 2 }, max_retries: 2 },
        { task_id: "validate", handler: "echo", depends_on: ["transform"], payload: { schema: "v1" }, max_retries: 2 },
        { task_id: "load", handler: "echo", depends_on: ["validate"], payload: { target: "warehouse" }, max_retries: 2 },
      ],
    },
  },
  fanout: {
    label: "Fan-Out / Fan-In",
    dag: {
      dag_id: "fanout_fanin",
      description: "Parallel branches merging into a single aggregator",
      cron: null,
      enabled: true,
      tasks: [
        { task_id: "seed", handler: "echo", depends_on: [], payload: { batch: "daily" }, max_retries: 2 },
        { task_id: "branch_a", handler: "sleep_job", depends_on: ["seed"], payload: { seconds: 2 }, max_retries: 2 },
        { task_id: "branch_b", handler: "sleep_job", depends_on: ["seed"], payload: { seconds: 3 }, max_retries: 2 },
        { task_id: "branch_c", handler: "echo", depends_on: ["seed"], payload: { part: "c" }, max_retries: 2 },
        { task_id: "aggregate", handler: "echo", depends_on: ["branch_a", "branch_b", "branch_c"], payload: { merge: true }, max_retries: 2 },
      ],
    },
  },
  ml: {
    label: "ML Training",
    dag: {
      dag_id: "ml_training_flow",
      description: "Dataset prep, feature build, training, evaluation, publish",
      cron: null,
      enabled: true,
      tasks: [
        { task_id: "ingest_data", handler: "echo", depends_on: [], payload: { dataset: "events" }, max_retries: 2 },
        { task_id: "build_features", handler: "sleep_job", depends_on: ["ingest_data"], payload: { seconds: 2 }, max_retries: 2 },
        { task_id: "train_model", handler: "sleep_job", depends_on: ["build_features"], payload: { seconds: 4 }, max_retries: 1 },
        { task_id: "evaluate", handler: "echo", depends_on: ["train_model"], payload: { metric: "f1" }, max_retries: 2 },
        { task_id: "register_model", handler: "echo", depends_on: ["evaluate"], payload: { stage: "prod" }, max_retries: 2 },
      ],
    },
  },
  cicd: {
    label: "CI/CD Deploy",
    dag: {
      dag_id: "cicd_deploy",
      description: "Lint, parallel tests, build artifact, and deploy",
      cron: null,
      enabled: true,
      tasks: [
        { task_id: "lint", handler: "echo", depends_on: [], payload: { tool: "ruff" }, max_retries: 1 },
        { task_id: "unit_tests", handler: "sleep_job", depends_on: ["lint"], payload: { seconds: 2 }, max_retries: 2 },
        { task_id: "security_scan", handler: "echo", depends_on: ["lint"], payload: { scanner: "bandit" }, max_retries: 1 },
        { task_id: "build_image", handler: "sleep_job", depends_on: ["unit_tests", "security_scan"], payload: { seconds: 2 }, max_retries: 2 },
        { task_id: "deploy_prod", handler: "echo", depends_on: ["build_image"], payload: { env: "production" }, max_retries: 1 },
      ],
    },
  },
  diamond: {
    label: "Diamond DAG",
    dag: {
      dag_id: "diamond_workflow",
      description: "Classic 4-node diamond dependency graph",
      cron: null,
      enabled: true,
      tasks: [
        { task_id: "start", handler: "echo", depends_on: [], payload: { role: "root" }, max_retries: 2 },
        { task_id: "left", handler: "sleep_job", depends_on: ["start"], payload: { seconds: 2 }, max_retries: 2 },
        { task_id: "right", handler: "sleep_job", depends_on: ["start"], payload: { seconds: 2 }, max_retries: 2 },
        { task_id: "join", handler: "echo", depends_on: ["left", "right"], payload: { role: "sink" }, max_retries: 2 },
      ],
    },
  },
  cron: {
    label: "Cron 1m Job",
    dag: {
      dag_id: "cron_heartbeat",
      description: "Runs automatically every minute via core.scheduler",
      cron: "* * * * *",
      enabled: true,
      tasks: [
        { task_id: "check_status", handler: "echo", depends_on: [], payload: { schedule: "1m" }, max_retries: 2 },
        { task_id: "record_metric", handler: "echo", depends_on: ["check_status"], payload: { status: "ok" }, max_retries: 2 },
      ],
    },
  },
};

const SAMPLE_DAG = JSON.stringify(
  {
    dag_id: "sample_pipeline",
    description: "Demo DAG with dependent tasks",
    cron: null,
    enabled: true,
    tasks: [
      { task_id: "extract", handler: "echo", depends_on: [], payload: { step: "extract" }, max_retries: 3 },
      { task_id: "transform", handler: "sleep_job", depends_on: ["extract"], payload: { seconds: 2 }, max_retries: 2 },
      { task_id: "load", handler: "echo", depends_on: ["transform"], payload: { step: "load" }, max_retries: 2 },
    ],
  },
  null,
  2
);

function escapeHtml(value) {
  return String(value ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function getApiBase() {
  const custom = (apiBaseInput.value || "").trim();
  if (custom) {
    return custom.replace(/\/+$/, "");
  }
  if (window.location.port === "8000") {
    return window.location.origin;
  }
  return `${window.location.protocol}//${window.location.hostname}:8000`;
}

function getAuthToken() {
  return localStorage.getItem(STORAGE_KEYS.authToken) || "";
}

function syncAuthButtons() {
  const token = getAuthToken();
  const rawUser = localStorage.getItem(STORAGE_KEYS.authUser);
  let username = "";
  if (rawUser) {
    try {
      username = JSON.parse(rawUser)?.username || "";
    } catch {}
  }
  if (openAuthBtn) openAuthBtn.style.display = token ? "none" : "inline-flex";
  if (logoutBtn) {
    logoutBtn.style.display = token ? "inline-flex" : "none";
    logoutBtn.textContent = username ? `Logout (${username})` : "Logout";
  }
}

function setAuthMode(nextMode) {
  authMode = nextMode;
  if (modalTabLogin) modalTabLogin.classList.toggle("primary", nextMode === "login");
  if (modalTabSignup) modalTabSignup.classList.toggle("primary", nextMode === "signup");
  if (modalAuthSubmit) modalAuthSubmit.textContent = nextMode === "login" ? "Sign In" : "Create Account";
  if (modalAuthError) modalAuthError.textContent = "";
}

function openAuthModal(mode = "login") {
  setAuthMode(mode);
  if (authModal) authModal.style.display = "grid";
}

function closeAuthModal() {
  if (authModal) authModal.style.display = "none";
}

function clearAuthAndPrompt() {
  localStorage.removeItem(STORAGE_KEYS.authToken);
  localStorage.removeItem(STORAGE_KEYS.authUser);
  syncAuthButtons();
  openAuthModal("login");
}

function buildHeaders(optionsHeaders = {}) {
  const headers = new Headers(optionsHeaders || {});
  const token = getAuthToken();
  if (token && !headers.has("Authorization")) {
    headers.set("Authorization", `Bearer ${token}`);
  }
  return headers;
}

function setStatus(msg) {
  statusMessage.textContent = msg;
}

async function apiFetch(path, options = {}) {
  const res = await fetch(`${getApiBase()}${path}`, {
    cache: "no-store",
    ...options,
    headers: buildHeaders(options.headers),
  });
  if (res.status === 401) {
    clearAuthAndPrompt();
    throw new Error("Authentication required. Please sign in.");
  }
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(data.detail ? JSON.stringify(data.detail) : `HTTP ${res.status}`);
  }
  return data;
}

function renderTemplateButtons() {
  if (!templateButtons) return;
  templateButtons.innerHTML = "";
  for (const [key, item] of Object.entries(DAG_TEMPLATES)) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "template-btn";
    btn.textContent = item.label;
    btn.dataset.template = key;
    btn.addEventListener("click", () => {
      const json = JSON.stringify(item.dag, null, 2);
      dagJsonInput.value = json;
      localStorage.setItem(STORAGE_KEYS.dagDraft, json);
      setStatus(`Loaded template: ${item.label} (${item.dag.dag_id}). Click "Save DAG" to register.`);
    });
    templateButtons.appendChild(btn);
  }
}

function restoreFromStorage() {
  const savedApi = localStorage.getItem(STORAGE_KEYS.apiBase);
  if (savedApi) {
    apiBaseInput.value = savedApi;
  }
  const savedRunId = localStorage.getItem(STORAGE_KEYS.lastRunId);
  if (savedRunId) {
    runIdInput.value = savedRunId;
  }
  const savedDraft = localStorage.getItem(STORAGE_KEYS.dagDraft);
  dagJsonInput.value = savedDraft || SAMPLE_DAG;
  syncAuthButtons();
}

async function logoutOperator() {
  try {
    if (getAuthToken()) {
      await fetch(`${getApiBase()}/auth/logout`, {
        method: "POST",
        cache: "no-store",
        headers: buildHeaders(),
      });
    }
  } finally {
    localStorage.removeItem(STORAGE_KEYS.authToken);
    localStorage.removeItem(STORAGE_KEYS.authUser);
    syncAuthButtons();
    setStatus("Signed out.");
  }
}

async function fetchHostPolicy() {
  if (!hostPolicyBar) return;
  try {
    const p = await apiFetch("/system/host-policy");
    const tier = String(p.tier || "balanced").toLowerCase();
    hostPolicyBar.innerHTML = `
      <span class="policy-badge tier-${escapeHtml(tier)}">PC Tier: ${escapeHtml(tier.toUpperCase())}</span>
      <span class="policy-meta">${escapeHtml(p.cpu_count)} vCPU · ${escapeHtml(p.ram_gb)} GB RAM (${escapeHtml(p.available_ram_gb)} GB free)</span>
      <span class="policy-meta">CPU ${escapeHtml(p.cpu_load_pct)}% · Concurrency ${escapeHtml(p.max_concurrency)} · Poll ${escapeHtml(p.poll_interval_sec)}s</span>
    `;
  } catch (err) {
    hostPolicyBar.innerHTML = `<span class="policy-meta policy-warn">Host policy unavailable: ${escapeHtml(err.message)}</span>`;
  }
}

async function fetchDags() {
  const dags = await apiFetch("/dags");
  cachedDags = Array.isArray(dags) ? dags : [];
  dagCountBadge.textContent = String(cachedDags.length);
  renderDags(cachedDags);
}

function renderDags(dags) {
  const query = (dagSearchInput?.value || "").trim().toLowerCase();
  const filtered = query
    ? dags.filter((d) => {
        const inId = String(d.dag_id || "").toLowerCase().includes(query);
        const inHandlers = (d.tasks || []).some(
          (t) =>
            String(t.handler || "").toLowerCase().includes(query) ||
            String(t.task_id || "").toLowerCase().includes(query)
        );
        return inId || inHandlers;
      })
    : dags;

  dagsList.innerHTML = "";
  if (!filtered.length) {
    dagsList.innerHTML = `<div class="meta">${query ? "No matching DAGs." : "No DAGs registered yet."}</div>`;
    return;
  }

  for (const dag of filtered) {
    const row = document.createElement("div");
    row.className = "item";

    const taskCount = Number(dag.tasks?.length || 0);
    const cronLabel = dag.cron || "manual";
    const info = document.createElement("div");
    info.innerHTML = `
      <strong>${escapeHtml(dag.dag_id)}</strong>
      <div class="meta">${taskCount} tasks · schedule: ${escapeHtml(cronLabel)}</div>
    `;

    const triggerBtn = document.createElement("button");
    triggerBtn.type = "button";
    triggerBtn.textContent = "Trigger";
    triggerBtn.className = "primary";
    triggerBtn.addEventListener("click", () => triggerDag(dag.dag_id, triggerBtn));

    row.appendChild(info);
    row.appendChild(triggerBtn);
    dagsList.appendChild(row);
  }
}

async function registerDag() {
  localStorage.setItem(STORAGE_KEYS.dagDraft, dagJsonInput.value);
  let parsed;
  try {
    parsed = JSON.parse(dagJsonInput.value);
  } catch (err) {
    setStatus(`Invalid JSON: ${err.message}`);
    return;
  }

  try {
    const data = await apiFetch("/dags", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(parsed),
    });
    setStatus(`Saved DAG: ${data.dag_id || parsed.dag_id}`);
    await fetchDags();
  } catch (err) {
    setStatus(`Error saving DAG: ${err.message}`);
  }
}

async function triggerDag(dagId, btnEl) {
  if (btnEl) btnEl.disabled = true;
  try {
    const data = await apiFetch(`/dags/${encodeURIComponent(dagId)}/trigger`, {
      method: "POST",
    });
    runIdInput.value = data.dag_run_id;
    selectedTaskId = null;
    localStorage.setItem(STORAGE_KEYS.lastRunId, data.dag_run_id);
    setStatus(`Triggered ${dagId} -> run ${data.dag_run_id}`);
    await inspectRun();
  } catch (err) {
    setStatus(`Error triggering DAG: ${err.message}`);
  } finally {
    if (btnEl) btnEl.disabled = false;
  }
}

async function retryTaskRun(runId, btnEl) {
  if (btnEl) btnEl.disabled = true;
  try {
    setStatus(`Re-queueing task ${String(runId).slice(0, 8)}...`);
    await apiFetch(`/tasks/${encodeURIComponent(runId)}/retry`, { method: "POST" });
    setStatus(`Re-queued task ${runId}`);
    await inspectRun();
  } catch (err) {
    setStatus(`Retry failed: ${err.message}`);
  } finally {
    if (btnEl) btnEl.disabled = false;
  }
}
window.retryTaskRun = retryTaskRun;

function renderTaskDetail(task) {
  if (!taskDetailPanel) return;
  if (!task) {
    taskDetailPanel.innerHTML = `<div class="meta">Select a task node above to inspect handler, payload, result, error, or retry.</div>`;
    return;
  }

  const status = String(task.status || "UNKNOWN");
  const canRetry = status === "FAILED" || status === "DEAD_LETTER";

  taskDetailPanel.innerHTML = `
    <div class="detail-header">
      <div>
        <strong>${escapeHtml(task.task_id)}</strong>
        <span class="meta">· handler: <code>${escapeHtml(task.handler || "—")}</code></span>
      </div>
      <span class="meta">worker: ${escapeHtml(task.worker_id || "—")}</span>
    </div>
    <div class="detail-meta-row">
      <span class="meta">attempt: ${escapeHtml(task.attempt)}/${escapeHtml(task.max_retries)}</span>
      <span class="meta">started: ${escapeHtml(task.started_at || "—")}</span>
      <span class="meta">finished: ${escapeHtml(task.finished_at || "—")}</span>
    </div>
    ${task.error ? `<div class="error-callout"><strong>Error:</strong> ${escapeHtml(task.error)}</div>` : ""}
    <div class="detail-blocks">
      <div>
        <div class="meta"><strong>Payload</strong></div>
        <pre class="mini-pre">${escapeHtml(JSON.stringify(task.payload ?? {}, null, 2))}</pre>
      </div>
      <div>
        <div class="meta"><strong>Result</strong></div>
        <pre class="mini-pre">${escapeHtml(JSON.stringify(task.result ?? null, null, 2))}</pre>
      </div>
    </div>
    <div class="btn-row" id="detailActions"></div>
  `;

  if (canRetry) {
    const actions = taskDetailPanel.querySelector("#detailActions");
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "btn-sm primary";
    btn.textContent = "Retry Task";
    btn.addEventListener("click", () => retryTaskRun(task.run_id, btn));
    actions.appendChild(btn);
  }
}

async function inspectRun() {
  const runId = runIdInput.value.trim();
  if (!runId) {
    localStorage.removeItem(STORAGE_KEYS.lastRunId);
    runStatusBadge.textContent = "IDLE";
    renderTaskDetail(null);
    return;
  }

  const res = await fetch(`${getApiBase()}/runs/${encodeURIComponent(runId)}`, {
    cache: "no-store",
    headers: buildHeaders(),
  });
  if (res.status === 401) {
    clearAuthAndPrompt();
    return;
  }
  if (res.status === 404) {
    localStorage.removeItem(STORAGE_KEYS.lastRunId);
    currentRunData = null;
    runStatusBadge.textContent = "404";
    dagGraphView.textContent = `Run "${runId}" not found (404). Trigger a DAG to load a valid run.`;
    runJsonView.textContent = "{}";
    renderTaskDetail(null);
    return;
  }
  if (!res.ok) {
    dagGraphView.textContent = `Error loading run (${res.status})`;
    return;
  }

  localStorage.setItem(STORAGE_KEYS.lastRunId, runId);
  const runData = await res.json();
  currentRunData = runData;
  runStatusBadge.textContent = String(runData.status || "UNKNOWN");
  runJsonView.textContent = JSON.stringify(runData, null, 2);

  dagGraphView.innerHTML = "";
  const tasks = Object.values(runData.task_runs || {});
  if (!tasks.length) {
    dagGraphView.textContent = "No task runs in this DAG run.";
    renderTaskDetail(null);
    return;
  }

  for (const t of tasks) {
    const status = String(t.status || "UNKNOWN");
    const node = document.createElement("div");
    node.className = `node ${escapeHtml(status)}${selectedTaskId === t.task_id ? " selected" : ""}`;
    node.addEventListener("click", () => {
      selectedTaskId = t.task_id;
      inspectRun();
    });

    const title = document.createElement("strong");
    title.textContent = t.task_id;

    const badge = document.createElement("div");
    badge.textContent = status;

    const meta = document.createElement("div");
    meta.className = "meta";
    meta.textContent = `attempt: ${t.attempt}/${t.max_retries}`;

    node.appendChild(title);
    node.appendChild(badge);
    node.appendChild(meta);

    if (status === "FAILED" || status === "DEAD_LETTER") {
      const retryBtn = document.createElement("button");
      retryBtn.type = "button";
      retryBtn.className = "btn-sm";
      retryBtn.textContent = "Retry Task";
      retryBtn.addEventListener("click", (ev) => {
        ev.stopPropagation();
        selectedTaskId = t.task_id;
        retryTaskRun(t.run_id, retryBtn);
      });
      node.appendChild(retryBtn);
    }

    dagGraphView.appendChild(node);
  }

  const activeTask =
    tasks.find((t) => t.task_id === selectedTaskId) ||
    tasks.find((t) => t.status === "FAILED" || t.status === "DEAD_LETTER") ||
    tasks[0];
  if (activeTask) {
    selectedTaskId = activeTask.task_id;
    renderTaskDetail(activeTask);
  }
}

async function fetchWorkers() {
  const workers = await apiFetch("/workers");
  const list = Array.isArray(workers) ? workers : [];
  workerCountBadge.textContent = String(list.length);
  workersList.innerHTML = "";

  if (!list.length) {
    workersList.innerHTML = '<div class="meta">No active workers reporting heartbeats.</div>';
    return;
  }

  for (const w of list) {
    const row = document.createElement("div");
    row.className = "item";
    row.innerHTML = `
      <div>
        <strong>${escapeHtml(w.worker_id)}</strong>
        <div class="meta">active task: ${escapeHtml(w.active_task_run_id || "idle")}</div>
      </div>
      <span class="meta">PID ${escapeHtml(w.pid)}</span>
    `;
    workersList.appendChild(row);
  }
}

async function refreshAll() {
  if (isRefreshing) return;
  isRefreshing = true;
  try {
    await Promise.all([fetchDags(), fetchWorkers(), fetchHostPolicy()]);
    if (runIdInput.value.trim()) {
      await inspectRun();
    }
  } catch (err) {
    setStatus(`Refresh failed: ${err.message}`);
  } finally {
    isRefreshing = false;
  }
}

saveApiBtn.addEventListener("click", () => {
  localStorage.setItem(STORAGE_KEYS.apiBase, getApiBase());
  setStatus(`Connected to ${getApiBase()}`);
  refreshAll();
});

refreshAllBtn.addEventListener("click", refreshAll);
refreshPolicyBtn.addEventListener("click", fetchHostPolicy);
if (openAuthBtn) openAuthBtn.addEventListener("click", () => openAuthModal("login"));
if (closeAuthBtn) closeAuthBtn.addEventListener("click", closeAuthModal);
if (modalTabLogin) modalTabLogin.addEventListener("click", () => setAuthMode("login"));
if (modalTabSignup) modalTabSignup.addEventListener("click", () => setAuthMode("signup"));
if (logoutBtn) logoutBtn.addEventListener("click", logoutOperator);

if (modalAuthForm) {
  modalAuthForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    modalAuthError.textContent = "";
    modalAuthSubmit.disabled = true;
    try {
      const res = await fetch(`${getApiBase()}/auth/${authMode}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          username: document.getElementById("modalUsername").value.trim(),
          password: document.getElementById("modalPassword").value,
        }),
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        modalAuthError.textContent = data.detail || "Authentication failed.";
        return;
      }
      localStorage.setItem(STORAGE_KEYS.authToken, data.token);
      localStorage.setItem(STORAGE_KEYS.authUser, JSON.stringify({ username: data.username, role: data.role }));
      closeAuthModal();
      syncAuthButtons();
      setStatus(`Signed in as ${data.username}`);
      refreshAll();
    } catch {
      modalAuthError.textContent = "Failed to reach API.";
    } finally {
      modalAuthSubmit.disabled = false;
    }
  });
}

if (authModal) {
  authModal.addEventListener("click", (e) => {
    if (e.target === authModal) closeAuthModal();
  });
}

registerDagBtn.addEventListener("click", registerDag);
inspectRunBtn.addEventListener("click", inspectRun);
dagSearchInput.addEventListener("input", () => renderDags(cachedDags));
loadSampleBtn.addEventListener("click", () => {
  dagJsonInput.value = SAMPLE_DAG;
  localStorage.setItem(STORAGE_KEYS.dagDraft, SAMPLE_DAG);
});
if (clearDraftBtn) {
  clearDraftBtn.addEventListener("click", () => {
    dagJsonInput.value = "";
    localStorage.removeItem(STORAGE_KEYS.dagDraft);
    setStatus("Draft cleared.");
  });
}
dagJsonInput.addEventListener("input", () => {
  localStorage.setItem(STORAGE_KEYS.dagDraft, dagJsonInput.value);
});

renderTemplateButtons();
restoreFromStorage();
refreshAll();
setInterval(refreshAll, 3000);