"use strict";

const byId = (id) => document.getElementById(id);
const show = (id, visible) => { byId(id).hidden = !visible; };
const text = (id, value) => { byId(id).textContent = value; };
const display = (value) => value === null || value === undefined || value === "" ? "—" : value;

let session = null;
let snapshot = null;
let preview = null;
let running = false;
let pending = null;
let clusterSequence = 0;
let clusterSnapshot = null;
let publishing = false;

const errors = {
  invalid_admin_key: "管理员 Key 无效。",
  insufficient_admin_role: "当前角色没有变更权限。",
  management_unavailable: "未能确认操作结果，请刷新状态后重试。",
  invalid_config: "配置内容或账号凭证校验失败。",
  revision_conflict: "配置版本已变更，请刷新状态后重新预览。",
  restart_required: "此配置需要重启才能生效。",
  invalid_usage_query: "查询条件无效。",
};

async function api(path, { body, current = session } = {}) {
  const headers = { Authorization: `Bearer ${current.key}` };
  if (body) headers["Content-Type"] = "application/json";
  const response = await fetch(`/admin/v1/${path}`, {
    headers,
    method: body ? "POST" : "GET",
    body: body ? JSON.stringify(body) : undefined,
    cache: "no-store",
    redirect: "error",
    signal: current.controller.signal,
  });
  const result = await response.json();
  if (!response.ok) {
    const suffix = response.headers.get("x-request-id");
    const message = errors[result.error?.code] || `请求失败（${response.status}）。`;
    throw new Error(suffix ? `${message} 请求 ID ${suffix}` : message);
  }
  return result;
}

function rows(selector, data, values, columns) {
  const body = document.querySelector(`${selector} tbody`);
  const fragment = document.createDocumentFragment();
  for (const entry of data) {
    const row = document.createElement("tr");
    values(entry).forEach((value, index) => {
      const cell = document.createElement(index === 0 ? "th" : "td");
      if (index === 0) cell.scope = "row";
      cell.textContent = display(value);
      if (selector === "#accounts" && index === 2 && value !== "available") cell.className = "warn";
      row.append(cell);
    });
    fragment.append(row);
  }
  if (!data.length) {
    const row = document.createElement("tr");
    const cell = document.createElement("td");
    cell.colSpan = columns;
    cell.textContent = "暂无记录";
    row.append(cell);
    fragment.append(row);
  }
  body.replaceChildren(fragment);
}

function setPreview(value) {
  preview = value;
  byId("config-apply").disabled = running || !preview;
  text("config-apply", preview?.staging ? "保存待生效配置" : "应用");
}

function updatePublishButton() {
  const revision = snapshot?.file_cluster_revision;
  byId("cluster-publish").disabled = publishing || !clusterSnapshot
    || !revision || revision === clusterSnapshot.desired.revision;
}

async function updateCluster(current) {
  const sequence = ++clusterSequence;
  clusterSnapshot = null;
  updatePublishButton();
  text("cluster-result", "正在读取节点状态…");
  try {
    const result = await api("cluster", { current });
    if (current !== session || sequence !== clusterSequence) return;
    clusterSnapshot = result;
    updatePublishButton();
    const dates = new Intl.DateTimeFormat(document.documentElement.lang, { dateStyle: "short", timeStyle: "medium" });
    rows("#cluster", result.nodes, (node) => [
      node.node_id, node.revision, dates.format(node.last_seen_unix_ms),
    ], 3);
    if (result.desired?.revision) {
      text("cluster-result", `期望版本 ${result.desired.revision}。活跃节点 ${result.nodes.length} 个，待同步 ${result.nodes_pending_revision} 个。`);
    } else {
      text("cluster-result", result.config_drift ? "各节点已应用的配置版本不一致。" : "");
    }
  } catch (error) {
    if (current !== session || sequence !== clusterSequence) return;
    text("cluster-result", error.message);
  }
}

function render(data) {
  if (snapshot?.revision !== data.revision) setPreview(null);
  snapshot = data;
  text("identity", `${data.admin.id} · ${data.admin.role}`);
  text("revision", data.active_revision);
  text("staged-revision", data.config_pending ? data.revision : "");
  show("config-pending", data.config_pending);
  const unavailable = data.accounts.filter((account) => account.state !== "available").length;
  text("summary", `${data.accounts.length} 个账号 · ${unavailable} 个不可用`);
  const qualification = { pending: "资格待确认", denied: "资格不符", expired: "资格已过期" };
  rows("#accounts", data.accounts, (a) => [
    a.account, a.upstream, a.state === "qualification_blocked" ? qualification[a.qualification] : a.state,
    a.probe, a.quota_remaining, a.models.join("、"),
  ], 6);
  const discovery = data.model_discovery.filter((account) => account.state !== "disabled");
  const formats = { fresh: "已采集", stale: "上次样本", unobserved: "未采集" };
  rows("#model-discovery", discovery, (account) => [
    `${account.upstream} / ${account.account}`, formats[account.state],
    account.discovered_only.join("、"), account.configured_only.join("、"),
  ], 4);
  show("model-discovery", discovery.length > 0);
  rows("#models", data.models, (m) => [m.alias, m.targets.map((t) => `${t.upstream} / ${t.model}`).join("、")], 2);
  rows("#callers", data.callers, (c) => [c.id, c.models.join("、")], 2);
  const select = byId("usage-caller");
  const selected = select.value;
  select.replaceChildren(...data.callers.map((caller) => new Option(caller.id, caller.id)));
  if (data.callers.some((caller) => caller.id === selected)) select.value = selected;
  byId("usage-query").disabled = !data.callers.length;
  const operator = data.admin.role === "operator";
  show("cluster", data.cluster_enabled === true);
  show("cluster-link", data.cluster_enabled === true);
  show("cluster-publish-actions", operator && data.cluster_enabled === true);
  if (data.cluster_enabled === true) void updateCluster(session);
  show("configuration", operator);
  show("config-link", operator);
}

function clearUsage() {
  show("usage-table", false);
  text("usage-result", "");
  document.querySelector("#usage-table tbody").replaceChildren();
}

byId("login-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const field = byId("admin-key");
  const button = event.currentTarget.querySelector("button");
  const current = { key: field.value, controller: new AbortController() };
  button.disabled = true;
  text("login-result", "正在连接…");
  try {
    const data = await api("status", { current });
    session = current;
    render(data);
    field.value = "";
    show("login", false);
    show("session", true);
    show("console", true);
    byId("refresh").focus();
  } catch (error) {
    text("login-result", error.message);
  } finally {
    button.disabled = false;
  }
});

byId("signout").addEventListener("click", () => {
  session.controller.abort();
  session = null;
  snapshot = null;
  clusterSnapshot = null;
  pending = null;
  setPreview(null);
  byId("config-form").reset();
  byId("usage-form").reset();
  byId("usage-caller").replaceChildren();
  for (const selector of ["#accounts tbody", "#models tbody", "#callers tbody", "#cluster tbody", "#model-discovery tbody"]) {
    document.querySelector(selector).replaceChildren();
  }
  show("config-pending", false);
  for (const id of ["identity", "revision", "staged-revision", "summary", "config-result", "login-result", "notice", "cluster-result", "cluster-publish-result"]) text(id, "");
  clearUsage();
  show("session", false);
  show("console", false);
  show("login", true);
  byId("admin-key").focus();
});

byId("refresh").addEventListener("click", async () => {
  const current = session;
  const button = byId("refresh");
  button.disabled = true;
  show("notice", true);
  text("notice", "正在刷新…");
  try {
    const data = await api("status", { current });
    if (current === session) {
      render(data);
      text("notice", "状态已刷新。");
    }
  } catch (error) {
    if (current === session) text("notice", error.message);
  } finally {
    button.disabled = false;
  }
});

byId("usage-caller").addEventListener("change", clearUsage);
byId("usage-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const current = session;
  const button = byId("usage-query");
  const caller = byId("usage-caller").value;
  const params = new URLSearchParams({ caller });
  const requestId = byId("usage-request").value.trim();
  if (requestId) params.set("request_id", requestId);
  button.disabled = true;
  clearUsage();
  text("usage-result", "正在查询…");
  try {
    const result = await api(`usage?${params}`, { current });
    if (current !== session || caller !== byId("usage-caller").value) return;
    rows("#usage-table", result.data, (r) => [
      r.request_id, r.alias, r.outcome, r.prompt_tokens,
      r.completion_tokens, r.attempts.length,
    ], 6);
    show("usage-table", true);
    text("usage-result", `返回 ${result.data.length} 条记录（最近 100 条）。`);
  } catch (error) {
    if (current === session && caller === byId("usage-caller").value) text("usage-result", error.message);
  } finally {
    if (current === session) button.disabled = false;
  }
});

byId("config-toml").addEventListener("input", () => {
  setPreview(null);
  text("config-result", "");
});

async function change(action, body) {
  const current = session;
  running = true;
  setPreview(null);
  byId("config-preview").disabled = true;
  byId("config-rollback").disabled = true;
  text("config-result", "正在处理…");
  try {
    const result = await api(`config/${action}`, { body, current });
    if (current !== session) return;
    if (action === "preview") {
      if (snapshot.revision !== body.revision || byId("config-toml").value !== body.toml) {
        text("config-result", "内容或版本已变更，请重新预览。");
      } else if (result.restart_required && !result.can_stage) {
        text("config-result", "校验通过。这些字段需要通过配置文件变更。");
      } else {
        setPreview({ ...body, staging: result.can_stage });
        text("config-result", result.can_stage ? "校验通过。保存后，重启时生效。" : `校验通过。目标版本 ${result.revision}`);
      }
    } else {
      const data = await api("status", { current });
      if (current !== session) return;
      render(data);
      if (result.restart_required) {
        text("config-result", "已保存，等待重启生效。");
      } else {
        text("config-result", action === "rollback" ? "配置已回滚。" : "配置已应用。");
      }
    }
  } catch (error) {
    if (current === session) text("config-result", error.message);
  } finally {
    running = false;
    byId("config-preview").disabled = false;
    byId("config-rollback").disabled = false;
    byId("config-apply").disabled = !preview;
  }
}

byId("config-form").addEventListener("submit", (event) => {
  event.preventDefault();
  if (!running) void change("preview", { revision: snapshot.revision, toml: byId("config-toml").value });
});

const dialog = byId("confirm");
function confirm(action, body, title, detail) {
  pending = { action, body };
  text("confirm-title", title);
  text("confirm-detail", detail);
  dialog.returnValue = "";
  dialog.showModal();
}
byId("config-apply").addEventListener("click", () => {
  if (!preview || running) return;
  const { staging, ...body } = preview;
  if (staging) {
    confirm("stage", body, "保存待生效配置？", "网关继续使用当前配置，重启后加载这个版本。");
  } else {
    confirm("apply", body, "应用配置？", "保存后立即更新账号和模型路由目录。");
  }
});
byId("config-rollback").addEventListener("click", () => {
  if (!running) confirm("rollback", { revision: snapshot.revision, allow_stage: true }, "回滚配置？", "恢复上一版账号和模型路由目录，后续请求继续检查当前权限。");
});
async function publishRevision(body) {
  const current = session;
  publishing = true;
  updatePublishButton();
  text("cluster-publish-result", "正在发布…");
  try {
    await api("cluster/desired-revision", { body, current });
    if (current === session) text("cluster-publish-result", "期望版本已发布。");
  } catch (error) {
    if (current === session) text("cluster-publish-result", error.message);
  } finally {
    if (current === session) await updateCluster(current);
    publishing = false;
    updatePublishButton();
  }
}

byId("cluster-publish").addEventListener("click", () => {
  if (byId("cluster-publish").disabled) return;
  const revision = snapshot.file_cluster_revision;
  const body = { revision, expected_generation: clusterSnapshot.desired.generation };
  confirm("publish", body, "发布期望版本？", `目标为 ${revision}。节点继续运行，应用状态将在节点表更新。`);
});

dialog.addEventListener("close", () => {
  const candidate = pending;
  pending = null;
  if (dialog.returnValue !== "confirm" || !candidate || !session) return;
  if (candidate.action === "publish") {
    void publishRevision(candidate.body);
  } else {
    void change(candidate.action, candidate.body);
  }
});
