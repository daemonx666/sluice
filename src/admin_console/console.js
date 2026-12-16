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
  insufficient_admin_scope: "当前管理 Key 没有这项写入范围。",
  identity_not_found: "团队或成员不存在。",
  identity_conflict: "状态冲突：对象已存在、已绑定或已撤销。",
  invalid_identity: "标识无效，只能使用字母、数字、点、下划线和连字符。",
  identity_unavailable: "身份存储暂时不可用，请稍后重试。",
  identity_login_disabled: "未启用对应的登录方式。",
  invalid_admin_origin: "请求来源与站点地址不一致，请从站点地址打开运维台。",
  recent_authentication_required: "这项操作需要最近 5 分钟内登录过，请退出后重新登录。",
  root_required: "只有超级管理员可以执行这项操作。",
  identity_login_denied: "用户名、密码或验证码不正确。",
  identity_rate_limited: "尝试次数过多，请稍后再试。",
};

// Mirrors the server's write-scope map so the console can explain disabled
// actions; the server still enforces every write and answers 403 on mismatch.
const WRITE_SCOPES = {
  preview: "configuration",
  cluster_desired_revision: "configuration",
  // Raw TOML apply, staging and rollback need an operator without write_scopes.
  apply: null,
  stage: null,
  rollback: null,
  identity_team_create: "identity_teams",
  identity_team_revoke: "identity_teams",
  identity_member_create: "identity_members",
  identity_member_revoke: "identity_members",
  identity_key_bind: "identity_keys",
  identity_key_revoke: "identity_keys",
  identity_invitation_issue: "identity_invitations",
  identity_team_role_set: "identity_roles",
  identity_recovery_issue: "identity_recovery",
};
let selectedTeam = null;
let identitySequence = 0;
let teamSequence = 0;
let identityBusy = false;

async function api(path, { body, method, current = session } = {}) {
  // Without a key the browser's site session cookie authenticates instead.
  const headers = current.key ? { Authorization: `Bearer ${current.key}` } : {};
  if (body) headers["Content-Type"] = "application/json";
  const response = await fetch(`/admin/v1/${path}`, {
    headers,
    method: method || (body ? "POST" : "GET"),
    body: body ? JSON.stringify(body) : undefined,
    cache: "no-store",
    redirect: "error",
    signal: current.controller.signal,
  });
  const result = response.status === 204 ? null : await response.json().catch(() => null);
  if (!response.ok) {
    const suffix = response.headers.get("x-request-id");
    const message = errors[result?.error?.code] || `请求失败（${response.status}）。`;
    const error = new Error(suffix ? `${message} 请求 ID ${suffix}` : message);
    error.status = response.status;
    error.code = result?.error?.code;
    throw error;
  }
  return result;
}

function canWrite(action) {
  if (snapshot?.admin.role !== "operator") return false;
  const scopes = snapshot.admin.write_scopes;
  if (!scopes) return true;
  const scope = WRITE_SCOPES[action];
  return Boolean(scope) && (scopes.includes(scope) || (scope.startsWith("identity_") && scopes.includes("identity")));
}

function scopeText(admin) {
  if (admin.role !== "operator") return "只读管理员";
  if (!admin.write_scopes) return "写入范围：全部";
  return admin.write_scopes.length ? `写入范围：${admin.write_scopes.join("、")}` : "写入范围：无（只读）";
}

function applyScopes() {
  for (const element of document.querySelectorAll("[data-scope]")) {
    const allowed = canWrite(element.dataset.scope);
    const form = element.closest("form");
    if (form) {
      form.hidden = !allowed || form.dataset.locked === "1";
      element.disabled = identityBusy;
    } else {
      element.hidden = snapshot?.admin.role !== "operator";
      element.disabled = !allowed || identityBusy;
      element.title = allowed ? "" : "当前管理 Key 没有这项写入范围";
    }
  }
}

function table(selector, data, build, columns) {
  const body = document.querySelector(`${selector} tbody`);
  const fragment = document.createDocumentFragment();
  for (const entry of data) {
    const row = document.createElement("tr");
    build(entry).forEach((value, index) => {
      const cell = document.createElement(index === 0 ? "th" : "td");
      if (index === 0) cell.scope = "row";
      if (value instanceof Node) cell.append(value);
      else cell.textContent = display(value);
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
  const siteRole = { root: "超级管理员", admin: "管理员" }[data.admin.site_role];
  text("identity", `${data.admin.id} · ${siteRole || data.admin.role}`);
  text("admin-scopes", scopeText(data.admin));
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
  show("cluster", data.cluster_enabled === true);
  show("cluster-link", data.cluster_enabled === true);
  show("cluster-publish-actions", canWrite("cluster_desired_revision") && data.cluster_enabled === true);
  if (data.cluster_enabled === true) void updateCluster(session);
  show("configuration", canWrite("preview"));
  show("config-link", canWrite("preview"));
  show("config-apply", canWrite("apply"));
  show("config-rollback", canWrite("rollback"));
  renderRuntime(data);
  applyScopes();
  void loadIdentity(session);
  void loadDeployments(session);
}

function clearUsage() {
  show("usage-table", false);
  text("usage-result", "");
  document.querySelector("#usage-table tbody").replaceChildren();
}

async function connect(current) {
  const data = await api("status", { current });
  session = current;
  render(data);
  byId("admin-key").value = "";
  show("login", false);
  show("session", true);
  show("console", true);
  byId("refresh").focus();
}

byId("login-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const button = event.currentTarget.querySelector("button");
  const current = { key: byId("admin-key").value, controller: new AbortController() };
  button.disabled = true;
  text("login-result", "正在连接…");
  try {
    await connect(current);
  } catch (error) {
    text("login-result", error.status === 401 && !current.key ? "请先用站点账号登录，或填写管理员 Key。" : error.message);
  } finally {
    button.disabled = false;
  }
});

async function localAuth(path, body) {
  const response = await fetch(`/v1/auth/local/${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
    cache: "no-store",
    redirect: "error",
  });
  const result = await response.json().catch(() => null);
  if (!response.ok) {
    throw new Error(errors[result?.error?.code] || `登录失败（${response.status}）。`);
  }
  return result;
}

byId("account-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const button = event.currentTarget.querySelector("button");
  button.disabled = true;
  text("login-result", "正在验证…");
  try {
    await localAuth("login", { login: byId("account-login").value.trim(), password: byId("account-password").value });
    byId("account-password").value = "";
    show("account-form", false);
    show("account-code-form", true);
    text("login-result", "");
    byId("account-code").focus();
  } catch (error) {
    text("login-result", error.message);
  } finally {
    button.disabled = false;
  }
});

byId("account-code-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const button = event.currentTarget.querySelector("button");
  button.disabled = true;
  text("login-result", "正在登录…");
  try {
    await localAuth("totp/verify", { code: byId("account-code").value.trim() });
    byId("account-code").value = "";
    show("account-code-form", false);
    show("account-form", true);
    text("login-result", "");
    await connect({ key: "", controller: new AbortController() });
  } catch (error) {
    text("login-result", error.status === 401 ? "该账号没有后台权限。" : error.message);
  } finally {
    button.disabled = false;
  }
});

byId("signout").addEventListener("click", () => {
  session.controller.abort();
  if (!session.key) {
    fetch("/v1/auth/logout", { method: "POST", cache: "no-store", redirect: "error" }).catch(() => {});
  }
  session = null;
  snapshot = null;
  clusterSnapshot = null;
  pending = null;
  setPreview(null);
  byId("config-form").reset();
  byId("usage-form").reset();
  byId("usage-caller").replaceChildren();
  for (const selector of ["#accounts tbody", "#models tbody", "#callers tbody", "#cluster tbody", "#model-discovery tbody",
    "#teams tbody", "#members tbody", "#canaries tbody", "#runtime-stats tbody", "#deployments tbody"]) {
    document.querySelector(selector).replaceChildren();
  }
  selectedTeam = null;
  identitySequence++;
  teamSequence++;
  closeOneTime();
  for (const form of ["team-form", "member-form", "binding-form"]) byId(form).reset();
  byId("runtime-summary").replaceChildren();
  for (const id of ["identity-admin", "identity-link", "team-detail", "deployments", "deployments-link"]) show(id, false);
  for (const id of ["admin-scopes", "identity-result", "member-result", "team-detail-title"]) text(id, "");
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
  if (candidate.run) {
    void candidate.run();
  } else if (candidate.action === "publish") {
    void publishRevision(candidate.body);
  } else {
    void change(candidate.action, candidate.body);
  }
});

const enc = encodeURIComponent;

function confirmAction(title, detail, run) {
  pending = { run };
  text("confirm-title", title);
  text("confirm-detail", detail);
  dialog.returnValue = "";
  dialog.showModal();
}

function button(label, scope, handler, name) {
  const element = document.createElement("button");
  element.type = "button";
  element.textContent = label;
  if (scope) element.dataset.scope = scope;
  if (name) element.setAttribute("aria-label", name);
  element.addEventListener("click", handler);
  return element;
}

function group(...children) {
  const wrap = document.createElement("div");
  wrap.className = "row-actions";
  wrap.append(...children.filter(Boolean));
  return wrap;
}

const state = (record) => record.revoked_at ? "已撤销" : "有效";

function oneTime(label, value) {
  text("one-time-label", label);
  text("one-time-value", value);
  show("one-time", true);
  byId("one-time-value").focus();
}

function closeOneTime() {
  text("one-time-label", "");
  text("one-time-value", "");
  show("one-time", false);
}

// Writes report next to the table that triggered them and move focus there,
// because the triggering row is rebuilt from the server's answer.
async function identityWrite(path, method, body, success, { target = "identity-result", messages = {} } = {}) {
  const current = session;
  if (identityBusy) {
    text(target, "上一个操作仍在处理，请稍候。");
    return null;
  }
  identityBusy = true;
  applyScopes();
  text(target, "正在处理…");
  let outcome = null;
  try {
    const result = await api(path, { current, method, body });
    if (current !== session) return null;
    text(target, success);
    outcome = result ?? true;
  } catch (error) {
    if (current === session) text(target, messages[error.code] || error.message);
  } finally {
    identityBusy = false;
    if (current === session) {
      await loadIdentity(current);
      applyScopes();
      byId(target).focus();
    }
  }
  return outcome;
}

async function loadIdentity(current) {
  const sequence = ++identitySequence;
  try {
    const result = await api("identity/teams", { current });
    if (current !== session || sequence !== identitySequence) return;
    show("identity-admin", true);
    show("identity-link", true);
    table("#teams", result.data, (team) => [
      team.id, state(team), team.member_count, team.key_count,
      group(
        button("查看成员", null, () => void loadTeam(session, team.id, true), `查看成员 ${team.id}`),
        team.revoked_at ? null : button("撤销", "identity_team_revoke", () => confirmAction(
          "撤销团队？", `团队 ${team.id} 的成员、会话和调用方 Key 将立即失效，撤销不能恢复。`,
          async () => { if (await identityWrite(`identity/teams/${enc(team.id)}/revoke`, "POST", null, `团队 ${team.id} 已撤销。`)) closeOneTime(); },
        ), `撤销团队 ${team.id}`),
      ),
    ], 5);
    if (selectedTeam) await loadTeam(current, selectedTeam, false);
    applyScopes();
  } catch (error) {
    if (current !== session || sequence !== identitySequence) return;
    const enabled = error.status !== 404;
    show("identity-admin", enabled);
    show("identity-link", enabled);
    applyScopes();
    if (enabled) text("identity-result", error.message);
  }
}

function keyCell(team, member, locked) {
  const list = document.createElement("div");
  list.className = "row-actions";
  for (const key of member.keys) {
    const label = document.createElement("span");
    label.textContent = `${key.caller}（${state(key)}）`;
    list.append(label);
    if (!key.revoked_at && !locked) {
      list.append(button("撤销", "identity_key_revoke", () => confirmAction(
        "撤销调用方 Key 归属？", `调用方 ${key.caller} 的 Key 将无法再发起请求，撤销不能恢复。`,
        () => identityWrite(`identity/teams/${enc(team)}/members/${enc(member.id)}/keys/${enc(key.caller)}/revoke`, "POST", null,
          `调用方 ${key.caller} 已撤销。`, { target: "member-result" }),
      ), `撤销调用方 ${key.caller}`));
    }
  }
  return member.keys.length ? list : "—";
}

function memberActions(team, member, locked) {
  if (member.revoked_at || locked) return "—";
  const path = `identity/teams/${enc(team)}/members/${enc(member.id)}`;
  const next = member.role === "manager" ? "member" : "manager";
  const label = next === "manager" ? "设为经理" : "取消经理";
  const near = { target: "member-result" };
  return group(
    button(label, "identity_team_role_set",
      () => void identityWrite(`${path}/role`, "PUT", { role: next }, `成员 ${member.id} 角色已更新。`, near), `${label} ${member.id}`),
    button("签发邀请", "identity_invitation_issue", async () => {
      const result = await identityWrite(`${path}/invitation`, "POST", null, `已为 ${member.id} 签发邀请。`, near);
      if (result) oneTime(`成员 ${member.id} 的邀请码，24 小时内有效，只显示一次。`, result.invitation);
    }, `为成员 ${member.id} 签发邀请`),
    button("恢复令牌", "identity_recovery_issue", () => confirmAction(
      "签发恢复令牌？", `请先线下核验 ${member.id} 的身份。成员用令牌重设密码后，其旧会话、验证器、Passkey 和恢复码都会清除。`,
      async () => {
        const result = await identityWrite(`${path}/recovery`, "POST", null, `已为 ${member.id} 签发恢复令牌。`, {
          ...near, messages: { identity_not_found: `成员 ${member.id} 尚无本地登录凭据，无需恢复令牌。` },
        });
        if (result) oneTime(`成员 ${member.id} 的恢复令牌，15 分钟内有效，只显示一次。`, result.recovery_token);
      },
    ), `为成员 ${member.id} 签发恢复令牌`),
    button("撤销", "identity_member_revoke", () => confirmAction(
      "撤销成员？", `成员 ${member.id} 的会话和调用方 Key 将立即失效，撤销不能恢复。`,
      async () => { if (await identityWrite(`${path}/revoke`, "POST", null, `成员 ${member.id} 已撤销。`, near)) closeOneTime(); },
    ), `撤销成员 ${member.id}`),
  );
}

async function loadTeam(current, team, focus) {
  const sequence = ++teamSequence;
  if (team !== selectedTeam) closeOneTime();
  try {
    const detail = await api(`identity/teams/${enc(team)}`, { current });
    if (current !== session || sequence !== teamSequence) return;
    selectedTeam = team;
    show("team-detail", true);
    text("team-detail-title", `团队 ${detail.id}${detail.revoked_at ? "（已撤销）" : ""}`);
    const active = detail.members.filter((member) => !member.revoked_at);
    byId("member-form").dataset.locked = detail.revoked_at ? "1" : "";
    byId("binding-form").dataset.locked = detail.revoked_at || !active.length ? "1" : "";
    const keep = (id, values) => {
      const select = byId(id);
      const previous = select.value;
      select.replaceChildren(...values.map((value) => new Option(value, value)));
      if (values.includes(previous)) select.value = previous;
    };
    keep("binding-member", active.map((member) => member.id));
    keep("binding-caller", snapshot.callers.map((caller) => caller.id));
    const locked = Boolean(detail.revoked_at);
    table("#members", detail.members, (member) => [
      member.id, member.role === "manager" ? "经理" : "成员", state(member),
      keyCell(detail.id, member, locked), memberActions(detail.id, member, locked),
    ], 5);
    applyScopes();
    if (focus) byId("team-detail-title").focus();
  } catch (error) {
    if (current === session && sequence === teamSequence) text("identity-result", error.message);
  }
}

byId("team-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const id = byId("team-new").value.trim();
  if (await identityWrite(`identity/teams/${enc(id)}`, "PUT", null, `团队 ${id} 已创建。`)) {
    byId("team-form").reset();
    selectedTeam = id;
    await loadIdentity(session);
  }
});

byId("member-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  if (!selectedTeam) return;
  const id = byId("member-new").value.trim();
  if (await identityWrite(`identity/teams/${enc(selectedTeam)}/members/${enc(id)}`, "PUT", null, `成员 ${id} 已创建。`, { target: "member-result" })) {
    byId("member-form").reset();
  }
});

byId("binding-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  if (!selectedTeam) return;
  const member = byId("binding-member").value;
  const caller = byId("binding-caller").value;
  await identityWrite(`identity/teams/${enc(selectedTeam)}/members/${enc(member)}/keys/${enc(caller)}`, "PUT", null,
    `调用方 ${caller} 已绑定到 ${member}。`, { target: "member-result" });
});

byId("one-time-close").addEventListener("click", closeOneTime);
byId("one-time-copy").addEventListener("click", async () => {
  try {
    await navigator.clipboard.writeText(byId("one-time-value").textContent);
    text("identity-result", "已复制到剪贴板。");
  } catch {
    text("identity-result", "无法访问剪贴板，请手动选择并复制。");
  }
});

const CACHE_LABELS = {
  entries: "条目", bytes: "字节", pending_entries: "待提交条目", pending_bytes: "待提交字节",
  hits: "命中", misses: "未命中", evictions: "淘汰",
};

function flatten(value, prefix = "", out = []) {
  if (value === null || value === undefined) return out;
  if (Array.isArray(value)) {
    out.push([prefix, value.length ? value.map((item) => typeof item === "object" ? JSON.stringify(item) : item).join("、") : "—"]);
  } else if (typeof value === "object") {
    for (const [key, item] of Object.entries(value)) flatten(item, prefix ? `${prefix}.${key}` : key, out);
  } else {
    out.push([prefix, value]);
  }
  return out;
}

function renderRuntime(data) {
  const facts = [
    ["路由与目录版本", data.routing_revision],
    ["存活目录代数", `${data.catalog_live_generations} / ${data.catalog_max_generations}`],
    ["运行配置版本", data.active_revision],
    ["集群协调", data.cluster_enabled ? "已启用" : "未启用"],
    ["读取时间", new Intl.DateTimeFormat(document.documentElement.lang, { dateStyle: "short", timeStyle: "medium" }).format(Date.now())],
  ];
  byId("runtime-summary").replaceChildren(...facts.map(([term, value]) => {
    const item = document.createElement("div");
    const dt = document.createElement("dt");
    const dd = document.createElement("dd");
    dt.textContent = term;
    dd.textContent = display(value);
    item.append(dt, dd);
    return item;
  }));
  const canaries = [];
  for (const [alias, rules] of Object.entries(data.canaries || {})) {
    const targets = data.models.find((model) => model.alias === alias)?.targets || [];
    rules.forEach((rule, index) => {
      if (!rule) return;
      const target = targets[index];
      canaries.push([alias, target ? `${target.upstream} / ${target.model}` : "—",
        flatten(rule).map(([key, value]) => `${key}=${value}`).join("；")]);
    });
  }
  rows("#canaries", canaries, (row) => row, 3);
  const stats = [];
  for (const [key, value] of flatten(data.response_cache)) stats.push(["精确响应缓存", CACHE_LABELS[key] || key, value]);
  for (const [key, value] of flatten(data.scheduler)) stats.push(["自适应调度", key, value]);
  for (const [key, value] of flatten(data.websocket_lifecycle)) stats.push(["WebSocket 生命周期", key, value]);
  if (!data.response_cache) stats.push(["精确响应缓存", "状态", "未启用"]);
  const shown = stats.slice(0, 300);
  if (stats.length > shown.length) shown.push(["—", "其余项目", `${stats.length - shown.length} 项未显示`]);
  rows("#runtime-stats", shown, (row) => row, 3);
}

async function loadDeployments(current) {
  try {
    const result = await api("model-deployments", { current });
    if (current !== session) return;
    const visible = result.data.length > 0;
    show("deployments", visible);
    show("deployments-link", visible);
    rows("#deployments", result.data, (target) => [target.id, target.engine || "ollama", (target.managed_models || []).join("、")], 3);
  } catch {
    if (current !== session) return;
    show("deployments", false);
    show("deployments-link", false);
  }
}
