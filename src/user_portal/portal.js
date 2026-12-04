const byId = (id) => document.getElementById(id);
const text = (id, value) => { byId(id).textContent = value; };
const themes = window.matchMedia("(prefers-color-scheme: dark)");
const viewNames = {
  market: "模型广场",
  playground: "Playground",
  wallet: "钱包",
  settings: "个人设置",
};
const settingsDefaults = {
  display_name: "",
  default_model: null,
  streaming: true,
  theme: "system",
  persistent: false,
};
const errorMessages = {
  invalid_api_key: "调用方 API Key 无效。",
  wallet_insufficient: "钱包余额不足。",
  wallet_not_found: "此调用方未启用钱包。",
  wallet_unavailable: "钱包暂不可用。",
  budget_exhausted: "已达到调用方日预算。",
  subscription_required: "当前调用方需要有效的订阅。",
  subscription_model_denied: "当前订阅没有授权此模型。",
  subscription_quota_exhausted: "本周期的请求额度已用完。",
  voucher_not_found: "兑换码不可用。",
  invalid_settings_model: "请选择已授权的模型。",
};
const ledgerKinds = {
  adjustment: "人工调整", usage: "调用扣费", payment: "充值",
  subscription_purchase: "订阅购买", voucher: "兑换码", daily_checkin: "签到奖励",
  refund_hold: "退款扣减", refund_release: "退款余额恢复",
  referral_credit: "邀请奖励", referral_reverse: "邀请奖励扣回", referral_restore: "邀请奖励恢复",
};

let session = null;
let announcementsVersion = 0;
let announcementsRefresh;

function element(tag, content, className) {
  const node = document.createElement(tag);
  if (content !== undefined) node.textContent = content;
  if (className) node.className = className;
  return node;
}

async function api(path, key, { method = "GET", body, signal } = {}) {
  const headers = { Authorization: "Bearer " + key };
  if (body !== undefined) headers["Content-Type"] = "application/json";
  const reply = await fetch(path, {
    method, headers, signal, cache: "no-store",
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (!reply.ok) {
    const data = await reply.json().catch(() => null);
    throw new Error(errorMessages[data?.error?.code] ?? ("请求失败，HTTP " + reply.status + "。"));
  }
  return reply;
}

async function json(path, key, options) {
  return (await api(path, key, options)).json();
}

function money(micros, currency) {
  return new Intl.NumberFormat("zh-CN", {
    style: "currency", currency, currencyDisplay: "code", maximumFractionDigits: 6,
  }).format(micros / 1_000_000);
}

function theme() {
  const selected = session?.settings.theme ?? "system";
  document.documentElement.dataset.theme =
    selected === "system" ? (themes.matches ? "dark" : "light") : selected;
}

function activate(view) {
  for (const panel of document.querySelectorAll("[data-panel]")) {
    panel.hidden = panel.id !== view;
  }
  for (const button of document.querySelectorAll("[data-view]")) {
    if (button.dataset.view === view) button.setAttribute("aria-current", "page");
    else button.removeAttribute("aria-current");
  }
  text("view-title", viewNames[view]);
  document.title = viewNames[view] + " · Sluice";
  byId("view-title").focus();
  if (view === "wallet") void loadWallet(session);
}

function renderMarket() {
  const query = byId("model-search").value.trim().toLowerCase();
  const cards = session.models.filter((model) =>
    [model.id, ...model.protocols, ...model.inputs].some((item) => item.toLowerCase().includes(query))
  ).map((model) => {
    const card = element("li", undefined, "model-card");
    card.append(element("h3", model.id));
    card.append(element("p", [...model.protocols, ...model.inputs].join(" · "), "muted"));
    const available = [
      model.chat_stream && "流式对话",
      model.tools && "工具调用",
    ].filter(Boolean);
    if (available.length) card.append(element("p", available.join(" · ")));
    if (model.pricing?.tiers.length) {
      const { currency, tiers } = model.pricing;
      const tier = tiers[0];
      const summary = "每百万 Token · 输入 " + money(tier.input_micros_per_million, currency)
        + " · 输出 " + money(tier.output_micros_per_million, currency);
      card.append(element("p", summary + (tiers.length > 1 ? " 起" : ""), "muted"));
    }
    if (model.upstream_pricing?.length) card.append(element("p", "实际费用可能因上游而异", "muted"));
    if (model.chat) {
      const button = element("button", "在 Playground 使用");
      button.type = "button";
      button.dataset.model = model.id;
      button.setAttribute("aria-label", "在 Playground 使用 " + model.id);
      card.append(button);
    }
    return card;
  });
  byId("model-list").replaceChildren(...cards);
  text("market-result", cards.length ? "" : "没有匹配的模型。");
}

function option(value, label = value) {
  return new Option(label, value);
}

function setModelStream(settings) {
  const model = session.models.find((value) => value.id === byId("play-model").value);
  byId("play-stream").disabled = !model?.chat_stream;
  byId("play-stream").checked = Boolean(model?.chat_stream && settings.streaming);
  byId("send").disabled = !model || Boolean(session.request);
}

function renderSettings() {
  const { settings, caller, models } = session;
  const chat = models.filter((model) => model.chat);
  byId("play-model").replaceChildren(...chat.map((model) => option(model.id)));
  if (chat.some((model) => model.id === settings.default_model)) {
    byId("play-model").value = settings.default_model;
  }
  byId("default-model").replaceChildren(option("", "跟随模型目录"), ...chat.map((model) => option(model.id)));
  byId("default-model").value = chat.some((model) => model.id === settings.default_model)
    ? settings.default_model : "";
  byId("display-name").value = settings.display_name;
  byId("settings-stream").checked = settings.streaming;
  byId("theme").value = settings.theme;
  byId("save-settings").disabled = !settings.persistent;
  text("settings-result", settings.persistent ? "" : "当前网关未启用设置存储。");
  text("account-name", settings.display_name || caller);
  setModelStream(settings);
  theme();
}

function userSignedOut() {
  session?.request?.abort();
  session = null;
  byId("workspace").hidden = true;
  byId("wallet-content").hidden = true;
  byId("identity").hidden = true;
  byId("signin").hidden = false;
  byId("model-search").value = "";
  byId("api-key").value = "";
  byId("prompt").value = "";
  byId("voucher-code").value = "";
  byId("settings-form").reset();
  byId("default-model").replaceChildren();
  byId("play-model").replaceChildren();
  byId("ledger").replaceChildren();
  byId("model-list").replaceChildren();
  byId("stop-request").hidden = true;
  for (const id of ["answer", "play-result", "signin-result", "account-name", "redeem-result", "checkin-result",
    "wallet-available", "wallet-balance", "wallet-held", "wallet-result", "settings-result"]) {
    text(id, "");
  }
  theme();
  document.title = "调用方门户 · Sluice";
  byId("api-key").focus();
  void loadAnnouncements();
}

byId("signin").addEventListener("submit", async (event) => {
  event.preventDefault();
  const key = byId("api-key").value.trim();
  if (!key) return;
  const button = event.submitter;
  button.disabled = true;
  text("signin-result", "");
  try {
    const [market, settings] = await Promise.all([
      json("/v1/marketplace", key),
      json("/v1/settings", key).catch(() => settingsDefaults),
    ]);
    session = { ...market, key, settings, request: null, walletVersion: 0 };
    byId("api-key").value = "";
    byId("signin").hidden = true;
    byId("identity").hidden = false;
    byId("workspace").hidden = false;
    renderMarket();
    renderSettings();
    activate("market");
    void loadAnnouncements(key);
  } catch (error) {
    text("signin-result", error.message);
  } finally {
    button.disabled = false;
  }
});

byId("signout").addEventListener("click", userSignedOut);
for (const button of document.querySelectorAll("[data-view]")) {
  button.addEventListener("click", () => activate(button.dataset.view));
}
byId("model-search").addEventListener("input", renderMarket);
byId("model-list").addEventListener("click", (event) => {
  const selected = event.target.closest("button[data-model]");
  if (!selected) return;
  byId("play-model").value = selected.dataset.model;
  setModelStream(session.settings);
  activate("playground");
});
byId("play-model").addEventListener("change", () => setModelStream(session.settings));

async function appendStream(reply, append) {
  const reader = reply.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  let data = [];
  let finished = false;
  try {
    while (true) {
      const { value, done } = await reader.read();
      buffer += decoder.decode(value, { stream: !done });
      let index = buffer.search(/[\r\n]/);
      while (index !== -1) {
        const newline = buffer[index];
        if (!done && newline === "\r" && index + 1 === buffer.length) break;
        const line = buffer.slice(0, index);
        const width = newline === "\r" && buffer[index + 1] === "\n" ? 2 : 1;
        buffer = buffer.slice(index + width);
        if (line === "") {
          if (data.length) {
            const payload = data.join("\n");
            data = [];
            if (payload === "[DONE]") {
              await reader.cancel();
              return;
            }
            const chunk = JSON.parse(payload);
            if (chunk.error) throw new Error(errorMessages[chunk.error.code] ?? "上游流式请求失败。");
            const choice = chunk.choices?.[0];
            append(choice?.delta?.content);
            if (choice?.finish_reason) finished = true;
          }
        } else if (line.startsWith("data:")) {
          data.push(line.slice(5).replace(/^ /, ""));
        }
        index = buffer.search(/[\r\n]/);
      }
      if (done) {
        if (!finished) throw new Error("流式回复提前结束。");
        return;
      }
    }
  } finally {
    reader.releaseLock();
  }
}

byId("play-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const current = session;
  if (current.request) return;
  const content = byId("prompt").value.trim();
  if (!content) return;
  const request = new AbortController();
  const model = byId("play-model").value;
  const stream = byId("play-stream").checked;
  current.request = request;
  byId("send").disabled = true;
  byId("stop-request").hidden = false;
  text("play-result", "");
  const answer = document.createTextNode("");
  byId("answer").replaceChildren(answer);
  const append = (value) => {
    if (typeof value === "string") answer.appendData(value);
  };
  try {
    const reply = await api("/v1/chat/completions", current.key, {
      method: "POST", signal: request.signal,
      body: { model, messages: [{ role: "user", content }], stream },
    });
    if (stream) await appendStream(reply, append);
    else append((await reply.json()).choices?.[0]?.message?.content);
    if (session === current) text("play-result", answer.data ? "回复完成。" : "模型未返回文本。");
  } catch (error) {
    if (session === current) text("play-result", request.signal.aborted ? "已停止。" : error.message);
  } finally {
    if (session === current) {
      current.request = null;
      byId("send").disabled = !byId("play-model").value;
      byId("stop-request").hidden = true;
    }
  }
});

byId("stop-request").addEventListener("click", () => session.request?.abort());

async function loadWallet(current) {
  const version = ++current.walletVersion;
  const active = () => session === current && current.walletVersion === version;
  text("wallet-result", "");
  try {
    const wallet = await json("/v1/wallet", current.key);
    if (!active()) return;
    text("wallet-available", money(wallet.available_micros, wallet.currency));
    text("wallet-balance", money(wallet.balance_micros, wallet.currency));
    text("wallet-held", money(wallet.held_micros, wallet.currency));
    const entries = wallet.data.map((record) => {
      const item = element("li");
      item.append(element("span", ledgerKinds[record.kind] ?? record.kind),
        element("strong", money(record.delta_micros, wallet.currency)));
      return item;
    });
    byId("ledger").replaceChildren(...entries);
    byId("ledger-empty").hidden = entries.length > 0;
    byId("wallet-checkin").hidden = !wallet.daily_checkin_micros;
    byId("wallet-content").hidden = false;
  } catch (error) {
    if (!active()) return;
    byId("wallet-content").hidden = true;
    text("wallet-result", error.message);
  }
}

byId("daily-checkin").addEventListener("click", async (event) => {
  const current = session;
  const button = event.currentTarget;
  button.disabled = true;
  try {
    const entry = await json("/v1/wallet/check-in", current.key, { method: "POST" });
    if (session !== current) return;
    text("checkin-result", "今日奖励已入账 " + money(entry.delta_micros, entry.currency) + "。");
    void loadWallet(current);
  } catch (error) {
    if (session === current) text("checkin-result", error.message);
  } finally {
    button.disabled = false;
  }
});

byId("redeem-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const current = session;
  const button = event.submitter;
  button.disabled = true;
  try {
    const result = await json("/v1/wallet/redeem", current.key, {
      method: "POST", body: { code: byId("voucher-code").value.trim() },
    });
    if (session !== current) return;
    text("redeem-result", "已入账 " + money(result.amount_micros, result.currency) + "。");
    byId("voucher-code").value = "";
    void loadWallet(current);
  } catch (error) {
    if (session === current) text("redeem-result", error.message);
  } finally {
    button.disabled = false;
  }
});

byId("settings-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const current = session;
  byId("save-settings").disabled = true;
  try {
    const result = await json("/v1/settings", current.key, {
      method: "PUT",
      body: {
        display_name: byId("display-name").value.trim(),
        default_model: byId("default-model").value || null,
        streaming: byId("settings-stream").checked,
        theme: byId("theme").value,
      },
    });
    if (session !== current) return;
    current.settings = result;
    renderSettings();
    text("settings-result", "设置已保存。");
  } catch (error) {
    if (session === current) text("settings-result", error.message);
  } finally {
    if (session === current) byId("save-settings").disabled = !current.settings.persistent;
  }
});

themes.addEventListener("change", theme);
theme();

// The browser session and the caller API key are independent credentials.
let teamEpoch = 0;
let teamActive = false;
let localEnabled = false;
let oidcEnabled = true;
let teamInfo = null;

// Server error codes are stable; only these are worth a specific explanation.
const TEAM_ERRORS = {
  identity_login_denied: "验证未通过，请检查后重试。",
  identity_rate_limited: "尝试次数过多，请稍后再试。",
  identity_login_unavailable: "登录服务暂时不可用，请稍后重试。",
  recent_authentication_required: "请先重新验证身份，验证后 5 分钟内有效。",
  identity_factor_required: "至少需要保留一种验证方式。",
  identity_conflict: "状态冲突：成员已存在、已撤销或已设置登录方式。",
  invalid_password: "密码需要 12 到 1024 个字节。",
  invalid_login_origin: "请求来源无效，请在门户页面中操作。",
  insufficient_team_role: "只有团队经理可以管理成员。",
  identity_not_found: "成员不存在或不属于本团队。",
  invalid_identity: "成员 ID 只能使用字母、数字、点、下划线和连字符。",
};

async function teamApi(path, { method = "GET", body } = {}) {
  const response = await fetch(path, {
    method, cache: "no-store", credentials: "same-origin",
    headers: body === undefined ? {} : { "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (!response.ok) {
    const code = await response.json().then((data) => data?.error?.code, () => undefined);
    const error = new Error(TEAM_ERRORS[code] ?? "请求失败，HTTP " + response.status + "。");
    error.status = response.status;
    error.code = code;
    throw error;
  }
  return response;
}

function clearNewKey() {
  byId("new-key").hidden = true;
  text("new-key-value", "");
}

function clearTeam() {
  teamEpoch++;
  teamActive = false;
  teamInfo = null;
  clearNewKey();
  byId("passkey-list").replaceChildren();
  byId("local-factors").hidden = true;
  byId("oidc-security").hidden = true;
  byId("team-manage").hidden = true;
  byId("manage-list").replaceChildren();
  hideInvite();
  byId("team-session").hidden = true;
  byId("key-list").replaceChildren();
  byId("key-caller").replaceChildren();
  byId("key-create").reset();
  text("team-identity", "");
}

async function loadTeamKeys(epoch) {
  try {
    const result = await (await teamApi("/v1/auth/keys")).json();
    if (!teamActive || epoch !== teamEpoch) return;
    const selected = byId("key-caller").value;
    byId("key-caller").replaceChildren(...result.callers.map((caller) => option(caller)));
    if (result.callers.includes(selected)) byId("key-caller").value = selected;
    const rows = result.data.map((record) => {
      const row = element("li");
      const details = element("div");
      details.append(element("strong", record.label), element("p", record.caller, "muted"));
      const status = record.revoked_at ? "已撤销" : (record.expires_at && record.expires_at * 1000 <= Date.now() ? "已过期" : "有效");
      details.append(element("p", status, "muted"));
      row.append(details);
      if (status === "有效") {
        const button = element("button", "撤销");
        button.type = "button";
        button.dataset.keyId = record.id;
        button.setAttribute("aria-label", "撤销 Key " + record.label);
        row.append(button);
      }
      return row;
    });
    byId("key-list").replaceChildren(...rows);
    byId("keys-empty").hidden = rows.length > 0;
  } catch (error) {
    if (teamActive && epoch === teamEpoch) text("team-result", error.message);
  }
}

async function loadTeamSession() {
  const epoch = ++teamEpoch;
  try {
    const info = await (await teamApi("/v1/auth/session")).json();
    if (epoch !== teamEpoch) return;
    teamActive = true;
    teamInfo = info;
    byId("local-access").hidden = true;
    byId("local-security").hidden = !localEnabled;
    byId("team-access").hidden = false;
    byId("team-signin").hidden = true;
    byId("team-session").hidden = false;
    text("team-identity", info.team + " · " + info.member);
    void loadTeamKeys(epoch);
    if (localEnabled) void loadFactors(epoch);
    if (info.role === "manager") void loadMembers(epoch);
  } catch (error) {
    if (epoch !== teamEpoch) return;
    clearTeam();
    if (error.status === 404) return;
    showTeamSignIn(error.status === 401 ? "" : error.message);
  }
}

function showTeamSignIn(message) {
  clearTeam();
  clearTotpSecret();
  byId("team-access").hidden = false;
  byId("team-signin").hidden = !oidcEnabled;
  byId("local-access").hidden = !localEnabled;
  byId("local-security").hidden = true;
  if (message) text("team-result", message);
}

async function loadFactors(epoch) {
  try {
    const result = await (await teamApi("/v1/auth/local/factors")).json();
    if (!teamActive || epoch !== teamEpoch) return;
    byId("local-factors").hidden = !result.password;
    byId("oidc-security").hidden = result.password || !oidcEnabled;
    byId("totp-add").hidden = result.totp;
    byId("totp-remove").hidden = !result.totp;
    const rows = result.passkeys.map((id, index) => {
      const row = element("li");
      row.append(element("span", "Passkey " + (index + 1)));
      const button = element("button", "移除");
      button.type = "button";
      button.setAttribute("aria-label", "移除 Passkey " + (index + 1));
      button.addEventListener("click", () => void runLocal(button, async () => {
        await teamApi("/v1/auth/local/passkey/remove", { method: "POST", body: { credential_id: id } });
        showTeamSignIn("Passkey 已移除，请重新登录。");
      }));
      row.append(button);
      return row;
    });
    byId("passkey-list").replaceChildren(...rows);
    byId("passkeys-empty").hidden = rows.length > 0;
  } catch (error) {
    if (teamActive && epoch === teamEpoch) text("team-result", error.message);
  }
}

byId("team-signin").addEventListener("submit", async (event) => {
  event.preventDefault();
  const button = event.submitter;
  const body = { team: byId("team-name").value.trim() };
  const invitation = byId("team-invitation").value.trim();
  if (invitation) body.invitation = invitation;
  button.disabled = true;
  text("team-result", "");
  try {
    const data = await (await teamApi("/v1/auth/oidc/start", { method: "POST", body })).json();
    const url = new URL(data.authorization_url);
    const loopback = url.hostname === "[::1]" || /^127(?:\.\d{1,3}){3}$/.test(url.hostname);
    if ((url.protocol !== "https:" && !(url.protocol === "http:" && loopback)) || url.username || url.password || url.hash) throw new Error("登录地址无效。");
    window.location.assign(url.href);
  } catch (error) {
    text("team-result", error.message);
  } finally {
    button.disabled = false;
  }
});

byId("team-logout").addEventListener("click", async () => {
  const button = byId("team-logout");
  button.disabled = true;
  try {
    await teamApi("/v1/auth/logout", { method: "POST" });
    byId("team-invitation").value = "";
    showTeamSignIn("已退出团队账号。");
  } catch (error) {
    text("team-result", error.message);
  } finally {
    button.disabled = false;
  }
});

byId("key-create").addEventListener("submit", async (event) => {
  event.preventDefault();
  const epoch = teamEpoch;
  const button = event.submitter;
  const body = { caller: byId("key-caller").value, label: byId("key-label").value.trim() };
  if (byId("key-ttl").value) body.ttl_days = Number(byId("key-ttl").value);
  button.disabled = true;
  text("team-result", "");
  clearNewKey();
  try {
    const result = await (await teamApi("/v1/auth/keys", { method: "POST", body })).json();
    if (!teamActive || epoch !== teamEpoch) return;
    text("new-key-value", result.key);
    byId("new-key").hidden = false;
    byId("key-label").value = "";
    void loadTeamKeys(epoch);
  } catch (error) {
    if (teamActive && epoch === teamEpoch) text("team-result", error.message);
  } finally {
    button.disabled = false;
  }
});

byId("key-list").addEventListener("click", async (event) => {
  const button = event.target.closest("button[data-key-id]");
  if (!button) return;
  const epoch = teamEpoch;
  button.disabled = true;
  try {
    await teamApi("/v1/auth/keys/" + encodeURIComponent(button.dataset.keyId) + "/revoke", { method: "POST" });
    if (teamActive && epoch === teamEpoch) {
      text("team-result", "Key 已撤销。");
      void loadTeamKeys(epoch);
    }
  } catch (error) {
    if (teamActive && epoch === teamEpoch) text("team-result", error.message);
    button.disabled = false;
  }
});
byId("hide-key").addEventListener("click", clearNewKey);
byId("use-key").addEventListener("click", () => {
  const key = byId("new-key-value").textContent;
  if (!key) return;
  if (session) userSignedOut();
  byId("api-key").value = key;
  clearNewKey();
  const form = byId("signin");
  form.requestSubmit(form.querySelector('button[type="submit"]'));
});
function announcementRow({ title, body, id, read }, key) {
  const row = element("li");
  row.append(element("strong", title), element("p", body));
  if (!key || typeof id !== "string" || !/^[a-f0-9]{64}$/.test(id) || typeof read !== "boolean") {
    return row;
  }
  const button = element("button", read ? "已读" : "标为已读", "announcement-action");
  button.type = "button";
  button.dataset.announcementId = id;
  button.setAttribute("aria-label", (read ? "已读：" : "标为已读：") + title);
  if (read) button.setAttribute("aria-disabled", "true");
  button.addEventListener("click", async () => {
    const current = session;
    if (!current || current.key !== key || button.hasAttribute("aria-disabled")) return;
    button.setAttribute("aria-disabled", "true");
    text("announcement-status", "");
    try {
      await json("/portal/announcements/" + id + "/read", key, { method: "POST" });
      if (session !== current) return;
      button.textContent = "已读";
      button.setAttribute("aria-label", "已读：" + title);
      if (!button.isConnected) void loadAnnouncements(key, true);
    } catch (error) {
      if (session !== current) return;
      button.removeAttribute("aria-disabled");
      text("announcement-status", error.message);
    }
  });
  row.append(button);
  return row;
}

async function loadAnnouncements(key, keepVisible = false) {
  const version = ++announcementsVersion;
  clearTimeout(announcementsRefresh);
  const section = byId("announcements");
  const list = byId("announcement-list");
  const focusedId = list.contains(document.activeElement)
    ? document.activeElement.dataset.announcementId : undefined;
  if (!keepVisible) {
    section.hidden = true;
    list.replaceChildren();
    text("announcement-status", "");
  }
  try {
    const headers = key ? { Authorization: "Bearer " + key } : {};
    const reply = await fetch("/portal/announcements", { headers, cache: "no-store", credentials: "omit" });
    if (!reply.ok) return;
    const { data, refresh_after_secs: refresh } = await reply.json();
    if (version !== announcementsVersion) return;
    if (Number.isSafeInteger(refresh) && refresh > 0) {
      announcementsRefresh = setTimeout(() => void loadAnnouncements(key), refresh * 1000);
    }
    const rows = Array.isArray(data) ? data.map((entry) => announcementRow(entry, key)) : [];
    list.replaceChildren(...rows);
    section.hidden = rows.length === 0;
    if (focusedId && document.activeElement === document.body) {
      [...list.querySelectorAll("button[data-announcement-id]")]
        .find((button) => button.dataset.announcementId === focusedId)?.focus();
    }
  } catch {
    // Announcements are optional when the portal loads.
  }
}

void loadAnnouncements();

// Local sign-in. Pending second-factor state lives in an HttpOnly cookie scoped
// to /v1/auth/local; the page never sees session, challenge or secret material
// beyond what the server shows the user once.
const passkeysSupported = typeof window.PublicKeyCredential === "function";

function fromBase64url(value) {
  const raw = atob(value.replace(/-/g, "+").replace(/_/g, "/").padEnd(Math.ceil(value.length / 4) * 4, "="));
  return Uint8Array.from(raw, (c) => c.charCodeAt(0));
}
function toBase64url(value) {
  return btoa(String.fromCharCode(...new Uint8Array(value))).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}
// Prefer the native JSON helpers; the manual path covers browsers that
// support WebAuthn but predate parse*FromJSON and toJSON.
function webauthnOptions(value, registration) {
  const api = window.PublicKeyCredential;
  const parse = registration ? api.parseCreationOptionsFromJSON : api.parseRequestOptionsFromJSON;
  if (parse) return parse.call(api, value);
  const options = { ...value, challenge: fromBase64url(value.challenge) };
  if (registration) options.user = { ...value.user, id: fromBase64url(value.user.id) };
  const field = registration ? "excludeCredentials" : "allowCredentials";
  if (value[field]) options[field] = value[field].map((item) => ({ ...item, id: fromBase64url(item.id) }));
  return options;
}
function credentialJson(credential) {
  if (credential.toJSON) return credential.toJSON();
  const data = credential.response;
  const response = { clientDataJSON: toBase64url(data.clientDataJSON) };
  for (const name of ["attestationObject", "authenticatorData", "signature", "userHandle"]) {
    if (data[name]) response[name] = toBase64url(data[name]);
  }
  if (data.getTransports) response.transports = data.getTransports();
  return { id: credential.id, rawId: toBase64url(credential.rawId), type: credential.type,
    authenticatorAttachment: credential.authenticatorAttachment, clientExtensionResults: credential.getClientExtensionResults(), response };
}
async function webauthn(action) {
  try {
    return await action();
  } catch (error) {
    const messages = {
      NotAllowedError: "Passkey 操作已取消或超时。",
      InvalidStateError: "此 Passkey 已添加到当前账号。",
      SecurityError: "当前地址与 Passkey 配置不匹配。",
      AbortError: "Passkey 操作已中止。",
    };
    throw new Error(messages[error?.name] ?? "Passkey 操作未完成。");
  }
}
async function runLocal(button, action) {
  button.disabled = true;
  text("team-result", "");
  try { await action(); } catch (error) { text("team-result", error.message || "操作未完成。"); }
  finally { button.disabled = false; }
}
function clearTotpSecret() {
  text("totp-secret-value", "");
  byId("totp-link").href = "#";
  byId("totp-secret").hidden = true;
}
function mfaPending() {
  byId("local-access").hidden = false;
  byId("local-mfa").hidden = false;
  byId("mfa-title").focus();
}
async function finishSignIn() {
  byId("totp-verify").reset();
  byId("recovery-code-verify").reset();
  clearTotpSecret();
  byId("local-mfa").hidden = true;
  await loadTeamSession();
}

byId("local-login").addEventListener("submit", (event) => {
  event.preventDefault();
  void runLocal(event.submitter, async () => {
    await teamApi("/v1/auth/local/login", { method: "POST", body: {
      team: byId("local-team").value.trim(), member: byId("local-member").value.trim(), password: byId("local-password").value,
    } });
    byId("local-password").value = "";
    mfaPending();
  });
});
byId("local-register").addEventListener("submit", (event) => {
  event.preventDefault();
  void runLocal(event.submitter, async () => {
    await teamApi("/v1/auth/local/register", { method: "POST", body: { invitation: byId("local-invite").value.trim(), password: byId("local-new-password").value } });
    event.target.reset();
    event.target.closest("details").open = false;
    mfaPending();
  });
});
byId("local-recover").addEventListener("submit", (event) => {
  event.preventDefault();
  void runLocal(event.submitter, async () => {
    await teamApi("/v1/auth/local/recovery", { method: "POST", body: { recovery_token: byId("local-recovery-token").value.trim(), password: byId("local-recovery-password").value } });
    event.target.reset();
    event.target.closest("details").open = false;
    text("team-result", "账号已恢复。请用新密码登录，并重新设置验证器。");
  });
});
byId("totp-setup").addEventListener("click", (event) => void runLocal(event.target, async () => {
  const result = await (await teamApi("/v1/auth/local/totp/setup", { method: "POST" })).json();
  text("totp-secret-value", result.secret);
  byId("totp-link").href = String(result.otpauth_uri ?? "").startsWith("otpauth://totp/") ? result.otpauth_uri : "#";
  byId("totp-secret").hidden = false;
  byId("totp-code").focus();
}));
byId("totp-verify").addEventListener("submit", (event) => {
  event.preventDefault();
  void runLocal(event.submitter, async () => {
    await teamApi("/v1/auth/local/totp/verify", { method: "POST", body: { code: byId("totp-code").value.trim() } });
    await finishSignIn();
  });
});
byId("recovery-code-verify").addEventListener("submit", (event) => {
  event.preventDefault();
  void runLocal(event.submitter, async () => {
    await teamApi("/v1/auth/local/recovery-codes/verify", { method: "POST", body: { code: byId("recovery-code").value.trim() } });
    await finishSignIn();
  });
});
byId("passkey-login").addEventListener("click", (event) => void runLocal(event.target, async () => {
  if (!byId("local-team").reportValidity() || !byId("local-member").reportValidity()) return;
  const options = await (await teamApi("/v1/auth/local/passkey/login/start", { method: "POST", body: {
    team: byId("local-team").value.trim(), member: byId("local-member").value.trim(),
  } })).json();
  const credential = await webauthn(() => navigator.credentials.get({ publicKey: webauthnOptions(options.publicKey, false) }));
  await teamApi("/v1/auth/local/passkey/login/finish", { method: "POST", body: credentialJson(credential) });
  byId("local-password").value = "";
  await finishSignIn();
}));
byId("passkey-register").addEventListener("click", (event) => void runLocal(event.target, async () => {
  const options = await (await teamApi("/v1/auth/local/passkey/register/start", { method: "POST" })).json();
  const credential = await webauthn(() => navigator.credentials.create({ publicKey: webauthnOptions(options.publicKey, true) }));
  await teamApi("/v1/auth/local/passkey/register/finish", { method: "POST", body: credentialJson(credential) });
  showTeamSignIn("Passkey 已添加，请重新登录。");
}));
byId("recovery-reset").addEventListener("click", (event) => void runLocal(event.target, async () => {
  const result = await (await teamApi("/v1/auth/local/recovery-codes/reset", { method: "POST" })).json();
  showTeamSignIn("恢复码已重置，请保存后重新登录。");
  text("recovery-code-values", result.codes.join("\n"));
  byId("recovery-codes").hidden = false;
  byId("recovery-code-values").focus();
}));
byId("recovery-hide").addEventListener("click", () => {
  text("recovery-code-values", "");
  byId("recovery-codes").hidden = true;
});
byId("local-reauth").addEventListener("click", () => {
  if (teamInfo) {
    byId("local-team").value = teamInfo.team;
    byId("local-member").value = teamInfo.member;
  }
  byId("local-access").hidden = false;
  byId("local-password").focus();
});
byId("oidc-reauth").addEventListener("click", (event) => void runLocal(event.target, async () => {
  const info = await (await teamApi("/v1/auth/session")).json();
  const result = await (await teamApi("/v1/auth/oidc/start", { method: "POST", body: { team: info.team, reauthenticate: true } })).json();
  const url = new URL(result.authorization_url);
  const loopback = url.hostname === "[::1]" || /^127(?:\.\d{1,3}){3}$/.test(url.hostname);
  if ((url.protocol !== "https:" && !(url.protocol === "http:" && loopback)) || url.username || url.password || url.hash) throw new Error("登录地址无效。");
  window.location.assign(url.href);
}));
byId("add-local-password").addEventListener("submit", (event) => {
  event.preventDefault();
  void runLocal(event.submitter, async () => {
    await teamApi("/v1/auth/local/password/add", { method: "POST", body: { password: byId("add-local-secret").value } });
    event.target.reset();
    showTeamSignIn("本地密码已添加，请设置验证器完成登录。");
    mfaPending();
  });
});
byId("password-change").addEventListener("submit", (event) => {
  event.preventDefault();
  void runLocal(event.submitter, async () => {
    await teamApi("/v1/auth/local/password", { method: "POST", body: { password: byId("changed-password").value } });
    event.target.reset();
    showTeamSignIn("密码已修改，请重新登录。");
  });
});
byId("totp-remove").addEventListener("click", (event) => void runLocal(event.target, async () => {
  await teamApi("/v1/auth/local/totp/remove", { method: "POST" });
  showTeamSignIn("验证器已移除，请重新登录。");
}));
byId("totp-add").addEventListener("click", (event) => void runLocal(event.target, async () => {
  await teamApi("/v1/auth/local/totp/add/start", { method: "POST" });
  byId("local-access").hidden = false;
  mfaPending();
}));

void (async () => {
  const status = await fetch("/v1/auth/local/status", { cache: "no-store" }).catch(() => null);
  localEnabled = status?.ok ?? false;
  if (localEnabled) oidcEnabled = Boolean((await status.json().catch(() => ({}))).oidc);
  if (!passkeysSupported) {
    byId("passkey-login").hidden = true;
    byId("passkey-register").hidden = true;
    text("passkey-login-hint", "当前浏览器不支持 Passkey，请使用密码和验证器登录。");
  }
  await loadTeamSession();
})();

// Team managers administer ordinary members of their own team only; the
// server scopes every call to the session's team and re-checks the role.
let manageTarget = null;
const memberPath = (member) => "/v1/auth/team/members/" + encodeURIComponent(member);

function hideInvite() {
  text("manage-invite-label", "");
  text("manage-invite-value", "");
  byId("manage-invite").hidden = true;
}

async function loadMembers(epoch) {
  try {
    const result = await (await teamApi("/v1/auth/team/members")).json();
    if (!teamActive || epoch !== teamEpoch) return;
    byId("team-manage").hidden = false;
    const rows = result.data.map((member) => {
      const row = element("li");
      const status = member.revoked_at ? "已撤销" : member.role === "manager" ? "经理" : "成员";
      row.append(element("span", member.id + " · " + status));
      if (!member.revoked_at && member.role !== "manager") {
        const actions = element("div", undefined, "actions");
        const invite = element("button", "签发邀请");
        invite.type = "button";
        invite.setAttribute("aria-label", "为 " + member.id + " 签发邀请");
        invite.addEventListener("click", () => void runLocal(invite, async () => {
          const issued = await (await teamApi(memberPath(member.id) + "/invitation", { method: "POST" })).json();
          text("manage-invite-label", "成员 " + member.id + " 的邀请码，24 小时内有效，只显示一次。");
          text("manage-invite-value", issued.invitation);
          byId("manage-invite").hidden = false;
          byId("manage-invite-value").focus();
        }));
        const revoke = element("button", "撤销");
        revoke.type = "button";
        revoke.setAttribute("aria-label", "撤销成员 " + member.id);
        revoke.addEventListener("click", () => {
          manageTarget = { id: member.id, button: revoke };
          text("manage-confirm-detail", "成员 " + member.id + " 的会话和调用方 Key 将立即失效，撤销不能恢复。");
          byId("manage-confirm").returnValue = "";
          byId("manage-confirm").showModal();
        });
        actions.append(invite, revoke);
        row.append(actions);
      }
      return row;
    });
    byId("manage-list").replaceChildren(...rows);
  } catch (error) {
    if (!teamActive || epoch !== teamEpoch) return;
    byId("team-manage").hidden = true;
    if (error.status !== 403) text("team-result", error.message);
  }
}

byId("manage-create").addEventListener("submit", (event) => {
  event.preventDefault();
  void runLocal(event.submitter, async () => {
    const id = byId("manage-member").value.trim();
    await teamApi(memberPath(id), { method: "PUT" });
    event.target.reset();
    await loadMembers(teamEpoch);
    text("team-result", "成员 " + id + " 已创建。");
  });
});
byId("manage-invite-hide").addEventListener("click", hideInvite);
byId("manage-confirm").addEventListener("close", () => {
  const target = manageTarget;
  manageTarget = null;
  if (byId("manage-confirm").returnValue !== "confirm" || !target) return;
  void runLocal(target.button, async () => {
    await teamApi(memberPath(target.id) + "/revoke", { method: "POST" });
    hideInvite();
    await loadMembers(teamEpoch);
    text("team-result", "成员 " + target.id + " 已撤销。");
  });
});
