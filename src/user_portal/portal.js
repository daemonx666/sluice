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
  subscription_purchase: "订阅购买", voucher: "兑换码",
  refund_hold: "退款扣减", refund_release: "退款余额恢复",
  referral_credit: "邀请奖励", referral_reverse: "邀请奖励扣回", referral_restore: "邀请奖励恢复",
};

let session = null;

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
  for (const id of ["answer", "play-result", "signin-result", "account-name", "redeem-result",
    "wallet-available", "wallet-balance", "wallet-held", "wallet-result", "settings-result"]) {
    text(id, "");
  }
  theme();
  document.title = "调用方门户 · Sluice";
  byId("api-key").focus();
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
    byId("wallet-content").hidden = false;
  } catch (error) {
    if (!active()) return;
    byId("wallet-content").hidden = true;
    text("wallet-result", error.message);
  }
}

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
