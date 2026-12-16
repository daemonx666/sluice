"use strict";

const byId = (id) => document.getElementById(id);
const say = (value) => { byId("setup-result").textContent = value; };

const errors = {
  invalid_setup_token: "安装令牌不正确。请从当前节点最近一次启动的日志里复制。",
  setup_closed: "安装已完成，这个入口已关闭。",
  invalid_username: "用户名需要 3 到 32 位，只能用小写字母、数字、点、下划线和连字符，并以字母或数字开头。",
  invalid_email: "邮箱格式不正确。",
  username_taken: "用户名已被使用。",
  email_taken: "邮箱已被使用。",
  invalid_origin: "请从站点配置的地址打开安装向导。",
  identity_login_denied: "验证失败，请检查输入后重试。",
  identity_rate_limited: "尝试次数过多，请稍后再试。",
  weak_password: "密码强度不够，请换一个更长的密码。",
};

async function post(path, body) {
  const response = await fetch(path, {
    method: "POST",
    headers: body ? { "Content-Type": "application/json" } : {},
    body: body ? JSON.stringify(body) : undefined,
    cache: "no-store",
    redirect: "error",
  });
  const result = await response.json().catch(() => null);
  if (!response.ok) {
    const error = new Error(errors[result?.error?.code] || `请求失败（${response.status}）。`);
    error.code = result?.error?.code;
    throw error;
  }
  return result;
}

async function startTotp() {
  const totp = await post("/v1/auth/local/totp/setup");
  byId("totp-secret").value = totp.secret;
  byId("totp-uri").href = totp.otpauth_uri;
  byId("account-step").hidden = true;
  byId("totp-step").hidden = false;
  byId("totp-code").focus();
}

byId("account-step").addEventListener("submit", async (event) => {
  event.preventDefault();
  const button = event.currentTarget.querySelector("button");
  const password = byId("setup-password").value;
  if (password !== byId("setup-confirm").value) {
    say("两次输入的密码不一致。");
    return;
  }
  button.disabled = true;
  say("正在创建…");
  try {
    const username = byId("setup-username").value.trim();
    try {
      const created = await post("/v1/setup", {
        token: byId("setup-token").value.trim(),
        username,
        email: byId("setup-email").value.trim() || null,
      });
      await post("/v1/auth/local/register", { invitation: created.invitation, password });
    } catch (error) {
      // An earlier attempt already set this root's password: sign in with it
      // to finish binding the authenticator.
      if (error.code !== "setup_in_progress") throw error;
      await post("/v1/auth/local/login", { login: username, password });
    }
    byId("setup-password").value = "";
    byId("setup-confirm").value = "";
    say("");
    await startTotp();
  } catch (error) {
    say(error.message);
  } finally {
    button.disabled = false;
  }
});

byId("totp-step").addEventListener("submit", async (event) => {
  event.preventDefault();
  const button = event.currentTarget.querySelector("button");
  button.disabled = true;
  say("正在验证…");
  try {
    await post("/v1/auth/local/totp/verify", { code: byId("totp-code").value.trim() });
    const recovery = await post("/v1/auth/local/recovery-codes/reset");
    byId("recovery-codes").value = recovery.codes.join("\n");
    byId("totp-step").hidden = true;
    byId("done-step").hidden = false;
    say("");
  } catch (error) {
    say(error.message);
  } finally {
    button.disabled = false;
  }
});
