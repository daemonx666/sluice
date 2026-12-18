---
title: 可上线的公开 API 中转站
status: paused
created: 2026-12-07
project: sluice
---

# 可上线的公开 API 中转站

> 一句话需求：先对照 new-api 和 sub2api，把功能补完整，做成真正可以部署的中转站，压测之后再做。

> **当前状态（2026-12-18）：暂停。** 第一批（T1–T5）已验收，提交 0311ccd 已合并到 main。第二批没有开始，按用户决定暂停。恢复时从 T6 开始，开工前先读第 10 节末尾的“暂停时的遗留项”和文末变更记录。

## 1. 现状与定位

- 项目定位：团队自托管的 Rust AI 网关。调用方用独立 Key 和公开模型别名访问 OpenAI 兼容接口和厂商原生接口；计费、准入、审计做得严格。
- 为什么做：现在只适合团队内部使用。用户、渠道、价格都写在 `sluice.toml` 里，新增一个用户或渠道都要改文件、注入环境变量、重启或重载。对外运营的中转站做不到这一点。

相关现有功能：

| 功能 | 位置 | 现在怎么工作 | 与本需求的关系 |
|---|---|---|---|
| 调用方 | `src/config.rs` `Caller`、`src/auth.rs` | 调用方只能在 TOML 的 `[callers.x]` 里定义，Key 来自环境变量。自助签发的 Key 存在 `identity_issued_keys`，但必须挂在已配置的调用方下 | 修改：增加从数据库动态加载的调用方 |
| 团队身份 | `src/usage_store/identity*.rs`、`src/identity_http.rs` | 团队、成员、Key 归属与撤销都存在库里，所有认证表都以 `(team_id, member_id)` 为键 | 复用：公开用户成为“公开团队”的成员 |
| 本地登录 | `src/local_auth*.rs`、`src/local_passkey_http.rs` | 密码、TOTP、Passkey、恢复码齐全，但注册必须凭邀请码 | 扩展：开放注册、邮箱验证、找回密码 |
| OIDC | `src/oidc.rs`、`src/oidc_http.rs` | 按团队绑定发行方，`identity_login_bindings` 以 `(team, issuer, subject)` 为键 | 复用：作为通用 OAuth 登录的基础 |
| 钱包与订单 | `src/usage_store/wallet.rs`、`orders.rs`、`refunds.rs`、`src/stripe*.rs` | 整数微单位账本、订单幂等、签名回调、退款，按调用方 ID 记账。目前只接了 Stripe（美元） | 扩展：加易支付，按充值比例入账 |
| 兑换码、订阅、返佣、签到、公告 | `src/voucher_http.rs`、`subscription_http.rs`、`referral_http.rs`、`portal_http.rs` | 都已存在，都基于钱包事务 | 复用；返佣扩展到易支付订单 |
| 定价 | `src/pricing.rs` | 每个模型按每百万 Token 的整数价格计费，支持分档、版本快照、团队售价和上游售价，只能在 TOML 里配置 | 扩展：后台编辑，加分组倍率 |
| 上游与账号池 | `src/config.rs` `Upstream`、`src/credential.rs`、`src/routing.rs` | 每个上游只有 `base_url`，账号凭证指向环境变量或文件，支持 Bearer、`x-api-key`、OAuth 刷新、SigV4 | 扩展：渠道存库，加 Azure 和 Vertex 适配 |
| 目录热更新 | `src/gateway.rs` `publish_catalog`、`src/admin_state.rs` | 不可变的目录快照可热发布、可回滚，已有会话固定在旧版本上 | 复用：库内渠道和模型编译成目录修订后发布 |
| 加密存储 | `src/local_auth_crypto.rs` `seal/open` | TOTP 密钥用 `key_id`、`nonce`、`ciphertext` 加密后存库 | 复用：渠道 Key、OAuth 密钥、商户密钥都用它加密 |
| 流控 | `src/traffic*.rs`、`src/distributed_traffic*.rs` | 可按全局、团队、成员、Key 设置速率、并发、Token 限制，规则写在 TOML | 扩展：按分组提供默认限额，后台可编辑 |
| 运维台、门户 | `src/admin_console/`、`src/user_portal/` | 原生 JS 页面，中文界面，共约 2500 行，以查看为主，没有用户、渠道、价格的增删改 | 扩展：沿用原有风格，补全管理页面 |
| 账本写入 | `src/usage_store.rs` 第 526 行起 | 只有一个写线程。任何一次写入失败后线程就退出，`failed` 标志永不复位，之后所有计费请求都被拒绝，直到进程重启 | 修改：失败后自动恢复，仍然在出错时拒绝请求 |
| 容器部署 | `scripts/deploy.sh`、`deploy/` | 支持 SQLite、内置 PG + Redis、外部数据库三种模式，端口只绑定本机，没有 HTTPS，也没有 PG 备份 | 扩展：增加公网模式和备份 |

## 2. 对标参考

| 产品 | 做法 | 借鉴 | 不采用 |
|---|---|---|---|
| [new-api](https://github.com/QuantumNous/new-api)（基线 5911c8cca） | 所有配置都在后台完成，用户分组加倍率；渠道有 Azure、Vertex、Bedrock 和国内厂商；数据库支持 SQLite、MySQL、PG | 渠道、模型、价格、用户、站点设置全部能在后台改；渠道一键测试；首次安装向导；分组倍率 | AGPL 代码（只参考行为，不复制代码）；MySQL；任务插件（Midjourney、Suno 等） |
| [sub2api](https://github.com/Wei-Shaw/sub2api)（基线 667902572） | 主打订阅账号转 API；支付对接易支付、支付宝、微信、Stripe；登录支持 GitHub、Google、LinuxDO、OIDC、微信、钉钉、Passkey、TOTP | 各类登录方式、账号绑定、注册邮箱黑名单、Turnstile、按状态码切换账号的规则 | 订阅账号池化和官方客户端伪装：它自己的 README 第一条就警告“可能违反 Anthropic 等上游的服务条款”，作者也未授权商业运营 |

结论：底座（动态用户、库内渠道、后台编辑）参照 new-api，登录方式取两家的并集，订阅账号转 API 不做。Sluice 现有的严格计费、准入和审计保持不变。

## 3. 目标与非目标

目标：
- G1 运营方部署一次之后，所有日常运营（开放或关闭注册、增删渠道和 Key、调整模型价格和分组、改充值比例、处理用户和订单）都在后台完成，不需要改文件，也不需要重启。
- G2 陌生用户可以自己完成完整流程：注册（或第三方登录）→ 充值（易支付或 Stripe）→ 创建 Key → 调用 → 看用量和余额。
- G3 渠道覆盖：在现有类型之外，新增 Azure OpenAI、Vertex AI（Gemini 和 Claude），以及国内主流厂商的预设。
- G4 登录方式覆盖 new-api 和 sub2api 的并集，每种方式都能在后台单独开关和配置。
- G5 能上线：公网 HTTPS、数据库备份恢复、账本故障后自动恢复，并在预发机器上用真实凭证跑通完整链路。

非目标（本版不做）：
- 订阅账号池化，以及伪装 Claude Code、Codex、Gemini CLI、Antigravity 等官方客户端，把个人订阅转成 API。原因：做这件事要伪装成官方客户端，绕过上游对订阅凭证的使用限制，再把订阅转卖给第三方。用户已提出要做（见变更记录），仍不纳入。已有能力继续保留：授权 OAuth 账号的导入、浏览器授权、订阅资格校验。上游官方允许第三方程序使用的订阅凭证（例如官方签发、允许在第三方工具中使用的 API Key），按普通渠道接入。Codex Live 和 Antigravity 仍按路线图标为“待授权”。
- Midjourney、Suno 及其他新的异步任务渠道（现有的 Seedance、Grok 视频不变）。
- 支付宝和微信支付的官方直连、Creem 等其他支付渠道；易支付的接口退款（易支付本身不支持）。
- MySQL；从 new-api 或 sub2api 迁移数据的工具。
- 前端改用 SPA 框架；多语言界面（首版只做中文）。
- 压测和性能优化（之后单独排期）。
- 备案、实名、内容安全等合规义务，这些由运营方负责（现有的审核、阻断、脱敏能力可以照常使用）。
- Kubernetes、Helm、镜像发布与签名。

## 4. 用户与场景

- 用户：
  - 运营方管理员：部署并运营站点。
  - 公开用户：注册后充值调用。
  - 现有团队用户：继续使用团队、成员、OIDC 体系，不受影响。
- 主流程：
  1. 管理员运行 `scripts/deploy.sh --mode public up`，填写域名，Caddy 自动申请证书。首次打开站点进入安装向导，创建超级管理员账号（必须绑定 TOTP）。
  2. 管理员在后台依次完成：
     - 添加渠道，粘贴 Key，一键测试；
     - 建模型别名，设基础价；
     - 设分组和倍率；
     - 配 SMTP、Turnstile、OAuth 应用、易支付商户、充值比例；
     - 打开注册。
  3. 用户用邮箱验证码注册，或用 GitHub、微信等登录 → 用易支付充值 → 在控制台创建 Key（可设有效期、模型范围、IP 限制）→ 用 OpenAI SDK 调用。
  4. 每次调用：鉴权 → 分组准入和限流 → 在钱包里预留额度 → 路由到渠道 → 按基础价 × 分组倍率结算 → 写入用量日志。
  5. 用户查看用量和余额，签到，使用兑换码，邀请返佣；管理员查看订单、日志和看板，处理用户。

## 5. 功能需求

### FR-1 账本写入失败后自动恢复
- 描述：账本写线程遇到写入失败时不再退出。它把这条记录标为“结果待定”，每隔一段时间重连数据库，并按尝试 ID 幂等地重写这条记录；成功后恢复就绪状态。
- 规则：
  - 恢复之前，`ready()` 返回 false，需要计费的新请求继续被拒绝（出错即拒绝的原则不变）。
  - 重写不能重复扣费。
  - 结果待定的记录可以在 `/admin/v1/usage/pending` 里看到。
  - 重试间隔按指数退避，上限 30 秒。
- 验收：
  - [x] Given PG 模式下请求持续进行 When 重启 PG 容器 Then 中断期间的计费请求被拒绝，并且上游没有收到任何请求；PG 恢复后 60 秒内无需重启网关即可正常服务。（`tests/relay_postgres.py`，用可切断的 TCP 代理模拟 PG 断开和恢复）
  - [x] Given 某条记录正在写入时连接断开 When 恢复 Then 这条记录在库里恰好只有一条，钱包只扣一次。（`tests/relay_postgres.py`）

### FR-2 主密钥与加密配置存储
- 描述：部署时注入 `SLUICE_MASTER_KEY`（32 字节，base64 编码）。渠道 Key、OAuth 客户端密钥、SMTP 密码、易支付商户密钥、Turnstile 密钥都用 `local_auth_crypto` 加密后存库。
- 规则：
  - 明文只在保存时提交一次。之后读取接口只返回末四位和更新时间。
  - 支持新增一把主密钥，并把库里的密文逐条重新加密到新密钥（`key_id` 区分新旧）。
  - 缺少主密钥时，后台的密钥类设置不能保存，并给出明确提示；TOML 里的渠道照常工作。
- 验收：
  - [ ] Given 已保存一个渠道 Key When 直接查库 Then 库里只有密文；管理接口和日志里都不出现明文。（站点密钥设置已验证，见 `tests/relay_settings.py`；渠道 Key 在第三批复验）
  - [x] Given 两把主密钥 When 执行轮换 Then 所有密文都改用新密钥，删掉旧密钥后服务正常。（`tests/relay_settings.py`）

### FR-3 站点设置
- 描述：新增站点设置存储和后台页面。所有运营开关都在这里改，即时生效，多节点下会收敛到同一版本。
- 规则：
  - 设置按修订号保存，支持乐观锁冲突检测，每次修改都写审计。
  - 设置项包括：注册模式（关闭、邀请制、开放）、新用户赠送额度、各登录方式的开关和配置、SMTP、Turnstile、注册邮箱域名白名单和黑名单、易支付和 Stripe 开关、充值比例、充值档位、最低充值、站点名称和公告。
  - 多节点时：PG 模式下各节点轮询修订号（每 5 秒）；SQLite 单机模式下直接生效。
- 验收：
  - [ ] Given 两个网关节点共用 PG When 在节点 A 关闭注册 Then 10 秒内节点 B 也拒绝新注册。（设置 10 秒内同步到节点 B 已验证，见 `tests/relay_postgres.py`；拒绝注册在 T7 验证）

### FR-4 动态用户、分组与后台账号
- 描述：每个公开用户都是“公开团队”（团队 ID 可配置，默认 `public`）的成员，同时绑定一个由数据库定义的调用方（ID 形如 `u_<随机>`）。钱包、预算、用量、限流都按这个调用方 ID 工作，现有逻辑不用改。
- 分组是用户的一个属性，不复用团队。每个分组有：名称、价格倍率（整数 ppm）、可用模型、默认 RPM、TPM 和并发上限，以及是否为新用户默认分组。
- 规则：
  - TOML 里定义的调用方继续有效；数据库调用方的 ID 与它们冲突时拒绝创建。
  - 管理员可以对用户做这些操作：禁用或启用（禁用后，已有 Key 和 WebSocket 中的新事件立即被拒绝）、改分组、调整余额（复用 `wallet/adjustments`）、重置 2FA、查看登录方式绑定。
  - 后台登录：用户账号可以被授予站点角色（超级管理员、管理员），用会话登录 `/admin`。权限复用现有的 viewer、operator 和写入范围。管理员账号必须启用 TOTP 或 Passkey。管理 Key 保留给 API 和自动化使用。
  - 首次安装向导：库里没有超级管理员时开放 `/setup`，用一次性安装令牌（启动时打印到日志）创建第一个超级管理员；创建后这个入口永久关闭。
- 验收：
  - [ ] Given 开放注册 When 新用户注册成功 Then 不需要改 TOML、不需要重启，就能用自己创建的 Key 调用分组内的模型；分组外的模型返回 404 `model_not_found`（与配置调用方一致，不暴露模型是否存在），且上游收到 0 个请求。
  - [x] Given 用户正在使用 Realtime 连接 When 管理员禁用该用户 Then 连接里的新事件被拒绝，后续 HTTP 请求返回 401。（`tests/relay_realtime.py`；另一节点上的 Key 立即失效见 `tests/relay_postgres.py`）
  - [x] Given 已有超级管理员 When 访问 `/setup` Then 返回 404。（`tests/relay_admin.py`）

### FR-5 注册、登录与账号安全
- 描述：覆盖 new-api 和 sub2api 登录方式的并集，每种方式在站点设置里单独开关和配置。
- 方式：
  - 用户名或邮箱 + 密码登录；
  - 邮箱验证码注册（可开关）；
  - 邮件找回密码；
  - TOTP 和备用码、Passkey 登录（复用现有实现）；
  - OAuth / OIDC：GitHub、Google、Discord、LinuxDO、钉钉、通用 OIDC；
  - 微信：开放平台扫码，以及公众号验证码模式；
  - Telegram 登录组件；
  - Turnstile 人机验证；
  - 注册邮箱域名白名单和黑名单；
  - 邀请码注册（邀请制模式下必填，开放模式下用于返佣绑定）。
- 规则：
  - 第三方首次登录时，如果拿到的邮箱已验证并且和现有账号相同，不自动合并，必须先登录原账号再绑定，防止账号被接管。其余情况进入“完成注册”流程。
  - 一个第三方身份只能绑定一个账号。账号至少要保留一种登录方式才能解绑其他方式。
  - 验证码 10 分钟有效，最多尝试 5 次；同一邮箱 60 秒内只能发送一次；注册和发码接口按 IP 和邮箱限流（复用 traffic 准入）。
  - 第三方身份写入 `identity_login_bindings`，`issuer` 使用提供方 ID。
  - 动手前先按两个项目的固定基线版本核对登录方式清单，有遗漏就补进本 FR 并记入变更记录。
- 验收：
  - [ ] Given 后台关闭 GitHub 登录 When 访问 GitHub 登录入口 Then 返回 404，登录页也不显示这个按钮。
  - [ ] Given 用户 A 的邮箱为 x When 某个第三方账号返回已验证邮箱 x 并首次登录 Then 不会登录成用户 A，而是提示先登录后再绑定。
  - [ ] 每种登录方式都有使用本地模拟提供方的端到端用例：开关、注册、登录、绑定、解绑、拒绝路径。

### FR-6 渠道后台管理
- 描述：渠道（上游）和它的 Key 存在数据库里，在后台增删改。保存后编译成新的目录修订，通过 `publish_catalog` 热发布。
- 字段：名称、类型、基础地址、多个 Key（每个都可单独启停）、支持的模型、模型映射、优先级、权重、分组可见性、代理和出网设置、探测设置、备注。
- 规则：
  - 一键测试：用指定模型发一个最小请求，返回耗时、状态码和截断后的错误信息。
  - 余额、配额、模型发现复用现有探测功能。
  - 渠道自动停用、冷却、切换复用现有账号池规则。
  - 名称与 TOML 里的上游冲突时拒绝保存。
  - 编辑渠道不影响正在进行的会话（它们仍持有旧目录快照）。
  - 每次修改都写审计。
- 验收：
  - [ ] Given 在后台新增一个渠道并粘贴 Key When 保存 Then 无需重启，新请求就能路由到它；进行中的流式请求不中断。
  - [ ] Given 一个渠道有两个 Key When 其中一个 Key 返回 401 Then 这个 Key 停止参与调度，请求切换到另一个 Key，后台显示该 Key 的状态和原因。

### FR-7 Azure OpenAI 与 Vertex AI 适配
- Azure：
  - 支持 deployment 路径 `{endpoint}/openai/deployments/{deployment}/...?api-version=` 和 v1 路径两种形式，鉴权使用 `api-key` 头。
  - 模型映射到 deployment 名。
  - 覆盖 Chat、Responses、向量、图片、音频中 Azure 已提供的接口。
- Vertex：
  - 用服务账号 JSON 换取访问令牌（JWT bearer），缓存并提前刷新。
  - Gemini 走 `publishers/google/models/{m}:generateContent` 和 `:streamGenerateContent`。
  - Claude 走 `publishers/anthropic/models/{m}:rawPredict` 和 `:streamRawPredict`：请求体移除 `model`，加入 `anthropic_version`。
  - 支持区域和 `global` 端点。
- 规则：
  - 两者都复用现有的原生协议管线、计量、账号池和出网白名单。
  - 计量差异保留在适配层。
- 验收：
  - [ ] 用本地模拟服务覆盖：URL 和请求头、令牌刷新、流式输出、工具调用、错误映射，以及用量进入账本。

### FR-8 国内厂商预设
- 描述：渠道类型下拉框提供以下预设，带默认基础地址、鉴权方式和常用模型清单：DeepSeek、通义千问（DashScope 兼容模式）、智谱、Kimi、豆包（火山方舟）、百度千帆 v2、腾讯混元、MiniMax、硅基流动。它们都走现有的 OpenAI 兼容管线。
- 规则：
  - 预设只是默认值，保存后可以修改。
  - 各家的思考、推理字段按原样透传；用量字段如有差异，在适配层规范化。
  - 开发前逐家核对官方地址。
- 验收：
  - [ ] 每个预设都有模拟用例：普通请求、流式请求、用量解析。
  - [ ] 真实联调时，至少用你提供 Key 的那几家各跑通一次。

### FR-9 模型、价格与分组倍率
- 描述：后台可以编辑模型别名、能力、路由目标、基础价（沿用每百万 Token 的分档价格，支持缓存读写价，按次计价的媒体模型给出单价）。
- 规则：
  - 实际售价 = 基础价 × 分组倍率。
  - 报价快照记录基础价版本和倍率，现有团队售价和上游售价规则继续优先生效。
  - 模型广场按用户所在分组显示实际价格。
  - 支持用 JSON 批量导入和导出价目表。
- 验收：
  - [ ] Given 基础价为每百万输入 Token 1 美元，分组倍率 0.8 When 调用消耗 100 万输入 Token Then 扣费 0.8 美元，用量记录里有倍率和价目版本。
  - [ ] Given 修改价格 When 有请求在进行中 Then 进行中的请求按开始时的报价结算。

### FR-10 易支付充值
- 描述：接入易支付（Epay）通用协议，支付方式包括支付宝、微信、QQ 钱包（按商户支持情况开放）。
- 规则：
  - 订单金额以人民币计；入账金额 = 人民币金额 ÷ 充值比例（后台设置，即每 1 美元余额卖多少人民币），换算为美元余额。订单保存下单时的比例快照。
  - 异步通知验签（MD5；如果商户支持 RSA 也一并支持），核对订单号、金额和状态后才入账。重复通知幂等处理。
  - 订单、事件、钱包流水在同一个事务里提交。
  - 返佣、新用户首充等规则复用现有逻辑，扩展到易支付订单。
  - 退款只能人工处理：管理员把订单标为“已线下退款”，从钱包扣回，余额不足时拒绝，并写审计。
  - Stripe 保持美元原值入账，不受充值比例影响。
- 验收：
  - [ ] Given 充值比例为 7.0 When 支付 ¥70 的通知验签通过 Then 钱包增加 10 美元，订单里记录 7.0。
  - [ ] Given 签名错误、金额不符或订单号未知的通知 When 收到 Then 不入账，并返回易支付规定的失败响应。
  - [ ] Given 同一笔通知被推送 5 次 When 处理完毕 Then 只入账一次。

### FR-11 用户控制台
- 描述：在现有门户上扩展，包括这些页面：
  - 仪表盘：余额、今日消耗、近 7 天趋势；
  - Key 管理：创建、命名、有效期、额度上限、可用模型子集、IP 白名单、启停、删除；
  - 用量日志：按时间、模型、Key 筛选，导出 CSV；
  - 充值（易支付、Stripe）与订单记录；
  - 兑换码、签到、邀请链接和返佣记录；
  - 模型广场（显示分组价格）、Playground；
  - 个人设置：资料、密码、2FA、Passkey、第三方绑定。
- 规则：
  - Key 明文只显示一次。
  - Key 的额度上限复用现有的 Key 级规则；超额后这个 Key 被拒绝，其他 Key 不受影响。
- 验收：
  - [ ] 新增的 Chrome 用例覆盖：注册 → 充值（模拟）→ 建 Key → 在 Playground 调用 → 查看日志 的完整流程，同时覆盖手机宽度。

### FR-12 管理后台
- 描述：在现有运维台上扩展，新增这些页面：
  - 用户管理：搜索、详情、禁用、改分组、调余额、重置 2FA；
  - 分组管理；
  - 渠道管理（FR-6）；
  - 模型与价格（FR-9）；
  - 站点设置（FR-3）；
  - 订单（易支付、Stripe）和人工退款；
  - 兑换码（已有）；
  - 全站用量日志：按用户、渠道、模型筛选；
  - 数据看板：按日统计消耗、请求数、充值额、新增用户，以及模型和渠道排行。
- 规则：
  - 页面按写入范围显示可用操作（已有机制）。
  - 所有写操作都写审计，并要求 5 分钟内重新认证过（已有机制）。
- 验收：
  - [ ] Chrome 用例覆盖每个新页面的增删改，覆盖权限不足时按钮隐藏、接口拒绝，以及恶意文本被转义。

### FR-13 公网部署与运维
- 描述：`scripts/deploy.sh` 新增 `public` 模式：内置 PG + Redis + Caddy，由 Caddy 自动申请 HTTPS 证书，网关只在容器网络内暴露。
- 规则：
  - 新增 `backup` 和 `restore` 命令：PG 用 `pg_dump`，SQLite 复用现有的在线备份；备份文件权限为 600，可以配置保留份数。
  - 补充“可信代理”配置，确保 IP 限流拿到的是真实客户端地址。
  - README 增加运营手册：上线前检查清单、主密钥保管、备份恢复演练、合规提示。
- 验收：
  - [ ] `tests/container_deploy.py` 增加 `public` 模式：用本地 CA 签发证书，验证 HTTPS 访问、只开放 443 和 80 端口，以及备份后恢复到空库数据一致。

### FR-14 预发环境真实联调
- 描述：在一台带域名和 HTTPS 的预发机器上，用你提供的真实凭证跑通完整链路。凭证由你配置在环境变量或后台中，我不经手。涉及真实付款的步骤由你本人操作。
- 联调清单：
  - 每种已提供 Key 的渠道各跑一次：普通请求、流式请求、工具调用；
  - 易支付真实小额充值（例如 ¥1）和异步通知；
  - Stripe 测试模式；
  - SMTP 发信；
  - 每种已配置的第三方登录；
  - Turnstile；
  - PG 重启后自动恢复（FR-1）；
  - 备份恢复演练。
- 验收：
  - [ ] 清单逐项记录结果：通过、失败（附原因）、未提供凭证而跳过。

## 6. 数据与接口

数据表（SQLite 和 PG 两套迁移；按项目规则和用户规则一律不用 `CHECK`，取值和不变量由应用层校验、事务和测试保证；历史表里已有的约束不动）：

| 表 | 主要字段 | 说明 |
|---|---|---|
| `site_settings` | `key` PK, `value_json`, `secret_key_id`, `nonce`, `ciphertext`, `revision`, `updated_at` | 站点设置，密钥类设置项加密存储 |
| `site_settings_revision` | `singleton` PK, `revision` | 多节点轮询用 |
| `relay_groups` | `id` PK, `name`, `price_multiplier_ppm`, `models_json`, `rpm`, `tpm`, `concurrency`, `is_default`, `revision` | 分组 |
| `relay_users` | `(team_id, member_id)` PK, `caller` UNIQUE, `username` UNIQUE, `email` UNIQUE NULL, `email_verified_at`, `group_id`, `site_role`, `status`, `inviter_caller`, `created_at` | 外键指向 `identity_members` |
| `relay_email_codes` | `digest` PK, `purpose`, `email`, `attempts`, `expires_at` | 只存验证码摘要 |
| `relay_channels` | `id` PK, `name` UNIQUE, `kind`, `base_url`, `settings_json`, `priority`, `weight`, `groups_json`, `models_json`, `model_map_json`, `status`, `revision`, `updated_at` | 渠道 |
| `relay_channel_keys` | `(channel_id, key_id)` PK, `secret_key_id`, `nonce`, `ciphertext`, `last4`, `status`, `status_reason`, `updated_at` | 渠道 Key |
| `relay_models` | `alias` PK, `profile_json`, `price_json`, `price_version`, `enabled`, `revision` | 模型与基础价 |
| `catalog_revisions` | `revision` PK, `digest`, `created_by`, `created_at` | 库内配置编译后的目录修订，用于回滚 |
| 现有 `wallet_orders` 等 | 新增 `provider`、`pay_amount_minor`、`pay_currency`、`topup_ratio_ppm` 可空列 | 易支付订单 |

接口（都挂在现有前缀下，鉴权方式沿用现有机制）：
- 公开接口：`/setup`、`/v1/auth/register`、`/v1/auth/email/send-code`、`/v1/auth/password/reset`、`/v1/auth/oauth/{provider}/start|callback`、`/v1/auth/oauth/pending/*`、`/v1/auth/telegram/callback`、`/v1/auth/methods`（返回已启用的登录方式）、`/v1/payments/epay/notify`、`/v1/payments/epay/return`。
- 用户接口：`/v1/portal/keys*`、`/v1/portal/usage*`、`/v1/portal/topup`、`/v1/portal/bindings*`、`/v1/portal/dashboard`。
- 管理接口：`/admin/v1/users*`、`/admin/v1/groups*`、`/admin/v1/channels*`（含 `/test`、`/keys`）、`/admin/v1/models*`（含价目的导入和导出）、`/admin/v1/settings`、`/admin/v1/orders*`、`/admin/v1/dashboard`。

配置（TOML 只放基础设施）：
- `[relay] public_team = "public"`、`master_key_env = "SLUICE_MASTER_KEY"`、`site_origin = "https://..."`。
- 其余运营项都在后台修改。

## 7. 界面与交互

- 沿用现有运维台和门户的原生 HTML、CSS、JS 写法，以及中文文案和现有的 CSS 变量，不引入构建步骤。
- 登录页按 `/v1/auth/methods` 的返回结果渲染按钮，没有启用的方式不显示。
- 状态要求：
  - 列表页有空状态；
  - 表单保存时有加载状态；
  - 版本冲突时提示“已被他人修改，刷新后重试”；
  - 密钥类字段只显示末四位，点击“更换”后才出现输入框；
  - 手机宽度下不出现横向滚动。

## 8. 边界与异常

- 主密钥丢失：库里的密钥无法解密，对应的渠道和登录方式显示“无法解密，请重新填写”，其他功能照常。
- 设置修订冲突：保存时返回 409，不会悄悄覆盖。
- 动态调用方 ID 与 TOML 调用方冲突：拒绝创建，提示改名。
- 注册滥用：按 IP 和邮箱限流，支持 Turnstile 和域名黑白名单；同一 IP 每天的注册次数可配置。
- OAuth 回调：校验 `state`、PKCE（如果提供方支持）和 `nonce`；第三方返回的邮箱未验证时，不能当作已验证邮箱。
- 易支付通知：
  - 先查订单再验签。未知订单返回失败。
  - 已入账的订单再次收到通知，直接返回成功。
  - 金额以分为单位比较，不比较浮点数。
- 用户被禁用时正在进行的请求：进行中的请求自然结束，新的请求和事件被拒绝。
- 渠道全部不可用：沿用现有的 503 和排除原因记录。
- 多节点：设置和渠道的修订号收敛之前，各节点可能短暂使用不同版本；后台显示各节点已应用的修订号（复用现有节点状态）。

## 9. 技术方案要点

- 复用：
  - `src/local_auth_crypto.rs`：加密存储。
  - `src/usage_store/identity*.rs`、`local_auth*.rs`：成员、会话、密码、TOTP、Passkey。
  - `src/oidc.rs`：通用 OIDC 和 Google。
  - `src/gateway.rs` `publish_catalog` 与目录修订、回滚。
  - `src/usage_store/wallet.rs`、`orders.rs`、`referrals.rs`、`vouchers.rs`。
  - `src/pricing.rs` 的分档和快照。
  - `src/traffic*.rs` 的准入。
  - `src/probe.rs`：渠道测试、余额。
  - `src/egress.rs`：所有新增的出站请求（OAuth、SMTP、易支付、Vertex 令牌）都走出网白名单。
  - 管理审计、写入范围、重新认证。
- 修改：
  - `src/auth.rs`：调用方查找增加数据库来源；用户禁用后立即生效。
  - `src/config.rs`：新增 `[relay]` 段；校验数据库调用方与 TOML 调用方之间的冲突。
  - `src/credential.rs`：新增“库内加密 Key”和“Vertex 服务账号”两种凭证来源。
  - `src/pricing.rs`：增加分组倍率。
  - `src/usage_store.rs`：写线程失败后恢复（FR-1）；新增迁移。
  - `src/local_auth_http.rs`：开放注册和邮箱验证。
  - `src/admin_console/*`、`src/user_portal/*`：新增页面。
  - `scripts/deploy.sh`、`deploy/`：公网模式和备份。
- 新增：
  - `src/relay/`：设置、用户、分组、渠道、模型的存储和管理接口。现有模块都以“团队内部”和“配置文件”为前提，放在一起会让边界不清，所以单独建一个模块，同时复用上面列出的底层能力。
  - `src/relay/oauth/`：各提供方的适配，非标准协议的微信、Telegram、钉钉单独实现。
  - `src/relay/mail.rs`：SMTP 发信。
  - `src/epay.rs`、`src/epay_http.rs`：易支付，结构参照 `stripe.rs`。
  - `src/upstream/azure.rs`、`src/upstream/vertex.rs`。
- 依赖与风险：
  - 新增依赖：SMTP 客户端（`lettre`，使用 rustls）。JWT 签名先尝试用现有的 `ring` 自己实现，不够用再加依赖。
  - 风险最大的是 `auth.rs` 和各个按调用方配置做校验的地方（预算、钱包、缓存名单）。这些地方都需要接受数据库调用方，属于大范围改动，要靠现有的 677 项验收兜底回归。
  - 数据迁移：在 SQLite 和 PG 上各新增一个版本号，旧库可以平滑升级，旧的 TOML 部署行为保持不变。

## 10. 任务拆分

按项目惯例分批：开发过程中只跑基础单测，每批结束后跑一次完整验收（格式检查、Clippy、全部 Rust 测试、全部本地验收、官方 SDK 脚本），然后再开始下一批。提交和推送等你确认后再做。

第一批：底座
- [x] T1 账本写入失败自动恢复（FR-1）
- [x] T2 主密钥、加密存储与轮换（FR-2）
- [x] T3 站点设置的存储、接口和多节点同步（FR-3）
- [x] T4 动态调用方与分组：`auth.rs` 和各处按调用方的校验接入数据库来源，加分组限额（FR-4）
- [x] T5 后台账号登录、站点角色、安装向导（FR-4）

第二批：注册与登录
- [ ] T6 按两个项目的基线核对登录方式清单，更新 FR-5（FR-5）
- [ ] T7 邮箱注册、验证码、找回密码、SMTP、Turnstile、域名黑白名单、注册模式（FR-5）
- [ ] T8 OAuth 框架与 GitHub、Google、Discord、LinuxDO、钉钉、通用 OIDC，以及账号绑定和“完成注册”流程（FR-5）
- [ ] T9 微信（扫码和公众号验证码）、Telegram（FR-5）

第三批：渠道与价格
- [ ] T10 渠道和 Key 存库、编译成目录修订、后台增删改、一键测试（FR-6）
- [ ] T11 Azure OpenAI 适配（FR-7）
- [ ] T12 Vertex AI 适配，覆盖 Gemini 和 Claude（FR-7）
- [ ] T13 国内厂商预设，开发前逐家核对官方地址（FR-8）
- [ ] T14 模型和价格的后台编辑、分组倍率、价目导入导出（FR-9）

第四批：充值与界面
- [ ] T15 易支付订单、通知、充值比例、返佣扩展、人工退款（FR-10）
- [ ] T16 用户控制台各页面（FR-11）
- [ ] T17 管理后台各页面与数据看板（FR-12）

第五批：上线
- [ ] T18 公网部署模式、备份恢复、运营手册（FR-13）
- [ ] T19 预发环境真实联调（FR-14，需要你提供机器、域名和凭证）
- [ ] T20 更新 `docs/plans/upstream-coverage.md` 和路线图，并对照本文验收标准逐条自查

暂停时的遗留项（2026-12-18）。恢复后按所在任务处理：
- 分组价格倍率只保存，不参与扣费，在 T14 接入。分组 TPM 推迟，压测前和按调用方的 TPM 计数一起改。
- FR-3 的“节点 B 拒绝注册”要等 T7 有注册功能后验收；设置 10 秒内同步到节点 B 已验证。
- FR-2 的“渠道 Key 库里只有密文”要等 T10 有渠道后复验；站点密钥设置已验证。
- `turnstile.site_key` 和 `turnstile.secret_key` 已在站点设置里，T7 直接使用。`Snapshot::flag`、`domains`、`secret` 和 `Relay::secret` 标了 `#[expect(dead_code)]`，T7 用上后编译器会提示删掉这些标注。
- 既有失败：`tests/business_mcp.py` 的 `test_cancelling_an_sse_call_with_progress`，在 3ba4c55 上同样失败，与本需求无关，单独处理。
- 完整验收需要历史版本二进制：`postgres_usage.py` 用 6a325d4（第 18 版），`business_mcp_migration.py` 用 4e3da07，`local_auth_migration.py` 用 06d8517。PostgreSQL 用例还需要 `TEST_PG_DSN`、`psql` 和 `redis-server`。

## 11. 假设与待定

- 假设：
  - 价格表达沿用“每百万 Token 分档价”，再加上分组倍率，不改成 new-api 那种“模型倍率 + 补全倍率”。
  - 公开用户统一放在一个公开团队里，分组是用户属性；现有的团队、成员、经理功能留给内部使用。
  - 数据库只支持 SQLite（单机）和 PostgreSQL（多机），不加 MySQL。
  - 界面只做中文，沿用现有的原生 JS 风格，不引入构建步骤。
  - 管理员用账号密码加 2FA 登录后台；管理 Key 保留给 API 使用。
  - 新用户赠送额度、充值档位、最低充值额、充值比例都在后台配置，默认值分别为 0、[10, 50, 100] 美元、1 美元、7.0。
  - 主密钥由运营方保管，丢失后库里的密钥无法恢复（运营手册里会写明）。
- 待定：
  - Discord 等第三方登录的完整清单，在 T6 核对后确定。
  - 各家易支付实现（如彩虹易支付）的签名和字段差异，以联调商户为准。
  - 预发机器、域名和各类凭证的提供时间，影响 T19 什么时候能开始。

## 变更记录

- 2026-12-07 创建
- 2026-12-07 用户要求加入订阅账号池化。未纳入，原因见“非目标”第一条。
- 2026-12-07 第一批 T4、T5 完成，实现与原文的差异：
  - 分组外的模型返回 404 `model_not_found`，不是 403，和配置调用方的行为保持一致。
  - 分组限额先做 RPM、并发和每日额度；TPM 推迟，原因是 TPM 需要在响应结算后回填，和现有的按调用方 TPM 计数要一起改，放到压测前单独做。
  - `[relay]` 用 `keyring_env` + `active_key_id`（与本地登录的密钥环格式相同），不是单一的 `master_key_env`。
  - 站点角色的权限：超级管理员拥有除“部署”外的全部写入范围；管理员没有站点设置、配置变更和扩展三项，也不能授予或修改任何站点角色，不能编辑带角色的用户（返回 403 `root_required`）。部署任务和管理 Key 绑定，原始 TOML 的应用、暂存和回滚也没有对应的写入范围，这两类只能用管理 Key 发起。管理员也不能给带站点角色的用户签发邀请或恢复令牌（否则可以接管超级管理员账号），公开团队不能设置团队经理。
  - 后台会话写操作额外要求：请求来源等于站点地址；最近 5 分钟内登录过。读操作不受限。撤销角色或禁用用户后，该会话下一次请求立即返回 401。
  - 用户名或邮箱登录在 T5 提前做了：`/v1/auth/local/login` 接受 `{login, password}`。未知用户和禁用用户与密码错误返回相同结果。
  - 安装向导在超级管理员“设置了密码且绑定了 TOTP 或 Passkey”时才算完成，完成状态写入 `relay_state.setup_completed_at`，之后入口永久关闭；中途停下可以用同一用户名继续。每个节点启动时各自生成安装令牌。
  - `[relay]` 需要 `[local_auth]` 才能使用站点账号登录后台；未配置时启动日志给出警告，后台只接受管理 Key。
  - 分组的价格倍率在 T4 只做了存储和管理接口，扣费时还不使用，在 T14 接入。
  - 运维可见性：账本写入恢复状态在 `/admin/v1/status` 的 `usage_store` 字段；同一接口的 `relay` 字段给出本节点已应用的设置修订号、用户目录修订号和用户数，用来发现落后的节点。
- 2026-12-07 第一批完整验收：
  - 修复：`migrate-usage-postgres` 只接受到第 21 版的 SQLite 快照，且不迁移站点设置、分组和用户；现在接受第 22 版并一起迁移（目标库里预置的修订行和默认分组会被源数据替换）。
  - 修复：PG 模式下账本不可用时，`/admin/v1/status` 也被拦截，看不到恢复状态；现在这个只读本节点内存的接口始终可访问。
  - 修复：管理员可以给未注册的超级管理员签发邀请、给超级管理员签发恢复令牌，从而接管账号；现在只有超级管理员或管理 Key 可以对带站点角色的用户这样做，公开团队也不能设置团队经理。
  - 新增站点设置 `turnstile.site_key`（公开）和 `turnstile.secret_key`（加密），供 T7 使用，同时让加密设置在本批就有真实的测试对象。
  - 已知的既有问题：`tests/business_mcp.py` 的 `test_cancelling_an_sse_call_with_progress` 在上一个提交（3ba4c55）上同样失败，与本批无关，单独处理。
- 2026-12-18 第一批已合并到 main（0311ccd）。按用户决定暂停，第二批未开始，状态改为 paused；遗留项记在第 10 节末尾。
