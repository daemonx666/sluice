# New API 与 Sub2API 功能对照

基线为 [New API 5911c8cca](https://github.com/QuantumNous/new-api/tree/5911c8cca) 和 [Sub2API 667902572](https://github.com/Wei-Shaw/sub2api/tree/667902572)。本表按调用方和管理员要完成的工作合并功能。本表同时记录已交付行为及其覆盖边界。剩余项见[当前去重后的优先级](2026-12-03-roadmap.md#当前去重后的优先级)。[实施路线图](2026-12-03-roadmap.md)记录各批验收。

WebSocket 可选消息级限流已验收交付，显式 response.create、受控 Realtime VAD 自动回复及 Responses steer 后续响应共用已有层级限额，默认模式按连接计量。音频确认、保守字节计数及独立转写边界见[专项计划与验收](2026-12-04-audio-steer-admission.md)。

四协议精确响应缓存已验收交付。调用方显式开启后，原生纯文本 Chat、显式无状态 Responses、Claude Messages 和无资源缓存引用的 Gemini 支持 JSON/SSE；流缓存限单消息、单文本块或单候选。命中复用鉴权、IP/Key/团队准入及预算，零费用结算并计入套餐请求数，并发持有到重放结束、取消或期限。启用用量存储时等待真实提交回执。账号凭据代次和调用 Key 隔离；容量含正在录制和重放的占用。未知扩展、工具、多模态及转换请求继续旁路。[范围与验收](2026-12-04-protocol-stream-cache.md)。

本轮已交付 Key 网络准入、目录热更新、OTLP、本机自适应调度、[公开文本与工具协议转换](2026-12-04-public-protocol-conversion.md)、[音频与 steer 准入](2026-12-04-audio-steer-admission.md)及[无状态 JSON/SSE 缓存](2026-12-04-protocol-stream-cache.md)。随后依次处理[本地认证与权限](2026-12-04-local-authentication.md)、[操作入口](2026-12-04-operational-ui.md)、[业务 MCP](2026-12-04-business-mcp-proxy.md)及[其他桌面普通打包](2026-12-04-desktop-packaging.md)。后续计划不代表已交付；各批统一验收后更新下表。真实厂商语义、插件迁移、部署写操作、支付与签名发行分别保留其接入信息或授权条件，见路线图第 11–16 项。

| 统一能力 | New API 的入口或实现 | Sub2API 的入口或实现 | Sluice 已交付范围及边界 |
| --- | --- | --- | --- |
| 发现模型、选择模型 | 模型列表、映射、模型供应商管理 | 模型列表、模型广场、复合分组白名单 | 部分。模型广场共用别名、能力和调用方权限，可查看销售费率。模型、能力、路由及调用方模型权限热更新已验收；旧会话保留目录快照，当前权限撤销优先。基础配置仍需重启。 |
| 对话与工具调用 | Chat Completions、Responses、Claude、Gemini、协议转换 | Chat、Messages、Responses、Gemini、Codex/Antigravity 专用入口 | 部分。四种公开协议的原生 JSON/SSE 共用管线，受支持的纯文本和客户端函数转换共用 IR、路由、账号池及审计。向 Messages 输出需完整输入/输出和缓存读取计量；其 SSE 不能使用末尾才给用量的 Chat/Responses 上游，Gemini 需首内容前提供计量。未知参数、思考/签名、多模态等无法等价语义拒绝转换，原生入口保留。Bedrock Converse 仍用原生 JSON/AWS 事件流。显式保存的 Responses 可管理标识，转换只支持无状态 Responses。 |
| 实时长连接和上下文 | Realtime、Responses WebSocket | Realtime、Responses WebSocket、Gemini cachedContents、count_tokens 等 | 部分。已支持 OpenAI 兼容 Realtime 与原生 Responses WebSocket、会话内媒体、函数工具及连接内续接。消息模式支持 JSON 音频、受控 VAD 回复、按响应 ID 打断及 steer 独立后续许可，复用准入和资源锁；音频采用有界保守计数，受控模式禁用独立转写。Grok Voice 复用相同 Realtime 入口，原连接模式支持二进制音频和独立工具完成事件。Gemini 显式缓存支持创建、分页、续期、删除及生成引用。显式保存的 Responses 与 Gemini 缓存可选共享 PostgreSQL 元数据。其他供应商实时协议按接口另行适配。 |
| 多模态、向量及任务 | 图像、音频、向量、重排、视频和第三方异步任务插件 | 图片、视频、向量、异步生成与制品、厂商专用接口 | 部分。支持 OpenAI 向量、Cohere V2 重排、同步图片生成和二进制语音合成，复用准入、账号池和预算。图片编辑、音频转写与翻译共用 multipart 上传。Seedance 作业支持提交、查询、取消或删除与产物访问，可经归属校验后通过网关流式下载。Grok 视频复用提交、查询和制品访问。已支持私有本地转存、归属校验下载和到期控制。媒体任务元数据可选跨节点共享；三类既有 SQLite 资源支持离线快照导入。私有 S3 兼容制品可跨节点归档和流式下载，实际桶需读写授权。 |
| 供应商和认证适配 | 渠道适配器、多密钥、凭证刷新 | OAuth/API Key、各类订阅账号、账号导入和令牌生命周期 | 部分。支持 Bearer、x-api-key、x-goog-api-key、授权 OAuth 刷新和 AWS SigV4。出站认证按实际目标协议选择；静态账号可用有限 auth_header 覆盖并复用探测/换证，OAuth 仍用 Bearer，AWS 不进入公开协议转换。可导入已授权刷新令牌或通过浏览器授权写入。Bedrock 支持 Converse、ConverseStream、CountTokens、InvokeModel 及流式 InvokeModel。订阅资格在同一账号池校验。System One 和 Grok 公开缓存头保持原范围；Codex Live 专用接口和 Antigravity 运行时仍需对应接入条件。 |
| 路由、调度与容错 | 渠道组、优先级、权重、亲和与重试 | 复合组、粘性会话、账号调度、平台准入 | 部分。支持优先级、权重、会话亲和、故障切换及按团队或 Key 灰度；目录和灰度规则可热更新、回滚，旧会话和在途请求使用原目录版本，保留 16 代容量边界。可按别名启用本机最少在途与首内容延迟调度，保留原资格、会话和归属约束。部署共享 Redis 时，跨副本同步轮询、准入、冷却和探测状态。链路支持 traceparent、合法 tracestate、父上下文采样及可选 OTLP/HTTP JSON 导出，已有标准 Collector 兼容验收。 |
| 访问控制、资源配额 | API Token、用户组、令牌权限、限额 | API Key、用户组、模型白名单、并发/速率限制 | 部分。独立调用方 Key、模型权限；调用方、模型别名与上游账号已有速率和并发控制。Key IP/CIDR 策略及 IP 速率、并发限制已验收，可配置可信代理解析客户端地址。聚合规则支持全局、团队、成员、单 Key、上游合计及选择条件交集，复用本机与 Redis 准入。Token 分钟额度采用按模型配置的预估预留与实际用量结算，缺失用量保留预留。影子规则记录判定和指标。日预算在出站前预留，套餐按周期限制请求量和可用模型。上游返回 429 的冷却独立于主动限流。 |
| 用户身份与后台权限 | 注册登录、OAuth/OIDC、通行密钥、2FA、会话、RBAC | 注册登录、外部身份、TOTP、通行密钥、自定义管理 Key 和权限 | 部分。管理 Key 独立于网关调用方和对账 Key，支持 viewer / operator。调用方 Key 可以归属一个团队成员，团队、成员及 Key 可分别撤销。已支持单次邀请、OIDC 成员登录、持久会话及成员自助签发和撤销 Key。自助 Key 复用所属调用方的权限和账本。团队经理可管理本团队成员和邀请。OIDC 可核验身份提供方签发的 ACR 与 AMR，用于多因素或通行密钥策略。已支持不依赖外部 IdP 的本地密码登录，强制 TOTP 或 UV Passkey 多因素、单次恢复码和 Operator 线下核验后的恢复令牌；敏感操作要求 5 分钟内重新认证，OIDC 再认证核验签名 auth_time。管理写范围可细分到团队、成员、Key、邀请、角色和恢复。共享账本可跨进程撤销成员和 Key，PostgreSQL 支持将同一身份权威状态用于不同主机。仍无邮件找回、短信验证码和自助注册，自定义管理角色仍有差异。 |
| 用量和定价 | 调用日志、消费统计、缓存/阶梯/倍率定价 | 用量明细、缓存计价、组价、成本和利润 | 部分。支持请求和尝试持久化、查询/CSV、版本化费率、成本估算、日预算与手工对账。可选整数金额钱包复用用量结算和预算预留；支付与订阅沿用钱包账本。已支持 Bedrock 缓存读取和写入的分项计价及用量导出。按 Token 计价的 HTTP 请求支持团队、上游及组合费率，并保留实际报价来源。已支持标准化供应商账单导入、定时拉取和差异核对。具体厂商的原始账单格式依赖对应的标准化适配。 Claude 与 OpenAI 的组织成本快照复用账单源状态接口，实际采集分别需组织分析读取权限或组织 Admin API Key。 |
| 钱包、支付及订阅 | 充值、支付渠道、兑换、套餐、订阅额度重置 | 订单、支付和 webhook、退款、套餐订阅、兑换与促销 | 部分。钱包支持人工入账、余额准入、使用扣费和对账。Stripe Checkout 支持银行卡及可选支付宝的 USD 订单和签名付款通知；支持关联 Stripe 订单的部分退款、退款余额保护及失败返还。支持钱包购买及提前续期，按套餐限制模型和周期请求数。可签发限次、限时兑换码并幂等入账。邀请返佣复用支付与退款事务，按净充值核对奖励。独立支付服务商按实际收款需求接入。 |
| 邀请、运营及用户自助 | 邀请返利、签到、公告、个人设置、钱包 | 邀请返利、推广、公告、通知、用户设置 | 部分。已支持邀请返佣、钱包和持久化个人设置。门户支持按时间窗展示公开公告和调用方定向通知，钱包签到按调用方与 UTC 日期幂等入账。公开公告可由允许的 HTTPS 来源嵌入，公告与定向通知的已读状态已按调用方持久化。 |
| 管理台、门户与交互 | Web 控制台、Playground、模型目录、设置 | 用户/运维控制台、模型广场、嵌入外部系统、设置 | 部分。运维台共用管理 API，读模型、上游账号健康、调用方授权和用量，支持账号配置校验、热应用及回滚，模型与路由可在线保存并在重启后生效。状态显示磁盘配置和运行版本。调用方门户提供模型广场、流式或普通 Playground、钱包兑换和设置。运维台可管理团队、成员、Key 归属、经理角色、邀请与恢复令牌，按写入范围显示操作，并展示路由版本、灰度目标、本节点缓存/调度/WebSocket 统计和部署目标；门户为经理提供本团队成员管理。流控、网络策略和价格仍通过 TOML 变更，尚无表单化编辑。 |
| 渠道探测和运维 | 渠道测试、余额、模型发现/同步、Ollama/vLLM/SGLang、系统任务、节点心跳 | 账号/渠道监控、监控模板、定时探测、告警、运维详情 | 部分。已有只读主动探测、健康/配额/模型发现和结构化状态变化日志。运维台按账号显示新发现与配置缺失差异、样本是否过期和最近余额。余额解析支持配置嵌套字段，可用模板在多个上游复用探测配置。跨节点心跳、已应用配置对照和 Prometheus 指标已接入运维台及管理 API。Prometheus 和 Alertmanager 提供聚合告警及触发/恢复投递。 |
| 安全、审计与出网 | 管理审计、过滤/脱敏/审核插件、渠道出网配置 | 风控、提示词审计、代理、TLS 指纹、错误透传与合规设置 | 部分。凭证隔离、网关错误和日志脱敏；管理 API 产生结构化审计。主机白名单和受控代理覆盖推理、探测及 OAuth。原生审核按权限和模型输入能力路由，输出脱敏摘要审计。Chat 支持按公开别名配置本地文本阻断和出站前脱敏。可通过配置版本暂停计费准入。 |
| 扩展、管理集成与部署 | JavaScript 插件上传/激活/回滚、任务原生路由、供应商插件、模型部署管理 | MCP/OAuth、管理集成、插件后台、数据管理和备份 | 部分。HTTP 扩展共用管理员角色、出网策略和持久化版本登记，支持激活与回滚。管理 MCP 共用只读管理工具与角色，支持外部 OAuth 服务器、资源元数据发现和工具级作用域。业务 MCP 代理 `/mcp` 以调用方 Key 访问登记的远端 HTTP MCP 服务，只开放已批准且 schema 一致的工具，复用撤销、IP 规则、本机与 Redis 准入、出网策略，并持久记录调用意图与结果未知状态；预算调用方结算与 OAuth 资源服务器模式未做。Operator Key 已支持管理写入范围，继续复用原角色和 MCP OAuth 读取作用域。JavaScript 插件兼容待明确迁移清单。Ollama 部署支持模型库存、运行状态、拉取、加载及卸载，变更可选择持久后台队列。vLLM 和 SGLang 支持只读模型目录及存活查询。 |
| 分布式运维 | 多节点同步、DB lease 定时任务 | 数据库、缓存、并发调度与运维服务 | 部分。提供 `scripts/deploy.sh` 一键容器部署：SQLite 单容器、内置 PostgreSQL 与 Redis（仅回环互通）或连接外部数据库三种模式，非 root、只读根文件系统、密钥不进镜像。Redis 跨实例共享调用方、模型与账号的速率和并发准入；已增加共享账号轮询及有期限的上游和账号冷却。运维台可发布磁盘配置的期望版本、查看活跃节点及收敛状态；共享探测通过 Redis 租约协调，同代样本按版本校验。支持持久数据的 SQLite 在线备份和独立目录恢复。同一主机的多进程可共享钱包、预算、订阅、订单与身份状态，并在 Redis 失联时拒绝业务流量。可显式使用 PostgreSQL 启用跨主机共享预付账本和身份权威状态。Redis 继续承担流控与 namespace 绑定；迁移支持来自历史 SQLite 的离线快照。附带节点、版本与账号异常的聚合告警。 |

### P0 路由增量

模型目录已支持按实际模型声明能力组合。候选选择支持协议、工具、流式和输入过滤、按优先级加权、按调用方和别名的会话亲和，以及显式声明上下文兼容的迁移。实现沿用现有上游账号池。服务端 Responses 上下文、双向 Chat/Responses 转换与多节点调度见[交付记录](2026-12-03-roadmap.md)。

### P0 账号生命周期与探测增量

同一账号池支持 Unix 热增删、启停和换证，Bearer、授权 OAuth 刷新、AWS SigV4 共用已有的路由与故障处理。可选探测记录模型及配额变化。共享 Redis 时通过租约避免重复探测，节点告警由 Prometheus 和 Alertmanager 投递。供应商专有的订阅导入、交互登录与专用余额解析仍需单独适配。[运行规则](../../README.md#上游账号管理与探测)

### P0 团队流量控制增量

同一套准入机制为普通和流式请求执行调用方、模型和账号的速率与并发策略，账号本地超限时沿用既有候选与会话约束。速率使用 60 秒滑动窗口，并发名额随响应结束或取消释放。上游返回 429 的被动冷却继续独立生效。[运行规则](../../README.md#团队流量控制)

### 核查依据与限制

- New API 对照[控制面](https://github.com/QuantumNous/new-api/blob/5911c8cca/router/api-router.go)、[转发入口](https://github.com/QuantumNous/new-api/blob/5911c8cca/router/relay-router.go)、[渠道](https://github.com/QuantumNous/new-api/blob/5911c8cca/router/channel-router.go)、[插件](https://github.com/QuantumNous/new-api/tree/5911c8cca/pluginkit)、[前端](https://github.com/QuantumNous/new-api/tree/5911c8cca/web/src/routes)、[后台任务](https://github.com/QuantumNous/new-api/blob/5911c8cca/main.go)。files、fine-tunes、image variations 等有占位路由，不能据此认定上游已实现。
- Sub2API 对照[网关入口](https://github.com/Wei-Shaw/sub2api/blob/667902572/backend/internal/server/routes/gateway.go)、[管理接口](https://github.com/Wei-Shaw/sub2api/blob/667902572/backend/internal/server/routes/admin.go)、[认证、支付、MCP 与用户接口](https://github.com/Wei-Shaw/sub2api/tree/667902572/backend/internal/server/routes)、[后台服务](https://github.com/Wei-Shaw/sub2api/tree/667902572/backend/internal/service)、[前端](https://github.com/Wei-Shaw/sub2api/tree/667902572/frontend/src/views)。Codex 和 Antigravity 路径含专用行为，SystemOne 是额外协议；Seedance 有多个路径别名。Grok 语音在路由与说明文档间存在差异，需实测确认。这些不能仅靠增加 URL 别名覆盖。
- [声明入口索引](upstream-route-index.md)记录固定版本中静态可定位的 HTTP 注册点，供后续逐项核查。动态插件、供应商参数、前端与后台任务按功能族盘点；具体供应商兼容性需要独立验收。相同意图可映射到同一能力，影响鉴权、协议、计量或调度的差异必须保留在适配层和验收用例中。

### 后续适配必须保留的差异

| 能力 | 差异及去重规则 |
| --- | --- |
| AWS 原生推理 | Sluice 接入 Bedrock Converse、ConverseStream、Converse 输入计数，以及 InvokeModel 和流式 InvokeModel。上游项目另外实现了 InvokeModel 的供应商特定请求语义及流式转换。[New API AWS 适配](https://github.com/QuantumNous/new-api/blob/5911c8cca/relay/channel/aws/relay-aws.go) · [Sub2API Bedrock 请求](https://github.com/Wei-Shaw/sub2api/blob/667902572/backend/internal/service/bedrock_request.go) |
| 实时会话与平台边界 | Sub2API 的通用路径 `/v1/realtime` 有 Grok 平台限制，Codex Live 和 Responses WebSocket 各有协议。媒体能力还可能取决于账号资格。协议识别、能力准入和底层传输分别验收。[网关](https://github.com/Wei-Shaw/sub2api/blob/667902572/backend/internal/server/routes/gateway.go) |
| 组和会话连续性 | Sub2API 的复合组按实际平台归属计价和检查权限，Claude 与 Antigravity 会话上下文存在互操作限制。共用候选选择器时，平台兼容性必须先于调度。TypeSafe 的 System One 有独立请求语义。[复合组](https://github.com/Wei-Shaw/sub2api/blob/667902572/docs/COMPOSITE_GROUPS.md) · [平台说明](https://github.com/Wei-Shaw/sub2api/blob/667902572/README.md) |
| 缓存 | Gemini 显式缓存有资源 ID 和生命周期；Grok 客户端工具缓存有单独的选择策略；OpenAI 兼容提示词缓存键按调用方、模型、账号、出站协议和工具定义隔离；缓存 Token 共用现有统计与计价。[Grok 缓存](https://github.com/Wei-Shaw/sub2api/blob/667902572/backend/internal/service/openai_gateway_grok_cache.go) |
| 管理扩展与出网 | New API 插件有独立的 allowedHosts 和管理员信任边界。Sub2API 有上游出网白名单、私网选项、计费熔断，以及面向用户或管理员的 MCP OAuth 授权和审计。统一管理身份，下设扩展权限与目的地策略。[插件规范](https://github.com/QuantumNous/new-api/blob/5911c8cca/pluginkit/v1.md) · [管理 MCP](https://github.com/Wei-Shaw/sub2api/blob/667902572/backend/internal/server/routes/mcp.go) |
| 使用方式 | New API 提供 Electron 桌面打包；Sub2API 有适合单用户或内网的 Simple Mode。已提供回环桌面入口及 macOS 本地应用包脚本，沿用调用方门户和服务配置。[Electron](https://github.com/QuantumNous/new-api/tree/5911c8cca/electron) · [Simple Mode](https://github.com/Wei-Shaw/sub2api/blob/667902572/README.md#simple-mode) |

HTTP Chat、Responses、Messages、Gemini 和 Bedrock Converse 共用可按别名配置的本地文本审核和脱敏。Responses 和 Realtime WebSocket 帧复用相同规则。Ollama 后台任务已覆盖排队、幂等、状态查询和中断核对。

门户公告已读以调用方和公告版本隔离，现有 SQLite 和共享 PostgreSQL 都持久化状态。桌面签名发行需对应平台账户和证书。
