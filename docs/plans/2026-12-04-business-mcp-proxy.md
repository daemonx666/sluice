# 业务 MCP 通用代理

对应路线图第 10 项，操作入口批次验收后执行。复用管理 MCP 的 JSON-RPC 基础解析、外部 OAuth、出网策略、身份、流控和审计；调用方入口和权限独立，不能借用管理 MCP 的 Viewer/Operator 身份。

## 入口与协议

- 新增 `/mcp` Streamable HTTP 入口，固定公开版本协商、initialize/initialized、ping、tools/list、tools/call 和对应取消通知。POST 返回 JSON 或有界 SSE；不提供独立服务器通知流时 GET 明确返回 405。声明的能力必须与实现一致，不虚报 sampling、elicitation、tasks 或断点恢复。
- 保留 MCP-Protocol-Version、Accept、Origin、会话和 JSON-RPC ID 校验。接受的通知返回 202 空正文。上游 SSE 的事件、工具结果及结构化结果按协议转发，普通工具执行失败用 isError，传输/协议错误使用各自错误语义。
- 只支持配置登记的完整远端 HTTP MCP 地址；不执行客户端提供的 stdio 命令或任意 URL。代理模式、私网、DNS 和重定向限制复用现有独立 Policy，不改变网关全局信任边界。

## 工具配置、身份与授权

- 管理员为服务登记 endpoint、独立上游凭据、允许的本地工具名到远端名的映射、已批准 inputSchema/outputSchema 和明确调用范围。自动发现仅辅助比对，不授予权限；新增工具默认拒绝，已批准工具的 schema 变化应暂停调用并显示待核对。
- 首版接受现有调用方 Bearer Key，兼容托管成员 Key、团队撤销、IP/CIDR；不把这种模式宣称为完整 MCP OAuth 授权流程。若启用外部 OAuth，使用独立资源 audience、作用域及 subject→成员映射，不能复用管理员 token 的权限。
- tools/list 和 tools/call 每次重检：调用方、团队/成员与 Key 的工具范围取交集，缺省拒绝；分页游标与身份、配置版本绑定。知道工具名不等于有调用权。
- 不透传调用方 token 给上游，远端凭据从显式环境配置读取，输出和错误脱敏。工具描述、结果及 annotations 都属于上游数据，不能作为提升权限的指令。

## 会话与调用生命周期

- 下游会话随机、有 TTL 和容量上限；上游会话按调用方/Key、下游会话、服务和配置代次隔离。共享服务凭据不允许跨用户复用有状态上游会话。DELETE 关闭自己的会话，过期返回 404 并要求重新初始化。
- 首版状态保存在当前节点，显式要求会话粘性；跨节点请求不能误用其他用户会话。若增加共享元数据，仍须处理实际流所在节点，不声称 Redis 元数据本身能迁移连接。
- 下游 request ID、远端 ID、进度/取消及 session ID 各自映射，取消只能作用于本人当前请求。HTTP 断连不代表上游工具未执行，不自动重试非幂等 tools/call；请求发出后失联标记结果未知。
- 对响应字节、单事件、累计 SSE、工具 schema、列表页/游标、并发、队列和执行/写超时设上限，支持背压。未实现 Last-Event-ID 恢复时明确拒绝，不能错误重放具有副作用的工具。

## 准入、审计和费用

- 从既有流控提取协议无关的请求准入，复用本机/Redis 的调用方、IP、团队、成员、Key RPM 和并发。控制方法有独立防滥用边界；每个已准入 tools/call 计一次请求，并发持有到结果/取消/有界关闭。不能伪造 LLM 模型或 Token 来复用模型配额。
- 审计增加明确的非模型调用类型，记录工具标识、派发次数、状态、耗时和结果是否未知；不记录 arguments、结果正文或凭据。复用持久提交和派发意图，并区分 SQLite 与 PostgreSQL 已有崩溃恢复保证。
- 工具费用需要显式声明的固定调用价格或已实现的实际计费契约；未知价格不能被当成免费。绑定财务预算的调用方若没有可计算且明确支持的工具价格，在出站前拒绝。无预算模式可调用，但费用标记 unknown，不进入虚假的零额模型账单。计费请求复用预留、一次性结算和未知结果保守语义。
- 如需数据结构扩展，用新增版本迁移，复合租户引用、唯一约束和应用层校验；不新增 CHECK，不删除历史数据。

## 实施与验收

先配置/授权与公共解析，再端点生命周期、工具转发、SSE/取消、共享准入、审计费用和管理状态；每次最多编辑三个文件。写完测试源码、示例和文档后统一运行测试。

本地 MCP 模拟上游及官方 SDK 覆盖初始化、版本/Accept/Origin、通知、分页、工具参数校验、JSON/SSE、会话隔离、每请求撤权、未知/变化工具、取消/乱序/断连、非幂等不重试、恶意目的地/重定向、慢流/大小/容量、Redis 双节点共享准入、未知费用拒绝及持久化故障。再统一运行全部现有回归、数据库迁移演练、格式和严格 Clippy；规格与质量复核通过后推送 main。

## 规范与接入条件

- [MCP Streamable HTTP](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports)
- [MCP Tools](https://modelcontextprotocol.io/specification/2025-11-25/server/tools)
- [MCP Authorization](https://modelcontextprotocol.io/specification/2025-11-25/basic/authorization)

框架和模拟验收可直接开发。真实业务接入需要端点、已批准工具/schema 清单、调用范围、远端凭据及费用约定；具有生产副作用的真实调用仍需用户明确确认，通用开发不试调真实业务。

## 实施说明

已实现：

- `src/mcp_http.rs` 抽出管理 MCP 与业务 MCP 共用的版本、Accept、Content-Type、JSON-RPC 形状与 initialize 校验；管理 MCP 改用该模块，行为不变。
- `src/business_mcp/` 提供 `/mcp`：版本协商、initialize/initialized、ping、分页 `tools/list`、`tools/call` 和 `notifications/cancelled`。POST 返回 JSON 或有界 SSE，GET 返回 405，DELETE 关闭自己的会话，过期或他人会话返回 404，拒绝 `Last-Event-ID`，接受的通知返回 202。能力只声明 tools。不支持 JSON-RPC 批量（包括 2025-03-26 版本）。
- `[business_mcp]` 严格配置：服务、完整 endpoint、独立凭据环境变量（至少 8 字符）、本地到远端工具名映射、已批准的 inputSchema/outputSchema（受限 JSON Schema 子集）、`callers/teams/members/keys` 范围（默认拒绝）、可选固定价格和全部上限。出网复用现有 `[egress]`，明文 HTTP 仅限开发选项下的回环地址，不跟随重定向。
- 每次 `tools/list`/`tools/call` 重检身份与范围，复用调用方 Key、托管成员 Key、团队/成员撤销和 IP/CIDR；派发前再检查一次。后台每 2 秒复核已有会话，Key、成员或团队被撤销后关闭会话并取消其正在执行的调用。`tools/list` 只列已验证（Verified）的工具；上游工具未批准则隐藏和拒绝，已批准工具的 schema 变化或消失则暂停并在管理状态显示待核对；`/admin/v1/business-mcp` 提供只读状态。
- 上游会话按下游会话、调用方 Key 和服务隔离；请求 ID、上游 ID、进度令牌与取消各自映射；不自动重试，请求发出后失联、超时、上游重定向或断连报告 `resultUnknown`，并尽力向上游发取消通知；被取消的请求不再回复；上游在 SSE 中发来的服务器请求以 -32601 回复。
- 结果脱敏：content 只允许五类条目并按已知字段重建，丢弃嵌套 `annotations` 与 `_meta`，限制条数和单项大小，`structuredContent` 按批准的 schema 校验；任何字符串或键含有上游凭据时整个结果被替换为通用工具错误并记录 `business_mcp_redaction`（不含凭据）。
- 准入从现有流控抽出协议无关入口（本机 `Transaction::check_protocol_request`/`commit_protocol_request`，Redis `acquire_request`），复用调用方、IP、团队/成员/Key 规则的 RPM 与并发键，不伪造模型或 Token；控制方法另有按 Key 的本机限额。单 Key 并发上限 `max_concurrent_calls_per_key` 先于全局名额检查，加载时要求单个 Key 可达到的并发低于全局上限。
- 费用与账单：未配置固定价格时费用记为 `unknown`；绑定预算、钱包或订阅的调用方（无论工具是否有价格）在准入之前被拒绝，不消耗 RPM。
- 审计：`business_mcp_call` 日志和 `sluice_business_mcp_calls_total` 指标之外，配置 `[usage]` 时每次调用在发往上游前写入 `business_mcp_calls` 派发意图（新增 SQLite 版本 21，PostgreSQL 增量路径用 `sluice_business_mcp_schema` 标记表，进口顺序已加入，无 CHECK），结束后补写；意图写入失败则拒绝调用。`GET /admin/v1/business-mcp/calls` 只读查询用于对账未知结果。记录不含参数和结果。
- `examples/business-mcp.toml`、README 章节、`tests/business_mcp.py`（本地模拟上游、官方 SDK、Redis 双节点）和 `tests/business_mcp_migration.py`（SQLite 升级、旧二进制拒绝、PostgreSQL 增量升级与双节点并发启动、SQLite 快照导入）。

仍未实现或有意推迟：

- 带固定价格的预算、钱包或订阅调用没有结算：按次预留、一次性结算和未知结果的保守语义依赖模型用量账本，没有在这里改造；这类调用方一律被拒绝。无预算调用方的费用为未知或显式价格，调用记录里的价格只是配置值，不进入账本。
- 没有 `[usage]` 时只有日志和指标，没有持久记录。有 `[usage]` 时，派发意图写在发起 `tools/call` 之前，但此前的发现请求（`tools/list`）已经联系过上游。
- 凭据回显检测只覆盖解码后的字符串，不识别 base64、URL 编码等变形形式，不能替代上游自身的最小披露。
- 未做外部 OAuth 资源服务器模式（独立 audience、作用域、subject 到成员的映射）；只接受调用方 Bearer Key，不应宣称为完整 MCP OAuth。
- 会话仅在本节点，需要会话粘性，Redis 只共享准入计数，不迁移会话或连接。控制方法的限额按节点计数。
- 批准的 schema 只支持受限子集且必须与上游完全一致，使用 `$ref`、`oneOf`、`pattern` 等关键字的上游暂不能代理。发现按 TTL 惰性刷新；刷新失败时已验证目录最多再沿用 5 分钟，超过后工具回到未验证并不再列出。
- 不支持 sampling、elicitation、tasks、服务器通知流和断点恢复。
- 会话撤销复核每 2 秒一次，身份库短暂不可用时不会关闭会话（每次请求仍会逐次重检并失败关闭）。

真实部署仍需要：业务服务的完整 HTTPS 端点和出网白名单、经评审的工具与 schema 清单、调用范围、远端凭据、费用约定。有生产副作用的真实调用须用户明确确认，本批次所有验收只访问本地模拟服务，未试调任何真实业务。

## 验收记录

2026-12-04 统一验收通过：格式、构建、298 项 Rust 单测、严格 Clippy，58 组本地验收共 674 项用例及官方 SDK 脚本，无跳过。新增 `tests/business_mcp.py` 46 项（官方 MCP Python SDK、本地模拟上游、Redis 双节点）和 `tests/business_mcp_migration.py` 3 项（前一版本二进制、PostgreSQL 与 Redis）。所有调用只访问本地模拟服务。
