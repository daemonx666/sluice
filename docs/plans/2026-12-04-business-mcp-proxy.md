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
