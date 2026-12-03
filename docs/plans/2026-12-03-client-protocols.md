# 主流客户端协议实施计划

第一批通过现有路由器转发 Responses、Anthropic Messages 和 Gemini Developer API 的 HTTP 请求。三种协议共用鉴权、模型权限、账号选择、流控和请求日志。供应商适配保留各自的请求结构、工具定义、流结束事件和用量字段。

| 批次 | 实施位置 | 通过条件 |
| --- | --- | --- |
| 原生生成及 Token 计数 | `src/protocol.rs`、`src/gateway.rs`、`src/stream.rs` | Responses、Messages 和 Gemini 支持普通和流式生成及各自的 Token 计数入口。官方客户端以原生结构读取响应。未授权、超限和不可路由请求的上游调用数为零。 |
| 服务端上下文 | `src/routing.rs`、协议适配和上下文所有权 | 对引用上游存储 ID 的请求校验调用方所有权，固定正确的上游和账号。匿名资源标识和不兼容的账号迁移在本地拒绝。无状态续聊随原协议转发。 |
| 跨协议转换 | 协议适配和路由 | 优先交付 Chat Completions 与 Responses 的文本、函数工具和流式增量互转，再按实际兼容矩阵扩展 Messages 与 Gemini。每个方向验证角色顺序、工具调用与结果 ID、完成原因和用量。超出转换能力的输入须在发送前返回明确错误。 |

开发时运行纯单元测试。批次完成后统一运行格式、Clippy、全量 Rust 测试、构建、现有 Python 集成用例和新协议 HTTP 验收，使用本地模拟上游验证官方客户端。WebSocket、实时长连接和缓存资源生命周期属于路线图第 7 项。

## 已交付

- 原生 HTTP 批次在 `b7ad336` 交付。38 项 Rust 测试、66 项 HTTP 回归以及 OpenAI、Anthropic 和 Google Gen AI 的官方 Python SDK 调用通过。
- Responses 服务端上下文使用可选 SQLite 存储。已验证续聊、查询、删除、重启恢复、流式单一公开标识、跨调用方隔离和账号故障时禁止迁移。持久记录包含标识与路由归属，消息内容由实际供应商管理。
