# Sluice

Sluice 是一个单实例、团队自托管的 Rust AI 网关。调用方使用独立 Bearer Key 和公开模型别名访问 OpenAI 兼容的对话服务。管理员维护别名对应的上游和账号，客户端可以继续使用原来的模型名。

## 启动

从仓库根目录复制示例。编辑 `sluice.toml`，将 `base_url` 设置为已授权上游的 API 根地址（例如以 `/v1` 结尾），并将 `example-chat` 替换为上游实际模型。生产凭证由部署环境或密钥管理器注入。以下本地操作通过隐藏输入读取两个 Key。

```bash
cp -n sluice.example.toml sluice.toml
bash -c 'read -rsp "Upstream API key: " SLUICE_PRIMARY_KEY && echo && read -rsp "Caller API key: " SLUICE_CALLER_KEY && echo && export SLUICE_PRIMARY_KEY SLUICE_CALLER_KEY && exec cargo run --locked'
```

在另一个终端设置相同的调用方 Key，然后调用模型目录和对话接口。默认监听 `127.0.0.1:8787`，跨主机提供服务时请通过 HTTPS 入口接入。

```bash
curl --fail http://127.0.0.1:8787/healthz
bash -c 'read -rsp "Caller API key: " key && echo && curl --fail -H "Authorization: Bearer $key" http://127.0.0.1:8787/v1/models'
```

使用 OpenAI 兼容客户端时设置 `base_url=http://127.0.0.1:8787/v1`、调用方 API Key 和模型 `team-chat`。普通和流式请求均使用 `POST /v1/chat/completions`。工具调用和扩展字段随请求传递；客户端看到的是自己请求的模型别名。旧版配置缺少 callers 时，健康检查可用，业务接口拒绝所有调用。

## 模型路由与账号恢复

[双上游配置示例](examples/model-routing.toml)将一个公开别名映射到两个目标。两者健康时，普通文本请求按 3∶1 分流；工具调用、流式或图片请求只发往声明了对应能力的目标。所有别名继续共用上游账号池。

- 在 `upstreams.<上游>.models.<实际模型>` 声明协议、输入类型、工具及流式能力。显式配置的默认值是 Chat Completions、文本输入、关闭工具及流式。输入可选 `text`、`image`、`audio`、`file`。工具历史消息也参与判断。一个目标必须同时满足请求的全部能力。
- `protocols` 可记录 `chat_completions`、`responses`、`messages`、`gemini`；本版客户端入口仍为 Chat Completions。已授权调用方可从模型目录的 `sluice.upstream_profiles` 查看别名下实际声明的能力组合。旧配置继续按原顺序透传；迁移一个别名时一次补全所有候选的能力声明。
- `priority` 越小越优先，省略时取候选在列表中的位置，从 0 开始。同级可用目标按正整数 `weight` 平滑加权轮询，默认权重为 1。需要分流的目标应显式设置相同的优先级。
- 客户端可在对话请求中提供 `X-Sluice-Session`，长度为 1–128，字符为字母、数字或 `-._~`。绑定按调用方和公开别名隔离，首次选择时固定目标与账号，命中的会话复用原账号。该标识仅供网关使用。
- 默认仅原账号可接续会话。管理员确认目标和相关账号的上下文可互通时，可给它们配置同一个 `context_group`。原绑定仍可用时继续使用；需要切换时只在该组内选择满足请求的目标与账号。单实例同时保存最多 4096 个绑定，空闲 30 分钟后过期；重启后重新绑定。
- 每个上游内部在可用账号间轮询。401 暂停该账号，凭证更新后重启恢复。429 携带上游明确约定的 `X-RateLimit-Scope: account` 时只冷却该账号，其他 429 冷却整个上游。遵循 `Retry-After` 秒数或 HTTP 日期，缺失或无效时默认 30 秒。
- 建连失败暂时避开该上游 5 秒。每个请求最多尝试 4 个不同的上游账号，按能力、会话约束和优先级选择备用目标。超时、其他结果不明的传输失败、5xx 和已经开始的流都终止当前请求。
- 单请求总时限 90 秒，每次尝试首包时限 10 秒，SSE 空闲时限 10 秒。请求上限 8 MiB，普通响应上限 16 MiB，单个 SSE 事件上限 1 MiB。
- 配置、权限和密钥在重启时生效。轮询与冷却由进程内的并发请求共享，重启后重新初始化。使用 SIGTERM 或 Ctrl-C 停止接收新请求并等待已有连接收尾。

## 用量与排障

业务响应带 `x-request-id`。服务向标准错误输出 JSON 日志。通过 `fields.request_id` 关联每条 `upstream_attempt` 和唯一的 `request_completed`；借助账号 ID、实际模型、失败原因和恢复时间定位切换。完成事件按调用方记录首包及总延迟、尝试数、上游报告的 token 用量。没有上报的计数按未知处理。流式用量取决于上游是否发送 usage 事件；可用时客户端可设置 `stream_options.include_usage`。

能力不匹配返回 400；新需求与已有会话上下文冲突返回 409。查看同一请求 ID 的 `route_excluded` 事件可定位被排除的上游、实际模型与原因。401 表示调用方 Key 无效，404 表示模型对该调用方不可用，503 表示候选不可用或已耗尽尝试预算。502 表示上游执行或响应异常，504 表示上游超时。已经输出部分 SSE 的请求通过中断结束，日志记录终止原因。

## 计划与验证

[后续开发计划](docs/plans/2026-12-03-roadmap.md) · [七阶段计划](docs/plans/2026-12-03-gateway.md) · [New API 与 Sub2API 功能对照](docs/plans/upstream-coverage.md)

完整验收使用本地模拟上游。以下命令从仓库根目录执行，最后一步使用官方 OpenAI Python SDK。

```bash
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
cargo build --locked
python3 tests/gateway_e2e.py
python3 -m venv /tmp/sluice-openai-sdk-venv
/tmp/sluice-openai-sdk-venv/bin/python -m pip install openai==2.48.0
/tmp/sluice-openai-sdk-venv/bin/python tests/openai_client.py
```
