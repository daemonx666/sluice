# Sluice

Sluice 是一个团队自托管的 Rust AI 网关，支持单实例运行和由 Redis 协调的多实例部署。调用方使用独立 Key 和公开模型别名访问 OpenAI 兼容接口及厂商原生接口。管理员维护别名对应的上游和账号，客户端可以继续使用原来的模型名。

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

### 一键容器部署

安装 Docker 和 Compose v2 插件（2.24 或更新）后，以能使用 Docker 的普通用户在仓库根目录运行：

```bash
scripts/deploy.sh --mode sqlite up
```

首次运行创建 `deploy/local/`（权限 700）和其中的 `.env`（权限 600），生成调用方 Key 与管理员 Key，然后以退出码 2 结束并提示填写上游信息。编辑 `deploy/local/.env`，不加引号地填入 `SLUICE_UPSTREAM_BASE_URL`、`SLUICE_UPSTREAM_MODEL` 和 `SLUICE_UPSTREAM_KEY`，再运行同一命令。脚本生成 `deploy/local/config/sluice.toml`，构建镜像并启动，等待 `/readyz` 通过后输出访问地址。Key 只保存在 `.env`，脚本不会打印；已有的 `.env` 和配置文件不会被覆盖。

| 模式 | 组成 | 用途 |
| --- | --- | --- |
| `sqlite`（默认） | 单个网关容器，SQLite 文件在 `deploy/local/data` | 单机或评估 |
| `bundled` | 网关、PostgreSQL、Redis | 单主机上使用 PostgreSQL 账本与 Redis 协调 |
| `external` | 只运行网关 | 连接已有的 PostgreSQL 与 Redis |

- 网关以运行脚本的用户身份执行（不支持 root），可以写入 `deploy/local/config` 和 `deploy/local/data`，运维台的配置应用、回滚和备份都会直接写回该目录。也可以在宿主机上编辑配置文件，然后重新运行 `up`。配置文件生成后，`.env` 中的上游地址和模型不再自动同步，请直接修改配置文件。SELinux 主机需要为绑定目录添加 `:z` 标签；Rootless Docker 和 Podman 的 uid 映射尚未验证。
- `bundled` 模式下，一个极小的持有容器提供共享网络命名空间，网关、PostgreSQL 和 Redis 只在 127.0.0.1 上互通，不在宿主机和 Compose 网络上开放数据库端口；PostgreSQL 回环连接也需要口令。任一数据库单独重启后会重新加入，网关在随后的请求中自动重连；持有容器本身重启时需要再次运行 `up`。Redis 以非 root 用户运行，口令不出现在进程参数中。
- `external` 模式需要在 `.env` 中填写 `SLUICE_USAGE_POSTGRES_URL` 和 `SLUICE_REDIS_URL`。网关对非本机 PostgreSQL 强制 TLS；Redis 使用明文 `redis://` 连接远端时脚本会警告，建议使用 `rediss://`。已有 SQLite 数据迁入 PostgreSQL 需要按“从 SQLite 快照迁移”另行操作。
- 网关只接收 `deploy/local/gateway.env` 中的变量。该文件由脚本从 `.env` 生成，去掉了数据库初始化口令和模板变量；在 `.env` 中新增的其他变量（例如其他功能的密钥环境变量）会传给网关。
- 端口默认只绑定 `127.0.0.1:8787`，可在 `.env` 中修改 `SLUICE_BIND` 和 `SLUICE_PORT`。对外服务时请在前面放置 HTTPS 反向代理，启用本地登录或 OIDC 时相应的 HTTPS origin 也要指向该代理地址。
- 容器根文件系统只读，并丢弃全部 Linux capabilities。`scripts/deploy.sh down` 停止服务并保留数据目录和数据库卷，`status` 查看容器，`logs` 查看最近日志。一个状态目录对应一种模式，改用其他模式时请使用新的 `--dir`；`--project` 可在同一主机并行运行多套部署。

使用 OpenAI 兼容客户端时设置 `base_url=http://127.0.0.1:8787/v1`、调用方 API Key 和模型 `team-chat`。普通和流式请求均使用 `POST /v1/chat/completions`。工具调用和扩展字段随请求传递；客户端看到的是自己请求的模型别名。旧版配置缺少 callers 时，健康检查可用，业务接口拒绝所有调用。

## 原生模型协议

| 协议 | Sluice 入口 | 上游账号 Key |
| --- | --- | --- |
| OpenAI Responses | `POST /v1/responses`、`POST /v1/responses/input_tokens` | Bearer |
| Anthropic Messages | `POST /v1/messages`、`POST /v1/messages/count_tokens` | `x-api-key` |
| Gemini Developer API | `POST /v1beta/models/{别名}:generateContent`、`:streamGenerateContent`、`:countTokens` | `x-goog-api-key` |

为对应上游模型显式声明 `responses`、`messages` 或 `gemini` 能力，并把上游 `base_url` 配到相应版本根路径。客户端传调用方 Bearer Key；Anthropic 和 Gemini SDK 也可使用各自的原生 Key 请求头。请求头携带一个鉴权方式即可。Anthropic Messages 默认 API 版本为 `2023-06-01`，也可通过 `anthropic-version` 指定。Gemini 的流式响应通过 SSE 返回。

原生转发支持常见文本、多模态输入以及自定义函数工具，保留原生响应、函数增量和结束事件。在请求中直接提交消息或内容可以接续会话。Responses 可通过可选的持久化服务端上下文续聊。当前网关只接受经授权的 Sluice 资源引用，Responses 和 Gemini 显式缓存分别绑定调用方与上游账号。其余协议批次见[协议实施计划](docs/plans/2026-12-03-client-protocols.md)。调用方和模型权限、限流、请求 ID 与 Chat 共用。Token 计数请求也受流控，返回供应商报出的估算值。

Grok Voice 复用 `/v1/realtime?model=grok-voice`。设置 `binary_audio = true` 后，带音频能力的模型可传递双向 WebSocket 二进制帧。函数完成事件按当前连接登记调用 ID，客户端可提交该调用的结果。网关记录连接耗时及上游返回的可识别用量。按音频时长收费的供应商仍使用账单对账。[完整配置](examples/grok-voice.toml) · [Grok Speech to Speech](https://docs.grok.com/developers/model-capabilities/audio/speech-to-speech)

Grok 的 `X-Grok-Conv-Id` 可以作为 Chat Completions 和 Responses 的缓存键输入。请求体里的 `prompt_cache_key` 优先，上游只接收按调用方、路由和工具定义隔离后的缓存键。[Grok Prompt Caching](https://docs.grok.com/developers/advanced-api-usage/prompt-caching)

### TypeSafe System One

`POST /v1/systemone` 接受调用方授权的模型别名、`state` 与 `questions`。支持同一请求混合 `noul`、`choice` 与 `score` 文本问题。网关校验答复与原问题的键、类型和选项，直接返回原生结果。上游返回的输入与输出 Token 进入账本。[完整配置](examples/system-one.toml) · [TypeSafe OpenAPI](https://api.typesafe.ai/openapi.json)

### Amazon Bedrock Converse

通过 `POST /v1/bedrock/converse`、`POST /v1/bedrock/converse-stream` 或 `POST /v1/bedrock/count-tokens` 调用。客户端使用 Sluice Bearer Key，在 AWS JSON 请求体中加上 `model` 别名。计数使用 `input.converse`。网关使用映射后的模型 ID 或推理配置 ARN 构造路径，并用上游账号执行 SigV4 签名。能力声明为 `bedrock_converse`，按模型选择工具、流式和内联媒体类型。上游 IAM 角色应仅授予所需的模型调用权限。[配置示例](examples/bedrock.toml) · [AWS Converse](https://docs.aws.amazon.com/bedrock/latest/APIReference/API_runtime_Converse.html) · [AWS CountTokens](https://docs.aws.amazon.com/bedrock/latest/APIReference/API_runtime_CountTokens.html)

流式端点返回原生 `application/vnd.amazon.eventstream` 二进制帧。并发名额在流结束、失败或取消时释放。JSON 用量和流式 metadata 进入用量账本，常规输入及缓存读写计入总输入。缓存读写分别按配置费率计量，缺失写入费率时保留待对账用量。调用方媒体使用内联内容。[AWS ConverseStream](https://docs.aws.amazon.com/bedrock/latest/APIReference/API_runtime_ConverseStream.html) · [AWS 提示词缓存](https://docs.aws.amazon.com/bedrock/latest/userguide/prompt-caching.html)

### Amazon Bedrock InvokeModel

`POST /v1/bedrock/model/{别名}/invoke` 接受模型原生 JSON。别名使用 `bedrock_invoke` 能力，网关沿用调用方权限、账号池、SigV4、用量与流控。启用图片输入时使用内联内容。Titan Text、Titan Embeddings、Meta Llama 与 Claude Messages 的已知用量字段进入账本，缺少可识别用量时保留待对账状态。[InvokeModel 接口](https://docs.aws.amazon.com/bedrock/latest/APIReference/API_runtime_InvokeModel.html)

流式调用使用 `POST /v1/bedrock/model/{别名}/invoke-with-response-stream`。模型同时声明 `bedrock_invoke` 和 `streaming = true` 时可用。网关向上游请求 AWS EventStream，在验证 CRC 后原样转发事件帧，连接取消会归还并发名额。已知最终分块中的 Token 数据用于结算。[InvokeModelWithResponseStream](https://docs.aws.amazon.com/bedrock/latest/APIReference/API_runtime_InvokeModelWithResponseStream.html)

```bash
curl --fail-with-body --silent --show-error \
  -H "Authorization: Bearer ${SLUICE_CALLER_KEY}" \
  -H 'Content-Type: application/json' \
  --data '{"inputText":"Summarize the note.","textGenerationConfig":{"maxTokenCount":32}}' \
  http://127.0.0.1:8080/v1/bedrock/model/titan-invoke/invoke
```

### OpenAI 协议转换

为候选目标配置 `convert_from = "chat_completions"`，可用声明了 `responses` 的上游响应 Chat Completions 请求。配置 `convert_from = "responses"`，可用声明了 `chat_completions` 的上游响应 Responses 请求，客户端需显式传 `store: false`。有可用原生候选时优先使用原生转发。

四种公开文本协议也可显式指定转换目标。下例让 Chat 请求使用声明了 Messages 能力的上游；只有请求明确包含正数 `max_completion_tokens` 时才能转换为 Messages：

```toml
[models]
chat-via-messages = [{ upstream = "claude", model = "claude-model", convert_from = "chat_completions", convert_to = "messages" }]

[upstreams.claude]
base_url = "https://api.anthropic.com/v1"

[upstreams.claude.accounts]
primary = "CLAUDE_API_KEY"

[upstreams.claude.models.claude-model]
protocols = ["messages"]
inputs = ["text"]
tools = true
streaming = true
```

`convert_from` 和 `convert_to` 可选 `chat_completions`、`responses`、`messages`、`gemini`；目标必须在上游模型能力中声明。省略 `convert_to` 时，只保留原有 Chat 与 Responses 互转默认值。转换支持纯文本、客户端函数工具、并行调用和对应结果；不支持等价关系不明确的多模态、思考、签名、服务端工具、结构化输出或私有扩展，这些请求仍可走匹配的原生候选。Responses 来源需显式 `store = false`。Gemini 使用 URL 的 generateContent 或 streamGenerateContent 操作决定是否流式，流式上游使用 `alt=sse`。

| 客户端 | JSON 转换目标 | SSE 转换目标 |
| --- | --- | --- |
| Chat Completions | Responses、Messages、Gemini | Responses、Messages、Gemini |
| Responses | Chat Completions、Messages、Gemini | Chat Completions、Messages、Gemini |
| Messages | Chat Completions、Responses、Gemini | Gemini，且上游首个内容前必须提供真实输入、输出和缓存读取用量 |
| Gemini | Chat Completions、Responses、Messages | Chat Completions、Responses、Messages |

Messages JSON 回复也要求上游提供可用输入、输出和缓存读取用量；缺少缓存读取数值时无法准确计算 Claude 的未缓存输入量，因此拒绝转换。上游未提供等价字段时转换失败，未确认的用量保持未知。转换请求绕过本地精确响应缓存；目标为 Chat 或 Responses 时，仍可使用按实际目标隔离的供应商提示词缓存键。流式转换边接收边输出，已输出文本和工具状态受大小限制，截断、非法参数或上游错误不会生成成功终态。转换不能沿用 Gemini 的签名，无法确定的工具调用关联和不能表示的停止原因会被拒绝。

已验证的上游终态若包含完整用量，即使转换失败，也按实际用量结算令牌限额，并记录能确定的上游成本。失败请求不自动结算销售费用，销售金额保持未知，预算预留继续等待对账；取消、截断或用量不完整时保留保守预留。

结构化静态账号可选配置 `auth_header` 为 `bearer`、`x_api_key` 或 `x_goog_api_key`，用于兼容要求特定认证头的上游代理；探测请求同样遵守该设置。省略时，网关按实际出站协议选择认证头，探测使用 Bearer。OAuth 使用 Bearer，AWS SigV4 使用签名，二者不接受此选项。

支持普通和流式文本、自定义函数定义、参数及工具结果。流式转换按原生增量事件输出，要求单候选与可等价的结束事件。未实现等价转换的参数在转发前返回 400。转换得到的 Responses ID 用于标识本次响应。托管上下文、多模态、结构化输出与内置工具仍按各自原生入口支持范围使用。

### Responses 服务端上下文

在单实例部署的持久数据目录中配置 SQLite 文件。SQLite 记录调用方、模型别名、上游位置、账号 ID 与响应标识映射，正文留在供应商端。部署进程需要读写该目录。

```toml
[response_store]
path = "/var/lib/sluice/responses.sqlite3"
ttl_secs = 86400
```

使用 `store: true` 创建可续聊的响应。后续传回 Sluice 返回的 `resp_sluice_…` 作为 `previous_response_id`，并使用同一调用方 Key 和模型别名。也可通过 `GET /v1/responses/{id}` 查询，或通过 `DELETE /v1/responses/{id}` 删除。过期、已删除、未知或其他调用方所有的标识返回 404。续聊、查询和删除固定使用原账号，原账号暂不可用时返回 503。运维可轮换同一账号的凭证，迁移到不同的供应商身份时应使用新的账号 ID。网关原样转发 `store` 字段。仅当配置了 SQLite 且请求显式指定 `store: true`，网关才登记本地映射；其余请求由供应商决定是否保存，无法通过 Sluice 的资源接口续接或查询。映射的有效期还受上游实际留存时间约束。

### Responses WebSocket

`GET /v1/responses` 使用调用方 Bearer Key 升级，第一条 `response.create` 声明模型别名。上游模型须声明 `responses_websocket` 及流式能力。按 `stream_id` 保留原生流和函数事件，同一连接支持通过公开响应 ID 续接。显式 `store: false` 的响应标识仅在当前连接有效；开启 `response_store` 后，可通过 `store: true` 在新连接或 HTTP Responses 中续接。连接到首选账号后保持该账号，关闭后释放并发名额。[配置示例](examples/responses-websocket.toml) · [Responses WebSocket 协议](https://developers.openai.com/api/docs/guides/websocket-mode)

### 向量与重排

`POST /v1/embeddings` 支持 OpenAI SDK，保留字符串、Token 数组和 float/base64 编码。模型需声明 `embeddings`。Cohere V2 重排使用 `POST /v2/rerank` 或 `POST /v1/rerank`，共用 `rerank` 能力及响应格式。上游 `base_url` 带目标版本（Cohere 为 `https://api.cohere.com/v2`），网关追加操作路径。[完整配置](examples/vector-routing.toml)

向量和重排共用调用方权限、账号池、流控和预算。仅按上游显式计量的输入 Token 估算。只返回搜索单元的重排请求保留原响应，Token 费用未知，预算可按现有对账 API 结算。模型报价应与对应供应商计费单位一致。

### 同步图片与语音

`POST /v1/images/generations` 使用 `images` 能力，返回上游 JSON 内的 base64 或图片地址。网关允许等待首字节最多 120 秒，整次请求限 180 秒，响应上限 32 MiB。`POST /v1/audio/speech` 使用 `audio_speech` 能力，允许内置语音名称；音频按字节转发，上限 16 MiB，下载结束和取消均释放在途名额。该入口支持音频字节流；SSE 和自定义语音资源分别接入。[完整配置](examples/media-routing.toml)

图片 Token 用量按上游提供的字段记录。图片和语音继续执行预算预留，媒体费用需按对应供应商计价后对账。

### 图片编辑与音频文件

图片编辑 `POST /v1/images/edits` 使用 `image_edits`，允许图片与文本输入，接受 `image`、`image[]` 和可选 `mask` 文件字段。音频转写和翻译分别使用 `POST /v1/audio/transcriptions`（`audio_transcriptions`）及 `POST /v1/audio/translations`（`audio_translations`），允许音频及可选文本提示。发送 multipart 文件并显式指定模型别名。单文件上限 25 MiB，整个请求上限 32 MiB，最多 96 个字段。音频支持同步 JSON、纯文本及字幕，计量时长保持上游单位。合成、转写及翻译共用原有账号、权限、预算与用量。

### 异步视频作业

启用 `[media_jobs]` SQLite 存储并为 Seedance 目标声明 `video_jobs`。使用 `POST /v1/media/jobs` 提交原生 `content` 与模型别名，默认返回 202 和公有作业 ID。查询用 `GET /v1/media/jobs/{id}`，取消或删除用 `DELETE /v1/media/jobs/{id}`，获取完成产物地址用 `GET /v1/media/jobs/{id}/artifact`。调用方、模型和原上游账号绑定持久保存；产物地址与任务状态遵循上游有效期。运行中的任务由上游拒绝取消。[完整配置](examples/video-jobs.toml) · [火山方舟作业 API](https://docs.volcengine.com/docs/ark/create-video-generation-task-api?lang=zh)

Grok Imagine Video 也使用同一套任务入口。将上游 `video_provider` 设置为 `grok`，提交单条文本 `content`；可传 `duration`、`aspect_ratio` 和 `resolution`。任务存储记录提交时的供应商。官方视频接口只提供提交和查询，Grok 任务的删除请求返回 501。供应商给出的金额可用于账单对账。[Grok 视频配置](examples/grok-video.toml) · [Grok 视频接口](https://docs.grok.com/developers/rest-api-reference/inference/videos)

开启 `[media_jobs.artifact_download]` 后，`GET /v1/media/jobs/{id}/content` 在核验归属与完成状态后流式传回视频。下载使用独立的 `egress.allowed_hosts`，只接收视频 MIME 和二进制内容。可设置最大文件大小。网关向制品主机发匿名 GET，并以附件响应客户端。

转存启用后可对已完成任务调用 `POST /v1/media/jobs/{id}/artifact/retain`，响应包含内容类型、字节数和到期时间。原任务归属仍用于访问，`GET /v1/media/jobs/{id}/content` 优先读取已转存制品。有效期从完整写入后计算。到期返回 410。本地模式保留过期制品和未完成发布的暂存文件，由管理员处理。

共享节点可配置 `[media_jobs.artifact_download.retention_s3]`，所有节点使用同一私有通用桶、前缀与有效期。沿用同一个归档 API 和任务归属，网关通过 SigV4 读写制品，不向客户端返回桶地址或凭证。专用桶需要 `s3:ListBucket` 以区分对象缺失和权限错误，配置前缀需要 `s3:GetObject` 与 `s3:PutObject`。建议禁止公开访问，配置可指定 `session_token_env`。上传单节点一次缓冲一个制品，按 `max_bytes` 预留内存，读取保持流式。过期制品由管理员或桶侧生命周期策略处理。现有本地归档文件由原节点保管。[完整配置](examples/shared-postgres-resources.toml) · [S3 权限说明](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html#API_HeadObject_RequestSyntax)

客户端可用 `Idempotency-Key` 关联创建重试。与原请求体一致的重试返回同一作业 ID，同键不同请求返回 409。遇到出站后超时或供应商未确认时保留 `submission_unknown`，通过 `submission_request_id` 核查用量与账单。幂等键在配置保留期内有效。媒体预算预留由对账结算。

### WebSocket 消息级限流

默认仍按连接计入限流。可在 `[traffic]` 中设置 `websocket_events = true`，使 Realtime 和 Responses WebSocket 的每次 `response.create` 使用现有调用方、模型、账号和规则限额；握手只选路，连接仍固定上游账号。RPM 按生成次数计算，并发占用到上游终态或断开；Token 按每次合法终态用量结算，缺失、超限或相互矛盾的用量保留预留，财务费用按未知处理。

连接级模式保留上游原始 ID 和事件的透传行为；无法确认完整终态或用量时，已知的部分用量仍会记录，连接级 Token 和财务预留继续保留。连接级模式配置独立输入转写或收到转写事件时，额外转写费用按未知处理，不能仅用生成响应的用量计算总费用。

此模式下 Realtime 支持声明的 JSON 音频、文本、图片和工具，同一连接最多一个待绑定或活动响应；二进制音频仍使用连接级模式。网关关闭上游自动生成、打断及独立输入转写，等待 session.updated 确认后才开放音频；确认必须包含已禁用的转写字段以及匹配的 VAD 设置，厂商省略这些字段时会安全关闭连接。server_vad、semantic_vad 的已提交语音由网关执行消息准入后生成，手工 commit 不自动生成。动态 session.update 同样经过确认屏障；idle_timeout_ms 和独立输入转写配置会被拒绝。网关无法观测客户端真实播放时钟，发送完音频不表示播放结束，因此暂不模拟厂商的播放后空闲计时。独立转写请使用已有 HTTP `/v1/audio/transcriptions`，该接口有独立模型准入和账本。取消等待上游终态，五秒未确认时关闭连接。限流拒绝不会向上游发送 response.create，但音频上传仍可能产生流量和费用。

客户端收到的 session 反映网关执行的自动回复与打断意图，并将独立转写和空闲超时显示为关闭；上游实际自动回复与打断始终由网关控制为关闭。受控 session 的创建和更新事件必须提供有效、唯一的 event_id，session.id 必须存在且前后一致；不满足时网关会关闭连接。

JSON 音频的 Base64 数据按解码字节限制：单帧 512 KiB、自上次明确 clear 确认以来的保守输入计数 8 MiB、连接累计输入和输出各 64 MiB；包含在 conversation item 中的音频也计入，连接最长 30 分钟。commit 不重置保守输入计数；自动语音达到 8 MiB 前，客户端需在安全边界显式 clear 或换连接。等待 session 更新、手动 commit/clear 或 VAD 提交确认时，网关暂停读取客户端帧，以连接背压维持顺序；排队的取消请求也要等待确认。五秒未确认会关闭连接并释放并发许可。上游违反禁用设置而产生转写事件时，网关关闭连接并保守记录未知费用、保留财务预留；原始音频不写入日志或账本。

Responses WebSocket 的 `response.steer` 只接受同连接父响应及 user 文本、图片或文件输入，继承父 lane。每个父响应只允许一个待处理 steer；每连接最多 16 个待处理 steer、输入合计 4 MiB，每次消息和内容部件合计最多 256 个。发送前为继任单独准入，父响应仍占并发，最大并发为 1 时会保守拒绝。accepted 表示上游已接管输入，继任 response.created 才是提交；等待工具结果时，使用相同父 ID 和 lane 的 response.create 复用预留，不要重复发送已接受的输入。发送 steer 即授权上游执行继任；发送后的撤权检查会尽力关闭连接，但无法追溯保证上游未执行，未知结果保留额度和财务预留。

Redis 准入失败或结果未知时沿用既有保守计数语义。已经写入的 RPM 记录保留到原滑动窗口结束，未确认的 Token 预留最长保留原有 31 分钟租期，并发租约通过既有异步清理及到期回收。连接中断时，已确认和未知用量继续沿用原连接账本的汇总与预留规则。

```toml
[traffic]
websocket_events = true
```

### 实时 WebSocket

`GET /v1/realtime?model=<别名>` 使用调用方 Bearer Key 握手。上游模型声明 `realtime` 与 `streaming = true`。音频、图片和函数工具受该模型的能力限制。每条连接固定到同一个上游账号并占用并发名额，单帧或消息最大 1 MiB，会话最长 30 分钟，关闭后释放。完整的 `response.done` 累计为一条会话用量；媒体费率通过预算对账。[完整配置](examples/realtime-routing.toml) · [Realtime 事件协议](https://developers.openai.com/api/reference/python/resources/realtime/methods/connect)

### Gemini 显式缓存

配置 `[gemini_cache]` 后可使用 `/v1beta/cachedContents` 创建和分页列出缓存，再通过 `/v1beta/cachedContents/{id}` 查询、续期或删除。创建时以 `models/<别名>` 指定模型，在 Gemini 生成或计数请求中传入返回的 `cachedContent`。网关复用原创建账号校验权限。SQLite 保留公开标识和必要元数据，缓存正文保存在上游。访问受供应商到期时间和本地保留期控制。[完整配置](examples/gemini-cache.toml) · [Gemini 缓存 API](https://ai.google.dev/api/caching)

### 精确响应缓存

默认关闭。配置以下独立段并列出获准使用的调用方后，网关可复用相同请求的响应：

```toml
[response_cache]
callers = ["automation"]
ttl_secs = 60
max_entries = 1000
max_total_bytes = 16777216
max_entry_bytes = 262144
```

支持原生纯文本 Chat Completions、显式 `store: false` 且无会话上下文的 Responses、Claude Messages 和无 `cachedContent` 的 Gemini，覆盖 JSON 与原生 SSE。首版流缓存限单消息、单文本块或单候选，其余继续原生转发。请求和结果采用保守白名单：工具、媒体、思考或签名、未知扩展、供应商缓存提示、不完整终态和缺少可靠用量时继续正常转发，不写精确缓存。协议转换也不使用精确缓存；流式录制不改变上游请求，Chat 流未返回完整用量时不会缓存。Claude `anthropic-version` 参与隔离，带 `anthropic-beta` 的请求旁路。

相同调用方、Key 和成员归属、模型、协议、流式模式、策略处理后的完整请求、选中上游账号、凭据代次及路由版本才可命中；随机生成的结果也会复用。模型权限、请求策略、限流、预算和钱包余额检查在命中前执行。命中返回 `x-sluice-response-cache: hit`，生成新的响应标识及其内部引用；无状态 Responses 命中不会创建可查询资源。

用量存储为可选项。启用时，实际写入缓存或交付命中前等待真实提交回执，用量记录 outcome 为 `response_cache_hit`，逻辑 Token 用于统计，上游派发、上游成本和销售费用为零。预留金额按零结算，命中计入套餐请求数。已配置价格时使用相应价格版本的零金额报价，其余情况使用 `response-cache-v1` 零费用报价，币种沿用配置。用量存储关闭时，缓存使用无持久账本模式，结构化日志和指标提供运行统计。

缓存正文驻留当前进程内存，重启时清空，各实例独立维护。响应正文、条目元数据、并发录制和重放副本共享容量上限；流录制预留 `max_entry_bytes` 加固定元数据，超限只停止录制，继续正常转发。回放按正文长度的 64 倍加固定余量保守预留解码和输出空间，因此容量不足时即使存在条目也可能旁路。重放生产端遵守请求期限；网络层尚未释放的帧继续占用预算，直到实际释放。管理状态的 `response_cache` 显示容量、`pending_bytes`、`pending_entries` 和命中统计。指标 `sluice_response_cache_events_total` 按 hit、miss 和 evict 计数。hit 在选用缓存响应后计数，启用用量存储时还需提交成功。供应商提示词缓存和 Gemini 显式缓存继续使用各自的接口与统计。

### 工具提示缓存键

支持在 Chat Completions 和 Responses 请求中提供最多 64 字符的 `prompt_cache_key`。网关把键绑定到调用方、模型别名、供应商账号、出站协议及工具定义。相同作用域复用键，协议转换转发转换后作用域的键。供应商决定是否命中，并通过其 Token 用量返回实际命中结果。[OpenAI 提示词缓存说明](https://developers.openai.com/api/docs/guides/prompt-caching)

## 模型路由与账号恢复

[双上游配置示例](examples/model-routing.toml)将一个公开别名映射到两个目标。两者健康时，普通文本请求按 3∶1 分流；工具调用、流式或图片请求只发往声明了对应能力的目标。所有别名继续共用上游账号池。

可在 `[routing_strategies]` 按已配置的公开别名选择 `weighted`（默认）、`least_inflight` 或 `latency`。例如 `team-chat = "least_inflight"`。最少在途按账号活跃请求数和目标权重选择；延迟策略使用派发到首个文本或工具参数的本机 EWMA，并周期性探索其他目标。同一可比组内有账号缺少有效样本或样本过期时，回退最少在途；不可观测首内容的请求同样回退。上游失败的短期惩罚单独记录，不作为真实样本；延迟策略在同一优先级有其他合格账号时优先使用未受惩罚的账号。统计只属于当前进程，不代表其他节点负载；Redis 仍负责已配置的共享准入、轮询和冷却。负载及样本元数据合计最多 16384 条，目录版本和别名的探索计数另有 16384 条上限；容量不足时回退加权并记录指标。状态接口 `scheduler.stats_scope` 为 `local`，并返回活跃数、样本数、惩罚数及容量；`sluice_scheduler_*` 和 `sluice_first_content_seconds` 提供本机指标。既有 `sluice_first_byte_seconds` 是从请求开始到首段响应就绪的时间，包含缓存命中。路由策略可热更新，已有会话继续使用绑定目录的策略。

- 在 `upstreams.<上游>.models.<实际模型>` 声明协议、输入类型、工具及流式能力。显式配置的默认值是 Chat Completions、文本输入、关闭工具及流式。输入可选 `text`、`image`、`audio`、`file`。工具历史消息也参与判断。一个目标必须同时满足请求的全部能力。
WebSocket 的负载按连接统计，逐事件流控继续使用既有计量规则；其延迟选择使用在途回退。首内容指标记录实际观测耗时，调度 EWMA 按 1/4 更新，单样本限幅 1 毫秒至 60 秒并在五分钟后失效；独立失败惩罚持续 30 秒。每个目录版本的模型别名每 16 次选择进行一次探索，继续遵守资格、限额和归属约束。

- `protocols` 可记录 `chat_completions`、`responses`、`messages`、`gemini`；新协议入口见上文。已授权调用方可从模型目录的 `sluice.upstream_profiles` 查看别名下实际声明的能力组合。旧配置继续按原顺序透传；迁移一个别名时一次补全所有候选的能力声明。
- `priority` 越小越优先，省略时取候选在列表中的位置，从 0 开始。同级可用目标按正整数 `weight` 平滑加权轮询，默认权重为 1。需要分流的目标应显式设置相同的优先级。
- 客户端可在对话请求中提供 `X-Sluice-Session`，长度为 1–128，字符为字母、数字或 `-._~`。绑定按调用方和公开别名隔离，首次选择时固定目标与账号，命中的会话复用原账号。该标识仅供网关使用。
- 默认仅原账号可接续会话。管理员确认目标和相关账号的上下文可互通时，可给它们配置同一个 `context_group`。原绑定仍可用时继续使用；需要切换时只在该组内选择满足请求的目标与账号。单实例同时保存最多 4096 个绑定，空闲 30 分钟后过期；重启后重新绑定。
- 每个上游内部在可用账号间轮询。Bearer 或签名凭证被上游明确以 401 拒绝时暂停该账号；更换凭证并重载即可恢复。OAuth 的首次 401 失效当前缓存令牌，后续请求重新刷新。429 携带上游明确约定的 `X-RateLimit-Scope: account` 时只冷却该账号，其他 429 冷却整个上游。遵循 `Retry-After` 秒数或 HTTP 日期，缺失或无效时默认 30 秒。
- 建连失败暂时避开该上游 5 秒。每个请求最多尝试 4 个不同的上游账号，按能力、会话约束和优先级选择备用目标。超时、其他结果不明的传输失败、5xx 和已经开始的流都终止当前请求。
- 单请求总时限 90 秒，每次尝试首包时限 10 秒，SSE 空闲时限 10 秒。请求上限 8 MiB，普通响应上限 16 MiB，单个 SSE 事件上限 1 MiB。
- 账号清单、密钥、模型目录、能力、路由目标和调用方模型权限支持配置管理或 Unix SIGHUP 热更新；上游地址、身份、价格、流控和探测计划等全局配置变更仍需重启。轮询与冷却由进程内的并发请求共享，重启后重新初始化。使用 SIGTERM 或 Ctrl-C 停止接收新请求并等待已有连接收尾。

灰度可给现有目标配置 `canary = { percent = 10, teams = ["team-a"], keys = ["caller:legacy"] }`。百分比为 0–100；team 和 key 取并集，均省略时匹配所有调用方。托管 Key 使用其小写 SHA-256 摘要，旧配置 Key 使用 `caller:<调用方名称>`，不填明文 Key。以身份、别名和可选会话标识计算稳定分桶；命中后优先可用灰度目标，再按现有规则回退普通目标。会话在首次选路时绑定，即使首次建连失败也保留绑定；要允许会话在灰度和普通目标之间回退，必须先确认其上下文互通，再为这些目标配置相同 `context_group`。未配置同组时不会跨目标回退。每个别名至少保留一个普通目标；原有会话绑定及 Responses 资源归属优先。灰度规则、目标增删和顺序调整可通过配置管理或 SIGHUP 热更新。状态 API 的 `canaries` 按模型目标顺序显示当前生效规则，`routing_revision` 与该规则来自同一快照；`active_revision` 是配置管理的运行版本 SHA-256，若状态读取时发生并发更新，两者可能短暂不同。多节点应分别应用并检查版本一致。

网关接受 W3C `traceparent` 版本 `00`，无效或重复的值会开启新链路。有效父上下文的 `tracestate` 按 W3C 校验并按原顺序传播；无效状态不影响有效父上下文。响应的 `X-Trace-Id` 可用于关联结构化日志。HTTP 和 WebSocket 上游请求传递各次尝试独立的 `traceparent`。流式及 WebSocket 的完整生命周期以请求完成事件为准。

可选配置 `[telemetry.otlp]` 启用 OTLP/HTTP JSON trace 导出，默认不启用，无需 Collector。`endpoint` 是完整的 HTTP(S) trace 接收地址，按配置原样发送；常见路径为 `/v1/traces`，也支持自定义路径。独立的 `[telemetry.otlp.egress]` 使用与上游相同的主机、DNS、私网、HTTP 和代理策略。`credential_env` 可指定保存完整 Authorization 值的环境变量。配置变更需要重启。已有父链路的采样位会被保留，新链路按 `root_sample_ratio` 独立采样；关闭导出时新链路继续使用 `00`。采样算法不保证与其他 SDK 对同一 trace ID 的决策一致。

OTLP 配置代理时必须显式设置 `allow_private = true`：代理解析目标域名，部署方须使用受信代理并由代理执行目标地址访问策略；网关仍检查目标主机白名单和代理配置。

入口 SERVER span 在响应头或 WebSocket 握手响应就绪时结束；其 INTERNAL 子 span 覆盖请求、流或 WebSocket 的完整生命周期，包括需要等待的账本提交，每次上游尝试是独立的 CLIENT 子 span。导出仅包含协议、别名、上游、模型、版本、尝试、状态和结果等有限属性，不包含请求内容、认证或完整地址。队列容量 1024、批次最大 64，刷新间隔 500 毫秒。单次 HTTP 超时 3 秒，每批最多尝试 3 次且总预算 5 秒；`Retry-After` 超出剩余预算时停止重试。部分接收和非法响应不整批重发，响应正文上限 4 MiB。Collector 离线不阻塞请求；关闭时最多等待 6 秒清空队列，未确认的剩余 span 计为丢弃。`/admin/v1/metrics` 提供队列和导出事件指标。`tracestate` 支持超过 512 字节的合法状态，限制为最多 32 项及每项的 W3C 长度上限。

## 上游账号管理与探测

[完整配置示例](examples/account-lifecycle.toml)涵盖环境变量 Key、文件 Key、已授权 OAuth refresh token 及 AWS SigV4。保留现有的简写账号配置即可沿用原行为。

- 在 `accounts` 增加或移除账号 ID，或用 `enabled = false` 暂停账号。停用的账号无需加载其秘密。账号 ID 表示同一身份；已有会话按 ID 保持绑定。修改挂载的 `key_file` 后发送 SIGHUP；进程环境变量的值随进程启动，重载可切换到另一个已注入的变量名。
- Unix 部署通过进程管理器向 Sluice 主进程发送 SIGHUP。进程先验证整份配置和启用的凭证，再发布账号与目录；成功记录 `accounts_reloaded`，失败记录 `accounts_reload_failed`。每个进程最多保留 16 代目录；在途请求和空闲不超过 30 分钟的会话可能保留旧目录，容量满时新发布会被拒绝，状态接口显示当前版本和存活代数。权限撤销在后续派发前生效。重启后不恢复旧目录或会话快照，持久化资源找不到原目标时安全失败。多节点各自应用配置，版本传播不提供跨节点事务保证。Windows 可通过重启应用配置变更。
- OAuth 需要已授权的 refresh token。客户端密钥可选；配置 confidential client 时使用 HTTP Basic。访问令牌缓存在内存，同一账号的并发请求共用一次刷新。会轮换 refresh token 的供应商应使用 Unix 绝对路径 `refresh_token_file`，由单个实例独占可写目录，通过 0600 临时文件原子替换。环境变量方式 `refresh_token_env` 的轮换结果仅保存在进程内。如果授权服务已消费旧令牌但在网络中断后无法取回新令牌，需要重新授权。令牌端点必须使用 HTTPS，loopback 可用 HTTP 做本地验收。[OAuth 刷新协议](https://datatracker.ietf.org/doc/html/rfc6749#section-6)
- SigV4 按配置的区域、服务、HTTP 方法、路径和请求体签名，支持临时 AWS session token。上游仍需提供兼容的 Chat Completions 接口；例如通过启用 IAM 的 API Gateway 暴露该接口。[AWS IAM 调用授权](https://docs.aws.amazon.com/apigateway/latest/developerguide/http-api-access-control-iam.html)
- 仅配置了 `probe` 的上游会发出探测。每个启用账号使用自己的凭证 GET 模型列表（默认相对路径 `models`，读取 `data[].id`）。配置 `quota_path` 时再读取同源接口的 `{"remaining": 10}`。嵌套响应可设置 `quota_remaining_pointer = "/account/remaining"` 提取非负数值，单位由供应商定义。余额为零时路由暂停选择该账号，继续探测，恢复正余额后重新可用。供应商无余额接口时可省略 `quota_path`。
- 运维台比较账号探测到的模型与该上游的能力资料和路由目标，并显示最近余额。模型列表为空代表探测已成功，未采集状态单独显示。失败或过期时，差异标记为上次样本。差异仅供运维查阅。

多个上游可以引用同一个 [探测模板](examples/probe-templates.toml)。每个上游在 `probe` 与 `probe_template` 中选一种，账号仍使用各自的凭证与基础 URL。

- 探测间隔可设 1–86400 秒，单次最多 10 秒，全进程最多 16 个探测并发。429 遵循已有账号级/上游级退避。临时连接错误、服务端错误和探测端点权限不足会标记探测异常，同时保留最后确认的配额状态。模型探测成功但配额接口缺少权限时，记录 `quota_unavailable` 并保留模型发现结果。模型发现记录进日志，发布别名及调用方权限仍由管理员配置。
- `account_probe` 记录结果和剩余配额，`models_discovered` 记录模型列表变更，`account_alert` 标记异常/恢复转换。可由日志平台订阅这些事件；`/healthz` 用于服务进程探活。

需要供应商账号具备订阅资格时，可在探测配置加入 `qualification`。使用相对 `path` 指向同源资格接口，`pointer` 提取布尔值，也可用 `expected` 匹配一个订阅档位字符串。通过的样本在 `valid_secs` 内允许路由，资格待确认、不符或过期时阻断业务转发并继续探测。运维 API 和页面显示资格状态，Prometheus 汇总受阻账号。

### 导入已授权的 OAuth 凭证

在 Unix 节点配置带有 `refresh_token_file` 的 OAuth 账号。授权文档需包含 `client_id` 和 `refresh_token`，其中客户端 ID 与账号配置一致。使用运行 Sluice 的系统账号和配置环境，通过标准输入导入。

```bash
SLUICE_CONFIG=/etc/sluice/sluice.toml sluice oauth-import primary delegated < /secure/authorized-refresh.json
```

命令以 0600 权限创建凭证文件。路径已存在时保留原凭证并返回错误。命令输出上游和账号标识，导入期间使用本地文件操作。启用账号后，正常请求沿用现有的 OAuth 刷新与轮换。授权文档和当前 refresh token 应保持私有。[OAuth 令牌保护](https://www.rfc-editor.org/rfc/rfc9700.html#section-4.14)

### 浏览器授权上游账号

在文件型 OAuth 账号中配置 `authorization.url` 和供应商要求的 `authorization.scopes`。在供应商注册原生应用客户端，并允许回调 `http://127.0.0.1:<port>/oauth/callback`。供应商要求离线访问参数时，可将该参数包含在授权 URL 中。

```bash
SLUICE_CONFIG=/etc/sluice/sluice.toml sluice oauth-authorize primary delegated
```

命令输出授权 URL。打开该 URL 并完成供应商同意流程，Sluice 在本机回调中校验 state，使用 S256 PKCE 交换授权码，然后沿用导入的私有文件写入。账号启用后复用现有刷新和轮换。供应商需要允许本机动态端口并签发 refresh token。[OAuth 原生应用](https://www.rfc-editor.org/rfc/rfc8252.html#section-7.3) · [PKCE](https://www.rfc-editor.org/rfc/rfc7636.html#section-4.2)

## 团队流量控制

可分别为调用方、公开模型别名和上游账号设置 `requests_per_minute` 与 `max_concurrent`。两个参数都是可选的正整数，省略某项即不限该项。示例把调用方 automation 的并发限制为 4，即使有两个上游账号，累计也只能同时服务 4 个该调用方的请求。[完整配置](examples/team-traffic.toml)

### Key 网络访问与 IP 限流

以下配置片段追加到已有配置中。网络策略可按调用方、Key 或两者共同选择；所有匹配策略均生效，每条策略的 deny 优先，allow 为空时不限制来源。历史 Key 使用 `caller:<调用方>`，托管 Key 使用 Key 原文的 64 位小写 SHA-256 摘要。不要把 Key 原文写入配置。

```toml
[network]
trusted_proxies = ["127.0.0.1/32", "10.20.0.0/16", "2001:db8:10::/48"]

[[network.policies]]
caller = "automation"
allow = ["192.0.2.0/24", "2001:db8:20::/48"]
deny = ["192.0.2.128/25"]

[[network.policies]]
key = "caller:automation"
deny = ["192.0.2.10/32"]

[traffic.ip]
requests_per_minute = 120
max_concurrent = 10
```

默认使用 TCP 连接的对端地址。仅当直接对端属于 `trusted_proxies` 时解析单个 `X-Forwarded-For`，从右向左剥离可信代理；不解析 `Forwarded`。代理必须清理或规范化外部传入的转发头，且只把实际可信的代理网段加入配置。IPv4 映射的 IPv6 地址按 IPv4 处理。受限请求没有对端地址、转发头重复、格式错误或超过 4096 字节、32 个地址时返回 403。未配置网络策略和 IP 限流时保持原行为。管理接口沿用独立权限。

IP 限流跨调用方共享，同一地址在 60 秒窗口内累计请求，重试不重复计请求；并发占用到请求结束或取消。开启 WebSocket 逐事件模式后按事件计量。IP 超限返回 429，速率限制附带 `Retry-After`，IP 动态条目上限为 65536，容量耗尽返回 `local_ip_capacity`。本地条目通过到期索引分批回收，活跃并发不会被提前移除；低流量时已到期条目会在后续新 IP 到来时逐批回收。日志和 `sluice_traffic_policy_hits_total` 以 `ip` 范围记录原因，不记录转发头或 Key。Redis 模式跨节点共享配额，异常退出的并发租约最长保留约 32 分钟；升级共享命名空间的全部节点后再启用 IP 配额。

| 配置表 | 作用范围 | 计数单位 |
| --- | --- | --- |
| `traffic.callers.<调用方>` | 同一调用方访问的全部模型 | 一次逻辑请求 |
| `traffic.models.<别名>` | 使用该公开别名的全部调用方 | 一次逻辑请求 |
| `traffic.accounts.<上游>.<账号>` | 所有走该上游账号的调用方和模型 | 一次获准的上游尝试 |

流控适用于普通和流式 Chat Completions。模型目录、进程健康检查和后台账号探测独立运行。速率采用最近 60 秒的精确滑动窗口；并发从首次准入开始，覆盖凭证准备、上游响应及整个 SSE 流。取消、超时、错误和正常结束都会归还并发名额，已计入窗口的请求随时间到期。

网关在发起上游调用前统一检查额度。三个维度都允许时才计数；本地拒绝不消耗其他维度的额度。账号已满时仍可选择符合能力、优先级和上下文约束的备用账号。已准入请求发生故障切换时，调用方和模型只计一次，旧账号的并发名额在尝试下一个账号前释放。

本地拒绝立即返回 HTTP 429，响应含 `x-request-id`。查看 `error.scope` 可定位 caller、model 或 account；`error.code` 为 `local_rate_limit` 或 `local_concurrency_limit`。速率超限附带按秒向上取整的 `Retry-After`；并发名额的释放时间取决于在途请求。可通过日志 `traffic_rejected` 关联相同请求 ID。如果请求已经尝试过上游，备用账号又已满，网关返回 503，并记录备用账号的准入失败。

计数按单实例保存在内存，重启后重新开始；修改流控策略需重启。账号策略绑定稳定的“上游 + 账号 ID”，可提前预设。SIGHUP 热增删、暂停和凭证轮换保留已有额度记录。

### 跨实例流控

为使用同一套别名、调用方和账号命名的网关实例配置相同 `[distributed_traffic]`。Redis URL 通过环境变量读取；同一部署使用相同 `namespace`，独立部署使用不同命名空间。每次出站前，Redis 原子检查并记录调用方、模型和账号的 60 秒窗口及并发名额。释放操作跟随请求或连接结束；异常退出遗留的租约由 Redis 到期清理。同一个别名在各节点按共享顺序轮询账号，有期限的上游和账号冷却也通过 Redis 生效。显式会话和持久资源继续优先使用原账号；会话绑定、凭证永久拒绝和探测结果暂由各节点维护。Redis 不可用时请求返回 503，`/readyz` 返回 503。`/healthz` 仍反映进程存活。[完整配置](examples/distributed-traffic.toml)

共享探测可在上游探测配置用 `shared = true` 开启，并为每个启用账号设置 `credential_generations`。在一个 Redis 命名空间内，同代账号共用限时租约和探测结果。换证时更新账号代次，旧代次样本不会用于新凭据。业务冷却、认证失败和迟到探测按版本校验。[配置示例](examples/distributed-traffic.toml)

## 用量与排障

业务响应带 `x-request-id`。服务向标准错误输出 JSON 日志。通过 `fields.request_id` 关联每条 `upstream_attempt` 和唯一的 `request_completed`；借助账号 ID、实际模型、失败原因和恢复时间定位切换。完成事件按调用方记录首包及总延迟、尝试数、上游报告的 token 用量。没有上报的计数按未知处理。流式用量取决于上游是否发送 usage 事件；可用时客户端可设置 `stream_options.include_usage`。

能力不匹配返回 400；新需求与已有会话上下文冲突返回 409。查看同一请求 ID 的 `route_excluded` 事件可定位被排除的上游、实际模型与原因。401 表示调用方 Key 无效，404 表示模型对该调用方不可用，503 表示候选不可用或已耗尽尝试预算。502 表示上游执行或响应异常，504 表示上游超时。已经输出部分 SSE 的请求通过中断结束，日志记录终止原因。

### 持久化查询与导出

配置独立的 SQLite 文件可查询请求历史。部署进程需要读写该目录，建议将用量文件放在实例的持久卷中。

```toml
[usage]
path = "/var/lib/sluice/usage.sqlite3"
```

客户端使用原调用方 Bearer Key 访问 `GET /v1/usage`。按 `request_id` 查询可看到一条逻辑请求及其上游尝试，或用 `after`（含）和 `before`（不含）的 Unix 秒范围筛选。默认返回最新 100 条，`limit` 最大 1000。`GET /v1/usage/export` 以 CSV 导出相同筛选结果的逻辑请求。调用方只能查询自己的记录。

终止或取消的请求也记录状态，未知 Token 用量保留为空。请求结束后异步写入，查询可见性以 SQLite 提交为准。网关正常停止时会等待已有请求并刷盘。进程被强制终止时，尚未提交的队列记录可能丢失。写入失败后记录错误并拒绝新的待计量请求，可检查存储权限和剩余空间后重启恢复。

### 费率与成本估算

启用 `[usage.pricing]` 后，可以在 `usage.pricing.sales.<别名>` 配置调用方估算价格，在 `usage.pricing.costs.<上游>.<模型>` 配置上游成本。币种、费率版本和实际使用的档位随记录保存。示例对总输入达到 32,000 Token 的请求整量使用第二档费率。Bedrock 的缓存读取和写入是总输入的组成部分。可在销售和上游成本档位设置 `cache_write_input_micros_per_million`，与普通输入和缓存读费率分别计算。未配置写入费率的正写入用量保存在 `cache_write_input_tokens` 并进入待对账状态。

```toml
[usage.pricing]
currency = "USD"

[usage.pricing.sales.team-chat]
version = "retail-2026-12"
tiers = [
  { min_input_tokens = 0, input_micros_per_million = 1000000, cached_input_micros_per_million = 250000, output_micros_per_million = 3000000 },
  { min_input_tokens = 32000, input_micros_per_million = 1800000, cached_input_micros_per_million = 450000, output_micros_per_million = 4500000 },
]

[usage.pricing.costs.primary.example-chat]
version = "provider-2026-12"
tiers = [
  { min_input_tokens = 0, input_micros_per_million = 800000, output_micros_per_million = 2400000 },
]
```

金额以所配货币的百万分之一表示。缓存折扣使用供应商报告的缓存输入量；缺少它时折扣档位的估算金额为空。未填写缓存费率时全部输入按同一费率计算。一次逻辑请求可关联多个上游尝试，任一已发出尝试的成本未知时，总成本也为空。重新配置费率会影响后续请求。此前记录仍显示各自的版本与费率，旧库升级保留历史用量并让新增金额列为空。

有团队或上游差异时，使用 `usage.pricing.team_sales.<团队>.<别名>`、`usage.pricing.upstream_sales.<上游>.<别名>` 或 `usage.pricing.team_upstream_sales.<团队>.<上游>.<别名>` 配置相同格式的费率表。优先级依次为团队与上游组合、团队、上游、默认模型费率。按实际成功出站的上游选择销售价，切换上游后使用命中的费率。命中的团队和上游在报价快照中分别为 `pricing_team` 与 `pricing_upstream`。上游成本仍按实际供应商与模型计算。

模型广场返回默认适用的销售价，另用 `upstream_pricing` 列出当前调用方团队有差异的路由价格。当前规则适用于已有的按 Token 计价 HTTP 请求。

### 供应商账单对账

Operator 可自动化调用 `POST /admin/v1/provider-bills` 导入标准化的供应商账单。Viewer 可通过 `GET /admin/v1/provider-bills` 查询账单，或通过 `GET /admin/v1/provider-bills/{id}` 查看每条成本差异。金额使用账单币种的整数微单位，贷项可以使用负数。

```json
{
  "upstream": "primary",
  "reference": "statement-example-01",
  "currency": "USD",
  "lines": [
    {
      "id": "item-01",
      "request_id": "53f99f30-0071-47f0-a6bd-0ced98405abe",
      "attempt_index": 1,
      "actual_micros": 120
    },
    {
      "id": "item-02",
      "actual_micros": 48
    }
  ]
}
```

匹配使用存档的请求 ID、尝试编号及上游标识；缺少关联时保留账单行供复核。对账区分金额一致、金额差异、缺少估算、上游不符、币种不符和未匹配。相同上游、账单引用及内容可重复提交；每次尝试在同一上游只计入一个归一化账单行。调用方扣款继续使用现有销售账本。

配置 `[provider_bill_feeds.<源 ID>]` 后，网关按 `interval_seconds` 拉取返回 `{"bills":[]}` 的 HTTPS 账单源。每个元素采用上述标准化格式，且上游标识须与源配置一致。账单源共用出网白名单与幂等导入，Viewer 可通过 `GET /admin/v1/provider-bills/feeds` 查询最近尝试、成功、失败以及本次运行中的导入和重放累计次数。[完整配置](examples/provider-bill-feeds.toml)

#### Claude 组织成本快照

在现有账单源中配置 Claude Usage and Cost Analytics，授权密钥使用单独的环境变量。下面的 `upstream` 对应已配置的 Claude 上游，出网白名单需允许 `api.anthropic.com`。组织 ID 使用报告维度返回的值，起止时间使用 UTC 午夜，最长 31 天。

```toml
[provider_bill_feeds.claude]
url = "https://api.anthropic.com/v1/organizations/analytics/cost"
upstream = "claude"
token_env = "SLUICE_CLAUDE_ANALYTICS_KEY"
interval_seconds = 3600

[provider_bill_feeds.claude.anthropic_cost]
organization_id = "12345678-1234-5678-1234-567812345678"
starting_at = "2026-11-01T00:00:00Z"
ending_at = "2026-12-01T00:00:00Z"
```

Viewer 在账单源状态的 `cost_snapshot` 中查看美元微单位金额、数据水位与时间范围覆盖。水位只表示上游处理到的时间，已覆盖日期仍可能回补。快照随后续采集更新，账本继续导入经核对的正式账单。采集需 Claude Console Admin API Key 或 Claude Enterprise 的 `read:analytics` API Key。[Claude 成本 API 说明](https://platform.claude.com/docs/en/manage-claude/usage-cost-analytics-api)

#### OpenAI 组织成本快照

OpenAI 成本源同样从已有账单源状态查看。以下示例使用已配置的 OpenAI 上游和单独的组织 Admin API Key，出网白名单需允许 `api.openai.com`。采集范围使用 UTC 午夜对齐的起止时间，最长 31 天。

```toml
[provider_bill_feeds.openai]
url = "https://api.openai.com/v1/organization/costs"
upstream = "openai"
token_env = "SLUICE_OPENAI_COST_ADMIN_KEY"
interval_seconds = 3600

[provider_bill_feeds.openai.openai_cost]
organization_id = "org-example"
starting_at = "2026-11-01T00:00:00Z"
ending_at = "2026-12-01T00:00:00Z"
```

状态显示日桶覆盖情况和汇总金额。日桶缺失时按已返回数据展示，全部无数据时金额为空。金额按原始十进制值汇总后转换为美元微单位。快照随上游更新，正式账单继续沿用已有导入流程。[OpenAI Costs API](https://developers.openai.com/api/reference/resources/admin/subresources/organization/subresources/usage/methods/costs)

### 日预算与对账

日预算按调用方、币种和 UTC 日期维护。启用预算的调用方可访问 `GET /v1/usage/budget`，查看当日已结金额、跨日未结占用以及当前上限。

```toml
[usage.budget]
admin_key_env = "SLUICE_BUDGET_ADMIN_KEY"

[usage.budget.callers.automation]
daily_limit_micros = 5000000
reservation_micros = 100000
```

生成请求在进入上游前预留固定金额，余额不足返回 402。报价已知时以估算金额结算。确认没有对话请求发出时释放预留；已发出但用量或报价未知时保留占用，重启和跨日都不会自动释放。固定预留用于准入，实际费用可能超过预留金额，并占用后续请求的额度。

管理员通过独立 Bearer Key 调用 `POST /admin/usage/reconciliations`，在核对上游记录后传入请求 ID、唯一引用、币种和确认金额。相同引用与相同参数可幂等重试，冲突返回 409。用量历史保留原估算，预算账本记录对账金额。配置中的管理员 Key 必须与调用方 Key 不同。

## 管理 API 与运维台

启用管理配置后可打开 `/admin`，用管理员 Key 登录。运维台展示模型路由、上游账号及最近探测、调用方授权和用量。Operator 可预览 TOML、确认应用或回滚账号配置。浏览器仅在当前页面内存中保留登录 Key，刷新页面需重新登录。部署在受信任的 TLS 运维入口。

启用团队身份后，运维台的“团队与成员”区可创建和撤销团队与成员、绑定和撤销调用方 Key 归属、调整经理角色，并签发邀请码或本地登录恢复令牌。邀请码和恢复令牌只在页面上显示一次，关闭后清除。撤销与恢复令牌需要在对话框中确认。按钮依据当前管理 Key 的角色和 `write_scopes` 显示或禁用：配置预览和集群发布需要 `configuration` 范围，原始 TOML 的应用、暂存与回滚只对未限制范围的 Operator 显示，服务端仍对每次写入校验范围。“运行状态”区显示路由与目录版本、灰度目标，以及本节点进程内的精确缓存、调度和 WebSocket 计数；这些计数重启后清零，不代表集群合计。配置了部署目标时显示“部署目标”列表。

团队经理登录门户后，可在“团队成员”区创建本团队普通成员、签发一次性邀请码，并在确认后撤销普通成员。

为每位管理员配置单独的 Bearer Key 环境变量。Viewer 可查看模型、账号、调用方 Key 标识与用量。Operator 还可预览、应用及回滚账号配置。管理账号 Key 与调用方和预算对账 Key 独立。

```toml
[management.admins.ops]
role = "operator"
key_env = "SLUICE_OPS_KEY"

[management.admins.observer]
role = "viewer"
key_env = "SLUICE_OBSERVER_KEY"

[management.admins.deployer]
role = "operator"
key_env = "SLUICE_DEPLOYER_KEY"
write_scopes = ["deployment"]
```

为 Operator 配置 `write_scopes` 后，管理写入按范围授权。省略字段沿用原有 Operator 权限；空数组只保留管理读权限。受限 Key 的 `GET /admin/v1/status` 返回 `admin.write_scopes`，越权调用返回 403 和 `insufficient_admin_scope`。

| 范围 | 操作 |
| --- | --- |
| `deployment` | 即时或后台部署、核对未知部署状态 |
| `finance` | 调整钱包、创建退款、管理兑换码、导入账单 |
| `identity` | 管理团队、成员、成员角色、邀请、Key 归属和本地恢复令牌，等同下列全部身份范围 |
| `identity_teams` | 创建、撤销团队 |
| `identity_members` | 创建、撤销成员 |
| `identity_keys` | 绑定、撤销调用方 Key 归属 |
| `identity_invitations` | 签发邀请 |
| `identity_roles` | 设置团队经理角色 |
| `identity_recovery` | 签发本地登录恢复令牌 |
| `extensions` | 登记、切换、回滚和调用 HTTP 扩展 |
| `configuration` | 预览配置、发布集群期望版本 |

原始 TOML 的应用、暂存与回滚需要未限制写范围的 Operator。管理 MCP 的读取权限继续沿用现有 Key 和 OAuth 作用域。

| 方法和入口 | 用途 |
| --- | --- |
| `GET /admin/v1/status` | 读取配置 revision、模型、上游账号健康、权限和调用方 ID |
| `GET /admin/v1/usage?caller=<调用方>` | 读取指定调用方用量，可按请求 ID 筛选 |
| `GET /admin/v1/cluster` | 查看活跃节点、最后心跳和已应用配置版本差异 |
| `GET /admin/v1/metrics` | 读取 Prometheus 请求、在途、上游出站与延迟指标 |
| `POST /admin/v1/config/preview` | 将当前 revision 和完整配置作为 `{"revision":"…","toml":"…" }` 提交验证 |
| `POST /admin/v1/config/apply` | 使用同样的请求体应用上游账号和目录变更 |
| `POST /admin/v1/config/stage` | 保留兼容入口；目录变更直接应用，基础设置变更不支持通过此入口暂存 |
| `POST /admin/v1/config/rollback` | 提交当前 revision 恢复上次保存的配置 |

启用跨实例流控后，各节点每 5 秒向同命名空间报送心跳和已应用配置指纹，30 秒无心跳的实例从活跃列表中失效。运维台会显示版本差异。指纹计算忽略本地监听地址、SQLite 路径和节点标识。Prometheus 可用 Viewer Key 抓取指标，请求指标的标签只含协议和状态。[Prometheus 文本格式](https://prometheus.io/docs/instrumenting/exposition_formats/)

管理 API 在线应用上游账号、模型目录及调用方模型权限。监听、上游地址、价格、流控和其他基础设置仍通过配置文件变更并重启。配置会进行完整校验：受价格、流控、订阅或请求策略引用的目录项不能直接删除；预算调用方新增模型前需要先配置价格并重启。状态接口和运维台展示 `active_revision`、磁盘 `revision` 及 `config_pending`。保存、应用和回滚均拒绝过时的 revision，旧版保存在同目录的 `.sluice-admin-rollback` 文件。外部编辑和管理 API 写入需要协调。管理操作按请求 ID、管理员标识、动作和结果记录审计；API 只返回配置版本和验证结果。

### 配置版本收敛

`GET /admin/v1/cluster` 返回每个活跃节点的实际版本、Redis 中的期望版本及待同步节点数。启用集群时，管理状态中的 `file_cluster_revision` 返回有效磁盘配置的集群摘要。Operator 可在运维台发布该版本，节点按已有部署流程应用配置。Operator 可通过 `POST /admin/v1/cluster/desired-revision` 设置期望摘要。提交需携带读取到的 `expected_generation`，并发变更后旧代次返回 409。传入 `revision: null` 可清除期望。Redis 只保存摘要与代次；每个节点仍使用原有配置部署、重载及回滚流程。

下例以首个活跃节点的版本作为目标。先为当前 Shell 注入 `SLUICE_OPERATOR_KEY`，命令依赖 `jq`。

```bash
sluice_cluster="$(curl --fail --silent --show-error \
  -H "Authorization: Bearer ${SLUICE_OPERATOR_KEY}" \
  http://127.0.0.1:8080/admin/v1/cluster)"
sluice_desired="$(jq -ec 'select(.nodes | length > 0) | {expected_generation: .desired.generation, revision: .nodes[0].revision}' <<< "$sluice_cluster")"
curl --fail-with-body --silent --show-error \
  -H "Authorization: Bearer ${SLUICE_OPERATOR_KEY}" \
  -H 'Content-Type: application/json' --data-binary "$sluice_desired" \
  http://127.0.0.1:8080/admin/v1/cluster/desired-revision
```

### 节点与上游告警

[Prometheus 抓取配置](examples/sluice-prometheus.yml)通过 Viewer Key 读取指标。将目标按共享 Redis 命名空间分配给独立的 `cluster` 标签，配置该集群预期运行的全部节点。账号异常按原因汇总，账号名及详情可通过授权运维台查询。

[告警规则](examples/sluice-alerts.yml)检测节点抓取中断、Redis 状态不可读、配置漂移、活跃节点不足及账号异常。异常持续一分钟进入 firing，同一集群的相同故障按固定标签合并，恢复后解除。[Alertmanager 示例](examples/sluice-alertmanager.yml)向指定接收端发送触发与恢复通知，部署时替换为自己的告警接收端。告警保留时间、静默及重试由 Prometheus 和 Alertmanager 管理。

```bash
promtool check rules examples/sluice-alerts.yml
promtool test rules tests/sluice_alert_rules.yml
amtool check-config examples/sluice-alertmanager.yml
python3 -B tests/alert_delivery.py
```

[Prometheus 告警规则](https://prometheus.io/docs/prometheus/latest/configuration/alerting_rules/) · [Alertmanager 配置](https://prometheus.io/docs/alerting/latest/configuration/)

## 上游出网策略

可在现有配置的根级加入以下配置，填写每个上游 API 与 OAuth 令牌端点的精确主机名。

```toml
[egress]
allowed_hosts = ["api.openai.com", "api.anthropic.com", "generativelanguage.googleapis.com"]
allow_private = false
allow_http = false
```

策略覆盖推理、媒体、实时 WebSocket、账号探测和 OAuth 刷新。直连只使用通过地址检查的 DNS 结果。内部目标需同时在允许列表中并设置 `allow_private = true`，明文 HTTP/WS 另需 `allow_http = true`。修改策略后重启实例。禁用策略时沿用原客户端的代理配置。

接入受信任代理时，在 `[egress]` 中设置 `proxy_env = "SLUICE_UPSTREAM_PROXY"`，再由部署环境提供完整地址，例如 `SLUICE_UPSTREAM_PROXY=http://proxy.internal:3128`。策略启用后只使用这一代理，直连则停用环境代理。代理使用无认证 HTTP，HTTPS/WSS 通过 CONNECT 保留目标 TLS 校验。代理端负责目标 DNS 和对解析地址的网络访问控制。代理配置独立于 Redis 和其他基础设施连接。

## 预付钱包

[完整配置](examples/prepaid-wallet.toml)为选定调用方启用预付钱包。钱包沿用用量配置的币种和调用方预算的单次预留额。两项额度在同一个 SQLite 事务内检查，余额不足返回 HTTP 402，`error.code` 为 `wallet_insufficient`。未出站请求自动释放预留。已知费用按实际金额入账，未知费用保持预留，管理员对账后入账。实际费用可以高于预留，余额不足会阻止后续出站。

- 调用方使用自己的 Key 访问 `GET /v1/wallet`，查看余额、预留及最近 50 条流水。
- Viewer 或 Operator 可通过 `GET /admin/v1/wallet?caller=app` 查询指定钱包。
- Operator 通过 `POST /admin/v1/wallet/adjustments` 入账或扣减。金额为整数微单位，`1000000` 表示 1 个货币单位。超时可使用原 `reference` 和相同参数重试。人工扣减只能使用未预留的余额。

```bash
curl --fail-with-body --silent --show-error \
  -H "Authorization: Bearer ${SLUICE_OPERATOR_KEY}" \
  -H 'Content-Type: application/json' \
  --data-binary '{"caller":"app","reference":"manual-credit-001","delta_micros":1000000}' \
  http://127.0.0.1:8080/admin/v1/wallet/adjustments
```

预付模式的请求必须使用同一份用量库进行额度预留和结算。多个进程使用各自本地 SQLite 路径时，各自拥有独立钱包账本。备份用量库会一并保存钱包、预算预留和使用记录。切换配置币种会使用该币种的独立账本。

### 同机多进程共享账本

在同一 Unix 主机运行多个实例时，可以让它们指向同一个本地 SQLite 文件，并设置 `[usage].shared_local = true`。启用时使用新的共享 Redis 命名空间，每个实例都开启该模式。Redis 记录该命名空间的数据库标识，节点加入时核对 SQLite 标识、文件身份和规范路径。所有节点使用同一目录中的原始账本文件和锁文件。请求处理前再次核对授权，失去 Redis 或账本匹配时保留 `/healthz`，业务请求返回 503。[完整配置](examples/shared-local-usage.toml) · [SQLite 文件系统适用范围](https://www.sqlite.org/whentouse.html)

同库实例沿用现有的钱包、用量、日预算、订阅和订单事务，也能看到其他实例已提交的成员或 Key 撤销。部署时各节点使用一致的计费与调用方配置，只区分监听地址和节点 ID。开启 OIDC 时，登录开始与回调应路由到同一进程，已建立的持久会话可由同库实例查询。涉及更换数据库文件的维护应先停下使用该账本的实例，再按恢复流程建立新命名空间。

### Stripe Checkout

[完整配置](examples/stripe-checkout.toml)启用 USD 钱包充值。调用方使用自己的 Key 创建订单，金额须为 `topups_micros` 中的整分金额。

```bash
curl --fail-with-body --silent --show-error \
  -H "Authorization: Bearer ${SLUICE_CALLER_KEY}" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: wallet-order-001' \
  --data-binary '{"amount_micros":1000000}' \
  http://127.0.0.1:8080/v1/wallet/orders
```

打开返回的 `checkout_url` 付款，用 `GET /v1/wallet/orders/{id}` 查看状态。重试创建订单时复用原金额及幂等键。成功返回页面仅用于导航，钱包入账由服务器验证过的 Stripe 事件驱动。将 Stripe 的 `checkout.session.completed`、`checkout.session.async_payment_succeeded` 和 `checkout.session.expired` 发送至 `POST /webhooks/stripe`，并注入与该端点匹配的签名密钥。启用出网策略时将 `api.stripe.com` 加入允许列表。[Stripe Checkout](https://docs.stripe.com/api/checkout/sessions/create) · [Webhook 签名校验](https://docs.stripe.com/webhooks/signature)

默认支付方式为 `card`。符合 Stripe 支付宝资格且支持 USD 收款的美国商户可在 Stripe 控制台启用支付宝，再将 `payment_methods` 配置为 `["card", "alipay"]`。两种方式共用 USD 订单及同一个 Webhook。支付宝支持支付后 90 天内的异步全额或部分退款，钱包依据签名通知确认最终结果。[Stripe 支付宝说明](https://docs.stripe.com/payments/alipay)

### Stripe 退款

Operator 使用已付款订单的 `SLUICE_ORDER_ID` 提交整分金额，退款可以分次办理，总额受原订单和钱包可用余额限制。调用方用量已经预留的金额不可用于退款。请求先在本地扣减钱包可用余额，Stripe 确认失败或取消时原额退回钱包。

```bash
curl --fail-with-body --silent --show-error \
  -H "Authorization: Bearer ${SLUICE_OPERATOR_KEY}" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: wallet-refund-001' \
  --data-binary '{"amount_micros":100000}' \
  "http://127.0.0.1:8080/admin/v1/wallet/orders/${SLUICE_ORDER_ID}/refunds"
```

Viewer 或 Operator 可通过 `GET /admin/v1/wallet/orders/{id}/refunds/{refund_id}` 查看状态。将 `refund.created`、`refund.updated` 和 `refund.failed` 发送到同一 Stripe Webhook。请求超时后使用相同金额和幂等键查询或重试，避免重复发起。超过 23 小时的未确认提交应先核对 Stripe。直接在 Stripe 后台创建的退款需单独核对 Sluice 钱包。[Stripe 退款说明](https://docs.stripe.com/refunds)

### 订阅套餐

[完整配置](examples/subscriptions.toml)展示使用钱包购买固定周期套餐。指定的调用方需有有效套餐，且请求的模型须同时由调用方和套餐授权。套餐请求额度按周期计数，与钱包余额及日预算一起在出站前校验。已经购买的套餐保留当时的价格、模型和请求额度，提前续购会在当前周期结束时生效。套餐购买费及上游调用费用分别记账。

```bash
curl --fail-with-body --silent --show-error \
  -H "Authorization: Bearer ${SLUICE_CALLER_KEY}" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: subscription-term-001' \
  --data-binary '{"plan":"standard"}' \
  http://127.0.0.1:8080/v1/subscriptions
```

`GET /v1/subscriptions` 返回可购买套餐、续期排队状态以及本周期已用请求数。重试购买时复用原幂等键。出站前终止的请求会释放周期名额；已尝试调用上游的请求会计入周期。

### 钱包兑换码

Operator 可签发带金额、有效期和总兑换次数的兑换码，调用方用自己的 Key 将额度兑换进钱包。每个调用方对同一个码最多入账一次，重试返回原收据。数据库保存兑换码摘要和收据。兑换码默认使用当前用量配置的币种。

以下命令通过 `openssl` 生成随机码，`jq` 生成请求，示例有效期为一天。

```bash
sluice_voucher_code="$(openssl rand -hex 24)"
sluice_voucher_payload="$(jq -nc \
  --arg reference "promo-$(date +%s)" --arg code "$sluice_voucher_code" \
  --argjson expires_at "$(($(date +%s) + 86400))" \
  '{reference:$reference,code:$code,expires_at:$expires_at,amount_micros:1000000,max_redemptions:20}')"
curl --fail-with-body --silent --show-error \
  -H "Authorization: Bearer ${SLUICE_OPERATOR_KEY}" \
  -H 'Content-Type: application/json' --data-binary "$sluice_voucher_payload" \
  http://127.0.0.1:8080/admin/v1/wallet/vouchers
```

Viewer 或 Operator 使用 `GET /admin/v1/wallet/vouchers/{id}` 查询，Operator 可用 `POST /admin/v1/wallet/vouchers/{id}/revoke` 终止新的兑换。调用方在 `POST /v1/wallet/redeem` 提交 JSON 字段 `code`。

### 邀请返佣

[完整配置](examples/referrals.toml)展示两个钱包调用方。邀请者可生成自己的邀请码，被邀请者在创建首笔 Stripe 订单前绑定。第一笔达到充值门槛的付款确认时，按当时配置向邀请者钱包发放一次奖励。若退款使该笔净充值低于原门槛，钱包撤回奖励；退款失败使净额恢复时可重新入账。

```bash
sluice_referral_code="$(curl --fail --silent --show-error -X POST \
  -H "Authorization: Bearer ${SLUICE_CALLER_KEY}" \
  http://127.0.0.1:8080/v1/wallet/referrals/code | jq -er '.code')"
curl --fail-with-body --silent --show-error \
  -H "Authorization: Bearer ${SLUICE_INVITEE_KEY}" \
  -H 'Content-Type: application/json' \
  --data-binary "$(jq -nc --arg code "$sluice_referral_code" '{code:$code}')" \
  http://127.0.0.1:8080/v1/wallet/referrals/bind
```

调用方使用 `GET /v1/wallet/referrals` 查询自己的邀请码、绑定状态和返佣汇总。

## 团队和调用方 Key

在已有的 `[management]` 中设置 `identity = true`，并配置 `[usage]` 启用单实例身份管理。Identity 使用同一份 SQLite 用量库，随用量备份一起保留。已有调用方通过原来的 Key 和模型授权访问。Operator 可以把调用方 ID 绑定到一个团队成员，绑定后仍使用原来的 Key、用量和钱包 ID。Viewer 可以查团队信息。[完整配置](examples/team-identity.toml)

| 操作 | 端点 |
| --- | --- |
| 查询团队 | `GET /admin/v1/identity/teams` 或 `GET /admin/v1/identity/teams/{team}` |
| 创建团队 | `PUT /admin/v1/identity/teams/{team}` |
| 创建成员 | `PUT /admin/v1/identity/teams/{team}/members/{member}` |
| 绑定已有调用方 | `PUT /admin/v1/identity/teams/{team}/members/{member}/keys/{caller}` |
| 撤销团队、成员或 Key | `POST` 至对应资源路径加 `/revoke` |
| 查询自己的归属 | `GET /v1/identity` |

写操作通过路径传入资源标识，成功为 HTTP 204。调用方只能查询自己的归属。撤销团队或成员会使下属 Key 无法发起新请求，已建立的推理 WebSocket 在后续转发客户端事件前重新检查。撤销在同一用量库内永久保留，关闭管理入口后仍生效。未来需要恢复访问时，创建新的调用方和 Key，再按需要绑定归属。

### 团队成员 OIDC 登录

在身份提供方登记 `https://<网关域名>/v1/auth/oidc/callback`，设置 `[oidc]`，并把提供方的发现、授权、令牌和 JWKS 主机加入出网白名单。生产回调使用 HTTPS。本地开发可用 IP 回环 HTTP，沿用出网配置的私网和 HTTP 选项。[完整配置](examples/oidc-login.toml) · [OpenID Connect Core](https://openid.net/specs/openid-connect-core-1_0-errata1.html)

Operator 通过 `POST /admin/v1/identity/teams/{team}/members/{member}/invitation` 为已有成员签发单次邀请，同一成员的新邀请替换尚未使用的旧邀请。邀请保留 24 小时。客户端向 `POST /v1/auth/oidc/start` 发送 JSON `{"team":"team-id","invitation":"签发的邀请"}`，然后在同一浏览器打开返回的 `authorization_url`。初次登录后，同一团队的后续登录可以只传 `team`。回调验证签名、发行方、受众及浏览器状态，并把会话 Cookie 写回浏览器。

会话最长 8 小时。用 `GET /v1/auth/session` 查看当前成员，用 `POST /v1/auth/logout` 注销。团队或成员撤销后，会话查询立即拒绝访问。推理继续用调用方 Key。成员会话用于在门户创建和撤销自己的 Key。

### 团队管理角色与登录强度

Operator 向 `PUT /admin/v1/identity/teams/{team}/members/{member}/role` 发送 `{"role":"manager"}` 可授予团队管理角色，设置为 `member` 可收回。经理通过 `GET /v1/auth/team/members` 查询自己的团队，通过 `PUT /v1/auth/team/members/{member}` 创建普通成员，并可向该路径的 `/invitation` 或 `/revoke` 发送 POST 签发邀请或撤销普通成员。角色变更对已有会话生效。Operator 管理经理之间的授权。

在 `[oidc]` 中可配置 `required_acr` 和 `required_amr`，精确匹配身份提供方签发的认证强度及方式。配置强度要求后，旧策略建立的会话需要重新登录。TOTP 和通行密钥由身份提供方执行，Sluice 依据签名后的声明放行。请使用该发行方实际提供的声明值。[OIDC 认证上下文](https://openid.net/specs/openid-connect-core-1_0-errata1.html)

### 本地登录、TOTP 与 Passkey

不接入外部身份提供方时，可以启用 `[local_auth]`，成员仍以原有的 `(团队, 成员)` 身份登录，会话、Key、经理权限和撤销规则与 OIDC 共用。需要同时配置 `[usage]` 和 `[management] identity = true`。[完整配置](examples/local-auth.toml)

- `origin` 为门户的精确来源，生产必须使用 HTTPS。`rp_id` 是该主机的可注册后缀，Passkey 绑定到它，上线后不要更改。本地开发可设 `development_loopback = true`，使用 `http://localhost:<端口>` 和 `rp_id = "localhost"`。
- `keyring_env` 指向 JSON 对象，键为密钥 ID，值为 base64 编码的 32 字节随机密钥，例如 `{"2026-12":"..."}`。TOTP 秘密以 AES-256-GCM 加密并绑定团队、成员和因素版本。所有节点必须使用同一密钥环。
- `account_attempts_per_minute` 默认 10，限制同一成员来自同一客户端地址的登录尝试；同一成员在所有地址合计不超过它的 10 倍，单个地址无法把成员锁死。`address_attempts_per_minute` 默认 30，限制每个可信客户端地址。配置 `[distributed_traffic]` 时由 Redis 跨节点共享，客户端地址按可信代理规则解析，不信任客户端自带的转发头。

不提供默认管理员密码。Operator 或本团队经理先签发邀请，成员在门户“使用邀请设置密码”，随后必须设置验证器才能获得会话。之后可用密码加 6 位验证码、密码加恢复码，或经过用户验证（UV）的 Passkey 登录。密码使用 Argon2id，未知账号与错误密码返回相同结果。两步之间的短期 Cookie 仅限 `/v1/auth/local` 路径，10 分钟有效，不能访问门户或签发 Key。

| 操作 | 端点 |
| --- | --- |
| 用邀请设置密码 | `POST /v1/auth/local/register`，JSON 为 `{"invitation":"...","password":"..."}` |
| 密码登录 | `POST /v1/auth/local/login`，JSON 为 `{"team":"...","member":"...","password":"..."}` |
| 首次设置验证器 / 验证 | `POST /v1/auth/local/totp/setup`；`POST /v1/auth/local/totp/verify`，JSON 为 `{"code":"123456"}` |
| 恢复码登录 | `POST /v1/auth/local/recovery-codes/verify`，JSON 为 `{"code":"..."}` |
| Passkey 登录 | `POST /v1/auth/local/passkey/login/start` 和 `/finish` |
| 查看因素 | `GET /v1/auth/local/factors` |
| 改密码、增删因素、重置恢复码 | `POST /v1/auth/local/password`、`/totp/add/start`、`/totp/remove`、`/passkey/register/start`、`/passkey/register/finish`、`/passkey/remove`、`/recovery-codes/reset` |
| 签发恢复令牌 | `POST /admin/v1/identity/teams/{team}/members/{member}/recovery` |
| 用恢复令牌重设密码 | `POST /v1/auth/local/recovery`，JSON 为 `{"recovery_token":"...","password":"..."}` |

所有写 Cookie 的本地接口要求请求头 `Origin` 与 `origin` 完全一致。修改密码、增删验证方式和重置恢复码需要 5 分钟内重新登录，完成后该成员的全部会话失效；验证器和 Passkey 至少保留一种。恢复码共 10 个，只显示一次，库中仅存摘要，每个只能使用一次。TOTP 每个时间步在数据库事务内只消费一次，跨节点重放会被拒绝。

Passkey 注册或登录校验失败后，本次挑战作废，需要重新发起。验证码和恢复码输错可以在 10 分钟内重试，受限流约束。

全部因素丢失时，Operator 在线下核验身份后签发 15 分钟有效的单次恢复令牌，通过邀请以外的可信渠道交给成员。成员设置新密码后，旧会话、TOTP、Passkey 和恢复码全部清除，需重新设置验证器。已签发的 Key 不受影响，需要时单独撤销。可以给专门的管理 Key 只授予 `identity_recovery`。原来授予 `identity` 的 Key 升级后同样可以签发恢复令牌，只需管理团队结构的 Key 应改用细分范围。静态管理 Key 是服务凭据，按角色、范围授权并记录审计日志，不代表任何成员的近期认证。

已绑定 OIDC 的成员可以先用 `POST /v1/auth/oidc/start` 发送 `{"team":"...","reauthenticate":true}` 重新登录。网关请求 `max_age=0`，只有身份提供方签名的 `auth_time` 在 5 分钟内才算近期认证，随后可通过 `POST /v1/auth/local/password/add` 增加本地密码。普通登录携带的 `auth_time` 或 AMR 不能替代这一步。

轮换密钥时，先把新密钥加入密钥环并改 `active_key_id`，重启所有节点。成员下次验证成功时，其 TOTP 秘密改用新密钥加密。确认 `SELECT key_id, COUNT(*) FROM identity_local_totp GROUP BY key_id` 不再出现旧 ID 后，再移除旧密钥。密钥缺失或密文损坏时返回 503，不会被当作验证码错误，挑战保留，修复后可重试。

本地认证使用 SQLite 用量库第 20 版，PostgreSQL 在同一迁移锁内增量建表，均不新增 CHECK 约束。升级前用 `sluice backup` 做一致性备份。旧版本无法打开升级后的 SQLite 库，回退时恢复升级前的备份，或继续使用新版本并移除 `[local_auth]`。移除后本地会话失效，OIDC 会话和全部 Key 不受影响，本地数据保留，重新启用后恢复。上线还需要 HTTPS、可信代理网段、所有节点共享的密钥环和 Redis 限流。

### 成员自助 Key

在门户中登录团队后，可为已绑定到自己的调用方创建 Key。新 Key 沿用该调用方的模型权限、流控、预算和用量归属。明文仅在签发时返回，成员可以选择复制保存或用于当前门户会话。每枚 Key 默认有效 30 天，可以设置 1 到 90 天。撤销一枚 Key 保留同一调用方的其他 Key；撤销调用方、成员或团队会同时使所属 Key 失效。

| 操作 | 端点 |
| --- | --- |
| 查询可用调用方和 Key | `GET /v1/auth/keys` |
| 创建 Key | `POST /v1/auth/keys`，JSON 为 `{"caller":"team-app","label":"本地工具","ttl_days":30}` |
| 撤销 Key | `POST /v1/auth/keys/{id}/revoke` |

签发和撤销需要成员会话。列表优先显示仍有效的 Key，再显示最近的过期与撤销记录。Key 在退出门户后仍有效，直到到期或因所属权限被撤销。

## 公开中转站（开发中）

`[relay]` 把网关变成面向公众的中转站：站点用户存在数据库里，不用改配置、不用重启。第一批已完成用户与分组、站点设置、后台账号和安装向导；注册、第三方登录、渠道、充值和用户控制台在后续批次。[完整配置](examples/relay.toml) · [规格](docs/plans/2026-12-07-relay-station.md)

- 依赖 `[usage]`（钱包和定价）、`[management] identity = true` 和 `[local_auth]`。配置里的调用方照常工作，但 ID 不能以 `u_` 开头。
- 每个站点用户都是公开团队（默认 `public`）的成员，绑定一个形如 `u_<20 位>` 的调用方。钱包、预算、用量和限流都按这个调用方计算。新用户钱包为空，可用 `POST /admin/v1/wallet/adjustments` 调整余额。每次请求预留的金额是站点设置 `billing.reservation_micros`，默认 10000 微单位。
- 分组决定可用模型（`["*"]` 表示全部）、每分钟请求数、并发和每日额度。分组的价格倍率目前只保存，还不参与扣费，所有分组都按 `[usage.pricing]` 的售价计费。分组外的模型返回 404 `model_not_found`，不会转发到上游。`default` 分组不能删除，有用户的分组也不能删除。
- 禁用用户后，他的 Key 和会话在所有节点上立即失效。其他修改在 `settings_poll_seconds`（默认 5 秒）内同步到所有节点。

首次启动时，如果还没有完成设置的超级管理员，每个节点会在日志里打印一次性安装令牌（事件 `relay_setup_token`）。打开 `/setup`，填写令牌、用户名、密码，再绑定验证器，就完成了设置。之后 `/setup` 永久返回 404。

站点用户可以被授予站点角色，用用户名或邮箱、密码和验证码登录 `/admin`。超级管理员（`root`）拥有除部署以外的全部写入范围；管理员（`admin`）不能修改站点设置、配置和扩展，也不能授予或修改站点角色。会话写操作要求 `Origin` 与站点地址一致，并且 5 分钟内登录过。部署任务和原始 TOML 的应用、暂存、回滚只能用管理 Key 发起。管理员不能给带站点角色的用户签发邀请或恢复令牌，公开团队也不能设置团队经理。审计日志按调用方 ID 记录操作人（`user:u_...`），不记录用户名和邮箱。

| 操作 | 端点 |
| --- | --- |
| 分组 | `GET`、`POST /admin/v1/groups`；`PUT`、`DELETE /admin/v1/groups/{id}`（带 `expected_revision`） |
| 用户 | `GET`、`POST /admin/v1/users`（`search`、`group`、`after`、`limit`）；`GET`、`PATCH /admin/v1/users/{caller}` |
| 站点设置 | `GET`、`PUT /admin/v1/settings`；公开部分 `GET /v1/site` |
| 轮换设置密钥 | `POST /admin/v1/settings/keyring/rotate` |
| 用户名或邮箱登录 | `POST /v1/auth/local/login`，JSON 为 `{"login":"...","password":"..."}` |

密钥类设置（如 `turnstile.secret_key`）用 `[relay]` 的密钥环加密后存库，接口只返回是否已设置和末四位。轮换时先把新密钥加入密钥环、改 `active_key_id` 并重启所有节点，再调用轮换接口；返回的 `resealed` 为 0 后才可以移除旧密钥。启动时会逐条解密，缺少密钥时拒绝启动。

用量库升级到 SQLite 第 22 版，PostgreSQL 增量建表，都不使用 CHECK 约束。`sluice migrate-usage-postgres` 会把站点设置、分组和用户一起迁到 PostgreSQL。

## 用户门户

打开 `/portal`，使用调用方 API Key 进入模型广场、Playground、钱包和个人设置。目录只显示当前调用方有权使用的模型，列出声明的能力和销售费率。Playground 使用现有 Chat Completions 接口，可切换流式输出和停止请求。钱包显示余额、预留和最近流水，并支持兑换码。浏览器仅在当前页面会话内持有 Key。

配置用量 SQLite 后，显示名称、默认对话模型、流式偏好和主题可按调用方持久保存。自动化客户端可以通过 `GET /v1/marketplace` 获取目录，通过 `GET` 或 `PUT /v1/settings` 读取和保存设置。

### 计费暂停

用量存储配置支持 `[usage]` 下的 `pause_billable = true`。激活配置后，新的计费请求在出站前返回 503 和 `billing_circuit_open`，仍可使用模型目录和管理接口。恢复接单时激活 `pause_billable = false`。变更沿用配置预览、版本控制及重启流程。

## 内容审核

`POST /v1/moderations` 支持单条文本、文本批次以及文本和图片的组合。调用方需有审核模型权限，网关按声明的输入能力选择账号并执行三层流控。省略 `model` 时优先使用有权访问的 `omni-moderation-latest`，否则选择唯一有权访问的审核别名。多个候选时传入明确别名。[完整配置](examples/moderation.toml) · [OpenAI 审核接口](https://developers.openai.com/api/reference/resources/moderations/methods/create)

```bash
curl --fail-with-body --silent --show-error \
  -H "Authorization: Bearer ${SLUICE_CALLER_KEY}" \
  -H 'Content-Type: application/json' \
  --data-binary '{"model":"omni-moderation-latest","input":"待审核文本"}' \
  http://127.0.0.1:8080/v1/moderations
```

返回上游的类别、分数和命中标记。结构化日志 `moderation_summary` 通过 `request_id` 关联请求，只含调用方、公开别名、审核数量和命中数量。审核请求作为独立接口运行，沿用流控，并按 OpenAI 审核接口规则免收推理费。

### 请求文本审核与脱敏

可按公开模型别名启用本地规则。原有 `chat_request_policy` 配置继续生效，省略 `protocols` 时只作用于 Chat Completions。以下示例在一个同时支持多个 HTTP 协议的别名上启用规则。

```toml
[request_policy.public-chat]
protocols = ["chat_completions", "responses", "messages", "gemini", "bedrock_converse"]
blocked_literals = ["内部保密标识"]
redacted_literals = ["固定敏感字段"]
```

规则逐段匹配本次 HTTP 请求的消息文本和各协议对应的系统指令，区分大小写。相应的计数、HTTP 流式生成和 Gemini 缓存写入共用规则。命中阻断规则返回 403。脱敏命中的原文在出站前替换为 `[REDACTED]`。审计记录请求 ID、别名、协议和替换计数。规则累计处理最多 64 KiB 文本。规则处理随请求发送的明文文本。

支持 WebSocket 的别名可在同一规则的 `protocols` 中按需添加 `responses_websocket` 或 `realtime`。Responses 在首帧握手前审核，后续创建和转向请求在帧转发前审核。Realtime 审核会话和生成指令、消息文本、随音频提交的文字转录及工具文本结果。拒绝时向客户端返回包含状态和请求 ID 的错误帧，然后关闭连接。

## HTTP 扩展

开启 `extensions = true` 时，SQLite 持久化扩展版本及其激活记录。Operator 登记每个版本对应的 HTTP 服务和调用角色，再按代次激活或回滚。网关使用已有出网策略检查目标和解析结果，扩展仅接收 JSON 和请求标识。[完整配置](examples/extensions.toml)

```bash
curl --fail-with-body --silent --show-error -X PUT \
  -H "Authorization: Bearer ${SLUICE_OPERATOR_KEY}" \
  -H 'Content-Type: application/json' \
  --data-binary '{"endpoint":"https://extensions.example.com/format","role":"viewer"}' \
  http://127.0.0.1:8080/admin/v1/extensions/formatter/versions/v1

curl --fail-with-body --silent --show-error \
  -H "Authorization: Bearer ${SLUICE_OPERATOR_KEY}" \
  -H 'Content-Type: application/json' \
  --data-binary '{"expected_generation":0,"version":"v1"}' \
  http://127.0.0.1:8080/admin/v1/extensions/formatter/activate
```

通过 `GET /admin/v1/extensions` 查询扩展和激活代次，通过 `GET /admin/v1/extensions/{id}` 查看完整版本记录。登记上限为 4096 个扩展，每个扩展最多 1024 个版本。回滚对 `POST /admin/v1/extensions/{id}/rollback` 提交当前 `expected_generation`。调用方携带扩展版本允许的管理员角色，向 `POST /admin/v1/extensions/{id}/invoke` 提交 JSON。扩展服务使用 HTTP POST 接收请求，返回最多 256 KiB 的 JSON。

## 管理 MCP

在已有管理员配置的 `[management]` 中设置 `mcp = true`。客户端通过 Streamable HTTP 连接 `/admin/mcp`，使用 Viewer 或 Operator Key 认证。工具复用管理状态、节点和用量查询；启用 HTTP 扩展时也可列出扩展。管理 MCP 返回 JSON 结果及文本内容，调用用量工具时可按调用方、请求 ID 和数量查询。[MCP Streamable HTTP 规范](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports)

```bash
curl --fail-with-body --silent --show-error \
  -H "Authorization: Bearer ${SLUICE_VIEWER_KEY}" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  --data-binary '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"local","version":"1"}}}' \
  http://127.0.0.1:8080/admin/mcp
```

连接完成后由客户端发送初始化通知，再通过 `tools/list` 和 `tools/call` 发现与调用工具。该入口接受服务器到服务器或命令行客户端的请求，使用同一套管理审计和凭证。

### MCP OAuth

已有授权服务器时，可配置独立的 MCP 资源与 RFC 7662 令牌内省端点。授权服务器需为资源 URL 签发有到期时间的 Bearer 访问令牌，内省端点只接受访问令牌，并返回 `active`、`aud`、`exp`、`sub`、`token_type` 和 `scope`。将授权服务器加入出网白名单，预先注册 MCP 客户端，并向它授予所需作用域。

[management.mcp_oauth] 示例如下。

```toml
[management.mcp_oauth]
resource = "https://gateway.example.com/admin/mcp"
issuer = "https://id.example.com/realms/platform"
introspection_url = "https://id.example.com/realms/platform/protocol/openid-connect/token/introspect"
client_id = "sluice-resource-server"
client_secret_env = "SLUICE_MCP_INTROSPECTION_SECRET"
```

`mcp:access` 用于连接与发现。各工具还分别要求 `mcp:gateway:read`、`mcp:cluster:read`、`mcp:usage:read` 或 `mcp:extensions:read`。`mcp:usage:read` 是管理权限，可以按任意调用方查询用量。OAuth 令牌只能用于 MCP。Viewer 和 Operator Key 沿用现有管理权限。[MCP 授权规范](https://modelcontextprotocol.io/specification/2025-11-25/basic/authorization) · [RFC 7662](https://www.rfc-editor.org/rfc/rfc7662)

## 业务 MCP 代理

业务 MCP 代理让现有调用方 Key 通过 `POST /mcp` 使用管理员批准的远端 MCP 工具，完整示例见 `examples/business-mcp.toml`。入口与管理 MCP 分开：只接受调用方 Bearer Key 和托管成员 Key，管理员 Key 与管理 OAuth 令牌无效。它不是完整的 MCP OAuth 授权流程。需要同时配置 `[egress]`，远端地址必须在白名单内，代理、私网、DNS 和不跟随重定向的规则同样适用；明文 HTTP 仅在出网开发选项开启且目标为本机回环时允许。

```toml
[business_mcp.services.crm]
endpoint = "https://crm.example.com/mcp"
credential_env = "CRM_MCP_TOKEN"

[business_mcp.services.crm.tools.crm_lookup]
remote_name = "customer_lookup"
description = "Look up one customer record by ID."
input_schema = { type = "object", properties = { customer_id = { type = "string", maxLength = 64 } }, required = ["customer_id"], additionalProperties = false }
callers = ["analyst"]
teams = ["support"]
```

- 服务只用登记的完整 `endpoint` 和独立的 `credential_env`，不透传调用方 Token，不执行 stdio 或客户端提供的地址。工具须登记本地名到远端名的映射、已批准的 `input_schema`（可选 `output_schema`）和范围，未登记的上游工具一律隐藏和拒绝。
- 范围取交集且默认拒绝：`callers` 必填，`teams`、`members`（`团队/成员`）和 `keys`（托管 Key 摘要或 `caller:<名称>`）只会进一步收窄。`tools/list` 与每次 `tools/call` 都按当前身份重检，成员或团队撤销下一次请求即生效；节点每 2 秒复核已有会话，撤销后的身份会话被关闭，正在执行的调用被取消。`tools/list` 只列出刚与上游核对一致（Verified）的工具，尚未核对或核对失败的不列出。分页游标记录最后返回的工具名，带签名，并绑定身份、配置摘要和工具状态版本，工具状态变化后旧游标失效，需要重新列出。
- 批准的 schema 使用 `type`、`properties`、`required`、`additionalProperties`、`items`、`enum`、`const`、`minimum`、`maximum`、`minLength`、`maxLength`、`minItems`、`maxItems` 等子集，其他关键字在加载时拒绝。必须与上游 `tools/list` 返回的 schema 完全一致；变化或工具消失后，该工具暂停调用并从列表隐藏，管理状态显示待核对。参数在出站前按批准的 schema 校验，结果的 `structuredContent` 按批准的 `output_schema` 校验。工具描述、注解和 `_meta` 都是上游数据，不会转发或授予权限：结果的 content 只允许 `text`、`image`、`audio`、`resource_link`、`resource` 五类，每项只按已知字段重建（嵌套的 `annotations` 与 `_meta` 被丢弃），条数和单项大小有上限，`isError` 结果同样处理。结果中任何字符串或键包含该服务的上游凭据时，整个结果被替换为通用的工具错误，只记录 `business_mcp_redaction` 事件，不记录凭据。该检测只覆盖解码后的字符串，不识别 base64 或 URL 编码等变形形式。上游凭据至少 8 个字符。
- 上游请求不自动重试。请求发出后结果丢失、超时、上游返回重定向（不跟随）或调用方断连，返回错误码 -32004 与 `resultUnknown`，同时尽力向上游发送取消通知。被调用方取消的请求不再返回 JSON-RPC 回复，POST 只结束一个空的事件流。上游在 SSE 中发起的服务器请求会收到 "Method not found" 错误回复（每次调用最多 8 次），其他服务器通知被丢弃。上游会话按下游会话、调用方 Key 和服务隔离，随下游会话关闭而结束；`notifications/cancelled` 只作用于本会话自己正在执行的请求。带 `progressToken` 的调用以 SSE 返回，进度通知重新映射后转发。
- 不支持 JSON-RPC 批量请求（包括 2025-03-26 版本），数组正文返回 400。会话保存在本节点，客户端需会话粘性；`DELETE /mcp` 关闭自己的会话，过期或未知会话返回 404。不提供独立服务器流（GET 返回 405），不支持 `Last-Event-ID` 恢复，也未声明 sampling、elicitation 或 tasks。`Origin` 默认一律拒绝，可用 `allowed_origins` 精确放行。
- 各项上限均有默认值并在加载时限定范围：`max_sessions`、`max_sessions_per_key`、`session_ttl_seconds`、`max_concurrent_calls`、`max_concurrent_calls_per_key`、`max_queued_calls`、`queue_timeout_ms`、`max_calls_per_session`、`control_requests_per_minute`、`list_page_size`、`call_timeout_seconds`、`stream_idle_seconds`、`write_timeout_seconds`、`max_request_bytes`、`max_response_bytes`、`max_event_bytes`、`max_stream_bytes`、`max_schema_bytes`、`max_progress_events`、`discovery_ttl_seconds`。
- `max_concurrent_calls_per_key`（默认 8）先于全局名额检查，加载时要求单个 Key 可达到的并发（该上限与 `max_sessions_per_key` × `max_calls_per_session` 的较小者）低于 `max_concurrent_calls`，避免一个 Key 占满全局名额。每个 `tools/call` 作为一次请求，复用 `traffic.callers`、`traffic.ip` 和身份规则的 RPM 与并发（含 Redis 跨节点），并发持有到结果、取消或断连；不涉及模型别名和 Token，带 `model` 或 `upstream` 选择条件的规则不计入。initialize、`tools/list` 和 ping 另受 `control_requests_per_minute` 限制，按 Key 在本节点计数。
- 每次调用写一条 `business_mcp_call` 日志并计入 `sluice_business_mcp_calls_total`，记录服务、工具、状态、派发次数、耗时和结果是否未知，不含参数、结果或凭证。费用只认显式的 `price_micros`，未配置时记为 `unknown`，不会当作免费，也不写入模型用量账本。绑定日预算、钱包或订阅的调用方在出站前被拒绝（HTTP 402，-32020），即使工具有固定价格也一样，因为按次结算尚未实现；该检查先于流控准入，被拒绝的调用不消耗 RPM。配置了 `[usage]` 时，每次调用在发往上游前先写入 `business_mcp_calls` 派发意图（调用方、团队/成员、服务、工具、费用状态，初始即标记结果未知，不含参数和结果），结束后补写状态、耗时、派发次数和是否未知；意图写入失败则调用被拒绝（-32003），不会联系上游。SQLite 与 PostgreSQL 使用同一张表和同样的事务提交，进程崩溃会留下 `intent` 状态且结果未知的记录。`GET /admin/v1/business-mcp/calls?caller=…&unknown=true&limit=…` 可用管理员 Key 只读查询，用于对账未知结果。未配置 `[usage]` 时只有日志和指标。
- `GET /admin/v1/business-mcp` 用管理员 Key 只读查看服务、已批准工具、暂停和待核对的工具，以及上游多出的未批准工具名。

## 模型部署管理

vLLM 和 SGLang 可沿用管理 API 查询模型目录和存活状态。配置 `engine = "vllm"` 或 `engine = "sglang"`，将 `base_url` 指向实例根路径。可选 `key_env` 用于模型服务的专用 Bearer 凭证。通过 `GET /admin/v1/model-deployments/{id}/models` 和 `GET /admin/v1/model-deployments/{id}/health` 查询。两种引擎的拉取、加载和卸载请求返回 501。[vLLM 管理接口](https://docs.vllm.ai/en/stable/serving/openai_compatible_server/) · [SGLang HTTP 服务](https://github.com/sgl-project/sglang/blob/main/python/sglang/srt/entrypoints/http_server.py)

### Ollama

将受管实例和可操作模型配置在 `[deployments]`。Viewer 可以查询已安装及运行中的模型。Operator 可以拉取、加载或卸载白名单内的模型。管理请求与推理共用出网策略，拉取等待时间最多五分钟。[完整配置](examples/model-deployments.toml) · [Ollama 拉取接口](https://docs.ollama.com/api/pull)

```bash
curl --fail-with-body --silent --show-error \
  -H "Authorization: Bearer ${SLUICE_OPERATOR_KEY}" \
  -H 'Content-Type: application/json' --data-binary '{"model":"gemma4"}' \
  http://127.0.0.1:8080/admin/v1/model-deployments/workstation/pull
```

通过 `GET /admin/v1/model-deployments` 查询受管实例，`GET /admin/v1/model-deployments/{id}/models` 查询已安装模型，`GET /admin/v1/model-deployments/{id}/running` 查询运行状态。对同一实例的 `load` 或 `unload` 路径提交相同模型请求体可预热或从内存卸载模型。[Ollama 生成和保温参数](https://docs.ollama.com/api/generate) · [Ollama 运行模型接口](https://docs.ollama.com/api/ps)

### Ollama 后台任务

可通过 `[deployment_jobs]` 启用。SQLite 单节点配置独立的 `path`，例如 `/var/lib/sluice/deployment-jobs.sqlite`，常规 `sluice backup` 会包含该数据库。共享节点配置 `shared_postgres = true`，使用同一个 PostgreSQL 账本实例，并保持部署目标与管理员配置一致。共享队列随 PostgreSQL 备份。

Operator 向 `POST /admin/v1/model-deployments/{id}/{action}/jobs` 提交原模型请求体和 `Idempotency-Key`。收到 202 后，任何管理角色都可跟随 `Location` 查询状态。同管理员、部署目标和幂等键重放返回原任务。同一目标的同一模型在后台队列中仅允许一个待执行或执行中的任务。后台执行沿用动作权限和白名单，到实际出站前再次校验目标、管理员写入范围和提交时的 Key 指纹。未绑定提交凭证的旧版待执行任务和已轮换 Key 的待执行任务进入 `failed`。核对后可用当前 Key 和新幂等键重新提交。

任务状态为 `queued`、`running`、`succeeded`、`failed` 或 `unknown`。进程异常退出后，超过六分钟的执行中任务进入 `unknown`，继续锁住该目标模型的后台操作。Operator 核对模型库存、运行状态和旧执行节点后，通过 `POST /admin/v1/deployment-jobs/{id}/resolve` 提交 `{"status":"succeeded"}` 或 `{"status":"failed"}`，解除阻塞后才可用新幂等键提交。管理日志以任务 ID 关联状态。原同步接口继续提供相同操作。


## 门户公告与签到

在配置中加入 `[[portal_announcements]]` 可公开展示公告。公告按声明顺序显示，登录前即可阅读，页面按纯文本渲染。可用 Unix 秒设置 `starts_at` 和 `ends_at`，省略时对应边界不限。门户和公开嵌入页会按下一次生效或到期时间刷新。设置 `callers = ["team-a"]` 可定向给已使用对应调用方 Key 进入门户的用户。

```toml
[[portal_announcements]]
title = "维护通知"
body = "周六 02:00 至 02:15 暂停新请求。"
```

需要在外部网站显示公开公告时，在配置根部设置 `portal_announcement_embed_origins = ["https://news.example.com"]`，将 `/portal/announcements/embed` 用作 iframe 地址。嵌入页只渲染公开公告，浏览器按配置的 HTTPS 来源限制嵌入。

在已有钱包配置的 `[usage.wallet]` 下添加 `daily_checkin_micros = 100000` 后，钱包会显示签到按钮，也可使用调用方 Key 请求 `POST /v1/wallet/check-in`。按 UTC 日期和调用方累计，每天入账一次。同一调用方的其他 Key 或重试只会得到同一条流水。

登录后的调用方可以在门户将当前可见公告标为已读。同一调用方各节点和设备共享状态，标题、内容、受众或时间窗调整后会按新的公告版本记录。API Key 可读取 `GET /portal/announcements` 的 `id` 与 `read`，通过 `POST /portal/announcements/{id}/read` 幂等确认。状态保存在用量库。现有 SQLite 会自动升级到 v19，回退到旧版时使用升级前备份。

## 桌面入口和 macOS 应用包

使用 `sluice desktop` 在回环地址启动网关并打开现有门户，`desktop --no-open` 只输出门户地址。以下 macOS 命令使用现有配置生成新的 `Sluice.app`。

```bash
cargo build --release --locked
sh scripts/package-macos-desktop.sh ./target/release/sluice ./Sluice.app "$PWD/sluice.toml"
```

[回环轻量预设](examples/desktop-local.toml)包括单个上游、调用方和可选的门户公告，可作为桌面与本地验收的起点。

应用包引用配置文件的原路径，从配置所在目录启动。配置使用的 Key 由启动环境提供。打包产物为本地使用的未签名应用。

## 跨主机共享账本

[配置示例](examples/shared-postgres-usage.toml)使用一个可写 PostgreSQL 实例为多个网关共享钱包、预算、订阅、订单、退款、对账与团队身份。各节点使用同一个 PostgreSQL schema、Redis 命名空间和账本业务配置。为每个节点分配独立的 `node_id`。默认配置继续使用 SQLite。

数据库连接字符串由 `SLUICE_USAGE_POSTGRES_URL` 提供。TCP 连接默认启用 TLS 并验证证书和主机名。仅在 IP 回环测试环境中可设置 `sslmode=disable`。应用账号需要读取、写入和初始化专用 schema 的权限。运维侧可以通过 `/readyz` 检查 Redis 与账本可用性。出站已登记而用量未确定的请求保留预留，Viewer 可通过 `GET /admin/v1/usage/pending?caller=app` 查阅并交给已有对账流程。库故障后的 PG 连接会尝试重新建立并核对账本标识。用量写入失败时，该节点停止接受计费请求（`/readyz` 返回 503），并按 1 秒起、最长 30 秒的退避重写同一条记录。重写按请求 ID 幂等，不会重复扣费；写入成功后自动恢复就绪，不需要重启。恢复期间 `/admin/v1/status` 的 `usage_store` 字段显示正在重写的请求 ID，这个接口在账本不可用时仍可访问。

### 从 SQLite 快照迁移

在维护窗口暂停旧库写入、排空网关请求，然后用原部署配置生成独立的 SQLite 快照。准备空的 PostgreSQL schema、目标配置及新的 Redis 命名空间。迁移时保持目标网关停止。

```bash
SLUICE_CONFIG=/etc/sluice/sqlite.toml sluice backup /var/backups/sluice-snapshot
SLUICE_CONFIG=/etc/sluice/postgres.toml sluice migrate-usage-postgres /var/backups/sluice-snapshot/usage.sqlite
SLUICE_CONFIG=/etc/sluice/postgres.toml sluice serve
```

导入按需升级内存中的只读快照副本，且在一个 PostgreSQL 事务中恢复账本和幂等记录。相同快照可以重放。原 SQLite 文件保留作审计与离线检查。大数据库需按源快照体积预留迁移进程的内存并先做演练。切换后核对既有 Key、钱包余额、未结预留、历史订单及回调重放。新库接受写入后，以 PostgreSQL 的备份和变更日志作为恢复依据。

Responses 上下文、Gemini 缓存和媒体制品沿用独立存储。采用跨主机网关时，这些有状态入口需要固定归属。PostgreSQL 的备份和恢复由数据库备份工具负责。

### 跨节点资源元数据

[完整共享资源配置](examples/shared-postgres-resources.toml)在 PostgreSQL 账本之上独立启用 Responses、Gemini 缓存和媒体任务元数据的共享存储。各节点使用相同的资源配置、PostgreSQL schema 与 Redis 命名空间。公开资源 ID、调用方归属、固定上游账号与幂等规则继续适用。同一调用方对同一资源的续接、更新和删除共用 Redis 租约；Redis 失联或租约失效时停止受影响的操作。过期时间按数据库时钟判断。

SQLite 资源配置仍独立可用。已有资源切换时，先暂停旧资源写入并备份。目标 PostgreSQL 网关须停机，导入会拒绝正在使用的目标或已有数据的目标。同一资源和同一份快照可以安全重试。

```bash
SLUICE_CONFIG=/etc/sluice/current.toml sluice backup-resources /var/backups/sluice-resources
SLUICE_CONFIG=/etc/sluice/shared.toml sluice migrate-resource-postgres responses /var/backups/sluice-resources/responses.sqlite
SLUICE_CONFIG=/etc/sluice/shared.toml sluice migrate-resource-postgres gemini-cache /var/backups/sluice-resources/gemini-cache.sqlite
SLUICE_CONFIG=/etc/sluice/shared.toml sluice migrate-resource-postgres media-jobs /var/backups/sluice-resources/media-jobs.sqlite
```

按已启用的共享资源执行相应命令，核对历史 ID、上游绑定、原始过期时间和媒体幂等重放，再启动目标网关。资源快照导入会在内存中升级 SQLite 副本，演练时按源文件大小为迁移进程预留内存。共享媒体任务可继续从供应商下载制品，也可启用私有 S3 兼容制品归档。

## SQLite 备份与恢复

备份使用 SQLite 在线快照，范围为已配置的用量、Responses 上下文、Gemini 缓存和异步任务数据库。快照逐库建立，校验清单最后写入，配置和凭据由部署方单独管理。恢复会先校验整份清单并验证数据库，然后在新目录写入副本。使用各自独立的新目录作为目的地。

```bash
cargo build --locked
SLUICE_CONFIG=/etc/sluice/sluice.toml ./target/debug/sluice backup /var/backups/sluice-snapshot
./target/debug/sluice restore /var/backups/sluice-snapshot /var/lib/sluice/restored
```

[SQLite 在线备份说明](https://www.sqlite.org/backup.html)

## 计划与验证

多级限流在原有 `traffic.callers`、`traffic.models` 和 `traffic.accounts` 上叠加 `traffic.rules`。每条规则对所有选择条件的交集共用一份 RPM 和并发额度，无选择条件时作用于全局。`team` 和 `member` 使用身份库归属，成员规则须同时指定团队。`key` 使用托管 Key 的小写 SHA-256 摘要，历史配置 Key 使用 `caller:<调用方名称>`。`model` 指公开模型别名。指定 `upstream` 的规则按上游尝试计数，其余规则在重试间保留请求级名额。

```toml
[[traffic.rules]]
id = "global"
limits = { requests_per_minute = 6000, max_concurrent = 200 }

[[traffic.rules]]
id = "engineering"
team = "engineering"
limits = { requests_per_minute = 600, max_concurrent = 20 }

[[traffic.rules]]
id = "member-preview"
team = "engineering"
member = "alice"
shadow = true
limits = { requests_per_minute = 60, max_concurrent = 4 }

[[traffic.rules]]
id = "primary-total"
upstream = "primary"
limits = { max_concurrent = 50 }
```

`shadow = true` 继续统计请求和并发，并在达到额度时记录 `traffic_policy_hit`。影子判定可通过 `sluice_traffic_policy_hits_total` 按范围、类型和 shadow 标签观测。其他正式规则继续生效。每份配置最多 128 条聚合规则，规则 ID 在同一配置内唯一。Redis 模式在同一 Lua 准入中检查所有规则，取消后沿用现有异步释放流程。部署含新规则的配置前先将同一命名空间的所有节点升级到支持该配置的版本。

规则可以增加 `tokens`，分别设置输入、输出、总 Token 的分钟额度。`reserve_input` 和 `reserve_output` 是管理员按模型设置的单次尝试预估额度，均须大于零。每次上游尝试先预留，成功响应有完整输入和输出用量时按实际值结算。缺失用量、取消及失败保留预留额度。实际用量超过预估时会计入后续准入，配置预估值时应覆盖目标请求的常用上限。Token 额度在结算后保留 60 秒，尚未完成的尝试持续占用。Redis 的异常退出保留沿用 31 分钟准入租期，结算失败会记录告警。该控制使用预估和实际用量结算。

```toml
[[traffic.rules]]
id = "engineering-tokens"
team = "engineering"
tokens = { input_per_minute = 100000, output_per_minute = 20000, total_per_minute = 120000, reserve_input = 8000, reserve_output = 2000 }
```

[后续开发计划](docs/plans/2026-12-03-roadmap.md) · [七阶段计划](docs/plans/2026-12-03-gateway.md) · [New API 与 Sub2API 功能对照](docs/plans/upstream-coverage.md)

完整验收使用本地模拟上游。以下命令从仓库根目录执行；协议转换验收还使用官方 OpenAI、Anthropic 和 Google GenAI Python SDK。

```bash
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
cargo build --locked
python3 tests/gateway_e2e.py
python3 tests/account_lifecycle.py
python3 -B tests/traffic_control.py
python3 -B tests/native_protocols.py
python3 -B tests/response_context.py
python3 -B tests/protocol_conversion.py
/tmp/sluice-openai-sdk-venv/bin/python -B tests/public_protocol_conversion.py
python3 -B tests/usage_persistence.py
python3 -B tests/usage_budget.py
python3 -B tests/prepaid_wallet.py
python3 -B tests/stripe_checkout.py
python3 -B tests/stripe_refunds.py
python3 -B tests/subscriptions.py
python3 -B tests/vouchers.py
python3 -B tests/referrals.py
python3 -B tests/extensions.py
python3 -B tests/deployments.py
python3 -B tests/desktop.py
/tmp/sluice-openai-sdk-venv/bin/python -B tests/moderation.py
python3 -B tests/admin_api.py
python3 -B tests/relay_users.py
python3 -B tests/relay_admin.py
python3 -B tests/relay_settings.py
python3 tests/credential_adapters.py
python3 -m venv /tmp/sluice-openai-sdk-venv
/tmp/sluice-openai-sdk-venv/bin/python -m pip install openai==2.48.0 websockets==15.0.1 anthropic==0.125.0 google-genai==1.47.0
/tmp/sluice-openai-sdk-venv/bin/python tests/openai_client.py
/tmp/sluice-openai-sdk-venv/bin/python -B tests/vector_api.py
/tmp/sluice-openai-sdk-venv/bin/python -B tests/media_api.py
/tmp/sluice-openai-sdk-venv/bin/python -B tests/media_upload.py
python3 -B tests/video_jobs.py
/tmp/sluice-openai-sdk-venv/bin/python -B tests/realtime_ws.py
/tmp/sluice-openai-sdk-venv/bin/python -B tests/gemini_cache.py
python3 -B tests/tool_cache.py
python3 -B tests/distributed_traffic.py
python3 -B tests/backup_restore.py
/tmp/sluice-openai-sdk-venv/bin/python -B tests/egress.py
/tmp/sluice-openai-sdk-venv/bin/python -B tests/responses_ws.py
/tmp/sluice-openai-sdk-venv/bin/python -B tests/relay_realtime.py
```

运维台浏览器验收可在独立虚拟环境执行。

```bash
python3 -m venv /tmp/sluice-browser-venv
/tmp/sluice-browser-venv/bin/python -m pip install playwright==1.60.0
/tmp/sluice-browser-venv/bin/python -m playwright install chromium
/tmp/sluice-browser-venv/bin/python -B tests/admin_console.py
/tmp/sluice-browser-venv/bin/python -B tests/user_portal.py
/tmp/sluice-browser-venv/bin/python -B tests/relay_console.py
```

管理 MCP 与业务 MCP 的兼容性验收使用官方 Python SDK，业务 MCP 的双节点准入用例需要 `redis-server`。

```bash
python3.13 -m venv /tmp/sluice-mcp-sdk-venv
/tmp/sluice-mcp-sdk-venv/bin/python -m pip install mcp==1.29.0
/tmp/sluice-mcp-sdk-venv/bin/python -B tests/admin_mcp.py
/tmp/sluice-mcp-sdk-venv/bin/python -B tests/business_mcp.py
```

中转站的双节点同步和账本断库恢复验收需要 PostgreSQL 和 `redis-server`：`TEST_PG_DSN=... python3 -B tests/relay_postgres.py`。

业务 MCP 调用记录的迁移演练需要上一版本二进制（`TEST_BUSINESS_MCP_LEGACY_BINARY`），PostgreSQL 部分另需 `TEST_PG_DSN`、`psql` 和 `redis-server`：`python3 -B tests/business_mcp_migration.py`。
