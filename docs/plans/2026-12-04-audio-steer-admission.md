# 音频、自动生成和 steer 的消息准入

对应路线图第 6 项，排在公开协议转换之后执行。复用 EventAdmission、本机与 Redis 限流、响应 ID 关联、资源锁、账本和关闭逻辑；整批实现后统一验收，通过后推送 main。

## Realtime 音频与自动生成

- 启用 websocket_events 时恢复已声明的 JSON 音频能力；不推断其他厂商私有二进制协议。保持每连接最多一个在途模型响应的现有规则。
- 音频进入前，由网关发送并验证 session.update 的上游确认，将自动 create_response 与 interrupt_response 关闭。嵌套 GA audio.input.turn_detection 和已有顶层格式按其实际协议处理，不能因缺字段继承厂商默认 true。确认前不转发音频。
- 保存调用方请求的 VAD 自动回复意图。收到对应 speech_stopped 与 committed 后，由网关先执行现有消息准入，成功才发送一次 response.create；拒绝不发送 create。重复、乱序、旧 ID 或手工 commit 不得触发重复回复。
- input_audio_buffer.commit 本身不等于模型生成。受消息准入保护的事件模式强制关闭独立输入转写并验证配置确认，客户端启用独立转写在本地拒绝，避免只提交音频就绕过生成准入消耗另一个模型。独立转写复用已有 HTTP `/v1/audio/transcriptions` 的模型准入与账本。连接计量模式保留既有兼容。音频上传或意外转写仍可能产生流量及费用，不宣称回复限流能消除这些费用。
- 明确支持的 server_vad、semantic_vad、手工提交和显式 response.create。自动打断由网关按当前响应 ID 发 cancel 并等终态，不能提前释放许可。空闲自动回复仅在实现网关有界定时器和同一准入后启用，否则明确拒绝该配置。
- session.update 必须持续改写并等待确认，不能在初次握手后重新打开厂商自动生成。认证撤销、模型撤权、账号失效、超时及共享准入不可用都在生成前终止。
- 对每帧和累计解码音频字节、未确认输入、整连接总量、输出量、待确认控制事件及 ID 集合设上限。Base64 校验真实字节。自动 VAD 的通知与客户端上传分属两个方向，不能据 committed 推断其包含了哪些已发送音频；所有 commit 均不清零输入计数，只有串行 clear 的合法、未重复 cleared 确认才清零。首版 8 MiB 为自上次明确 clear 以来的保守累计上限，连续音频达到该量需在安全边界 clear 或换连接；64 MiB 整连接累计不因 clear 清零。
- 初始化、配置确认、手动缓冲控制及 VAD stop 等待 committed 时，暂停读取客户端并使用 WebSocket/TCP 背压，确认后保序恢复。上游事件和绝对五秒确认期限继续运行，重复或旧事件不能延长期限；配置确认不能解除另一个未完成的缓冲等待。客户端排队的 cancel 可能等待确认或超时关闭，已有取消期限不延长。慢客户端继续使用写超时。

## Responses steer

- 按公开协议支持 response.steer，父响应必须属于同一连接，继承其 lane。输入严格验证 user 消息、允许的 input 内容和当前能力/内容策略。不能用 steer 切换账号、模型、lane 或绕过资源归属。
- 发送 steer 前为后续响应获取独立 EventAdmission；父响应仍占并发。最大并发为 1 时可拒绝预留，并明确这一保守行为。第一版每个父响应只允许一个待提交 steer，避免不明合并计数。
- accepted 只是上游接管输入；以继任 response.created 为提交点。维护父 ID、lane、steering ID、accepted/pending/failed 与继任绑定，不把 accepted 当生成完成。
- 工具结果等待时保持预留；匹配同父/lane 的显式 response.create 复用已预留许可，不再计一次 RPM。不得重发已 accepted 的输入。
- 父响应可能先 completed/incomplete；不能因此丢弃继任预留或过早释放父资源保护。继任 created 正确绑定一次、终态结算一次，失败状态只在确定未生成时释放；断连、未知错误保持既有未知用量语义。
- 校验失败事件与已 accepted 的 steering ID，重复或错 ID 不可释放其他响应的许可。取消仍按实际 response ID，关闭有期限。沿用 30 分钟连接寿命并核对 31 分钟配额预留有效期，不能让待提交 steer 跨过有效期后无许可生成。

## 计量与可观测性

EventAdmission 负责消息级流量/Token 限额，不替代持久化财务账本。整连接 Audit 继续记录原始响应和累计已知音频用量，无法确认的派发保留预留。存在无法计量的额外 ASR 等活动时，保留已知回复 Token，但总销售费用/上游成本按未知处理，不用回复用量冒充完整财务用量；受控事件模式若在禁用确认后仍收到转写活动则安全关闭。新增有限枚举的准入拒绝、自动生成、steer 状态、音频上限及关闭原因计数，不输出音频、正文、工具结果或凭据。

## 验收

新增 Rust 状态机单测及本地 WebSocket 验收源码，整批完成后统一运行：手工提交与 VAD 差异、默认自动生成封锁及确认屏障、动态 session.update、两种 VAD、重复乱序 commit、超限零 create、共享 Redis 双节点、并发取消、音频累计量及背压；steer accepted/pending/failed、父先终态、显式继任重用、错 lane/旧 ID、预留过期、撤权、资源锁、异常断连和账本未知用量。再运行现有完整接口、SDK、浏览器、PostgreSQL/SQLite、格式和严格 Clippy 回归。

## 官方依据及接入条件

- [Responses WebSocket 事件](https://developers.openai.com/api/reference/resources/responses/websocket-events)：steer 与 accepted/pending/failed、继任 created 提交点。
- [Mid-turn steering](https://developers.openai.com/api/docs/guides/steering)：同连接父响应和工具结果续接。
- [Realtime 客户端事件](https://developers.openai.com/api/reference/resources/realtime/client-events)：VAD 自动生成默认值与音频 commit 的区别。

通用实现使用本地模拟上游，不需要厂商权限。真实语音模型联调需端点、模型、普通 API 凭证及账号能力；其他厂商二进制或私有事件需相应公开契约或允许接入的资料，不自行猜测。

## 交付及验收记录

本批已完成规格和质量静态复核，随后统一通过 233 项 Rust 单测、构建、格式和严格 Clippy；51 组本地验收共 580 项用例及官方 SDK 脚本，无跳过。新增专项 90 项含 Redis 双节点、独立 PostgreSQL schema 下的跨节点父资源保护及租约失效，另有 PostgreSQL 账本和共享资源 15 项兼容回归。

第一次验收发现字符串所有权编译错误以及两个测试夹具问题，均已修正后重验：原生 ASR 更新样例沿用入口允许的可选语言配置，模拟 Responses DELETE 返回合法删除对象。未放宽生产协议校验。受控模式不支持私有二进制音频或独立 ASR；配置确认、缓冲控制和 VAD 提交等待均有绝对五秒期限。8 MiB 保守输入上限需明确 clear 确认才能归零，连接总量仍受独立 64 MiB 上限保护。父响应结束不释放尚待 steer 继任使用的资源保护；未知用量及未确认派发保留预留，不按零费用处理。
