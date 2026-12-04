# 音频、自动生成和 steer 的消息准入

对应路线图第 6 项，排在公开协议转换之后执行。复用 EventAdmission、本机与 Redis 限流、响应 ID 关联、资源锁、账本和关闭逻辑；整批实现后统一验收，通过后推送 main。

## Realtime 音频与自动生成

- 启用 websocket_events 时恢复已声明的 JSON 音频能力；不推断其他厂商私有二进制协议。保持每连接最多一个在途模型响应的现有规则。
- 音频进入前，由网关发送并验证 session.update 的上游确认，将自动 create_response 与 interrupt_response 关闭。嵌套 GA audio.input.turn_detection 和已有顶层格式按其实际协议处理，不能因缺字段继承厂商默认 true。确认前不转发音频。
- 保存调用方请求的 VAD 自动回复意图。收到对应 speech_stopped 与 committed 后，由网关先执行现有消息准入，成功才发送一次 response.create；拒绝不发送 create。重复、乱序、旧 ID 或手工 commit 不得触发重复回复。
- input_audio_buffer.commit 本身不等于模型生成；可能触发输入转写。音频上传、转写可能已经产生上游流量及费用，不宣称回复限流能消除这些费用。
- 明确支持的 server_vad、semantic_vad、手工提交和显式 response.create。自动打断由网关按当前响应 ID 发 cancel 并等终态，不能提前释放许可。空闲自动回复仅在实现网关有界定时器和同一准入后启用，否则明确拒绝该配置。
- session.update 必须持续改写并等待确认，不能在初次握手后重新打开厂商自动生成。认证撤销、模型撤权、账号失效、超时及共享准入不可用都在生成前终止。
- 对每帧和累计解码音频字节、未提交缓冲、整连接总量、输出量、待确认控制事件及 ID 集合设上限。Base64 校验真实字节，只有已确认的 committed/cleared 才重置对应缓冲；慢客户端使用背压和写超时。

## Responses steer

- 按公开协议支持 response.steer，父响应必须属于同一连接，继承其 lane。输入严格验证 user 消息、允许的 input 内容和当前能力/内容策略。不能用 steer 切换账号、模型、lane 或绕过资源归属。
- 发送 steer 前为后续响应获取独立 EventAdmission；父响应仍占并发。最大并发为 1 时可拒绝预留，并明确这一保守行为。第一版每个父响应只允许一个待提交 steer，避免不明合并计数。
- accepted 只是上游接管输入；以继任 response.created 为提交点。维护父 ID、lane、steering ID、accepted/pending/failed 与继任绑定，不把 accepted 当生成完成。
- 工具结果等待时保持预留；匹配同父/lane 的显式 response.create 复用已预留许可，不再计一次 RPM。不得重发已 accepted 的输入。
- 父响应可能先 completed/incomplete；不能因此丢弃继任预留或过早释放父资源保护。继任 created 正确绑定一次、终态结算一次，失败状态只在确定未生成时释放；断连、未知错误保持既有未知用量语义。
- 校验失败事件与已 accepted 的 steering ID，重复或错 ID 不可释放其他响应的许可。取消仍按实际 response ID，关闭有期限。沿用 30 分钟连接寿命并核对 31 分钟配额预留有效期，不能让待提交 steer 跨过有效期后无许可生成。

## 计量与可观测性

EventAdmission 负责消息级流量/Token 限额，不替代持久化财务账本。整连接 Audit 继续记录原始响应和累计已知音频用量，无法确认的派发保留预留。新增有限枚举的准入拒绝、自动生成、steer 状态、音频上限及关闭原因计数，不输出音频、正文、工具结果或凭据。

## 验收

新增 Rust 状态机单测及本地 WebSocket 验收源码，整批完成后统一运行：手工提交与 VAD 差异、默认自动生成封锁及确认屏障、动态 session.update、两种 VAD、重复乱序 commit、超限零 create、共享 Redis 双节点、并发取消、音频累计量及背压；steer accepted/pending/failed、父先终态、显式继任重用、错 lane/旧 ID、预留过期、撤权、资源锁、异常断连和账本未知用量。再运行现有完整接口、SDK、浏览器、PostgreSQL/SQLite、格式和严格 Clippy 回归。

## 官方依据及接入条件

- [Responses WebSocket 事件](https://developers.openai.com/api/reference/resources/responses/websocket-events)：steer 与 accepted/pending/failed、继任 created 提交点。
- [Mid-turn steering](https://developers.openai.com/api/docs/guides/steering)：同连接父响应和工具结果续接。
- [Realtime 客户端事件](https://developers.openai.com/api/reference/resources/realtime/client-events)：VAD 自动生成默认值与音频 commit 的区别。

通用实现使用本地模拟上游，不需要厂商权限。真实语音模型联调需端点、模型、普通 API 凭证及账号能力；其他厂商二进制或私有事件需相应公开契约或允许接入的资料，不自行猜测。
