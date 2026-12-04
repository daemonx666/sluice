# 本地登录、多因素和权限细化

对应路线图第 8 项，缓存扩展验收后执行。以现有 `(team_id, member_id)` 为唯一成员身份，复用成员会话、Key 归属、撤销、经理和 OIDC，不增加平行用户体系。整批实现后统一测试和迁移演练，通过后推送 main。

## 登录与绑定

- 提取 provider-neutral 的成员会话查询和签发。没有 OIDC 配置时本地登录也能使用成员门户；已部署 OIDC 会话和 assurance 策略保持兼容。
- 保留现有团队/成员/邀请管理。Operator 或本团队经理发一次邀请，成员设置本地凭据；已绑定成员不能通过重新邀请被接管。增加登录方式要求已登录且近期重新认证，不按邮箱自动合并身份。
- 不提供默认管理员密码。沿用 Operator 配置建立团队和经理，再通过邀请开户。凭据变更、角色变更和恢复均审计，日志不含密码、TOTP、恢复码、会话原文或公钥认证挑战响应。
- 密码采用成熟 Argon2id 实现、随机盐和版本化 PHC 参数；限制输入长度、并发哈希任务和内存成本，未知账号执行等价成本校验并使用统一错误。账号与可信来源 IP 两级防爆破，本机/共享模式复用现有 Redis 基础，不信任客户端转发头。

## TOTP、Passkey 和恢复

- TOTP 使用标准 30 秒时间步和有限相邻窗口；原子保存最后成功时间步，跨节点不能重复消费。秘密用 AEAD 加密，保存 nonce/key_id，主密钥从显式环境配置读取并支持轮换，不以哈希代替可验证秘密。
- Passkey 采用成熟 WebAuthn 库，严格校验 RPID、origin、挑战、用途、签名和用户验证。挑战共享存储、单次消费、短 TTL 和容量有界。凭据 ID 在同一 RP 内跨团队、跨成员唯一，不能把同一凭据重复绑定到另一个身份。认证结果中的计数器及备份状态按库返回值在同一事务内校验、持久化，不能假设库会替应用保存；同步凭据 signCount=0 不一概当攻击。
- MFA 注册阶段发受限短会话，不获得正常门户权限。密码加 TOTP 或经过 UV 的 Passkey 满足本地 MFA；策略和实际认证方式保存在会话中，读取时校验当前策略。
- 密码/因素新增删除、恢复码重置、以成员会话授权的权限提升要求近期重认证。OIDC 的近期性核验 auth_time/max_age，不能只靠旧会话里的 AMR。
- 恢复码随机、仅显示一次、哈希存储、事务内单次消费。全部因素丢失使用 Operator 在线下核验后的单次恢复令牌，完成恢复时撤销旧会话及旧因素/恢复码，不依赖尚未配置的邮件服务。

## 会话、CSRF 与管理范围

- 会话继续存摘要和到期时间，补 provider、认证时间/方式和策略版本；所有请求检查当前团队/成员撤销。敏感操作后按规则轮换或撤销会话。本地认证的策略摘要与历史 OIDC assurance 使用独立域，不能让旧版 OIDC 校验器因本地会话没有 assurance 而接收其为已验证会话；新版本仍识别原有 OIDC 会话。
- Cookie 使用 HttpOnly、Secure 和适当 SameSite；生产要求 HTTPS，回环开发模式显式限定。所有 Cookie 写接口包括预登录、邀请和因素注册执行 Origin/CSRF 校验，不能把 OIDC redirect_uri 当本地登录唯一 origin 来源。
- 管理 Key 继续兼容 viewer/operator 和既有 deployment、finance、identity、extensions、configuration 范围。细分身份动作时缺省兼容旧全量 Operator，空范围保持只读；未知范围拒绝，团队经理不能获得全局管理能力。
- 静态 Operator Key 是独立服务凭据，没有可验证的成员 auth_time。其专用管理 API 继续按管理角色、细化 scope 和审计授权，不强加无关成员 Cookie；这种授权不表示人的近期 MFA。成员会话授权的敏感动作仍执行近期认证，不能借此服务凭据边界绕过会话校验。

## 数据和迁移

新版本迁移扩展现有登录会话，并为本地凭据、TOTP/Passkey、短期挑战、恢复码和恢复令牌使用独立有界存储。每项持有团队成员复合外键；唯一约束、复合索引和事务保证绑定与单次消费。应用层验证长度、状态、版本和跨字段不变量，并在读取后验证持久数据。

不新增任何 CHECK，不复制或静默删除历史 CHECK，不改已交付迁移。SQLite 与 PostgreSQL 各自新增版本，沿用现有串行迁移和共享数据库权威；同步更新迁移导出表顺序及 schema inventory。优先增加可空兼容字段，旧会话解释规则明确，避免要求旧二进制认识新的本地会话。升级前准备一致性备份；旧二进制不能直接打开更高 SQLite 版本，回退需使用升级前备份，或继续用新版本关闭新认证入口。保留升级数据供重新升级，不自动降级、删除表或用户数据。PostgreSQL 混合版本节点能否读写以真实结构校验为准，未经验证不承诺滚动升级零停机。

PostgreSQL 已有库需要明确的增量迁移，不能只靠从最新 SQLite 导出初始化结构：沿用 schema 迁移锁，在同一事务执行新版本并核验最终结构。导出导入继续覆盖全部身份表，外键父表先于子表；SQLite 与 PostgreSQL 的写入校验、唯一绑定和原子消费保持一致。

迁移 SQL 在整批完成后对独立测试库按真实 runner 执行：历史库升级、双节点并发启动、旧 OIDC 会话、团队隔离、唯一绑定、因素/恢复码竞争、主密钥轮换、损坏持久数据和失败重试。未经真实 SQLite/PostgreSQL 迁移演练不得标记交付。

## 实施与统一验收

先后实现 provider-neutral 会话、密码/邀请、TOTP、Passkey、恢复和细化范围，前端安全注册入口使用现有门户。每次编辑最多三个文件；写完全部实现、单测和验收源码后再测试。

覆盖完整登录生命周期、跨团队/跨节点撤销、MFA 降级和重放、并发挑战/恢复消费、CSRF/Origin、未知账号防枚举、限流、会话固定与近期认证、经理/Operator/历史 Key 兼容。浏览器用虚拟认证器验证 Passkey 的真实注册登录与失败路径。规格、质量审查及完整 Rust/接口/浏览器/SDK/数据库回归通过后更新文档并推送 main，继续操作入口批次。

## 依据及部署条件

- [OWASP 密码存储](https://cheatsheetseries.owasp.org/cheatsheets/Password_Storage_Cheat_Sheet.html)
- [RFC 6238](https://www.rfc-editor.org/rfc/rfc6238)
- [WebAuthn Level 3](https://www.w3.org/TR/webauthn-3/)

通用开发不需要厂商授权。上线需 HTTPS origin/RPID、可信代理配置、持久存储及共享加密主密钥；只有实际启用邮件或外部 IdP 才需要对应接入信息。

## 实施说明

- 存储：SQLite 用量库第 20 版新增 `identity_oidc_reauth`、`identity_local_credentials`、`identity_local_session_state`、`identity_local_totp`、`identity_local_passkeys`、`identity_local_challenges`、`identity_local_recovery_codes`、`identity_local_recovery_tokens`，以及会话 `(digest, team_id, member_id)` 唯一索引供复合外键引用。PostgreSQL 以 `sluice_local_auth_schema` 标记在初始化锁内增量建表；导入顺序把新表放在登录会话之后、签发 Key 之前。全部无 CHECK。
- 会话：本地会话写入独立的 assurance 摘要，旧版本和未启用本地登录的新版本按 OIDC 规则精确比对 assurance，都不会接受本地会话。每次读取复核凭据版本、策略版本和实际认证因素仍然存在。
- 挑战：保存凭据与策略版本，任何安全变更都会使未完成的挑战失效。每个成员只保留最新 8 个；全局达到 10000 个时淘汰最旧的挑战，洪泛只能延迟登录，不能使登录整体不可用。
- 防枚举：未知账号与错误密码执行同等 Argon2id 成本并返回相同响应。Passkey 起始对未知成员或没有 Passkey 的成员返回同形诱饵选项，按主密钥确定性派生 1–3 个凭据 ID（多数为 1 个）且各节点一致，不写库；真实与诱饵响应都不带 transports，完成时与其他失效挑战一样失败。邀请码和恢复令牌先做存在性查询，再执行 Argon2。
- 主密钥轮换：验证成功时若密文不是活动密钥加密，则在消费时间步的同一事务内替换为活动密钥密文。密钥缺失或密文损坏返回 503 并保留挑战。
- 限流：同一成员同一地址每分钟默认 10 次、同一成员全部地址合计为其 10 倍、同一地址默认 30 次，可配置；本机进程内计数并按秒摊销清理，配置 Redis 时跨节点共享。哈希工作池最多排队 2 秒，仍满则返回 503，不当作凭据错误。
- OIDC 共存：开发环境 OIDC 回调只能用 IP 回环、WebAuthn 只能用 localhost，因此 OIDC 起始和 OIDC 会话写操作同时接受已配置的本地 `origin`。近期认证只记录显式 `reauthenticate` 回调中签名的 `auth_time`。
- 管理范围：`identity` 继续涵盖全部身份写操作，细分为团队、成员、Key、邀请、角色和恢复六个范围，未知范围在配置校验时拒绝。
- 挑战消费：Passkey 注册和登录在通过 Origin 检查后，无论签名、UV 或 origin 校验成败都删除挑战，客户端须重新开始。密码后的 TOTP 和恢复码允许在 10 分钟内重输，受账号和地址限流约束；验证码时间步和恢复码本身仍只能成功使用一次。
- 经理操作：创建、撤销本团队成员和签发邀请属于经理既有权限，不视为权限提升，继续沿用 MFA 会话加 Origin 校验，不额外要求近期认证，以保持现有 OIDC 经理流程兼容。角色提升仍只能由 Operator Key 执行。
- 升级提示：原来授予 `identity` 的管理 Key 升级后也能签发本地恢复令牌。只需管理团队结构的 Key 应改为细分范围。
- 配置校验：预览、应用和启动时，若进程能读取密钥环变量，会校验 JSON、密钥长度、密钥 ID 和活动密钥。
- OIDC 再认证只接受 OIDC 会话；本地会话通过重新本地登录获得近期认证。Passkey 注册在事务内复核会话的认证因素仍然存在。

## 验收记录

2026-12-04 统一验收通过：格式、构建、270 项 Rust 单测、严格 Clippy，55 组本地验收共 621 项用例及官方 SDK 脚本，无跳过。本批新增 `tests/local_authentication.py`（17 项）、`tests/local_auth_browser.py`（3 项，Chrome 虚拟认证器）和 `tests/local_auth_migration.py`（3 项，前一版本二进制、PostgreSQL 与 Redis），并把 `usage_persistence.py` 的库版本断言更新为 20。实测前一版本可在升级后的 PostgreSQL 结构上启动但拒绝本地会话；旧版本不能打开第 20 版 SQLite。
