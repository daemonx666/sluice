# 一键容器部署

为团队自托管提供一条命令的部署方式，复用现有配置、SQLite/PostgreSQL 账本、Redis 协调和安全规则，不新增运行时或配置格式。

## 范围

- 多阶段 `Dockerfile`：用锁定依赖构建发布版二进制，运行镜像只含 CA 证书和 OpenSSL 运行库，默认以非 root 用户运行；工作目录即数据目录，默认写在当前目录的 SQLite 文件也落在其中。配置和密钥在运行时挂载，不进入镜像。
- `deploy/compose.yaml`（SQLite）与 `deploy/compose.bundled.yaml`（叠加 PostgreSQL 和 Redis）。网关以部署用户的 uid/gid 运行，配置目录和数据目录都在状态目录中且可写，运维台的配置应用、回滚与备份可用。内置数据库与网关共享持有容器的网络命名空间，只监听回环地址，PostgreSQL 回环连接使用 scram 口令；保持“非本机 PostgreSQL 必须 TLS”的既有规则，不为部署放宽校验。
- `scripts/deploy.sh`：`init`、`up`、`down`、`status`、`logs`。首次运行原子生成私有 `.env` 和随机 Key，要求填写上游信息后才启动（退出码 2）；按模式从模板生成配置；已有文件不覆盖、模式不混用、`down` 保留数据；不打印密钥值；逐行读取并校验 `.env`（拒绝重复键、引号、`$`、反斜杠），不执行其中内容；网关只接收由 `.env` 生成、去掉数据库初始化口令的 `gateway.env`；以 `/readyz` 判断就绪并及时发现崩溃循环；拒绝以 root 运行。
- 端口默认只绑定本机；对外暴露需要 HTTPS 反向代理。

## 不在本批

- Kubernetes/Helm、systemd 单元和各平台安装包。桌面平台打包不在本仓库实施。
- 镜像发布到镜像仓库、签名和 SBOM。
- 自动配置 HTTPS 证书和反向代理。
- 内置 PostgreSQL 的备份调度，以及容器内一键把已有 SQLite 数据迁入 PostgreSQL。
- Rootless Docker 的 uid 映射场景未验证。

## 验收

`tests/container_deploy.py` 使用真实 Docker 构建镜像，完整启动 `sqlite` 与 `bundled` 两种模式，并验证 `external` 模式的拒绝路径：初始化权限与提示、Key 不覆盖、手改配置不被覆盖、运维台应用配置写回、健康与就绪、调用方与管理接口、以部署用户而非 root 运行、只读根文件系统、能力丢弃、网关环境中无数据库口令、端口只绑定本机、镜像与历史中无密钥、脚本输出不含密钥、重启后数据保留、模式切换被拒；`bundled` 模式核对 PostgreSQL 账本与身份数据、只监听回环、回环 TCP 需要口令、Redis 需要口令、持有容器只发布绑定本机的网关端口、Redis 以非 root 运行且口令不在进程参数中、PostgreSQL 单独重启并恢复健康后网关在后续请求中重连；`external` 模式核对缺少地址或带引号时不启动、明文 Redis 警告、明文连接非本机 PostgreSQL 被拒。测试只清理自己创建的 Compose 项目与数据卷。

## 验收记录

2026-12-05 验收通过：`tests/container_deploy.py` 3 项在真实 Docker 28.3 与 Compose 2.38 上通过，全量 59 组本地验收共 677 项用例及官方 SDK 脚本无跳过。首次镜像构建需要在镜像内编译发布版，网络较慢时接近一小时；首轮验收曾因 Docker 镜像源下载中断和构建超时失败，预拉基础镜像并复用构建缓存后重跑通过。
