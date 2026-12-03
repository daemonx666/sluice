# Sluice

Sluice 是面向团队自托管的 Rust AI 网关。客户端使用稳定的模型别名，运维人员可以调整别名背后的上游、模型和已授权账号。

## 本地启动

在安装了稳定版 Rust 的机器上，从仓库根目录执行以下命令。示例配置指向占位地址，可直接用于健康检查。

```bash
SLUICE_CONFIG=sluice.example.toml SLUICE_PRIMARY_KEY=local-demo cargo run --locked
```

在另一个终端检查服务是否启动。

```bash
curl --fail --include http://127.0.0.1:8787/healthz
```

当前实现包含配置校验和健康检查。模型转发、调用方鉴权和运行时账号切换的交付顺序见[首版开发计划](docs/plans/2026-12-03-gateway.md)。
