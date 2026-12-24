# 内网 RPC 单通道安全配置、分级 TLS 与 OAuth2 部署

本文说明 `go-blade` 东西向内网 RPC 的**单通道 Nacos `BLADE_RPC` 装配**、前置一次性 **`rpc-bootstrap` 幂等初始化**、**`dev` 免证书私有内网模式**与 **`prod`/`test` 全链路 TLS 严格模式**。

## 1. 核心架构与安全边界

- **单一配置通道（Nacos `BLADE_RPC`）**：所有 Nacos 启动模式环境（`dev` / `test` / `prod`）统一由 `serviceboot.ConfigureRPC` → `config.LoadRPCSecurity` → `rpc.ConfigureNacosSecurity` 在启动期经 Nacos 3.x HTTP Client API 内存读取 `blade-rpc-security.json` 与 `<service>-rpc-credential.json`（不写本地快照，不做运行时 `Policies` 热重载）。旧的 `BLADE_RPC_*` 环境变量与宿主机证书/密钥文件双轨加载以及 `blade-service-credential` 静态共享密钥已彻底移除。
- **分级 TLS（Fail-Closed）**：
  - `dev` Profile（引导文件 `Profile: dev` 或 `APP_ENV=dev`）：**默认开启真实 Ory Hydra 机器 OAuth2 JWT 鉴权与 `policies.json` 策略校验**，仅对本机回环（`127.0.0.1`、`localhost`、`::1`）及 RFC1918/ULA 私有内网豁免 gRPC TLS（明文 `h2c`）和 Hydra/Nacos 的 `https://` 限制；对公网地址或链路本地地址始终 Fail-Closed 拒绝明文。
  - `test`、`prod` 及未显式指定 `dev` 的默认态：强制全链路 gRPC TLS（共享私有 CA 校验 `service-<逻辑名>` DNS SAN）、`https://<host>/` 签发者（末尾斜杠精确匹配）与远程 Nacos HTTPS 拉取。任一证书、私钥或 CA 缺失时启动直接退出。
- **前置一次性 `rpc-bootstrap` 幂等初始化**：在 `postgres`、`hydra`、`nacos` 就绪后、8 个业务微服务启动前执行 `scripts/rpc-bootstrap.go`（容器镜像 `SERVICE_NAME=rpc-bootstrap`）。工具读取 [policies.json](../deploy/rpc/policies.json) 自动归并全部调用方的 `audiences` 与 `scope`（`blade.rpc.machine` + 动作 scope + `blade.rpc.tenant:<tenant_id>`），分配固定基础设施客户端 ID（`blade-rpc-<service>`）并幂等同步至 Hydra Admin API（`/admin/clients`、`/admin/clients/{id}/lifespans`）与 Nacos `BLADE_RPC` 分组，完成后回读并调用 `rpc.ValidateNacosSecurity` 全量自检。
- **业务客户端目录隔离**：`rpc-bootstrap` 仅同步 Hydra Admin API 与 Nacos `BLADE_RPC`，**不写入 `blade_auth_client` 业务表**，避免在 Saber「客户端管理」页面被误删误改导致内部通信中断。

## 2. Docker Compose 单次 `up` 部署

### 2.1 默认 `dev` 模式（免本地 PKI 证书，单轨全开）

[minimal.yml](../deploy/docker-compose/minimal.yml) 已内置 `postgres`、`hydra-db`、`hydra-migrate`、`hydra`、`nacos`（开启鉴权）、`nacos-publish` 与 `rpc-bootstrap`。全部 8 个微服务（`system`、`resource`、`auth`、`desk`、`ai`、`commerce`、`vpn`、`gateway`）在 `postgres-seed`、`nacos-publish`、`rpc-bootstrap` 完成后**单次启动就绪**，无需任何二次重启或宿主机证书挂载：

```bash
docker compose -p blade-minimal -f deploy/docker-compose/minimal.yml up --build -d --wait
```

### 2.2 `prod` 全链路 TLS 回归验证模式

追加 [rpc-tls.override.yml](../deploy/docker-compose/rpc-tls.override.yml) 即可按 `Profile: prod` 启动完整 HTTPS Nacos（`nacos-tls`）、HTTPS Hydra（`hydra-rpc`）与全链路 gRPC TLS 回归环境。外部 PKI 目录仅挂载给 `rpc-bootstrap`（一次性发布至 Nacos `BLADE_RPC`）及 TLS 前端（`hydra-rpc`、`nacos-tls`），8 个业务容器仍仅通过 HTTPS 从 Nacos `BLADE_RPC` 内存加载证书、私钥与机器凭据：

1. 准备 `${BLADE_RPC_PKI_DIR}`，包含 `ca.pem`、`hydra-rpc.pem`/`hydra-rpc-key.pem`、`nacos-tls.pem`/`nacos-tls-key.pem` 及 7 个接收端（`ai`、`auth`、`commerce`、`desk`、`resource`、`system`、`vpn`）的 `service-<svc>.pem`/`service-<svc>-key.pem`。纯调用端 `gateway` 无需服务端证书私钥。
2. 准备商城卡密密钥目录 `${BLADE_COMMERCE_KEYRING_DIR}/card-keyring.yaml`、VPN 面板密钥目录 `${BLADE_VPN_KEYRING_DIR}/panel-keyring.json` 及至少 32 字节的独立随机 `BLADE_CSRF_SECRET`。
3. 单次启动：

```bash
BLADE_RPC_PKI_DIR=/path/to/pki \
BLADE_COMMERCE_KEYRING_DIR=/path/to/commerce \
BLADE_VPN_KEYRING_DIR=/path/to/vpn \
BLADE_CSRF_SECRET="<32+字节独立随机密钥>" \
docker compose -p blade-prod-tls \
  -f deploy/docker-compose/minimal.yml \
  -f deploy/docker-compose/rpc-tls.override.yml up --build -d --wait
```

## 3. Kubernetes 生产部署流程

1. 准备命名空间 `go-blade` 及运维 Secret：`blade-migration`、`blade-nacos-auth`（`NACOS_USERNAME`/`NACOS_PASSWORD`）、`blade-hydra-runtime`、`blade-rpc-bootstrap-secret`（`BLADE_RPC_BOOTSTRAP_SEED` >= 32 字节）、`blade-rpc-pki`、各服务 `service-<name>-runtime`（网关需含 `BLADE_CSRF_SECRET`）及商城/VPN 密钥环 Secret。
2. 通过 `publish-nacos -dir deploy/nacos -env prod` 将 [base/](../deploy/nacos/base) 与 [overlays/prod/](../deploy/nacos/overlays/prod) 合成发布至生产 Nacos `prod` 命名空间（产出零密钥 `blade-common.yaml`、`blade-common-prod.yaml` 与 8 份 `<service>-api-prod.yaml`）。
3. 执行 [deploy/k8s/apply.ps1](../deploy/k8s/apply.ps1)：依次完成数据库迁移 Job → `blade-bootstrap` ConfigMap（`Profile: prod`）→ `hydra` / `hydra-rpc` → 一次性 `blade-rpc-bootstrap` Job（[04-hydra-and-rpc-bootstrap.yaml](../deploy/k8s/04-hydra-and-rpc-bootstrap.yaml)）→ 业务 Deployment 滚动就绪 → 可选单域名 HTTPS Ingress（[05-ingress.yaml](../deploy/k8s/05-ingress.yaml)）。

## 4. Nacos `BLADE_RPC` 数据契约与 `rpc-bootstrap` / `sync-rpc-policies`

| DataID | 内容 |
| --- | --- |
| `blade-rpc-security.json` | `CA`（`prod`/`test` 必为私有 CA PEM，`dev` 免证书时为空）、`Issuer`（以 `/` 结尾，非 `dev` 必为 `https://`）、`Policies`（由 `.proto` 编译的策略数组）、`Clients`（仅调用方服务到 `blade-rpc-<service>` 的映射）。 |
| `<服务名>-rpc-credential.json` | 调用方含 `ClientSecret`；`prod`/`test` 接收方含 `Certificate` 与 `PrivateKey`。纯调用方（`gateway`）无证书私钥；纯接收方（如 `resource`）无 `ClientSecret`（`dev` 免证书时为空对象 `{}`）。 |

- **重复执行幂等与密钥保护**：重复运行 `rpc-bootstrap` 时，若 Hydra 客户端已存在且 Nacos 已保存有效 `ClientSecret`，工具仅增量同步变更的 `audience`/`scope`/有效期，**不轮换既有密钥**，不中断正在运行的副本。仅当显式传入 `-rotate-secrets` 配合新根密钥时才轮换客户端密钥。全部输出与错误严格脱敏，不打印 `ClientSecret`、`PrivateKey` 或派生根密钥。
- **契约策略编译与只改 `Policies` 的 CAS 同步**：
  ```powershell
  go run ./scripts/sync-rpc-policies.go -write
  go run ./scripts/sync-rpc-policies.go -check
  go run ./scripts/sync-rpc-policies.go -publish-nacos -f deploy/nacos/bootstrap-dev.yaml -group BLADE_RPC -dry-run
  go run ./scripts/sync-rpc-policies.go -publish-nacos -f deploy/nacos/bootstrap-dev.yaml -group BLADE_RPC
  ```
  策略变更后按工具输出的受影响 `Targets` 与 `Callers` 清单滚动重启相关服务。若新增了跨服务调用方/受众/动作 scope，应先执行 `rpc-bootstrap` 同步 Hydra 客户端授权再滚动重启。 [策略同步源码](../scripts/sync-rpc-policies.go) · [初始化工具源码](../scripts/rpc-bootstrap.go) · [ADR-0005](adr/0005-proto-contract-driven-gateway-and-rpc-policy.md)

## 5. 机器身份与用户委托矩阵

| 调用方 | 目标及用途 | 身份要求 |
| --- | --- | --- |
| Gateway | Auth 登录、浏览器会话、验证码、续期和客户端管理 | 登录协议入口允许机器身份，目录管理要求用户委托 |
| Gateway | System、Desk、Resource、AI、Commerce、VPN | 受控用户委托，接收方继续复核业务动作和数据范围 |
| Auth、Desk、AI、Commerce、VPN | System 用户、租户、部门月报、业务授权、引用人名与运行时设置 | 业务授权和引用人名要求用户委托；运行时设置与商城名册按定义接受机器身份或用户委托 |
| System、Commerce、Desk、VPN | AI 提示词渲染 | 受控用户委托 |
| Commerce | Resource 商城附件、VPN 履约 | 附件操作要求用户委托，履约接口严格仅接受机器身份（拒绝携带用户 Metadata） |

## 6. 故障排查、轮换与回退

- **`Unavailable`**：排查 Nacos 服务发现实例、Hydra 可达性（`prod` 下核对 `https://hydra-rpc/` 与 CA 信任）及接收端 `/healthz/ready`。
- **`Unauthenticated`**：核对 `Issuer` 末尾斜杠、受众 `service-<target>`、机器 JWT 有效期及 Hydra JWKS。
- **出站策略缺失（HTTP `503` + `blade_log_error`）**：本地静态 `Policies` 缺失目标方法授权时返回 `codes.Unimplemented`（`rpc.IsOutboundPolicyError`，不触发重试与熔断），网关统一映射为 HTTP `503`。执行 `sync-rpc-policies` 与 `rpc-bootstrap` 后滚动重启相关服务。
- **入站拒绝（`PermissionDenied`）**：检查 `blade-rpc-security.json` 的 `Clients`、`Policies`（方法 scope、租户、委托身份）与服务端 `NewContractAuthInterceptor` 契约注册状态。
- **证书与密钥轮换**：轮换 CA 时先发布新旧双 CA 信任包并滚动重启，再轮换各叶证书，最后撤除旧 CA；轮换机器客户端密钥时更新 `BLADE_RPC_BOOTSTRAP_SEED` 并携带 `-rotate-secrets` 执行 `rpc-bootstrap`，随后按调用链滚动重启。
- **回退**：保留切换前 Nacos 配置快照与成对镜像；如需回退，按依赖链撤流并恢复成对镜像及旧 Nacos 配置集即可，PostgreSQL 业务表与迁移记录保持不变。
