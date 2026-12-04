# Nacos 多环境配置发布（Profile 三层分层体系）

本目录按 SpringBlade 风格统一管理各环境的薄引导文件与 Profile 后缀远端配置模板。

## 1. 薄引导文件与命名空间约定

| 引导文件 | Profile | 默认 NamespaceID | 适用场景 |
| :--- | :--- | :--- | :--- |
| [bootstrap-dev.yaml](bootstrap-dev.yaml) | `dev` | `dev-go` | 本机开发工作站（连接 `127.0.0.1:18848`） |
| [bootstrap-compose.yaml](bootstrap-compose.yaml) | `dev` | `dev` | Docker Compose 单次 `up`（连接 `nacos:8848`） |
| [bootstrap-compose-prod.yaml](bootstrap-compose-prod.yaml) | `prod` | `prod` | Docker Compose `prod` 全链路 TLS 回归（`https://nacos-tls:8848`） |
| [bootstrap-prod.yaml](bootstrap-prod.yaml) | `prod` | `prod` | Kubernetes 生产集群（`https://blade-nacos.go-blade.svc.cluster.local:8848`） |

环境等级推导规则（Fail-Closed）：

- 优先级：`APP_ENV` 环境变量 > 引导文件 `Profile` 字段 > 缺省 `prod`；仅接受 `dev` / `test` / `prod`，非法值直接拒绝启动。
- 命名空间绑定：引导文件显式设置 `ClientConfig.NamespaceID` 时优先采用（如本机 `dev-go`），未设置时默认绑定同名 `Profile`（`dev` / `test` / `prod`）。
- 三层 DataID 合并顺序（后加载项覆盖先加载项）：
  1. 可选全局基础：`blade-common.yaml`（缺失安全跳过）；
  2. 必填环境公共：`blade-common-{profile}.yaml`（如 `blade-common-dev.yaml`）；
  3. 必填服务专属：`{service}-api-{profile}.yaml`（如 `system-api-dev.yaml`）。

## 2. 目录结构

- `dev/`：本机 `dev-go` 模板（`blade-common-dev.yaml` 及 8 份 `{service}-api-dev.yaml`），默认启用 `RPCSecurityGroup: BLADE_RPC` 与 `BrowserSession`。
- `compose/`：Docker Compose `minimal.yml` 专用 `dev` 模板（含 8 个服务免宿主机证书挂载的单轨配置）。
- `prod/`：生产环境模板（`blade-common-prod.yaml` 及 8 份 `{service}-api-prod.yaml`），`BrowserSession.Development: false`（要求注入 `>=32` 字节 `BLADE_CSRF_SECRET`）。

## 3. 发布命令与安全凭据注入

所有服务必须通过运行环境变量注入 `NACOS_USERNAME`、`NACOS_PASSWORD`、`BLADE_DB_DSN`（网关外）、`JWT_ACCESS_SECRET`（Auth 与 Gateway 共享）及 `BLADE_CSRF_SECRET`（启用浏览器会话的 Gateway）。内网 RPC 机器客户端与凭据统一通过 `rpc-bootstrap` 同步至 Hydra 与 Nacos `BLADE_RPC` 分组，仓库模板严禁保存静态服务密钥。

```powershell
# 发布本机 dev-go 配置（文件名后缀必须与引导文件 Profile 一致，防止跨环境误发）
go run ./scripts/publish-nacos.go -f deploy/nacos/bootstrap-dev.yaml -source deploy/nacos/dev/blade-common-dev.yaml
go run ./scripts/publish-nacos.go -f deploy/nacos/bootstrap-dev.yaml -source deploy/nacos/dev/system-api-dev.yaml
# 只读核验远端配置是否一致
go run ./scripts/publish-nacos.go -f deploy/nacos/bootstrap-dev.yaml -source deploy/nacos/dev/system-api-dev.yaml -check
```

配置发布完成后，注入 `NACOS_USERNAME`、`NACOS_PASSWORD` 以及至少 32 字节的确定性派生根密钥 `BLADE_RPC_BOOTSTRAP_SEED`，执行一次性幂等初始化工具同步 Hydra 机器客户端与 `BLADE_RPC` 分组（`-hydra-admin` / `-issuer` 亦可分别通过环境变量 `BLADE_RPC_HYDRA_ADMIN_URL` 与 `BLADE_RPC_ISSUER` 注入，且 `-issuer` 必须与 Hydra 实际的 `URLS_SELF_ISSUER` 完全一致，例如使用 `docker-compose.hydra.yaml` 启动时为 `http://localhost:4444/`；非 `dev` 环境另须通过 `-pki-dir` 或 `BLADE_RPC_PKI_DIR` 提供 PKI 证书目录、`-issuer` 必须使用 `https://`，访问独立 CA 的 HTTPS Hydra Admin 时可附加 `-hydra-ca` / `BLADE_RPC_HYDRA_CA_FILE`）：

```powershell
$env:NACOS_USERNAME = "<nacos-username>"
$env:NACOS_PASSWORD = "<nacos-password>"
$env:BLADE_RPC_BOOTSTRAP_SEED = "<32+字节独立随机根密钥>"
go run ./scripts/rpc-bootstrap.go `
  -f deploy/nacos/bootstrap-dev.yaml `
  -policies deploy/rpc/policies.json `
  -hydra-admin http://127.0.0.1:4445 `
  -issuer http://127.0.0.1:4444/ `
  -tenants 000000
```

完整单轨部署与 `prod` 全链路 TLS 切换指引见 [内网 RPC OAuth2 与 TLS 运维指南](../../docs/rpc-oauth2.md)。
