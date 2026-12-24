# Nacos 多环境配置发布（`base/ + overlays/` 零密钥体系）

本目录按 SpringBlade 风格统一管理各环境的薄引导文件与零密钥 `base/ + overlays/` 配置模板（合成后按 Profile 三层分层发布至 Nacos `DEFAULT_GROUP`）。

## 1. 薄引导文件与命名空间约定

| 引导文件 | Profile | 默认 NamespaceID | 适用场景 |
| :--- | :--- | :--- | :--- |
| [bootstrap-dev.yaml](bootstrap-dev.yaml) | `dev` | `dev-go` | 本机开发工作站（连接 `127.0.0.1:18848`） |
| [bootstrap-compose.yaml](bootstrap-compose.yaml) | `dev` | `dev` | Docker Compose `minimal.yml`（连接 `nacos:8848`） |
| [bootstrap-compose-prod.yaml](bootstrap-compose-prod.yaml) | `prod` | `prod` | Docker Compose 生产 `prod` 全链路 TLS（`https://nacos-tls:8848`） |
| [bootstrap-prod.yaml](bootstrap-prod.yaml) | `prod` | `prod` | Kubernetes 生产集群（`https://blade-nacos.go-blade.svc.cluster.local:8848`） |

环境等级推导规则（Fail-Closed）：

- 优先级：`APP_ENV` 环境变量 > 引导文件 `Profile` 字段 > 缺省 `prod`；仅接受 `dev` / `test` / `prod`，非法值直接拒绝启动。
- 命名空间绑定：引导文件显式设置 `ClientConfig.NamespaceID` 时优先采用（如本机 `dev-go`），未设置时默认绑定同名 `Profile`（`dev` / `test` / `prod`）。
- 三层 DataID 合并顺序（后加载项覆盖先加载项，第 1 层现已正式启用）：
  1. 全局基础：`blade-common.yaml`（来自 `base/blade-common.yaml`，统一声明 `RPCSecurityGroup: BLADE_RPC`、`Auth` 令牌参数与 `DB.Driver: postgres`）；
  2. 环境公共：`blade-common-{profile}.yaml`（来自 `overlays/<env>/blade-common.yaml`）；
  3. 服务专属：`{service}-api-{profile}.yaml`（由 `base/{service}-api.yaml` 与可选 `overlays/<env>/{service}-api.yaml` 深度合并生成）。

## 2. 目录结构与 `env → profile` 合成规则

共维护 **21 份零密钥薄模板**（加 4 份 `bootstrap-*.yaml` 引导文件共 25 份 YAML）：

```text
deploy/nacos/
├── bootstrap-dev.yaml           # Profile: dev, NamespaceID: dev-go
├── bootstrap-compose.yaml       # Profile: dev, NamespaceID: dev
├── bootstrap-compose-prod.yaml  # Profile: prod, NamespaceID: prod
├── bootstrap-prod.yaml          # Profile: prod, NamespaceID: prod
├── init-postgresql.sh
├── postgresql-dev.properties
├── README.md
├── base/                        # 全环境共享基线（9 份）
│   ├── blade-common.yaml        # 第 1 层全局基础配置
│   ├── ai-api.yaml
│   ├── auth-api.yaml
│   ├── commerce-api.yaml        # 统一 CardKeyringFile: /app/keyring/card-keyring.yaml
│   ├── desk-api.yaml
│   ├── gateway-api.yaml
│   ├── resource-api.yaml
│   ├── system-api.yaml
│   └── vpn-api.yaml             # 统一 PanelStore.KeyFile: /app/secrets/panel-keyring.json
└── overlays/                    # 仅存放环境差异补丁（无差异服务不建文件）
    ├── dev/                     # 6 份：blade-common / gateway / auth / resource / commerce / vpn
    ├── compose/                 # 3 份：blade-common / gateway / resource
    └── prod/                    # 3 份：blade-common / gateway / auth
```

> `ai`、`desk`、`system` 在三环境均零差异（0 overlay）；`compose` 下有 6 个服务零差异；`prod` 下有 6 个服务零差异。

| `-env` 参数 | 必须匹配的 `Profile` | 说明 |
| :--- | :--- | :--- |
| `dev` | `dev` | 本机开发工作站（配 `bootstrap-dev.yaml`） |
| `compose` | `dev` | Docker Compose `minimal.yml`（配 `bootstrap-compose.yaml`） |
| `prod` | `prod` | 生产 Compose TLS 与 K8s（配 `bootstrap-compose-prod.yaml` / `bootstrap-prod.yaml`） |

合成发布时若 `-env` 推导出的 `Profile` 与引导文件 `EffectiveProfile()` 不一致，`publish-nacos` 将 Fail-Closed 拒绝执行。

## 3. 全环境统一零密钥规则与环境变量覆写白名单

- **Nacos `DEFAULT_GROUP` 零密钥红线**：无论本地 `dev`、Minimal Compose、单机生产 Compose 还是 K8s，Nacos `DEFAULT_GROUP` **严禁存放任何密码、含密 DSN、签名密钥、加密主密钥或内联测试密钥**（由 `scripts/internal/publishnacos` 发布前扫描与 `scripts/internal/checkarch` 全仓门禁双重拦截，均复用 `pkg/config.FindForbiddenNacosSecretKeys`）。
- **统一注入平面**：业务密钥一律通过 `.env` / K8s Secret 环境变量与受保护只读 Keyring 文件卷注入（`commerce` `card-keyring.yaml`、`vpn` `panel-keyring.json`、`system` 邮件、`desk` Webhook）；本地 Minimal Compose 的合成测试密钥已迁至 `deploy/docker-compose/dev-secrets/` 并在容器内挂载至与生产一致的只读路径。
- **内网 RPC 安全通道**：机器 OAuth2 客户端凭据与非 `dev` 全链路 TLS 证书私钥仍由 `rpc-bootstrap` 统一同步至 Hydra 与 Nacos `BLADE_RPC` 分组，仓库模板严禁保存静态服务密钥。

严格模式与本地模式环境变量覆写边界：

| 运行模式 | 生效入口 | 生效环境变量与约束 |
| :--- | :--- | :--- |
| **Nacos 严格模式**（默认 / `strictServiceName != ""`） | `applySecretEnvForTarget`（仅当目标结构体含对应字段路径时自动建节，且**严格跳过空串与纯空白值**，兼容 Compose `${VAR:-}`）+ `applyLoggingEnvOverridesTarget` + `applyGatewayPublicEndpointEnvOverrides` | ① 11 个密钥变量：`BLADE_DB_DSN`、`REDIS_PASS`、`JWT_ACCESS_SECRET`、`AUTH_CLIENT_SECRET_KEY`、`BLADE_HYDRA_ADMIN_URL`（含废弃低优回退 `HYDRA_ADMIN_URL`）、`BLADE_CSRF_SECRET`、`EMAIL_HMAC_SECRET`、`SMTP_USERNAME`、`SMTP_PASSWORD`、`REPORT_USERNAME`、`REPORT_PASSWORD`（另 `BLADE_CRYPTO_MASTER_KEY` 由 `resource` `ResolveCryptoMasterKey()` 读取）<br>② 日志覆写：`LOG_LEVEL`、`LOG_FORMAT`<br>③ 网关端点覆写：`BLADE_GATEWAY_EXPOSE_METRICS`、`BLADE_GATEWAY_EXPOSE_OPENAPI`、`BLADE_GATEWAY_EXPOSE_PING` |
| **本地离线模式**（`-config-mode local`） | `ApplyEnvOverrides` | 仅供离线单测与本地调试使用，支持全部 30+ 个开发调试覆写变量（`SERVICE_HOST`/`PORT`、`RPC_LISTEN_ON`、`REDIS_*`、`MQ_*`、`KAFKA_BROKERS`、`UPSTREAM_*_TARGET`、`OTEL_EXPORTER_OTLP_ENDPOINT` 等） |

## 4. 发布命令

`publish-nacos.go` 支持 `base + overlay` 合成批量发布（推荐），同时保留单文件 `-source` 模式兼容：

```powershell
# 批量合并发布全部 10 份 DataID（严格按 blade-common.yaml -> blade-common-{profile}.yaml -> 各服务顺序）
go run ./scripts/publish-nacos.go -f deploy/nacos/bootstrap-dev.yaml -dir deploy/nacos -env dev

# 单服务定向发布
go run ./scripts/publish-nacos.go -f deploy/nacos/bootstrap-dev.yaml -dir deploy/nacos -env dev -service system

# 只读一致性核验（不写入远端）
go run ./scripts/publish-nacos.go -f deploy/nacos/bootstrap-dev.yaml -dir deploy/nacos -env dev -check

# 仅补发远端缺失配置，保留线上已修改的 DataID
go run ./scripts/publish-nacos.go -f deploy/nacos/bootstrap-dev.yaml -dir deploy/nacos -env dev -preserve-existing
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

## 5. 存量环境平滑升级步骤

从旧平行模板或历史明文 Nacos 配置升级至零密钥 `base/ + overlays/` 架构时，按以下顺序操作：

1. **补齐运行环境变量**：在目标 `.env` / `/opt/staratlas/env/app.env`（或 K8s Secret）中补齐 `JWT_ACCESS_SECRET`、`BLADE_CSRF_SECRET`、`AUTH_CLIENT_SECRET_KEY`、`BLADE_CRYPTO_MASTER_KEY`（及按需启用的 `REDIS_PASS`、`EMAIL_HMAC_SECRET` 等）——**必须与当前线上 Nacos 中的值完全一致**，避免既有令牌失效或已加密 OSS 凭据无法解密。
2. **预检校验**：执行 `bash ./preflight.sh --role app`（生产 Compose）确认必填项与长度校验通过。
3. **滚动重启应用**：启动期环境变量优先级高于 Nacos，确认全部服务健康就绪且业务无异常。
4. **清理历史明文字段**：在确认新环境变量已稳定生效后，人工清理线上 Nacos `DEFAULT_GROUP` 中历史遗留的密码、含密 DSN 与密钥字段。
5. **补齐第 1 层 `blade-common.yaml`**：执行 `publish-nacos -dir deploy/nacos -env <dev|compose|prod> -preserve-existing` 补发缺失的 `blade-common.yaml`（不覆盖线上既有非敏感定制项）。

回滚说明：运行时三层合并契约、DataID 命名与 `bootstrap-*.yaml` 均未变化，切换回旧镜像与清单即可无缝回滚。

完整单轨部署与 `prod` 全链路 TLS 切换指引见 [内网 RPC OAuth2 与 TLS 运维指南](../../docs/rpc-oauth2.md)。
