# 内网 RPC 的 TLS 与 OAuth2 部署

调用方按逻辑服务名解析 Nacos 实例，使用共享 CA 校验服务端证书。证书 DNS SAN 使用 `service-<逻辑名>`，例如 `service-vpn`。Nacos 实例 IP 可以变化，证书身份沿用逻辑名。Hydra 签发端点和 JWKS 从应用网络使用 HTTPS。接收方先校验机器 JWT，再按不可变客户端 ID、目标受众、方法 scope 和请求租户授权。 [服务权限清单](../deploy/rpc/policies.json) · [Hydra 客户端契约](https://github.com/ory/hydra/blob/v2.2.0/client/client.go)

## 部署顺序

1. 备份 Auth 和 Hydra 数据库、发布配置与配套镜像。对业务 PostgreSQL 应用迁移 `000009`。它为 `blade_auth_client` 增加 `JSONB NOT NULL DEFAULT '{}'::jsonb` 的 `token_policy` 列及 JSON 对象检查。存量记录仍沿用 Hydra 注册当前的生效值或继承规则。已确认的策略随现有目录修订提交。失败操作保留原请求与操作键，继续用该键重试。回退旧 Auth 时保留兼容列。 [PostgreSQL 迁移](../deploy/sql/postgresql/migrations/000009_oauth2_client_token_policy.up.sql)
2. 为每个接收方准备单独私钥和证书。设定 `BLADE_RPC_PKI_DIR`，目录包含 `ca.pem`、各服务的 `service-<逻辑名>.pem` 和 `service-<逻辑名>-key.pem`，以及 DNS SAN 为 `hydra-rpc` 的 `hydra-rpc.pem`、`hydra-rpc-key.pem`。Gateway 只挂载 CA。CA 私钥保留在签发侧。
3. 设定 `BLADE_RPC_HYDRA_DB_PASSWORD_FILE` 和 `BLADE_RPC_HYDRA_ENV_FILE`。后者注入 Hydra 的 `DSN`、`SECRETS_SYSTEM`。Compose 的 Hydra 库主机为 `hydra-db`，数据库与用户均为 `hydra`。Auth 另从部署环境取得 `AUTH_CLIENT_SECRET_KEY`。RPC 签发者为 `https://hydra-rpc/`，末尾斜杠参与精确匹配。Admin API 位于独立网络。
4. 在受控部署网络先启动 TLS 层。用平台管理员在现有「客户端管理」创建调用方客户端，按照权限清单合并各调用方的受众及 scope，并登记获准租户。机器客户端仅配置访问令牌秒数，内部调用使用短有效期。把返回的客户端 ID 写入 `BLADE_RPC_CLIENT_DIR/clients.json`（JSON 对象，键为 `gateway`、`auth`、`desk`、`ai`、`commerce`、`vpn` 中已启用的调用方），一次性密钥按 `<逻辑名>.secret` 保存。System、Resource 仅接收入站调用。跨租户授权使用平台管理员路径并校验目标租户状态。 [客户端策略工单](../.scratch/nacos-oauth2-rpc/issues/04-oauth2-client-policy.md)
5. 加上 OAuth2 覆盖清单并协调重建同一调用链的发送与接收服务。默认 Nacos 使用 `public` 与 `DEFAULT_GROUP`。自定义环境先创建 Namespace，并通过 `BLADE_NACOS_BOOTSTRAP` 指向包含 Namespace ID 和 Group 的共享引导。Nacos 发布工具保留已经存在的不同内容，已有环境通过受控配置发布流程合并和回读。 [Nacos 管理 API](https://www.nacos.io/en/docs/v3.2/manual/admin/admin-api/)

```bash
docker compose -p blade-rpc \
  -f deploy/docker-compose/minimal.yml \
  -f deploy/docker-compose/rpc-tls.override.yml up --build -d --wait

docker compose -p blade-rpc \
  -f deploy/docker-compose/minimal.yml \
  -f deploy/docker-compose/rpc-tls.override.yml \
  -f deploy/docker-compose/rpc-oauth.override.yml up -d --wait
```

可选履约使用 `--profile fulfillment`。为同一环境发布 [履约配置目录](../deploy/nacos/compose/fulfillment) 中的四个 DataID，再挂载 Commerce 卡密密钥和 VPN 面板密钥。示例以 PKI 目录的同级 `commerce/card-keyring.yaml` 与 `vpn/panel-keyring.json` 为挂载来源。面板源站及其允许列表由部署环境维护。先检查消费者依赖的 System 设置，再启用 Commerce 新销售。 [履约发布与回退](commerce-fulfillment-contract.md)

## 通过 Nacos 加载与同步 RPC 策略/凭据

服务在启动期通过 `pkg/serviceboot.ConfigureRPC` -> `pkg/config.LoadRPCSecurity` 经 Nacos 3.x HTTP Client API **静态读取** RPC 配置并在内存中初始化 TLS、机器身份与授权策略（`pkg/rpc/` **不启用运行时 `Policies` 热重载监听**，避免策略切换期出现节点脑裂或常驻监听复杂度）。Nacos 的登录身份沿用服务启动引导。远程 Nacos 连接使用 HTTPS，本机回环开发环境支持 HTTP。

在业务配置所在命名空间发布下列 JSON 配置，分组可使用 `BLADE_RPC`。

| DataID | 内容 |
| --- | --- |
| `blade-rpc-security.json` | `CA` 为 PEM 字符串，`Issuer` 为以斜杠结尾的 HTTPS 签发方，`Policies` 为方法权限数组（由 `.proto` 契约确定性编译），`Clients` 为服务名到 OAuth2 客户端 ID 的映射。 |
| `<服务名>-rpc-credential.json` | gRPC 接收方配置 PEM `Certificate` 和 `PrivateKey`，调用方配置 `ClientSecret`。Gateway 只配置 `ClientSecret`，System 和 Resource 只配置证书和私钥。 |

### `policies.json` 编译规则与 `sync-rpc-policies` 标准同步流程

- **契约编译与优先级**：`deploy/rpc/policies.json` 由 `api/proto/<domain>/v1/*.proto` 注解确定性编译。对 `gateway_exposed: true` 的服务，先按确定性顺序生成 `rpc.identity` / `rpc.scope` 偏离服务默认值的**精确例外规则**（例如 `/commerce.v1.CommercePaymentService/NotifyPayment` 与 `/system.v1.SystemService/GetTenant`），再生成服务级通配规则 `/<pkg>.<Service>/*`（调用方仅限 `gateway`）；非网关内部调用方（`rpc.callers`）严格仅生成逐方法精确白名单，不生成通配符。
- **本地编译与 CI 门禁**：
  ```powershell
  go run ./scripts/sync-rpc-policies.go -write
  go run ./scripts/sync-rpc-policies.go -check
  ```
- **Nacos CAS 安全同步（`-publish-nacos`）**：变更线上或联调环境策略时，先演练再发布：
  ```powershell
  go run ./scripts/sync-rpc-policies.go -publish-nacos -f deploy/nacos/bootstrap-dev.yaml -group BLADE_RPC -dry-run
  go run ./scripts/sync-rpc-policies.go -publish-nacos -f deploy/nacos/bootstrap-dev.yaml -group BLADE_RPC
  ```
  工具通过 Nacos v3 Admin API（`v3/admin/cs/config`）携带 `casMd5` 乐观锁执行原子更新并轮询回读校验（5s 超时）；流式 JSON 替换**仅更新 `Policies` 数组**，逐字节保留原有的 `CA`、`Issuer` 与 `Clients`（`-dry-run` 模式严格脱敏全部密钥与证书）。由于服务端采用启动期静态加载，发布完成后必须根据工具输出的受影响 `Targets` 与 `Callers` 清单**按依赖顺序滚动重启**相关进程使其加载最新 `Policies`。 [策略编译与同步源码](../scripts/sync-rpc-policies.go) · [ADR-0005](adr/0005-proto-contract-driven-gateway-and-rpc-policy.md)

共享配置可授予服务运行账号读取权限。服务专属 DataID 的读取权限授予对应服务，发布身份单独管理。全部 DataID 发布并回读后，在 `blade-common.yaml` 加入 `RPCSecurityGroup: BLADE_RPC`，按后端依赖顺序更新并重启同一环境的服务。启动会校验读到的证书和身份，任一必要配置缺失时退出。部署回退时先恢复原有的文件挂载和环境变量，再撤回共享配置中的 `RPCSecurityGroup`。

## 机器身份与用户委托

| 调用方 | 目标及用途 | 身份要求 |
| --- | --- | --- |
| Gateway | Auth 登录、验证码、续期和客户端管理 | 登录协议入口允许机器身份，目录管理要求用户委托 |
| Gateway | System、Desk、Resource、AI、Commerce、VPN | 受控用户委托，接收方继续复核业务动作和数据范围 |
| Auth、Desk、AI、Commerce | System 用户、租户和部门月报 | 受控用户委托，方法按调用方授权 |
| Commerce、VPN | System 业务授权、引用人名与运行时设置 | 业务授权和引用人名要求用户委托，受管设置按命名空间和定义接受相应身份 |
| Commerce | System 商城用户名册 | 机器后台同步或受控用户查询，用户查询继续应用数据范围 |
| VPN | System 履约买家身份投影 | 机器身份，仅核验指定租户中启用的买家 |
| Commerce | Resource 商城附件、VPN 履约 | 附件操作要求用户委托，履约只接受机器身份 |

Hydra 在 `client_id` 和 `sub` 中绑定注册客户端 ID。在机器客户端有受众和租户授权时，Auth 为其生成 `blade.rpc.machine` 与精确 `blade.rpc.tenant:<租户>` scope。调用方每次请求一个受众、一个动作和一个租户，并按该组合缓存，过期前重新申请。接收方只为受控方法和调用方解析用户 Metadata。机器身份没有用户动作授权。接收端独立验证用户权限的业务路径继续生效。

## 证书更新、撤权和恢复

- 服务启动时读取并核验证书链和 SAN。同 CA 更新叶证书后重建接收方。轮换 CA 时先给所有客户端和服务端部署包含新旧 CA 的信任包，再逐个切换叶证书，最后移除旧 CA。复核 Nacos 注册与就绪摘流。
- `Unavailable` 优先检查 Hydra HTTPS、证书、依赖就绪和 Nacos 实例。 `Unauthenticated` 检查令牌签发者、受众、有效期和公钥。
- **出站策略缺失（HTTP `503` + `blade_log_error`）**：当网关或调用方出站拦截器（`machineSecurity.outgoing`）在本地静态策略表或凭据中未找到目标方法授权时，返回 `codes.Unimplemented`（`rpc.IsOutboundPolicyError`，不触发重试与熔断），并由 `pkg/gateway` 与 `pkg/response.ResultResponse` 对外统一映射为 **HTTP `503`**（服务暂不可用，不伪装成 `403` 用户无权限）同时写入 `blade_log_error` 与脱敏 `Errorw` 日志（排查 `deploy/rpc/policies.json`、执行 `sync-rpc-policies -publish-nacos` 并滚动重启调用方/目标方，检查 `<service>-rpc-credential.json`）。
- **入站拒绝（`PermissionDenied`）**：检查部署客户端 ID、`blade-rpc-security.json` 方法 scope、租户、委托身份以及服务端 `NewContractAuthInterceptor` 契约注册状态（`unregistered_method` 为 Fail-Closed 拦截）。标准 gRPC Health `Check`、`Watch` 只需要 TLS，HTTP 就绪继续使用本地探针。
- 紧急撤权时从受影响接收方的 `clients.json` 移除调用方并重建接收方。更新 Auth 目录的授权会约束后续签发，尚有效的 JWT 可到期前通过离线验签。轮换 Hydra JWKS 时先提供新公钥，旧令牌过期后再移除旧公钥。
- 可回退到发布前保存的成对镜像和配置。同一条调用链按相容顺序撤流、恢复接收方及调用方、重新校验业务。VPN 履约反向切换时恢复旧 Commerce/VPN 镜像、旧发现名和相应凭据。订单、积分账本、履约 ID 和数据库迁移保留，用原 ID 核对有未知结果的任务。
