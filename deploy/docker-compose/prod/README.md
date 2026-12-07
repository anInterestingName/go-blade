# go-blade + Saber Linux 生产 Docker Compose 部署指南

本目录面向首期 Linux 单机/小规模生产部署，采用**中间件（`docker-compose.infra.yml`）与业务应用（`docker-compose.app.yml`）双栈拆分**架构，镜像统一从 GHCR 拉取不可变版本标签。

> **架构约定（唯一事实来源）**
> - **方案 A**：业务微服务的数据库/Redis 账号密码、开关及 JWT/CSRF/Crypto 等运行密钥**统一由 Nacos `prod` 命名空间维护**，`.env.app` 不重复传递业务运行时凭据，彻底避免配置双写或空覆盖。
> - **网关探针边界**：`service-gateway` 的 `/healthz/ready` 仅依赖自身必需组件与基础认证鉴权（`service-auth`、`service-system`），不强绑定业务资源服务（`desk`、`resource`、`ai`、`commerce`、`vpn`）。

---

## 1. 镜像清单与仓库登录

| 角色 | 镜像地址 |
| --- | --- |
| 前端静态站点 | `ghcr.io/aninterestingname/saber:<SABER_IMAGE_TAG>` |
| 业务微服务（7 个核心 + 1 个可选 `vpn`） | `ghcr.io/aninterestingname/go-blade/service-<name>:<BLADE_IMAGE_TAG>` |
| 运维初始化镜像 | `ghcr.io/aninterestingname/go-blade/blade-migrate:<BLADE_IMAGE_TAG>`<br>`ghcr.io/aninterestingname/go-blade/nacos-publish:<BLADE_IMAGE_TAG>`<br>`ghcr.io/aninterestingname/go-blade/rpc-bootstrap:<BLADE_IMAGE_TAG>` |

如果 GHCR 包保持 **Private**（推荐），在部署服务器使用仅具备 `read:packages` 权限的 GitHub Classic PAT 登录一次即可（不要把 Token 写入 `.env.*`）：

```bash
echo "<GITHUB_READ_PACKAGES_PAT>" | docker login ghcr.io -u <github-username> --password-stdin
```

---

## 2. 准备服务器目录、PKI 证书与密钥环

```bash
sudo mkdir -p /opt/blade/secrets/{pki,ingress,commerce,vpn}
sudo chmod 700 /opt/blade/secrets
```

后端容器默认以 `root` 运行，目录与密钥文件保持 `root:root`（`700`/`600`）即可直接读取：

1. **`/opt/blade/secrets/pki/`**：私有 CA `ca.pem`、`nacos-tls.pem`/`nacos-tls-key.pem`、`hydra-rpc.pem`/`hydra-rpc-key.pem`，以及各后端接收端 `service-{system,resource,auth,desk,ai,commerce,vpn}.pem` 与对应 `-key.pem`（证书 SAN 须包含 `service-<name>`；容器只通过 Nacos HTTPS 内存读取，仅 `nacos-tls` / `hydra-rpc` / `rpc-bootstrap` 读取该目录）。
2. **`/opt/blade/secrets/ingress/`**：公网站点 TLS 证书 `ingress-cert.pem` 与私钥 `ingress-key.pem`。
3. **`/opt/blade/secrets/commerce/card-keyring.yaml`**：商城卡密密钥环文件（如启用 `--profile vpn`，另备 `/opt/blade/secrets/vpn/panel-keyring.json`）。务必离线加密备份！

---

## 3. 第一步：独立部署中间件栈

> 若 PostgreSQL 或 Redis 使用外部托管云服务，可保留 `nacos` / `nacos-tls` / `hydra` / `hydra-rpc`，并在 `.env.infra` / Nacos 中替换对应连接参数。

```bash
cd /opt/blade/go-blade/deploy/docker-compose/prod
cp .env.infra.example .env.infra
chmod 600 .env.infra
# 编辑 .env.infra 填写高强度随机密钥（可用 openssl rand -base64 32 生成）
# 注意：blade-net 默认固定使用 172.30.0.0/24（可通过 BLADE_NETWORK_SUBNET 调整，须与网关 TrustedProxyCIDRs 一致）

# 1. 启动常驻基础设施并等待 postgres / redis 就绪
docker compose --env-file .env.infra -f docker-compose.infra.yml up -d --wait postgres redis

# 2. 仅首次部署执行：初始化 PostgreSQL 角色/River Schema/Hydra 库与 Nacos 表结构
docker compose --env-file .env.infra -f docker-compose.infra.yml --profile init up --abort-on-container-exit

# 3. 启动全部中间件常驻容器（含 nacos、nacos-tls、hydra、hydra-rpc）
docker compose --env-file .env.infra -f docker-compose.infra.yml up -d --wait
```

---

## 4. 第二步：初始化业务库、生产首启种子与 Nacos / RPC

```bash
cp .env.app.example .env.app
chmod 600 .env.app
# 编辑 .env.app 填写 BLADE_IMAGE_TAG、SABER_IMAGE_TAG、BLADE_MIGRATION_DSN、NACOS_PASSWORD、BLADE_RPC_BOOTSTRAP_SEED

# 1. 拉取发版镜像
docker compose --env-file .env.app -f docker-compose.app.yml --profile ops pull

# 2. 执行全库结构迁移与 River Schema 校验（不含任何演示用户，仅写入系统参考租户/角色/菜单/字典）
docker compose --env-file .env.app -f docker-compose.app.yml --profile ops run --rm migrate

# 3. 授予运行账号 blade_runtime 对所有业务表与 River 队列的最小 DML 权限
docker compose --env-file .env.app -f docker-compose.app.yml --profile ops run --rm grant-runtime

# 4. 仅首次空库执行：通过一次性环境变量写入生产根部门与超级管理员（严禁写入 .env.app 或导入 development.sql）
BLADE_ADMIN_EMAIL="admin@your-domain.com" \
BLADE_ADMIN_PASSWORD="<12~72字节强密码>" \
docker compose --env-file .env.app -f docker-compose.app.yml --profile ops run --rm seed-prod

# 5. 自动创建 prod 命名空间并补发缺失配置模板（-preserve-existing 不覆盖线上已改配置）
docker compose --env-file .env.app -f docker-compose.app.yml --profile ops run --rm nacos-publish

# 6. 同步 Hydra 机器 OAuth2 客户端与 Nacos BLADE_RPC 全链路 TLS 凭据
docker compose --env-file .env.app -f docker-compose.app.yml --profile ops run --rm rpc-bootstrap
```

### 4.1 首次在 Nacos 控制台补齐运行配置（唯一事实来源）

通过 SSH 隧道在本地浏览器打开 `http://127.0.0.1:18880/`（命令：`ssh -L 18880:127.0.0.1:18880 user@server`），**先修改默认 `nacos` 管理员密码**，再切换到 `prod` 命名空间填写以下配置：

| DataID | 必须填写 / 核对项 |
| --- | --- |
| `blade-common-prod.yaml` | 1. `DB.DSN`：填入 `postgres://blade_runtime:<BLADE_RUNTIME_DB_PASSWORD>@postgres:5432/blade?sslmode=disable&TimeZone=UTC`<br>2. `Auth.AccessSecret`：填入 `>=32` 字节独立随机密钥（Auth 与 Gateway 共享）<br>3. `Redis`：建议设为 `Enabled: true`、`Host: redis:6379`、`Type: node`、`Pass: "<BLADE_REDIS_PASSWORD>"`<br>4. `MQ`：建议设为 `Enabled: true`、`Driver: redis`（启用跨副本审计日志入库、权限缓存失效与 SSE 实时公告） |
| `gateway-api-prod.yaml` | 1. `CORSAllowedOrigins`：改为真实公网 HTTPS 源（如 `[https://admin.example.com]`）<br>2. `TrustedProxyCIDRs`：默认 `[172.30.0.0/24]`（须与 `.env.infra` `BLADE_NETWORK_SUBNET` 一致；若有外层 CDN/SLB 请在 `ingress` Nginx 层还原 `real_ip`）<br>3. `BrowserSession.CSRFSecret`：填入 `>=32` 字节独立随机密钥<br>4. `Upstreams.VPN.Enabled`：未启 `--profile vpn` 时可设为 `false` |
| `auth-api-prod.yaml` | `Auth.ClientSecretKey`：填入 `>=32` 字节独立随机密钥 |
| `resource-api-prod.yaml` | 1. `CryptoMasterKey`：**非 dev 必填**，填入 `>=32` 字节独立随机主密钥<br>2. `OSS.SecretKey`（建议填写）：固定本地预签名密钥，避免重启后 15 分钟预览链接失效 |
| `vpn-api-prod.yaml`（仅启用 VPN 时） | 将 `PanelStore.AllowedOrigins` 替换为真实 Marzban 面板 HTTPS 源站 |

---

## 5. 第三步：启动业务应用栈

```bash
# 启动核心 7 个后端服务 + Saber 前端 + HTTPS 单域名入口（ingress）
docker compose --env-file .env.app -f docker-compose.app.yml up -d --wait

# 如需同时启用可选 VPN 模块，追加 --profile vpn：
# docker compose --env-file .env.app -f docker-compose.app.yml --profile vpn up -d --wait

# 验收健康检查
curl -fsS https://<你的域名>/healthz
curl -fsS https://<你的域名>/api/healthz/ready
```

---

## 6. 第四步：日常版本升级与回滚（不重启中间件）

升级前先在 `.env.app` 中更新 `BLADE_IMAGE_TAG` 和/或 `SABER_IMAGE_TAG`，然后执行：

```bash
# 1. 拉取新版本镜像
docker compose --env-file .env.app -f docker-compose.app.yml pull

# 2. 若新版本包含 SQL 迁移，先执行迁移并刷新运行账号权限
docker compose --env-file .env.app -f docker-compose.app.yml --profile ops run --rm migrate
docker compose --env-file .env.app -f docker-compose.app.yml --profile ops run --rm grant-runtime

# 3. 如新增了微服务间 RPC 接口策略，先执行 rpc-bootstrap 再滚动更新服务
# docker compose --env-file .env.app -f docker-compose.app.yml --profile ops run --rm rpc-bootstrap

# 4. 滚动替换应用容器
docker compose --env-file .env.app -f docker-compose.app.yml up -d --wait --remove-orphans
```

回滚时将 `.env.app` 中的 `BLADE_IMAGE_TAG` / `SABER_IMAGE_TAG` 改回上一已验证版本（或直接锁定 `@sha256:...`），重新执行 `pull` 与 `up -d --wait --remove-orphans` 即可。

---

## 7. 上线后待办事项（Phase 2 按需开通）

以下能力默认保持优雅关闭态，不影响首期上线与核心功能；待业务需要时再按顺序接入：

1. **邮件配置中心与邮箱登录/找回密码**：
   - 在服务器准备 `/opt/blade/secrets/system/mail-keyring.yaml`（`active` + 32 字节 Base64 `keys`），只读挂载至 `service-system` 并设置 `Mail.KeyringFile`；
   - 在 Nacos `auth-api-prod.yaml` 取消注释并填入 `>=32` 字节 `Email.HMACSecret`，重启 `service-system` 与 `service-auth`；
   - 在 Saber「系统管理 → 邮件设置」配置 SMTP/Resend 通道并试发通过后再开放自助注册或邮箱找回。
2. **商城在线支付与充值/直付**：
   - 在服务器准备 `/opt/blade/secrets/commerce/payment-keyring.yaml` 并只读挂载至 `service-commerce`；
   - 在 Nacos `commerce-api-prod.yaml` 开启 `PaymentKeyringFile: /app/keyring/payment-keyring.yaml` 并重启 `service-commerce`；
   - 按 [积分充值发布与验收](../../../docs/commerce-payment-recharge-rollout.md) 在后台完成回调地址、商户凭据与四段诊断后再开启总开关。
3. **商城私有数字资料下载托管**：
   - 如售卖站内私有下载资料，在 Nacos `resource-api-prod.yaml` 配置 32 字节 Base64 `CommerceDownloadKey` 后重启 `service-resource`。
