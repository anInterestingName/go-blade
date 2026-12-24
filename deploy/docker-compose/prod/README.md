# go-blade + Saber Linux 生产 Docker Compose 部署指南

本目录面向首期 Linux 单机/小规模生产部署，采用**中间件（`docker-compose.infra.yml`）与业务应用（`docker-compose.app.yml`）双栈拆分**架构，镜像统一从 GHCR 拉取不可变版本标签。

> **架构约定（唯一事实来源）**
> - **全环境统一零密钥 Nacos + `app.env` 最小暴露注入**：Nacos `prod`（`DEFAULT_GROUP`）仅存放非敏感运行配置与拓扑开关，严禁存放任何密码、含密 DSN、签名密钥或加密主密钥；全部生产业务运行时密钥统一由 `/opt/staratlas/env/app.env`（`chmod 600`）托管，并按最小暴露原则经 `docker-compose.app.yml` 分服务注入（如 `service-gateway` 不接收 `BLADE_DB_DSN`，`service-ai`/`commerce`/`vpn`/`desk`/`system`/`resource` 不接收 `JWT_ACCESS_SECRET` 与 `BLADE_CSRF_SECRET`）。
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

## 2. 准备服务器标准部署目录（`/opt/staratlas`）、PKI 证书与密钥环

为兼顾首期单机 Compose 快速上线与后续多实例 / 集群平滑扩容，生产宿主机统一采用如下无状态发布与职责隔离目录结构（可通过环境变量 `STARATLAS_ROOT` 自定义，默认 `/opt/staratlas`）：

```text
/opt/staratlas/
├── releases/
│   ├── <tag>/              # 每次发版的部署清单快照（只读留档，便于快速切换版本）
│   └── current -> <tag>    # 当前生效版本软链接（releases/current/deploy/docker-compose/prod）
├── env/
│   ├── infra.env           # 基础设施栈凭据（权限 600）
│   └── app.env             # 应用栈发布配置、生产业务运行时密钥与一次性 ops 参数（权限 600）
├── secrets/                # 按节点职责隔离的凭据目录（权限 700）
│   ├── ingress/            # 公网边缘入口 TLS 证书（仅边缘 ingress 节点需要）
│   ├── pki/                # 内网 RPC PKI CA 与签名证书
│   ├── commerce/           # 商城卡密 / 支付密钥环（仅 commerce 节点挂载）
│   └── vpn/                # VPN 面板密钥环（仅启用 vpn 节点挂载）
└── shared/                 # 跨版本持久化与备份目录
    ├── data/               # 本地持久化数据卷（多实例阶段切换为托管 DB/Redis 与 S3）
    └── backups/            # 数据库与 Nacos 配置定期备份
```

初始化命令（仅首次部署执行）：

```bash
sudo mkdir -p /opt/staratlas/{releases,env,shared/{data,backups}} \
  /opt/staratlas/secrets/{ingress,pki,commerce,vpn}
sudo chmod 700 /opt/staratlas/env /opt/staratlas/secrets /opt/staratlas/secrets/*

# 首次放置发布清单快照（示例 tag 为 v1.0.0）并建立 current 软链接
# sudo git clone --depth 1 --branch <tag> <repo-url> /opt/staratlas/releases/<tag>
sudo ln -sfn /opt/staratlas/releases/<tag> /opt/staratlas/releases/current
```

后端容器默认以 `root` 运行，目录与密钥文件保持 `root:root`（`700`/`600`）即可直接读取：

1. **`/opt/staratlas/secrets/pki/`**：私有 CA `ca.pem`、`nacos-tls.pem`/`nacos-tls-key.pem`、`hydra-rpc.pem`/`hydra-rpc-key.pem`，以及各后端接收端 `service-{system,resource,auth,desk,ai,commerce,vpn}.pem` 与对应 `-key.pem`（证书 SAN 须包含 `service-<name>`；容器只通过 Nacos HTTPS 内存读取，仅 `nacos-tls` / `hydra-rpc` / `rpc-bootstrap` 读取该目录）。
2. **`/opt/staratlas/secrets/ingress/`**：公网站点 TLS 证书 `ingress-cert.pem` 与私钥 `ingress-key.pem`。
3. **`/opt/staratlas/secrets/commerce/card-keyring.yaml`**：商城卡密密钥环文件（如启用 `--profile vpn`，另备 `/opt/staratlas/secrets/vpn/panel-keyring.json`）。务必离线加密备份！

> **集群与多实例平滑演进说明**：
> - `releases/<tag>` + `current` 软链接与 `/opt/staratlas/env`、`/opt/staratlas/secrets` 完全解耦，版本回滚仅需切换 `current` 并 `up -d`。
> - 后续扩至多节点 / Kubernetes / Swarm 集群时：`secrets/` 已按角色拆分为 `ingress` / `pki` / `commerce` / `vpn`，可只向对应角色节点或 Secret 卷最小化分发；无状态业务实例（`service-*`）可直接多副本水平扩展，仅需在 Nacos `resource-api-prod.yaml` 将 `OSS` 切换为外置 S3/MinIO、并将 PostgreSQL/Redis 指向托管高可用集群。

---

## 3. 上线前一键预检（`preflight.sh`）

在执行中间件启动或应用发布前，强烈建议运行内置只读预检脚本校验宿主机依赖、目录权限、`infra.env` / `app.env` 关键参数、零密钥边界与必填业务密钥长度、PKI 证书链与 SAN、密钥环以及 Compose 渲染合法性：

```bash
cd /opt/staratlas/releases/current/deploy/docker-compose/prod

# 全量校验（若同时启用 VPN，追加 --with-vpn）
bash ./preflight.sh --root /opt/staratlas --role all

# 也可按节点职责单独预检（infra / app / edge）：
# bash ./preflight.sh --role infra --infra-env /opt/staratlas/env/infra.env
# bash ./preflight.sh --role app --app-env /opt/staratlas/env/app.env --check-nacos
```

---

## 4. 第一步：独立部署中间件栈

> 若 PostgreSQL 或 Redis 使用外部托管云服务，可保留 `nacos` / `nacos-tls` / `hydra` / `hydra-rpc`，并在 `infra.env` / Nacos 中替换对应连接参数。

```bash
cd /opt/staratlas/releases/current/deploy/docker-compose/prod
cp .env.infra.example /opt/staratlas/env/infra.env
chmod 600 /opt/staratlas/env/infra.env
# 编辑 /opt/staratlas/env/infra.env 填写高强度随机密钥（推荐 DB 密码用 openssl rand -hex 24 生成以避免 URL 特殊字符）
# 首期数据库采用单用户模式（默认 BLADE_DB_USER=postgres + 统一 BLADE_DB_PASSWORD），
# 自动创建 blade / hydra / blade_nacos 三个逻辑库与 4 个 River Schema，并自动拼接 Hydra DSN；后续规模扩大可按需拆分最小权限角色。
# 注意：blade-net 默认固定使用 172.30.0.0/24（可通过 BLADE_NETWORK_SUBNET 调整，须与网关 TrustedProxyCIDRs 一致）

# 建议先预检基础设施配置
bash ./preflight.sh --role infra

# 1. 启动常驻基础设施并等待 postgres / redis 就绪
docker compose --env-file /opt/staratlas/env/infra.env -f docker-compose.infra.yml up -d --wait postgres redis

# 2. 仅首次部署执行：初始化 PostgreSQL 逻辑库（blade / hydra / blade_nacos）/ River Schema 与 Nacos 表结构
docker compose --env-file /opt/staratlas/env/infra.env -f docker-compose.infra.yml --profile init up --abort-on-container-exit

# 3. 启动全部中间件常驻容器（含 nacos、nacos-tls、hydra、hydra-rpc）
docker compose --env-file /opt/staratlas/env/infra.env -f docker-compose.infra.yml up -d --wait
```

---

## 5. 第二步：初始化业务库、生产首启种子与 Nacos / RPC

```bash
cd /opt/staratlas/releases/current/deploy/docker-compose/prod
cp .env.app.example /opt/staratlas/env/app.env
chmod 600 /opt/staratlas/env/app.env
# 编辑 /opt/staratlas/env/app.env 填写：
# - 镜像标签：BLADE_IMAGE_TAG、SABER_IMAGE_TAG
# - 运维与数据库：BLADE_DB_PASSWORD（与 infra.env 一致）、NACOS_PASSWORD、BLADE_RPC_BOOTSTRAP_SEED
# - 必填业务密钥（均须 >=32 字节独立随机值，建议 openssl rand -base64 32）：
#   JWT_ACCESS_SECRET、BLADE_CSRF_SECRET、AUTH_CLIENT_SECRET_KEY、BLADE_CRYPTO_MASTER_KEY
# - 按需可选密钥：REDIS_PASS（开启 Redis 时须与 infra.env 一致）、EMAIL_HMAC_SECRET（Phase 2）、SMTP_*、REPORT_*

# 先预检应用栈、业务密钥强度、PKI 证书与 Nacos 连通性
bash ./preflight.sh --role app

# 1. 拉取发版镜像
docker compose --env-file /opt/staratlas/env/app.env -f docker-compose.app.yml --profile ops pull

# 2. 执行全库结构迁移与 River Schema 校验（不含任何演示用户，仅写入系统参考租户/角色/菜单/字典）
docker compose --env-file /opt/staratlas/env/app.env -f docker-compose.app.yml --profile ops run --rm migrate

# 3. 仅首次空库执行：通过一次性环境变量写入生产根部门与超级管理员（严禁写入 app.env 或导入 development.sql）
BLADE_ADMIN_EMAIL="admin@your-domain.com" \
BLADE_ADMIN_PASSWORD="<12~72字节强密码>" \
docker compose --env-file /opt/staratlas/env/app.env -f docker-compose.app.yml --profile ops run --rm seed-prod

# 4. 自动创建 prod 命名空间，将 deploy/nacos 的 base + overlays/prod 合成后补发至 Nacos（-dir /configs -env prod -preserve-existing，不覆盖线上已改非敏感配置）
docker compose --env-file /opt/staratlas/env/app.env -f docker-compose.app.yml --profile ops run --rm nacos-publish

# 5. 同步 Hydra 机器 OAuth2 客户端与 Nacos BLADE_RPC 全链路 TLS 凭据
docker compose --env-file /opt/staratlas/env/app.env -f docker-compose.app.yml --profile ops run --rm rpc-bootstrap
```

### 5.1 Nacos 控制台安全加固与非敏感运行配置核对

全部生产业务密钥均已在 `/opt/staratlas/env/app.env` 一次配齐并经 `preflight.sh` 校验，**无需在 Nacos 控制台手填任何密码或密钥**。通过 SSH 隧道在本地浏览器打开 `http://127.0.0.1:18880/`（命令：`ssh -L 18880:127.0.0.1:18880 user@server`），**先修改默认 `nacos` 管理员密码**，再按需在 `prod` 命名空间调整以下非敏感运行配置：

| DataID | 按需调整的非敏感项 |
| --- | --- |
| `blade-common-prod.yaml` | `Redis.Enabled`（默认 `false`；开启时建议设为 `true`、`Host: redis:6379`、`Type: node`，密码统一由 `app.env` 的 `REDIS_PASS` 注入）与 `MQ.Enabled`（开启跨副本审计日志入库、权限缓存失效与 SSE 实时公告时设为 `true`、`Driver: redis`） |
| `gateway-api-prod.yaml` | 1. `CORSAllowedOrigins`：改为真实公网 HTTPS 源（如 `[https://admin.example.com]`，禁止通配符或尾部斜杠）<br>2. `TrustedProxyCIDRs`：默认 `[172.30.0.0/24]`（须与 `infra.env` `BLADE_NETWORK_SUBNET` 一致；若有外层 CDN/SLB 请在 `ingress` Nginx 层还原 `real_ip`）<br>3. `PublicEndpoints`：保持 `ExposeMetrics`/`ExposeOpenAPI`/`ExposePing` 均为 `false`（生产指标仅通过内网 `:9091/metrics` 采集）<br>4. `Upstreams.VPN.Enabled`：未启 `--profile vpn` 时可设为 `false` |
| `vpn-api-prod.yaml`（仅启用 VPN 时） | `PanelStore.AllowedOrigins` 为可选项（内置 SSRF 与防 DNS 重绑定校验，留空默认允许公网 HTTPS 面板；仅需收紧出站白名单或接入内网面板时配置） |

---

## 6. 第三步：启动业务应用栈

```bash
cd /opt/staratlas/releases/current/deploy/docker-compose/prod

# 启动核心 7 个后端服务 + Saber 前端 + HTTPS 单域名入口（ingress）
docker compose --env-file /opt/staratlas/env/app.env -f docker-compose.app.yml up -d --wait

# 如需同时启用可选 VPN 模块，追加 --profile vpn：
# docker compose --env-file /opt/staratlas/env/app.env -f docker-compose.app.yml --profile vpn up -d --wait

# 1. 公网入口存活检查（仅返回纯文本 ok）
curl -fsS https://<你的域名>/healthz

# 2. 容器内网探活与 Prometheus 监控端口 (:9091) 核验
docker compose --env-file /opt/staratlas/env/app.env -f docker-compose.app.yml exec -T service-gateway \
  wget -qO- http://127.0.0.1:8080/healthz/ready
docker compose --env-file /opt/staratlas/env/app.env -f docker-compose.app.yml exec -T service-gateway \
  wget -qO- http://127.0.0.1:9091/metrics | grep -E '^(blade_http_requests_total|go_goroutines)' | head -n 10

# 3. 公网安全负向验收（非 /api/blade-* 基础设施端点必须均返回 HTTP 404）
for p in /api/metrics /api/openapi.yaml /api/healthz/ready /api/healthz/live /api/ping; do
  code=$(curl -s -o /dev/null -w "%{http_code}" "https://<你的域名>${p}")
  echo "${p} -> ${code}"
  test "$code" = "404"
done
```

---

## 7. 第四步：日常版本升级与回滚（不重启中间件）

升级前切换 `/opt/staratlas/releases/current` 指向新版本目录（如保持原清单仅换镜像标签，可直接修改 `/opt/staratlas/env/app.env` 中的 `BLADE_IMAGE_TAG` / `SABER_IMAGE_TAG`），然后执行：

```bash
cd /opt/staratlas/releases/current/deploy/docker-compose/prod
bash ./preflight.sh --role app

# 1. 拉取新版本镜像
docker compose --env-file /opt/staratlas/env/app.env -f docker-compose.app.yml pull

# 2. 若新版本包含 SQL 迁移，先执行迁移
docker compose --env-file /opt/staratlas/env/app.env -f docker-compose.app.yml --profile ops run --rm migrate

# 3. 如新增了微服务间 RPC 接口策略，先执行 rpc-bootstrap 再滚动更新服务
# docker compose --env-file /opt/staratlas/env/app.env -f docker-compose.app.yml --profile ops run --rm rpc-bootstrap

# 4. 滚动替换应用容器
docker compose --env-file /opt/staratlas/env/app.env -f docker-compose.app.yml up -d --wait --remove-orphans
```

回滚时将 `releases/current` 指回旧版本并把 `/opt/staratlas/env/app.env` 中的 `BLADE_IMAGE_TAG` / `SABER_IMAGE_TAG` 改回上一已验证版本（或直接锁定 `@sha256:...`），重新执行 `pull` 与 `up -d --wait --remove-orphans` 即可。

---

## 8. 上线后待办事项（Phase 2 按需开通）

以下能力默认保持优雅关闭态，不影响首期上线与核心功能；待业务需要时再按顺序接入：

1. **邮件配置中心与邮箱登录/找回密码**：
   - 在服务器准备 `/opt/staratlas/secrets/system/mail-keyring.yaml`（`active` + 32 字节 Base64 `keys`），只读挂载至 `service-system` 并设置 `Mail.KeyringFile`；
   - 在 `/opt/staratlas/env/app.env` 取消注释并填入 `>=32` 字节 `EMAIL_HMAC_SECRET`（严禁写入 Nacos），执行 `bash ./preflight.sh --role app` 校验后重启 `service-system` 与 `service-auth`；
   - 在 Saber「系统管理 → 邮件设置」配置 SMTP/Resend 通道并试发通过后再开放自助注册或邮箱找回。
2. **商城在线支付与充值/直付**：
   - 在服务器准备 `/opt/staratlas/secrets/commerce/payment-keyring.yaml` 并只读挂载至 `service-commerce`；
   - 在 Nacos `commerce-api-prod.yaml` 开启 `PaymentKeyringFile: /app/keyring/payment-keyring.yaml` 并重启 `service-commerce`；
   - 按 [积分充值发布与验收](../../../docs/commerce-payment-recharge-rollout.md) 在后台完成回调地址、商户凭据与四段诊断后再开启总开关。
3. **对象存储与商城私有数字资料下载托管**：
   - 生产对象存储已统一为 S3/MinIO 单轨（历史本地存储与独立本地下载签名密钥均已下线）；
   - 在 Saber「系统设置 → 对象存储（`/resource/oss`）」配置并启用 `minio` 或 `s3` 存储后，普通附件、商品封面与商城私有数字资料（`commerce_private`）即可全链路直传并自动签发 60 秒 S3/MinIO 预签名下载直链。
   - 确认对象存储支持条件 `PUT`，并允许站点的 CORS 预检携带 `If-None-Match`。切换前暂停旧版上传签发并等候现有的 15 分钟直传链接到期。新版直传链接携带已签名的 `If-None-Match: *`，同一对象键已存在时重传应返回 `412`。
