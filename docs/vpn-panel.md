# VPN 面板接入与数据库配置切换

## VPN 菜单

Saber 侧边栏在「VPN」下展示面板、账户、套餐、我的订阅和设置。System 根据菜单授权和页面权限返回可见子菜单，有至少一个可见子菜单时自动补齐目录。

PostgreSQL 的 VPN 顶级目录来自初始种子。生产升级 `000039` 增加账户冻结及删除权限，部署时先运行数据库迁移，再更新 VPN、Gateway 与 Saber。更新完成后刷新 Saber 页面以获取菜单和授权。

## 数据库面板管理

1. 备份 VPN 数据库和现有部署配置，按顺序执行 `000028` 面板管理、`000029` 套餐绑定和 `000030` 账户操作归属迁移。发布同版本的 System、VPN、Gateway、Saber，并验证两段内网 gRPC。
2. 保持 `InventoryEnabled` 和 `AccountWritesEnabled` 的既有开关。给 VPN 配置 `DB` 与 `PanelStore.KeyFile`；`PanelStore.AllowedOrigins` 为可选项，留空时默认允许任意合法公网 HTTPS 源站并由内置 SSRF 与防 DNS 重绑定保护校验，仅在需严格收紧出站白名单或接入内网面板时逐个填写批准的 HTTPS 源站及端口。VPN 不跟随重定向，正常验证 TLS 证书。私有 CA 或受管出站代理可通过 `PanelStore.CAFile` 和 `PanelStore.ProxyURL` 配置。若启用白名单，网络侧只开放批准的目的地。
3. 由部署 Secret 挂载逐环境独立的密钥文件。文件为 JSON，`active` 是大于零的当前版本号，`keys` 按版本保存 Base64 编码的随机 32 字节 AES 密钥。所有副本使用同一份可用版本集合。密钥轮换时先分发新旧版本，再切换 `active`，通过凭据更新逐步重加密。确认无旧密文依赖后才移除旧密钥。
4. 使用具有平台面板查看、编辑、探测权限的账号在 Saber 录入，或通过受控的一次性迁移路径导入原 HK 源站及面板管理员凭据，统一使用稳定标识 `hk`。在连通性验证通过后启用。现有账户 ID 和 `hk` 归属保留，旧状态 API 与兼容账户入口在 `PanelStore` 模式均从数据库解析 HK。
5. 在确认 HK 已连接后回查一条获授权的既有账户及待核实操作，确认本地 ID、上游账号和面板一致，再恢复流量。面板编辑保留留空的凭据。已有账户或未完成操作引用时，面板的源站保持固定，允许更新凭据和开关。

若连通性失败，核对允许列表（如已配置 `PanelStore.AllowedOrigins`）及公网 HTTPS / SSRF 校验、TLS、超时和专用身份，修正配置后重新测试。切换期间可将流量摘除并临时恢复旧应用配置和原 HK 文件，将 `PanelStore` 配置移除后重启 VPN。保留数据库及迁移记录。启用第二面板写入后，恢复旧固定配置前需先暂停第二面板创建及变更，保留其账户及操作数据，待部署支持动态路由的版本后再核实。关闭功能通过应用及路由开关完成。

## 旧固定配置与只读兼容 API

`GET /blade-vpn/panel/status` 是 HK 兼容入口，返回连通状态、版本和 UTC 采样时间。已部署 VPN 的就绪探针依赖 System gRPC，启用持久化时同时检查 PostgreSQL。面板故障通过查询结果呈现。

## 配置和启动

| 组件 | 设置 |
| --- | --- |
| VPN | HTTP 探针 8894，内部 gRPC 9007，Nacos 服务名 `service-vpn`。设置 `Enabled: true`，配置 `Panel.Origin` 和 `Panel.CredentialsFile`。 |
| Marzban | 接受普通管理员或超级管理员（sudo）。凭据文件为 JSON，字段为 `username`、`password`。把文件和可选私有 CA 挂载给 VPN，面板证书须匹配配置的 HTTPS 地址。 |
| System | VPN 的 `Upstreams.System.Target` 指向现有 System 服务。System 实时核对账号、租户和查看权限。 |
| Gateway | 在 `Upstreams.VPN` 配置 `Target` 和 `Timeout: 5000`。Gateway 验证访问令牌，再经 `pkg/rpc` 将用户和租户上下文传给 VPN。 |

1. 执行正常版本化迁移应用 `000024`。它增加菜单和 `vpn:panel:view` 权限，初始授权给活动的种子管理角色。现有平台运维角色通过 System 菜单授权添加页面及按钮权限。只有顶级管理租户内有精确权限的活跃账号能采样。
2. 本地在 `services/vpn` 复制并填好 `etc/vpn.yaml` 后，运行 `go run ./cmd/api -config-mode local -f <本地配置>`。Gateway 目标填 VPN 的静态监听地址。
3. Nacos 模式以 [VPN 基础模板](../deploy/nacos/base/vpn-api.yaml)（及 [dev 覆盖](../deploy/nacos/overlays/dev/vpn-api.yaml)）为参考，通过 `publish-nacos -dir deploy/nacos -env dev -service vpn` 发布所在命名空间及分组的 `vpn-api-dev.yaml`，再运行 `go run ./cmd/api -f ../../deploy/nacos/bootstrap-dev.yaml`。VPN 和 Gateway 可分别用 `nacos:///service-system`、`nacos:///service-vpn`。开发模板使用回环监听，适用于 VPN 和 Gateway 在同一台主机运行。面板凭据路径相对于 `services/vpn`，受认证的 Nacos 通过 `NACOS_USERNAME`、`NACOS_PASSWORD` 注入凭据。
4. Kubernetes 可用 `docker build --build-arg SERVICE_NAME=vpn -t go-blade/service-vpn:<tag> .` 构建镜像。准备 VPN Nacos 配置和 `service-vpn-secrets`，配置可供探针和 Gateway 访问的监听地址，将 `Panel.CredentialsFile` 指向 `/app/secrets` 中挂载的文件，再使用 [发布脚本](../deploy/k8s/apply.ps1) 的 `-EnableVPN` 开关。

本机 GoLand 的 `services/vpn` 运行配置使用受保护的 `dist/service-secrets/vpn-nacos.local.yaml`。该文件仅保存 VPN 的 Nacos 引导和本机 Nacos 登录凭据，面板凭据仍由 `Panel.CredentialsFile` 提供。命令行也可从 `services/vpn` 运行 `go run ./cmd/api -f ../../dist/service-secrets/vpn-nacos.local.yaml`。启动环境中已设置的 `NACOS_USERNAME` 和 `NACOS_PASSWORD` 优先于引导文件，空值也会覆盖。

普通内部 gRPC 沿用现有服务的受控内网部署方式。部署时限制 VPN RPC 入口仅供获准的网关访问，System RPC 仅供获准的服务访问。普通 gRPC 不提供证书级服务身份校验，协议 Metadata 仅传递用户上下文。

本机开发环境的 VPN RPC 绑定到回环地址。Kubernetes 部署通过 VPN 的 NetworkPolicy 将 RPC 访问限制到 Gateway，集群网络需执行该策略。VPN 继续要求显式身份，并向 System 复核动作权限、目标租户及用户。

面板出站默认直连。若运行主机需要显式 HTTP 或 HTTPS 代理，可在 `vpn-api.yaml` 的现有 `Panel` 下增加 `ProxyURL`，例如本机 FlClash 的 `http://127.0.0.1:7890`。VPN 仍校验面板的 HTTPS 证书。`Panel.Timeout` 可以配置为 `16s`，覆盖一次登录和版本查询。状态页的 Gateway HTTP 路由有 20 秒预算，配置更新后重启 VPN。

关闭时移除 Gateway 的 `Upstreams.VPN` 配置并重启，随后停止 VPN 实例。Saber 仍可对授权用户显示「VPN 未启用」。如需隐藏入口，从角色移除页面与查看权限。

面板状态采样使用表单 `POST /api/admin/token` 和带 Bearer 的 `GET /api/system`，拒绝重定向。令牌缓存按上游到期时间提前 5 秒失效，最长 15 分钟。每个 VPN 进程最多每 30 秒尝试一次登录。上游 401/403、超时、响应异常分别映射为页面状态。账号、令牌、完整响应和面板内部信息保留在适配进程内。 [登录路由](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/admin.py) · [系统状态路由](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/system.py) · [令牌声明](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/utils/jwt.py)

## 存量账户绑定与查询

生产或联调环境先应用 PostgreSQL 版本化迁移，再给 VPN 配置 `InventoryEnabled: true` 和 `DB`，保留默认租户、审计及 DataScope 插件。启用账户模块后 VPN 就绪探针同时检查 PostgreSQL。若面板读取预算为 `16s`，可配置 Gateway 的 `Upstreams.VPN.Timeout: 18000`，留出 System 和数据库调用时间。

System 下发 Saber「VPN 账户」菜单。活动的平台种子管理角色初始拥有查看与认领权限。租户运营需要分配菜单与 `vpn:account:view`。平台预览和确认要求精确的 `vpn:account:bind` 权限，由 Gateway、VPN 和 System 按各自职责核验。

从「VPN 账户」认领时沿用 HK，也可以在实际面板的「账户」页签认领。展开「面板用户名」后可搜索当前面板中集成账号有权查看的账户，或加载下一批。候选只返回用户名，并排除已有归属和平台受控创建的账户。随后搜索并选择目标租户，再按姓名或登录账号选择关联用户。预览后在同一目标确认。账户键按面板和忽略大小写的用户名永久占用。进入面板页签同时需要面板查看权限，本地账户列表按租户和 DataScope 筛选。[Marzban 用户列表接口](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/user.py#L183-L218)

在「VPN 面板 → 编辑」中配置 Marzban 超级管理员后，认领候选可以读取整个面板的可认领账户，远端账号可保留当前管理员归属。普通管理员的候选由 Marzban 限定为归其管理的账号。Saber 的租户、关联用户和动作权限仍由 Saber 与 System 决定。[Marzban 列表权限实现](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/user.py#L183-L218)

关闭 `InventoryEnabled` 可停用账户入口并保留归属记录。工程验证使用隔离的 PostgreSQL 18 并执行 `go test -tags=integration ./services/vpn/internal/server -run '^TestPostgreSQLVPN`，其 `BLADE_TEST_POSTGRES_DSN` 指向可创建测试库的隔离数据库实例。

## 账户受控写入

启用顺序为执行迁移、发布服务、验证内网 RPC，再设置 `AccountWritesEnabled: true`。保留 `InventoryEnabled: true`。在面板详情中配置该块面板已启用的 `vless`、`vmess` 或 `trojan`，旧固定部署沿用 `CreateProtocol`。实际写入前，VPN 检查面板版本为 v0.8.4。写入功能默认关闭。

Saber 的账户详情按 `vpn:account:state`、`vpn:account:quota`、`vpn:account:expiry` 展示各项动作。`vpn:account:create` 用于当前租户创建，`vpn:account:operations` 用于查看和核实本人操作。账户详情入口需要查看权限。核实也会复核原操作权限、租户和数据范围。

创建时按姓名或登录账号搜索当前租户内有权关联的用户。创建和调整配额时可用 GiB、MiB 或 B 输入整数，也可直接勾选不限流量。账户调整表单显示面板用户名，并带出已有配额或到期时间。

创建名称由服务分配为 `staratlas-<雪花 ID 的小写 Base36 编码>`（同时保留历史 `bladevpn_<雪花 ID>` 命名空间隔离）。这个命名空间用于区分受控创建与存量认领。创建成功或 409 后的绑定须匹配用户名、非空的随机操作标记、协议和目标配置。环境变量创建的 Marzban 超级管理员可能没有数据库管理员记录，创建结果仍可按上述条件核实。已有账户的写入核对远端创建时间。若面板存在下一套餐，或其字段缺失导致无法判断，VPN 拒绝更新。同一请求标识始终引用已有操作。超时后可以从操作记录核实，待核实状态继续占用同一账户的写入槽位。面板 API 缺少条件写入，维护期间需协调对受控账户的面板侧人工写入。[Marzban 创建与更新接口](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/user.py#L22-L125)

选择其他面板时，从面板「账户」页签创建。VPN 在发送远端请求前保存实际面板和创建协议。后续变更和核实继续使用原面板，重用请求标识时不能把它改投另一面板。迁移 `000030` 按原固定 HK 语义补齐已有操作。面板停用阻止新建及认领，已发送操作仍可核实。

关闭 `AccountWritesEnabled` 可暂停远端写入。账户管理启用时，获授权的用户仍可查看自己在当前数据范围内的操作记录。面板返回已配置时，Xray 状态仍为待独立验证。用隔离 PostgreSQL 测试后端时，设置 `BLADE_TEST_POSTGRES_DSN` 并执行 `go test -tags=integration ./services/vpn/internal/server -run '^TestPostgreSQLVPN`。

## 套餐目录

先应用 PostgreSQL 版本化迁移，再发布 System、VPN、Gateway 与 Saber。目录使用 VPN 的 `InventoryEnabled: true` 和同一 PostgreSQL 配置。目录操作只访问本地数据库与 System 授权。

平台种子管理角色初始拥有「VPN 套餐」菜单及查看、创建、编辑草稿、发布和停售权限。为其他租户运营明确授予菜单和相应的 `vpn:plan:*` 精确动作。目录按租户共享，编码在租户内永久占用。期限为 1–3650 天，流量为正整数字节数。套餐独立发布，旧版本的 `poolKey` 保留用于历史兼容。

每个套餐同时具有至多一个在用发布版本和一个可编辑草稿。发布时草稿固化，原发布版本可在历史中按版本 ID 核查。停售是终态，已发布版本和已有草稿均保留。遇到修订冲突时刷新后重新操作。回退应用版本或撤回角色授权时保留两张表与迁移记录。

平台运维可在「VPN 面板 → 绑定套餐」搜索并选择目标租户，再管理绑定。绑定以套餐 ID 固定关系，发布新版本共享绑定。租户候选接口 `GET /blade-vpn/plans/provisioning-panels` 接收 `planId` 和 `versionId`，仅返回该租户已发布版本对应的已启用绑定和面板，停售套餐无开通候选。历史 HK 套餐可在迁移时回填，HK 晚于迁移录入时由同一事务补齐。

租户及关联用户下拉由 Gateway 调用 System，按现有动作权限核验，每次最多返回 30 项。面板用户名下拉由 VPN 复核认领权限，再按每批 20 条读取实际面板。启用下拉前，先更新 System 和 VPN，再更新 Gateway 和 Saber。

## 运营发放和商城首次开通

「VPN 套餐 → 已发布版本 → 发放」按 `vpn:subscription:grant` 查询当前运营可管理的同租户用户。选择一个可用面板并提交。受理后，版本权益和面板归属随任务保存。后续发布、停售或解绑照常处理，已有任务按其原配置核实。待核实任务占用用户的唯一开通名额。

平台运维在面板的套餐绑定页设置商城默认面板。只有一个有效候选时商城直接使用它。多个候选时须设置一个有效默认。商城在独立的 9107 端口使用专用凭证提交和查询开通任务。

用户在「我的 VPN 订阅」查看开通状态、到期时间和用量。角色需具有页面菜单和 `vpn:subscription:self`。只有具备 `vpn:subscription:link` 的本人可以从已生效的订阅单独读取原生链接，用于客户端导入。面板账户详情显示实际关联的套餐版本。订阅账户的到期与配额由订阅权益管理。

开通周期从面板确认的创建时间起算。VPN 以面板记录的 `created_at` 核实期限，按固定秒数确定到期时间。[Marzban v0.8.4 用户响应](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/models/user.py#L261-L287)

发布和回退见 [VPN 订阅迁移](database/vpn-subscriptions.md)。

`，其 `BLADE_TEST_POSTGRES_DSN` 指向可创建测试库的隔离数据库实例。

## 账户受控写入

启用顺序为执行迁移、发布服务、验证内网 RPC，再设置 `AccountWritesEnabled: true`。保留 `InventoryEnabled: true`。在面板详情中配置该块面板已启用的 `vless`、`vmess` 或 `trojan`，旧固定部署沿用 `CreateProtocol`。实际写入前，VPN 检查面板版本为 v0.8.4。写入功能默认关闭。

Saber 的账户详情按 `vpn:account:state`、`vpn:account:quota`、`vpn:account:expiry` 展示各项动作。`vpn:account:create` 用于当前租户创建，`vpn:account:operations` 用于查看和核实本人操作。账户详情入口需要查看权限。核实也会复核原操作权限、租户和数据范围。

创建时按姓名或登录账号搜索当前租户内有权关联的用户。创建和调整配额时可用 GiB、MiB 或 B 输入整数，也可直接勾选不限流量。账户调整表单显示面板用户名，并带出已有配额或到期时间。

创建名称由服务分配为 `staratlas-<雪花 ID 的小写 Base36 编码>`（同时保留历史 `bladevpn_<雪花 ID>` 命名空间隔离）。这个命名空间用于区分受控创建与存量认领。创建成功或 409 后的绑定须匹配用户名、非空的随机操作标记、协议和目标配置。环境变量创建的 Marzban 超级管理员可能没有数据库管理员记录，创建结果仍可按上述条件核实。已有账户的写入核对远端创建时间。若面板存在下一套餐，或其字段缺失导致无法判断，VPN 拒绝更新。同一请求标识始终引用已有操作。超时后可以从操作记录核实，待核实状态继续占用同一账户的写入槽位。面板 API 缺少条件写入，维护期间需协调对受控账户的面板侧人工写入。[Marzban 创建与更新接口](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/user.py#L22-L125)

选择其他面板时，从面板「账户」页签创建。VPN 在发送远端请求前保存实际面板和创建协议。后续变更和核实继续使用原面板，重用请求标识时不能把它改投另一面板。迁移 `000030` 按原固定 HK 语义补齐已有操作。面板停用阻止新建及认领，已发送操作仍可核实。

关闭 `AccountWritesEnabled` 可暂停远端写入。账户管理启用时，获授权的用户仍可查看自己在当前数据范围内的操作记录。面板返回已配置时，Xray 状态仍为待独立验证。用隔离 PostgreSQL 测试后端时，设置 `BLADE_TEST_POSTGRES_DSN` 并执行 `go test -tags=integration ./services/vpn/internal/server -run '^TestIntegration_VPNManagedActions$'`。

## 套餐目录

先应用迁移 `000027` 及后续面板迁移，再发布 System、VPN、Gateway 与 Saber。目录使用 VPN 的 `InventoryEnabled: true` 和同一 PostgreSQL 配置。目录操作只访问本地数据库与 System 授权。

平台种子管理角色初始拥有「VPN 套餐」菜单及查看、创建、编辑草稿、发布和停售权限。为其他租户运营明确授予菜单和相应的 `vpn:plan:*` 精确动作。目录按租户共享，编码在租户内永久占用。期限为 1–3650 天，流量为正整数字节数。套餐独立发布，旧版本的 `poolKey` 保留用于历史兼容。

每个套餐同时具有至多一个在用发布版本和一个可编辑草稿。发布时草稿固化，原发布版本可在历史中按版本 ID 核查。停售是终态，已发布版本和已有草稿均保留。遇到修订冲突时刷新后重新操作。回退应用版本或撤回角色授权时保留两张表与迁移记录。

平台运维可在「VPN 面板 → 绑定套餐」搜索并选择目标租户，再管理绑定。绑定以套餐 ID 固定关系，发布新版本共享绑定。租户候选接口 `GET /blade-vpn/plans/provisioning-panels` 接收 `planId` 和 `versionId`，仅返回该租户已发布版本对应的已启用绑定和面板，停售套餐无开通候选。历史 HK 套餐可在迁移时回填，HK 晚于迁移录入时由同一事务补齐。

租户及关联用户下拉由 Gateway 调用 System，按现有动作权限核验，每次最多返回 30 项。面板用户名下拉由 VPN 复核认领权限，再按每批 20 条读取实际面板。启用下拉前，先更新 System 和 VPN，再更新 Gateway 和 Saber。

## 运营发放和商城首次开通

「VPN 套餐 → 已发布版本 → 发放」按 `vpn:subscription:grant` 查询当前运营可管理的同租户用户。选择一个可用面板并提交。受理后，版本权益和面板归属随任务保存。后续发布、停售或解绑照常处理，已有任务按其原配置核实。待核实任务占用用户的唯一开通名额。

平台运维在面板的套餐绑定页设置商城默认面板。只有一个有效候选时商城直接使用它。多个候选时须设置一个有效默认。商城在独立的 9107 端口使用专用凭证提交和查询开通任务。

用户在「我的 VPN 订阅」查看开通状态、到期时间和用量。角色需具有页面菜单和 `vpn:subscription:self`。只有具备 `vpn:subscription:link` 的本人可以从已生效的订阅单独读取原生链接，用于客户端导入。面板账户详情显示实际关联的套餐版本。订阅账户的到期与配额由订阅权益管理。

开通周期从面板确认的创建时间起算。VPN 以面板记录的 `created_at` 核实期限，按固定秒数确定到期时间。[Marzban v0.8.4 用户响应](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/models/user.py#L261-L287)

发布和回退见 [VPN 订阅迁移](database/vpn-subscriptions.md)。

`。

## 套餐目录

先应用迁移 `000027` 及后续面板迁移，再发布 System、VPN、Gateway 与 Saber。目录使用 VPN 的 `InventoryEnabled: true` 和同一 PostgreSQL 配置。目录操作只访问本地数据库与 System 授权。

平台种子管理角色初始拥有「VPN 套餐」菜单及查看、创建、编辑草稿、发布和停售权限。为其他租户运营明确授予菜单和相应的 `vpn:plan:*` 精确动作。目录按租户共享，编码在租户内永久占用。期限为 1–3650 天，流量为正整数字节数。套餐独立发布，旧版本的 `poolKey` 保留用于历史兼容。

每个套餐同时具有至多一个在用发布版本和一个可编辑草稿。发布时草稿固化，原发布版本可在历史中按版本 ID 核查。停售是终态，已发布版本和已有草稿均保留。遇到修订冲突时刷新后重新操作。回退应用版本或撤回角色授权时保留两张表与迁移记录。

平台运维可在「VPN 面板 → 绑定套餐」搜索并选择目标租户，再管理绑定。绑定以套餐 ID 固定关系，发布新版本共享绑定。租户候选接口 `GET /blade-vpn/plans/provisioning-panels` 接收 `planId` 和 `versionId`，仅返回该租户已发布版本对应的已启用绑定和面板，停售套餐无开通候选。历史 HK 套餐可在迁移时回填，HK 晚于迁移录入时由同一事务补齐。

租户及关联用户下拉由 Gateway 调用 System，按现有动作权限核验，每次最多返回 30 项。面板用户名下拉由 VPN 复核认领权限，再按每批 20 条读取实际面板。启用下拉前，先更新 System 和 VPN，再更新 Gateway 和 Saber。

## 运营发放和商城首次开通

「VPN 套餐 → 已发布版本 → 发放」按 `vpn:subscription:grant` 查询当前运营可管理的同租户用户。选择一个可用面板并提交。受理后，版本权益和面板归属随任务保存。后续发布、停售或解绑照常处理，已有任务按其原配置核实。待核实任务占用用户的唯一开通名额。

平台运维在面板的套餐绑定页设置商城默认面板。只有一个有效候选时商城直接使用它。多个候选时须设置一个有效默认。商城在独立的 9107 端口使用专用凭证提交和查询开通任务。

用户在「我的 VPN 订阅」查看开通状态、到期时间和用量。角色需具有页面菜单和 `vpn:subscription:self`。只有具备 `vpn:subscription:link` 的本人可以从已生效的订阅单独读取原生链接，用于客户端导入。面板账户详情显示实际关联的套餐版本。订阅账户的到期与配额由订阅权益管理。

开通周期从面板确认的创建时间起算。VPN 以面板记录的 `created_at` 核实期限，按固定秒数确定到期时间。[Marzban v0.8.4 用户响应](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/models/user.py#L261-L287)

发布和回退见 [VPN 订阅迁移](database/vpn-subscriptions.md)。

`，其 `BLADE_TEST_POSTGRES_DSN` 指向可创建测试库的隔离数据库实例。

## 账户受控写入

启用顺序为执行迁移、发布服务、验证内网 RPC，再设置 `AccountWritesEnabled: true`。保留 `InventoryEnabled: true`。在面板详情中配置该块面板已启用的 `vless`、`vmess` 或 `trojan`，旧固定部署沿用 `CreateProtocol`。实际写入前，VPN 检查面板版本为 v0.8.4。写入功能默认关闭。

Saber 的账户详情按 `vpn:account:state`、`vpn:account:quota`、`vpn:account:expiry` 展示各项动作。`vpn:account:create` 用于当前租户创建，`vpn:account:operations` 用于查看和核实本人操作。账户详情入口需要查看权限。核实也会复核原操作权限、租户和数据范围。

创建时按姓名或登录账号搜索当前租户内有权关联的用户。创建和调整配额时可用 GiB、MiB 或 B 输入整数，也可直接勾选不限流量。账户调整表单显示面板用户名，并带出已有配额或到期时间。

创建名称由服务分配为 `staratlas-<雪花 ID 的小写 Base36 编码>`（同时保留历史 `bladevpn_<雪花 ID>` 命名空间隔离）。这个命名空间用于区分受控创建与存量认领。创建成功或 409 后的绑定须匹配用户名、非空的随机操作标记、协议和目标配置。环境变量创建的 Marzban 超级管理员可能没有数据库管理员记录，创建结果仍可按上述条件核实。已有账户的写入核对远端创建时间。若面板存在下一套餐，或其字段缺失导致无法判断，VPN 拒绝更新。同一请求标识始终引用已有操作。超时后可以从操作记录核实，待核实状态继续占用同一账户的写入槽位。面板 API 缺少条件写入，维护期间需协调对受控账户的面板侧人工写入。[Marzban 创建与更新接口](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/user.py#L22-L125)

选择其他面板时，从面板「账户」页签创建。VPN 在发送远端请求前保存实际面板和创建协议。后续变更和核实继续使用原面板，重用请求标识时不能把它改投另一面板。迁移 `000030` 按原固定 HK 语义补齐已有操作。面板停用阻止新建及认领，已发送操作仍可核实。

关闭 `AccountWritesEnabled` 可暂停远端写入。账户管理启用时，获授权的用户仍可查看自己在当前数据范围内的操作记录。面板返回已配置时，Xray 状态仍为待独立验证。用隔离 PostgreSQL 测试后端时，设置 `BLADE_TEST_POSTGRES_DSN` 并执行 `go test -tags=integration ./services/vpn/internal/server -run '^TestIntegration_VPNManagedActions$'`。

## 套餐目录

先应用迁移 `000027` 及后续面板迁移，再发布 System、VPN、Gateway 与 Saber。目录使用 VPN 的 `InventoryEnabled: true` 和同一 PostgreSQL 配置。目录操作只访问本地数据库与 System 授权。

平台种子管理角色初始拥有「VPN 套餐」菜单及查看、创建、编辑草稿、发布和停售权限。为其他租户运营明确授予菜单和相应的 `vpn:plan:*` 精确动作。目录按租户共享，编码在租户内永久占用。期限为 1–3650 天，流量为正整数字节数。套餐独立发布，旧版本的 `poolKey` 保留用于历史兼容。

每个套餐同时具有至多一个在用发布版本和一个可编辑草稿。发布时草稿固化，原发布版本可在历史中按版本 ID 核查。停售是终态，已发布版本和已有草稿均保留。遇到修订冲突时刷新后重新操作。回退应用版本或撤回角色授权时保留两张表与迁移记录。

平台运维可在「VPN 面板 → 绑定套餐」搜索并选择目标租户，再管理绑定。绑定以套餐 ID 固定关系，发布新版本共享绑定。租户候选接口 `GET /blade-vpn/plans/provisioning-panels` 接收 `planId` 和 `versionId`，仅返回该租户已发布版本对应的已启用绑定和面板，停售套餐无开通候选。历史 HK 套餐可在迁移时回填，HK 晚于迁移录入时由同一事务补齐。

租户及关联用户下拉由 Gateway 调用 System，按现有动作权限核验，每次最多返回 30 项。面板用户名下拉由 VPN 复核认领权限，再按每批 20 条读取实际面板。启用下拉前，先更新 System 和 VPN，再更新 Gateway 和 Saber。

## 运营发放和商城首次开通

「VPN 套餐 → 已发布版本 → 发放」按 `vpn:subscription:grant` 查询当前运营可管理的同租户用户。选择一个可用面板并提交。受理后，版本权益和面板归属随任务保存。后续发布、停售或解绑照常处理，已有任务按其原配置核实。待核实任务占用用户的唯一开通名额。

平台运维在面板的套餐绑定页设置商城默认面板。只有一个有效候选时商城直接使用它。多个候选时须设置一个有效默认。商城在独立的 9107 端口使用专用凭证提交和查询开通任务。

用户在「我的 VPN 订阅」查看开通状态、到期时间和用量。角色需具有页面菜单和 `vpn:subscription:self`。只有具备 `vpn:subscription:link` 的本人可以从已生效的订阅单独读取原生链接，用于客户端导入。面板账户详情显示实际关联的套餐版本。订阅账户的到期与配额由订阅权益管理。

开通周期从面板确认的创建时间起算。VPN 以面板记录的 `created_at` 核实期限，按固定秒数确定到期时间。[Marzban v0.8.4 用户响应](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/models/user.py#L261-L287)

发布和回退见 [VPN 订阅迁移](database/vpn-subscriptions.md)。

## 存量认领入口下线与套餐生命周期升级

- **存量认领入口隐藏与权限收回**：为统一收口至受控开户与套餐订阅生命周期管理，`Saber` 管理端「VPN 账户」页面已隐藏存量认领入口与弹窗；数据库迁移 `000034` 同步从 `blade_role_menu` 收回 `vpn:account:bind`（`vpn_account_bind`）角色授权。后端历史接口与既有账户归属数据继续保留用于只读兼容与历史订单追溯，不删除存量绑定记录。
- **套餐等级与生命周期发布手册**：关于套餐分档（`tier`）、升档折抵与 5 分钟报价锁、预约降档、LIFO 退未生效续期、两阶段幂等 `/reset` 的迁移执行、冒烟验收及分场景回滚方案，详见 [VPN 套餐等级与订阅生命周期升级发布与回滚手册](database/vpn-plan-tier-and-lifecycle-rollout.md)。


## 服务层账户冻结/解冻、订阅链接吊销与受控删除

- **服务层冻结态（`blade_vpn_account.frozen` / `freeze_reason`）**：迁移 `000039` 在保持 `blade_vpn_account.status`（启用/停用绑定语义）不变的前提下新增 `frozen`、`freeze_reason` 与部分索引 `idx_vpn_account_frozen`。冻结与解冻复用 `SubmitAccountChange`（`action="state"`、`enabled=false/true`、`reason <= 200` 字符）且**不受 `vpn.account.manual_write_enabled` 限制**；冻结操作可与在途订阅任务并行下发，仅发送 Marzban `status="disabled"` 而不改动 `expire`（若远端当前为 `on_hold` 未激活态，则跳过无效的 `PUT disabled` 并直接置 `configured`；若冻结操作被面板明确拒绝 `rejected`/`unsafe`，同事务回滚本地 `frozen` 与 `freeze_reason` 为原值）并立即失效 `sub_link` 缓存；解冻前校验远端 `created_at`，若远端已到期、超流量或 `on_hold` 则跳过 `PUT active`、清除本地冻结态并返回 `reason="expired_or_limited"`（后续管理员代发或用户复购新周期时，若账户已解除本地冻结且远端处于到期/超流量后的 `disabled` 态，Worker 会在写入新配额与到期时间的同时自动携带 `status="active"` 原子重新激活）。
- **全链路冻结拦截**：账户冻结后，运营发放（`GrantSubscription` -> `48601`）、自助获取/重置订阅链接（`48601`）、商城预览/结账（`account_frozen` / `48246`）与 4 条后台 Worker（首次开通、直接续期、升档、流量周期重置）均会校验本地 `frozen == 1` 或远端 `disabled`（非过期/超流量解冻重开场景）并拦截未发送任务（若并发冻结发生在发送中/待核实阶段且面板写入已生效，重试回读确认后如实提交交付并保持账户冻结态）；用户侧 `ListMySubscriptions`（含响应内 `summary.current_period` 摘要字段）将冻结账户的当前订阅投影为 `state="disabled"` 并透出 `freeze_reason`。
- **双向订阅链接吊销**：管理员可通过 `POST /blade-vpn/accounts/manage/revoke`（`vpn:account:state`，不受 `manual_write_enabled` 限制）强制轮换账户 Marzban 订阅令牌；用户端在同时具备 `vpn:subscription:self` + `vpn:subscription:link`、开启 `vpn.subscription.self_link_enabled` 且账户未冻结时，可通过 `POST /blade-vpn/subscriptions/mine/revoke-link` 自助轮换（单用户每 24 小时最多 3 次，超限返回 `48603`；先校验面板可用性再扣减额度，面板调用失败时退还本次限流计数）。严禁在任何日志或审计载荷中输出明文 `subscription_url`。
- **受控删除与分级强删清理**：`POST /blade-vpn/accounts/manage/delete`（`vpn:account:delete`）在 `lockAccountOwner` 事务内执行两级守卫：
  1. **并发写任务硬阻断（`48602`，不可 `force` 绕过）**：检查未完结 `account_operation`（`status IN (1,2,3)`）、待履约商城订单（`source='commerce'` 且 `status BETWEEN 1 AND 4`，排除未来预约降档 `change_type='downgrade' AND status=1 AND starts_at > now`）与在途订阅变更任务（排除未来预约降档 `queued` 态）；
  2. **生效权益二次确认（`48604`）**：若存在未到期已交付主订阅、未生效续费或未来预约降档且 `force != true`，要求管理员确认后传 `force: true`；确认强删后预冻结（`freeze_reason="admin_deleting"`），先核验远端 `created_at` 执行 Marzban `DELETE`（支持 `not_found` 与 `identity_mismatch_skipped` 幽灵清理），再同事务终止全部生效订阅/续费（`cancel_state=2, cancel_reason="admin_account_deleted", holds_slot=0, traffic_next_attempt=NULL`）与未来预约降档（同步置 `status=6, cancel_state=2, cancel_reason="admin_account_deleted"` 解锁 `DeletePanel`）、释放 `uk_vpn_account_owner` 占位并软删账户（返回 `terminatedSubscriptions`）；商城对 `admin_account_deleted` 记录走 `CancelMyVPNOrder` 时拦截返回 `48247`（不退余额）。
- **统一编辑调账与立即重置流量**：`POST /blade-vpn/accounts/manage/update`（`action="update"`，按携带字段组合动态校验 `vpn:account:state`、`vpn:account:quota`、`vpn:account:expiry`；仅改状态时跳过 `vpn.account.manual_write_enabled`）支持单次原子提交启停、配额与到期时间；在 `marzban.ChangeAccount` 联合激活路径允许由 `expired`/`limited` 携带有效新配额/新到期直接恢复 `active`（仍严拒 `on_hold`）；对存在未到期有效主订阅的账户（历史已过期订阅不阻断），同事务双写当前活跃流量周期 `quota_bytes` 并按 `delta = targetExpiry - localServiceExpiresAt` 整体顺移后续未生效续费与未来预约降档（`delta == 0` 时仅校准远端漂移）。`POST /blade-vpn/accounts/manage/reset-usage`（`vpn:account:quota`）受 `vpn.account.manual_write_enabled` 与并发写守卫门控，重置面板当期用量并同步清零有效订阅活跃周期 `usage_baseline`。
