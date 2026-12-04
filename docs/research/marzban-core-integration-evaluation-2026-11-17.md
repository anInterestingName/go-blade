# Marzban 核心管理接入评估

初评日期为 2026-11-17，最近复核为 2026-11-19。当前处于评估阶段。

本文覆盖第一阶段的 Marzban 核心管理接入，包括用户、配额、到期与用量。项目整体规划已包含套餐订阅、续费和增强功能，见 [套餐订阅与增强规划](marzban-service-integration-evaluation-2026-11-17.md)。

## 1. 结论

**技术可行。建议以 HK 单面板做只读试点，先接用户列表、详情与用量，再分期开放受控写入。** 保留面板标识用于账户归属和未来扩展。Marzban 独立部署，通过 HTTP API 集成，继续持有账户、配额、节点状态和订阅配置。go-blade 负责权限、租户归属、审计与 Saber 页面。接入管理 API 使用中等工作量估计，主要成本来自授权、凭据和写入核实。

核心管理直接通过 VPN 持有的账户绑定调用上游。操作记录区分已提交、失败和结果未知，防止重置、吊销等操作在网络超时后被重复执行。套餐购买与自动交付在后续阶段通过 Commerce 契约接入。

## 2. 现场只读证据

核查对象为 SSH 别名 `aws-liunx-server-hk-1`。2026-11-19 通过 Docker 元数据、回环 HTTP 和 Caddy 本机 HTTPS 匿名请求复核运行版本与管理入口。数据库、账户数量和配置细节沿用 2026-11-17 的观测。已验证的边界到达 Marzban 鉴权层，真实 go-blade 运行环境到 HK 的网络路径、集成凭据和带鉴权调用仍待验收。

| 核查项 | 结果 | 影响 |
| --- | --- | --- |
| 实际版本 | 回环 `/openapi.json` 返回 200，声明 MarzbanAPI 0.8.4。GitHub 官方 Latest 同为 v0.8.4 | 以 v0.8.4 和现场 schema 作为首个契约测试基线。[官方版本](https://github.com/Gozargah/Marzban/releases/tag/v0.8.4) |
| 接口契约 | OpenAPI 3.1.0，38 个 HTTP 路径，包含用户、订阅、节点、Hosts、Inbounds、System、Core 等，摘要与初评一致 | 用户 CRUD、单用户用量、流量重置、订阅吊销均在现场契约中。 |
| 容器 | Marzban 与 Caddy 分别独立运行，均使用 host 网络；Marzban 镜像标签为 `gozargah/marzban:latest` | 正式集成建议固定已验证镜像摘要，避免浮动升级引入差异。 |
| API 监听 | Marzban 的 8000 端口仅监听回环。Caddy 配置有一个管理 API 主机名指向该后端 | 在 HK 主机将该域名解析至本机 Caddy 并保留 TLS 校验，匿名请求 `/api/system` 和 `/api/users` 均返回 401。 |
| API 认证 | 匿名回环请求 `/api/system`、`/api/users`、`/api/nodes` 和 `/api/inbounds` 均返回 401 | 后端通过 `POST /api/admin/token` 提交表单换取 Bearer token，现场验收待专用凭据。[认证路由](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/admin.py#L24-L43) |
| API 文档 | DOCS=False，`/docs`、`/redoc` 为 404；回环 `/openapi.json` 正常 | 接入评估不需要修改 DOCS 配置。 |
| 持久化 | SQLite，数据目录以宿主机目录挂载到容器持久化路径 | 不直接操作该库实现业务功能；集成代码仅调用服务 API。 |
| 现有账户 | 5 个用户，均为 active；1 个 owner 分组；1 个管理员且为 sudo | 存量用户须明确本地租户归属；现有管理员不能作为浏览器访问凭据。 |
| 节点与协议 | 0 个登记的外接节点；Xray 配置有 2 个 VLESS 入站；6 个 hosts；0 个用户模板 | 当前有本机执行配置。外接节点管理需要后续测试节点才能完整验收，不能宣称现场已验证多节点。 |
| 通知 | 未配置 WEBHOOK_ADDRESS 和 WEBHOOK_SECRET | 首期采用查询/手动刷新和受控缓存，不把 webhook 作为接入前提。 |
| 静态面板 | 挂载了一个定制 dashboard JS 文件 | 接入使用 API，不依赖现有面板 DOM 或静态资源结构；未对定制内容做源码审查。 |

现场 `gozargah/marzban:latest` 标签的镜像摘要为 `gozargah/marzban@sha256:8e422c21997e5d2e3fa231eeff73c0a19193c20fc02fa4958e9368abb9623b8d`。

两次回环 OpenAPI 原始响应的 SHA-256 均为 `51e36760343eb812a96ba31b4ea3b016b2ff7cf0a545ab0c01b5641d560a3f2d`。

上述事实来自现场命令和 HTTP 只读响应；上游语义与限制见 [官方 API 核查](marzban-api-capabilities.md)。只查询了聚合数量，没有保存用户名、密码、Token、订阅内容或实际连接参数。

## 3. 建议功能范围

| 模块 | 第一批可用功能 | 后续扩展 |
| --- | --- | --- |
| 面板接入 | 面板登记、连接状态、服务端凭据、租户授权；每次操作明确 panel_id | 跨面板概览与资源分配。 |
| 概览 | 平台运维视图展示版本、面板连通性和采样时间。租户视图按已绑定账户统计 | 历史采样和告警。 |
| 账户 | 已绑定账户分页、搜索、详情和存量认领预览 | 隔离验证后开放手动创建、停用/恢复、配额和到期调整。单用户删除单独验收。 |
| 订阅 | 契约确认后按单独权限查看原生订阅链接 | 吊销/换发、统一订阅域名与聚合。 |
| 用量 | 查询用户窗口用量，标明来源和时间窗口 | 本地快照、历史曲线和平台节点汇总。 |
| 节点/配置 | 保留在原 Marzban 面板 | 需要时以平台运维身份单独接入节点、Hosts、Core 配置和日志。 |

租户列表先确定本地可访问账户，再带上授权范围内的 `username` 批量查询，分页和总数也按租户口径返回。普通管理员按上游 owner 过滤，仍可删除、重置和吊销其名下账户。`/api/nodes`、`/api/nodes/usage` 和 `/api/hosts` 的读取需要 sudo。`/api/system` 的在线数、CPU、内存和带宽属于面板级指标，只用于平台视图。[用户和用量路由](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/user.py#L127-L246) [节点路由](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/node.py#L137-L197) [系统路由](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/system.py#L14-L74)

## 4. 工程落点与数据归属

建议链路为 `Saber → Gateway → VPN gRPC 服务 → Marzban HTTP API`。新增 `services/vpn` 时，HTTP 适配和模型收在该服务的 `internal/`。新增 `api/proto/vpn/v1` 后由网关泛型桥接映射到 `/blade-vpn/...`，同步登记 OpenAPI。现有项目已有 Hydra 出站 HTTP 适配和 AI 服务通过 System 验证身份的先例。当前工作区已包含 Commerce 模块，核心管理按独立业务域接入。[Go 工作区](../../go.work) [Hydra 客户端](../../services/auth/internal/hydra/client.go#L134) [身份校验](../../services/ai/internal/server/aiserver.go#L130) [Gateway 泛型桥接](../../services/gateway/internal/handler/bridge.go) [OpenAPI 路由覆盖](../../services/gateway/test/openapi_migration_test.go#L27)

Auth/System 继续维护登录、角色与租户；VPN 通过 System 契约确认权限。Marzban 的管理员是服务端技术身份，不同步为 Blade 登录账户，也不向前端转发其 token。

建议最小持久化集合：

- 面板配置保存受控地址、凭据引用和启停状态，平台资源目录独立授权。单面板首期可由环境 Secret 提供凭据。
- 租户面板授权：哪些租户可以访问哪些面板及允许的操作。
- 远端账户归属：tenant_id、panel_id、username 的可信绑定；是否关联 Blade 用户可选，不自动把现有五个账户分配给默认租户。
- 操作记录：操作者、请求 ID、动作、脱敏目标摘要、执行状态及核实结果。

Marzban 继续拥有实际账户配置、配额、流量和节点状态。本地不维护完整账户/节点镜像，首期以远端查询和短时缓存为主。缓存键包含面板、租户及必要的访问范围，返回采样时间，避免跨租户复用结果。

同机部署时选 HK 主机网络中的回环入口或受控本机代理，普通容器的 `127.0.0.1` 指向容器自身。异机部署优先走私网或仅接受 go-blade 服务来源的 HTTPS 入口。管理 API 的来源限制和订阅客户端的访问策略各自配置，8000 继续保持回环监听。客户端固定上游地址和允许的 HTTP 方法与路径，Bearer token 只在服务端缓存，登录故障限频。

## 5. 实施约束

1. **租户授权先于远端调用。** 不信任前端自报 username 或 panel_id；先校验本地绑定，再调用上游。Marzban owner 不替代 Blade 租户。
2. **按动作维护写入契约。** 配额用 bytes，到期用 UTC 时间戳，分别处理 0、null 和缺省。创建、修改和响应状态使用各自枚举。v0.8.4 的用户 `PUT` 在省略 `next_plan` 时可能删除现有计划，传入非空 `proxies` 对象时会删除未包含的协议。即使只改配额或停用，也须先验证现有计划得以保留或明确拒绝更新。[用户更新实现](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/db/crud.py#L408-L497)
3. **写入超时进入结果待核实。** 查询可受控重试，写入由操作记录、确定用户名和回读处理。重置会清除节点用量和现有计划，并可能把已停用账户置为 active。吊销会一起轮换代理凭据。面板提交成功之后仍须单独确认 Xray 生效。[写入路由](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/user.py#L70-L181) [重置与吊销实现](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/db/crud.py#L499-L585)
4. **治理出站请求与秘密。** 复用 `pkg/httpclient` 的超时和熔断，显式关闭写请求的传输重试。Trace 的完整 URL、动态 username 路径指标及 HTTP 错误正文需处理。用户响应 DTO 按权限映射，列表剔除订阅 URL、代理链接和协议凭据。若入库保存凭据，装配专用持久密钥。现场首次登录前核实 Telegram/Discord 登录通知设置，v0.8.4 会把登录失败传入的口令交给启用的通知处理器。[HTTP 客户端](../../pkg/httpclient/httpclient.go#L205) [用户响应模型](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/models/user.py#L261-L288) [登录路由](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/admin.py#L24-L43) [登录通知](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/utils/report.py#L192-L212)
5. **全局配置另设运维权限。** Hosts/Core/节点写操作的影响可能覆盖整个面板，不能让普通租户因有用户编辑权限就获得这些操作。
6. **节点展示与执行权限分开。** 不把订阅过滤等同于数据面节点隔离；多面板也不默认共享实时总配额。

这些是实现阶段必须处理的具体约束，不构成本轮修改远端或业务代码的授权。

## 6. 交付顺序与验收

| 阶段 | 工作 | 验收 |
| --- | --- | --- |
| A — 只读试点 | 从 go-blade 实际部署环境验证 TLS 与登录，使用隔离测试账户验证用户列表、详情、用量和跨租户授权 | 契约对齐，非 sudo 管理员能读取名下测试账户，越权请求被拒绝，凭据与订阅信息脱敏，面板故障可单独降级。 |
| B — 账户管理 | 手动创建、停用/恢复、调整配额和到期，按权限查看原生订阅 | 0/null/枚举正确，保留现有计划和协议，写超时可回查，面板和 Xray 状态都经过验证。 |
| C — 高影响操作 | 流量重置、订阅吊销、账户删除、节点及 Core 运维 | 使用隔离测试资源验证权限、重复执行和数据面影响。 |

实现时为客户端和核心逻辑提供有意义的接口/异常/租户测试，补齐 OpenAPI 路由覆盖；运行所改 Go 模块要求的格式、vet、test，以及 Saber 类型检查与构建。现场写入与数据面验证使用另行确认的测试账户/节点，本轮没有执行。

## 7. 等待确认的方案边界

建议先做 **A 阶段的 HK 单面板试点**。首个验收点是从 go-blade 实际部署位置，以专用非 sudo 账号成功读取一个归属明确的测试账户，并证明另一租户读不到它。现有账户的归属与后续是否调整上游 owner 由运维确认。随后通过 [套餐订阅与增强规划](marzban-service-integration-evaluation-2026-11-17.md) 进入运营发放和商城履约阶段。

本轮更新了评估和现场证据。实际部署网络、带鉴权请求、生产写操作和 Xray 生效仍待验证。
