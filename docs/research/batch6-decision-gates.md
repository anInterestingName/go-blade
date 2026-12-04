# Batch 6：报表样板、客户端模型与 API Scope 决策材料

核对日期：2026-11-10。版本：0.1。关联工单：[57](../../.scratch/frontend-microservices-integration/issues/57-report-sample-and-adoption-gate.md)、[58](../../.scratch/frontend-microservices-integration/issues/58-client-model-decision.md)、[59](../../.scratch/frontend-microservices-integration/issues/59-api-scope-decision.md)。

58/59 的本地范围梳理和可执行建议已交付，产品选择尚未确定；32/33 保持 needs-info。57 已实跑合成数据边界样板，候选引擎、设计器认证和保存未运行。本文没有批准引擎、商业授权、Hydra 全面切换或以 RBAC 取消 Scope，也没有新增生产 API。

源码以当前工作区为准。后端 HEAD 为 `1148c3a4ee4530f550c9ea03e724e361e04f236f`，存在既有未提交实现；不能仅按 HEAD 判断功能。只读核对及样板使用合成数据，没有接入外部账号或旧业务库。

## 57：已运行的样板和仍需确定的门槛

### 输入登记

| 项目 | 当前事实或待确认项 | 本轮处理 |
| --- | --- | --- |
| 必须兼容历史 UReport XML 吗 | 未给出代表 XML、模板数量或兼容清单 | 未声称兼容；任何引擎采用前仍需明确是否为硬约束 |
| 必须有网页单元格设计吗 | 旧页面打开 `/designer`，这不能证明 HTML/Handlebars 编辑可替代其交互 | 需要确认可接受技术模板编辑，还是必须保留单元格设计 |
| 首个数据集 | 先用“部门月报”：月份、项目名、数量，全部为合成数据 | 不读取业务私有表；只验证数据过滤和渲染输入形状 |
| 允许部署栈 | 尚未确认增加独立 Node 引擎或受控 Java 桥接 | 仅固定候选版本，不安装引擎、不改部署 |
| 候选环境 | 本机未发现 Saber 的 `node_modules/jsreport`；主任务确认现有镜像没有 jsreport | Docker 已由主任务启动；最终阻塞是候选未部署及体验/兼容边界待定，不能沿用启动前的 daemon 错误 |

原页面和 API 的真实入口见 [reportlist.vue](../../../Saber/src/views/report/reportlist.vue)、[report.ts](../../../Saber/src/api/report/report.ts)、[website.ts](../../../Saber/src/config/website.ts)。仍是旧 `/blade-report/report/rest/*` 和 UReport 外链，不是 Go 报表能力。本文复用 [37 的研究](report-engine-selection.md)，不重复通用选型。

### 可重跑的数据边界样板

样板放在 [.scratch/report-sample](../../.scratch/frontend-microservices-integration/report-sample/sample_test.go)，不属于业务模块。使用仓库已有 `github.com/glebarez/sqlite v1.11.0` 和真实 `pkg/tenant.TenantPlugin`、`pkg/database.DataScopePlugin`，没有自写租户过滤替身。

从仓库根目录执行：

```powershell
Push-Location .scratch/frontend-microservices-integration/report-sample
go test ./sample_test.go -count=1 -v
go vet ./sample_test.go
Pop-Location
```

实测环境：Windows/amd64、Go 1.26.4；未安装新依赖。`TestReportBoundarySample` 通过，四行合成数据中，租户 A 本部门只得到 ID 1、2；显式请求同租户其他部门 ID 3、其他租户同部门 ID 4 为空；本人范围只得到 ID 1；拒绝范围为空。输入投影仅发送 `label/count`，不包含租户、创建人或数据库连接信息。[实际日志](../../.scratch/frontend-microservices-integration/report-sample/boundary-test.log)

产物：

- [candidate-request.json](../../.scratch/frontend-microservices-integration/report-sample/candidate-request.json)：准备交给 jsreport HTTP Render API 的 `template + data`，模板为 Handlebars、recipe 为 `html`；尚未发送给候选引擎。
- [boundary-preview.html](../../.scratch/frontend-microservices-integration/report-sample/boundary-preview.html)：Go `html/template` 生成的本地数据样板，页面明确标注引擎未运行。它仅展示过滤后的两行，不是 jsreport 渲染通过证据。

过滤上下文在样板中由测试构造；它没有验证登录、服务间 RPC 或真实报表数据授权解析。这些必须在正式纵向切片中验证。原型不用来证明 MySQL、UReport 兼容、HTML 外观保真或正式浏览器验收通过。

### 固定候选及下一次运行的退出条件

在“无历史 XML 兼容硬约束且接受 HTML 模板编辑”的前提下，建议验证 `jsreport/jsreport:4.15.0`，不是 `latest`。官方 Docker 文档明确列出该 tag；正式试跑还须记录实际 image digest 和容器内版本，目前无安装包，因此不能填造 digest、SBOM 或实际运行版本。[官方 Docker](https://jsreport.net/learn/docker)、[4.15.0 发布记录](https://github.com/jsreport/jsreport/releases/tag/4.15.0)

本次候选只取 HTML recipe，不加入 PDF/Chrome 字体保真、XLSX 或 Word 导出验收。默认镜像仍可能携带其他扩展，不能把“仅测 HTML”写成“没有 Chrome 依赖”。HTML recipe 的定义见[官方文档](https://jsreport.net/learn/html)。完整发行版的 4.15.0 README 说明超过 5 个存储模板的商业项目另看商业授权；实例数、UAT 使用者和交付方式仍需核对，不能通过一次内联渲染推定正式授权已满足。[固定版本许可说明](https://github.com/jsreport/jsreport/blob/4.15.0/README.md#licensing)、[官方实例规则](https://jsreport.net/buy)

| 下一轮检查 | 本轮结果 | 必须取得的证据 |
| --- | --- | --- |
| 一份模板保存、再次读取、HTML 预览 | 未执行 | 候选容器版本/digest、保存响应、模板内容哈希及 HTML 响应；仅写 JSON 文件不算保存 |
| 设计入口认证 | 未执行 | 未登录拒绝、合法租户会话可进、过期/撤权后拒绝；不能仅验证 Studio 自带登录页 |
| 跨租户模板与数据访问 | 数据输入边界样板通过；候选层未执行 | 两租户目录和设计会话、替换报表 ID/版本/模板 ID 均拒绝，模板列表不可枚举其他租户 |
| 引擎不可用 | 未执行 | 停本轮隔离引擎后，受控预览返回 503；超时有界且不暴露引擎地址/堆栈 |
| 保存冲突 | 未执行 | 两个设计会话使用同一 base_revision，后保存者 409 且保留输入 |

jsreport authentication 扩展的 Cookie/Basic 和外部授权服务器功能是厂商能力；后者官方仍标 preview，不能据此宣称已有 Blade 租户/会话适配。[官方认证说明](https://jsreport.net/learn/authentication)

建议首期是“一份部门月报、一种 HTML 模板、一份有界授权数据集、同源受控预览、设计保存版本”。Go 负责租户、角色、DataScope、版本和结果；浏览器不拿引擎管理账号，也不直连管理 API。未经体验/兼容选择，38/39 不新增生产实现票或新估算。

模型确定后细拆为：38-A 目录列表与详情；38-B 带清理状态的逐项删除；39-A 受权 HTML 预览；39-B 绑定租户/用户/报表的设计会话；39-C CAS 保存版本。每片独立具备拒绝例和失败恢复；更复杂导出另列。现有 37 研究已经提出这些边界，本次只提供样本和验证门槛。

## 58：推荐协议客户端，经 Auth 受控管理

### 当前事实

当前页面的实际含义更接近 OAuth 客户端，而非普通应用目录：存在授权类型、scope、回调 URI、access/refresh 秒数和 secret。来源：[client.vue](../../../Saber/src/views/system/client.vue)、[client.ts](../../../Saber/src/api/system/client.ts)。

| 当前字段/行为 | 已实现的前端事实 | 新模型需处理的缺口 |
| --- | --- | --- |
| `clientId/clientSecret` | 新建/编辑都要求 secret；列表拿到 secret 后在前端掩码；查询还支持 secret | 列表/详情不能返回原 secret；删除 secret 查询；公共客户端不能要求 secret |
| `authorizedGrantTypes` | 默认 `refresh_token,password,authorization_code`，自由文本 | 协议客户端必须使用服务端枚举及组合校验；首期排除 password/implicit |
| `scope` | 默认 `all`，自由文本 | 注册 scope 白名单及最大授予范围，不把 scope 等同业务 RBAC action |
| `webServerRedirectUri` | 必填自由文本 | 精确 URI 列表、HTTPS/受限本地开发例外、禁止通配符；由 Auth 校验 |
| access/refresh validity | 页面数值输入 | 是否按客户端覆写及范围需明确，不能直接映射现有本地 JWT 全局秒数 |
| `resourceIds/authorities/autoapprove` | 旧页面字段 | 不能机械映射到 Hydra；首期不接受任意 authority，也不静默批准 consent |
| `additionalInformation` | 自由文本 | 仅白名单描述/元数据，禁止容纳 secret 或任意协议配置 |
| list/detail/submit/remove | 前端仍引用 `/blade-system/client/*` | 当前 Gateway/Proto 没有这组契约或客户端持久化实现；UI 存在不等于接入完成 |

Auth 已有 Hydra Login/Consent/Logout challenge 适配，但 [`hydra.AdminClient`](../../services/auth/internal/hydra/client.go) 只定义六个 challenge 方法，没有客户端 CRUD 或凭据轮换；[`ServiceContext`](../../services/auth/internal/svc/servicecontext.go) 仅在配置 Admin URL 时创建适配器。Gateway 有 JWKS/本地 JWT 配置，不能据此认定完整 OIDC 浏览器流程已完成。具体见 [Auth 逻辑](../../services/auth/internal/logic/hydralogic.go)、[Gateway 配置](../../services/gateway/internal/config/config.go)。

[ADR-0001](../adr/0001-adopt-ory-hydra-for-oauth2-oidc.md) 页首仍为 **Proposed**。正文“我们决定”是提案内容，不能覆盖页首状态。本轮未修改 ADR。

### 两个候选的完整边界

| 维度 | 内部应用元数据 | OAuth/OIDC 协议客户端（推荐） |
| --- | --- | --- |
| 目的 | 记录应用名、负责人、环境、状态和调用方映射 | 管理真正参与授权服务器协议的 public/confidential 客户端 |
| 租户 | `(tenant_id, app_id)`，服务端取租户；跨租户列表只给明确平台角色 | 本地 `(tenant_id, record_id)` 绑定不可变 Hydra client_id；不依赖 Hydra 自带客户端列表提供租户隔离 |
| 管理角色 | 当前租户显式 `app:*` 权限提案；平台身份不隐式拥有所有应用 | 当前租户 `client:view/create/edit/delete/rotate` 提案，平台跨租户另显式授权；协议参数白名单仍由平台控制 |
| 凭据 | 首期不创建可认证凭据；若需要 API Key 是独立能力及用途，不叫 OAuth secret | public 无 secret；confidential 仅创建/轮换一次展示；Auth 经安全通道代理，列表详情只回 `has_secret/fingerprint/rotated_at` |
| 回调 | 元数据不产生授权回调；网址只是展示信息 | 服务端精确白名单、环境隔离、不允许任意 scheme/通配符；变更记录审计 |
| 轮换 | 没有凭据就没有伪“轮换”按钮 | 首期短暂停用并立即替换一个 secret；如需双 secret 过渡必须按锁定 Hydra 版本另验证，不能承诺现有适配器已支持 |
| 删除副作用 | 归档元数据并检查业务引用，不吊销当前用户 JWT | 先禁用并阻止新授权，再清理注册记录；已有令牌/授权会话是否撤销必须通过实际 Hydra 版本验证并显式执行，不推定删记录就吊销已签发 JWT |
| 代价 | 需移除/改名旧 OAuth 字段，另立协议客户端票；属于32范围调整 | 增加 Hydra 运维、本地归属映射、受控 Admin 适配及凭据处理，成本更高但匹配旧页面目的 |

推荐协议客户端模型，依据是旧字段明确描述授权协议，内部元数据难以兑现现有页面。推荐不等于批准 Hydra；必须先确认协议能力是否仍为本轮需求。若选择元数据，32需按范围调整重写，不能交付无实际认证效果的 secret CRUD。

官方说明 public 客户端不持有 secret，SPA 使用 PKCE；`token_endpoint_auth_method=none` 表示 public。[Ory 官方客户端指南](https://www.ory.com/docs/hydra/guides/oauth2-clients)。这是协议候选语义，本项目当前未实施。

### 32 的最小纵向片提案

先做一个 **confidential Web 应用注册闭环**：租户管理员经 Gateway → Auth → 锁定版本的 Hydra 创建客户端；只允许 `authorization_code`，可选批准 `refresh_token`，白名单 `openid/profile`（最终列表仍待确认）；list/detail只返元数据；一次展示 secret；更新精确 redirect；禁用/删除及失败恢复。浏览器不拿 Hydra Admin 地址/管理凭据，不能提交 tenant_id、任意 grants/authority。

验收必须实跑：租户 A 创建及回读、租户 B 用相同业务名可创建但看不到 A 的记录；猜 A 的 record_id/client_id 不可读取/改写；只读角色不能创建/轮换/删除；刷新页面不能再次取 secret；重复提交不多建客户端；Hydra 失败返回安全错误且保留本地操作状态；一次真实授权码交换验证注册配置生效；禁用后新授权被拒绝；现有 token 的处置与已批准策略一致。

这片涉及外部协议环境，须模型选择后再估算；公共 SPA 客户端和轮换过渡作为后续独立片。32 原估算4–7人日不应直接当当前承诺。

与 [30 社交提供方](../../.scratch/frontend-microservices-integration/draft-issues/30-social-login-linking.md) 的关系：30处理上游第三方身份及本地账号关联，本票处理我方下游协议客户端；彼此不能计为完成，也不自动加入硬依赖。与 [52 浏览器 PKCE](../../.scratch/frontend-microservices-integration/draft-issues/52-oidc-pkce.md) 的关系：public 客户端是52的环境准备之一，但注册客户端不包含 state/nonce/PKCE、Consent 和退出的浏览器闭环；52仍独立待决。

待确认：32究竟需要协议客户端还是仅应用目录；若前者，是否接受 Auth 代理 Hydra、首个 confidential 应用及其环境、允许 scope、secret轮换停机窗口、禁用/删除对存量 token 的要求。选择前32保持 needs-info。

## 59：独立动态策略建议作为额外收紧层

### 当前已实现与未实现

真实路由依据 [`routes.go`](../../services/gateway/internal/handler/routes.go)，访问声明依据 [OpenAPI](../../api/openapi/openapi.yaml)，精确比较依据 [`authorization.go`](../../services/gateway/internal/handler/authorization.go) 和 `pkg/middleware`。示例不是新接口：

| 方法、路径 | 当前动作/语义 |
| --- | --- |
| `GET /blade-system/user/list` | `user:list`，业务层再按租户/DataScope过滤 |
| `POST /blade-system/user/submit` | 入口允许 `user:add` 或 `user:edit`，处理器按是否带ID再检查准确动作 |
| `GET /blade-system/user/export` | `user:export`，与列表共用数据范围 |
| `POST /blade-system/role/grant` | `role:grant`，授予菜单按钮权限；不是独立 API 策略分配 |
| `GET /blade-ai/prompt/list` | `ai:prompt:view` |
| `POST /blade-ai/prompt/publish` | `ai:prompt:publish` |
| `POST /blade-resource/attach/bind-storage` | 同时需要 `oss:add` 和 `attach:delete` |

登录后网关实时读取当前用户状态、角色和部门；普通角色按钮权限可缓存五分钟，由共享 MQ 广播失效；关闭 MQ 不启用该缓存。Memory Broker不能跨进程广播。现有超级管理员可豁免 action，但身份仍实时校验。[当前安全边界](../rbac-hardening.md)

旧 [apiscope.vue](../../../Saber/src/views/authority/apiscope.vue) 维护 `menuId/scopeName/resourceCode/scopePath/scopeType/remark`，使用 `api_scope_type` 字典，前端管理入口判断 `api_scope_setting`；[scope.ts](../../../Saber/src/api/system/scope.ts) 仍引用 `/blade-system/api-scope/{list,detail,submit,remove}`。当前 Go 路由/Proto/种子未实现这些API和规则执行。旧字段没有明确的 HTTP method、allow/deny、优先级、角色分配语义；不能猜测数字 scopeType 的含义后恢复执行。[role.vue](../../../Saber/src/views/authority/role.vue) 当前授权是菜单与DataScope，没有独立 API Scope 分配回读。

独立策略才解决的明确场景是：同一租户两个普通角色都被赋予 `user:export`，运营要在不改代码/不改共享菜单 action 的情况下，临时禁止“外包角色”使用 `GET /blade-system/user/export`，保留员工角色；若用户同时有两角色，仍要求外包禁止生效。现有多角色 action 并集无法表达这种显式拒绝。**这是假设场景，需用户确认是否真实存在**；若没有运行时收紧需求，保留第二套授权的运维和解释成本可能超过收益。

### 方案选择与推荐

| 方案 | 影响 |
| --- | --- |
| 保留独立 API 策略（有上述需求时推荐） | 以当前 RBAC 为基础，只能额外收紧，不能授予缺失的 action；新增策略归属、角色分配、执行和审计。首期只管一个注册路由，不开放任意路径表达式 |
| 仅保留现有 RBAC | 不增加第二套匹配和缓存；所有变化通过既有角色菜单授权/代码路由动作完成，不能表达独立 deny。必须明确记录33范围调整或取消决定，旧入口从发布路径排除并纳入43核对；不能标33“已实现” |

推荐将“保留且只收紧”的语义作为33候选，先确认确有动态 deny 需求；没有需求则建议选择RBAC方案并显式批准范围调整。当前未变更权限执行链、未隐藏旧入口、未取消33。

### 若保留，首期执行语义必须一次写清

1. **匹配**：服务端受控路由目录标识 `route_id + exact HTTP method`，绑定实际注册路径。首片只允许 `GET /blade-system/user/export`；拒绝通配符、正则、query/fragment匹配、URL任意解码及未知路由。`resourceCode` 是策略标识，不与 RBAC action 或 OAuth scope 等同。旧 `scopePath/scopeType` 只能显式迁移到目录枚举，不能直接执行。
2. **租户与启用**：策略和角色分配归属当前认证租户；记录版本并审计。每个路由独立选择是否启用附加策略：未启用时保持当前 RBAC；启用后，无匹配有效角色规则即拒绝。公开登录/探针及策略管理自身不在首片管理目录，不得动态锁死入口。
3. **固定优先次序**：先验证登录、租户、账号和当前 RBAC；RBAC拒绝时立即拒绝。附加层中任一有效角色命中 deny 即拒绝；没有deny且至少一个allow才放行；否则拒绝。deny优先于allow，不引入可反转deny的数字优先级；多allow只影响审计命中说明，按策略ID稳定排序。首片对超管也遵守附加deny；配置管理通道由不受本片管理的显式管理权限保护，不能用默认超管绕过破坏临时禁用。
4. **分配与回读**：独立 `scope:view/manage/grant` 仅为提案动作；修改与全量角色分配均带 base_revision。读回有效规则、已分配 role_ids 和revision；空角色列表是清空分配，不能自动关闭路由管理。非法/别租户角色在写前拒绝；删除最后allow后仍按无匹配拒绝。
5. **撤权与跨副本**：首个敏感路由每次向System查询当前策略/分配，不建立新的策略缓存。提交后所有Gateway下次请求都读取新版本，System不可用返回503，不能使用旧allow。现有action缓存的五分钟TTL不能当新策略的即时撤权保障。未来要缓存必须另做共享事件、修订版本校验和事件丢失处理，不能仅声称Memory广播有效。
6. **边界**：这层只控制HTTP操作能否调用；通过后仍由业务服务执行TenantID和DataScope。内部gRPC可信网络/调用者认证不因该策略自动解决。日志记录tenant、route、policy/revision、effect和脱敏身份，不包含Token。

| 请求例 | 当前 RBAC | 附加策略 | 提案结果 |
| --- | --- | --- | --- |
| A租户员工，GET导出 | 有 `user:export` | 路由启用，员工allow | 允许，业务数据范围继续生效 |
| A租户外包，GET导出 | 有 `user:export` | 外包deny | 403 |
| A租户同时有员工/外包 | 有 `user:export` | 员工allow、外包deny | 403，deny优先 |
| A租户无匹配角色 | 有 `user:export` | 路由启用、无匹配 | 403 |
| A租户未开启此路由策略 | 有 `user:export` | 无管理配置 | 延续现有RBAC行为 |
| A租户角色仅有allow、无action | 无 `user:export` | 员工allow | 403，不能扩大基础权限 |
| B租户提交A的policy/role ID | 任意 | 归属不符 | 读为统一不存在、写拒绝；不触碰A |
| 两Gateway已观察allow，System提交deny | 有 `user:export` | 下一请求读取新revision | 两者下一次都403；System断开则503 |

### 33的最小可独立验证片及43影响

第一片只包含一条已存在导出路由、exact method匹配、allow/deny、当前租户角色全量分配及回读、无缓存策略求值、审计和Saber完整读写；不是先交付无执行效果的CRUD。必须通过同上8类真实请求，额外测试CAS冲突、越权管理、删除/清空allow、同租户多角色以及两Gateway撤权。先单片重新估算，再决定是否增加路径模式、更多资源、条件表达式或缓存。

43须将真实请求效果列入独立验收，而非把策略表单保存或OpenAPI路径存在计为完成。若选择RBAC方案，43必须登记33排除及旧scope入口不会触发；若选择保留，43保持33为未完成前置。待确认项是动态deny场景是否存在、是否接受只收紧/deny优先/启用后默认拒绝/超管同样受限，以及首条导出路由范围。32、33的实现状态都未因此材料而改变。


## 2026-11-10 已确认更新

用户已选择jsreport HTML候选验证、Auth代理Hydra的协议客户端及保留独立收紧策略。上述待决文字保留为提案历史，当前决定、真实引擎与协议样板证据见[已确认记录](batch6-confirmed-decisions.md)。32/33正式票已发布，尚未实现；用户已要求结束代理测试，后续自行验收。
