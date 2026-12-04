# 工单 37：报表引擎选型研究

核对日期：2026-11-09。版本：0.1。状态：研究完成，推荐方案待决策；38/39 尚未实施。

本批只交付现状核对、方案比较、建议契约和后续拆分。本文件没有批准新增服务、购买许可证、接入外部系统或迁移模板；没有启动报表引擎，也没有取得真实报表环境的验收证据。外部资料为下列官方仓库、官方文档和权利人的许可说明，链接中的 `master` 是当日查看位置，落地前仍须固定版本、提交和依赖清单。

## 1. 结论与建议

建议采用“Go Report 业务域 + 隔离渲染器”的边界：Go 负责报表目录、租户、RBAC、数据集授权、版本和操作结果；引擎只处理服务端批准的模板与数据。先做一个列表型中文报表、HTML 预览及一个 PDF 导出的验证，再决定完整产品范围。

在没有证据证明必须兼容存量 UReport XML 的情况下，**推荐先验证 jsreport 作为新引擎候选**。它具备 HTTP 渲染/管理 API、浏览器 Studio 及 PDF/XLSX 路径，适合由 Go 提供已授权数据；代价是产品必须接受 HTML/Handlebars 等模板编辑方式、额外 Node/Chrome 运维及完整发行版商业模板数量限制。[官方 API](https://jsreport.net/learn/api)、[Studio](https://jsreport.net/learn/studio)、[PDF](https://jsreport.net/learn/chrome-pdf)、[XLSX](https://jsreport.net/learn/xlsx)、[发行版许可说明](https://github.com/jsreport/jsreport/blob/master/README.md#licensing)

如果必须保留 UReport 的网页单元格设计体验或已有复杂 XML 模板，则优先做**独立 UReport 受控桥接**的兼容性验证，避免把模板重写混入 38。该方向必须先补齐身份入口、模板和数据源白名单、依赖与许可核对；不能直接把原 `/ureport/**` 全量暴露给 Saber。主仓 Apache-2.0 不等于全部运行依赖具有同一许可：官方 core POM 含 iText 5.5.13，而权利人说明 iText 5 及后续版本实行 AGPL/商业双许可。这会影响闭源交付方案，实际包和已有授权情况尚未知。[UReport 主仓](https://github.com/youseries/ureport)、[core POM](https://github.com/youseries/ureport/blob/master/ureport2-core/pom.xml)、[iText 官方许可说明](https://itextpdf.com/how-buy/AGPLv3-license)

JasperReports Library 适合“开发人员制作打印模板 + 后台稳定渲染”，但其官方常规设计器是 Eclipse 桌面 Studio；Library 不能直接交付当前要求的网页设计入口。网页设计产品及 Server/IO 需独立核对许可和集成范围。因此本轮将其保留为打印优先、可接受离线设计时的候选。[Library 官方说明](https://github.com/Jaspersoft/jasperreports)、[产品版本比较](https://www.jaspersoft.com/resources/jaspersoft-commercial-vs-community-edition)

上述是研究建议，**不是已批准架构**。尤其“网页 Excel 式设计”与“技术人员编辑模板”是否等价尚无产品决定；未决定前，38/39 继续保持 needs-info。

## 2. 两个仓库的实际现状

| 核对项 | 当前代码事实 | 对后续的影响 |
| --- | --- | --- |
| Saber 列表 | [reportlist.vue](../../../Saber/src/views/report/reportlist.vue) 使用 `usePagedList`，按 `name` 查询，显示 `name/createTime/updateTime`；支持单删、批删、刷新 | 页面骨架可复用，DTO 与删除结果需改为新契约 |
| Saber API | [report.ts](../../../Saber/src/api/report/report.ts) 调用 `GET /blade-report/report/rest/list`（current/size/name）和 `POST /blade-report/report/rest/remove`（query.ids） | 这是旧后端接口引用，不能据此认定 Go 已支持 |
| 设计与预览 | 列表按 `website.reportUrl` 拼 `/designer` 或 `/preview`，将行名称拼成 `_u=blade-{name}`，新窗口打开；当前没有创建、导入、保存、版本和参数管理流程 | 名称不是可靠的租户隔离键；需改用后端生成的受控入口和稳定报表 ID |
| 地址配置 | [website.ts](../../../Saber/src/config/website.ts) 仍为 `http://localhost:8108/ureport` | 属于源码默认配置；没有证据表明该地址在目标环境存在，也没有检查或启动该服务 |
| 前端权限 | 当前报表页没有独立设计/预览/删除按钮权限；旧设计文档明确当时保持菜单入口及既有服务端规则 | 新后端能力必须增加真实 RBAC/菜单种子和按钮映射，不能把现状描述成已受精确授权 |
| Go 契约与装配 | 当日检索 `api/proto`、OpenAPI、Gateway、services、部署文件及 `go.work`，未发现报表域服务或旧 `/blade-report/report/rest/*` 路由；日志上报路径里的 `report` 不属于报表引擎 | 38 必须先建契约和业务存储，不能只改页面地址 |
| 既有需求 | [REQ-2026-002](../../../Saber/doc/requirements/REQ-2026-002-element-plus-migration-phase-2.md)、[详细设计](../../../Saber/doc/design/DESIGN-REQ-2026-002-element-plus-migration-phase-2.md) 的迁移范围是保留旧报表行为，不实现外部服务；文档记载当时列表接口 404、真实设计/预览待验收 | 这是历史记录，不是本次访问目标环境得到的结果，也不构成新引擎选型批准 |

已核对工单 [37](../../.scratch/frontend-microservices-integration/draft-issues/37-report-engine-decision.md)、[38](../../.scratch/frontend-microservices-integration/draft-issues/38-report-list.md)、[39](../../.scratch/frontend-microservices-integration/draft-issues/39-report-designer.md)。37 的研究内容足以形成待决材料；38/39 的目标环境、存量模板数和代表模板、当前 Java 组件版本、许可证与导出字体均未知。

## 3. 引擎比较

表内“项目需补”均为本工程的设计判断，不能理解为厂商已提供 Blade TenantID/DataScope 集成。资料核对日期统一为 2026-11-09。

| 维度 | 独立 UReport 2 桥接 | jsreport 完整发行版 | JasperReports Library 自建渲染服务 |
| --- | --- | --- | --- |
| 部署 | 纯 Java、Spring/Servlet 集成，需独立 JVM 应用；不能在 Go 进程内直接复用 [U1] | Node 服务，可用官方 Docker；PDF 路径使用 Headless Chrome，模板需持久化 [J1][J2] | Java Library，需自行提供 HTTP/gRPC 容器、队列和存储 [P1] |
| 许可 | 主仓 Apache-2.0；core POM 有 iText 5.5.13，需对实际运行依赖及 PDF 许可单独确认 [U2][U3][I1] | core 是 LGPLv3；完整发行版的商业项目超过 5 个存储模板适用商业许可规则，不能只看 GitHub 许可证标签 [J3][J4] | Library LGPLv3；Studio、Web Studio、Server/IO 的授权分别核对，不能套用 Library 许可证 [P2][P3] |
| 编辑体验 | 浏览器单元格设计器，与当前旧入口方向最接近 [U1] | 浏览器 Studio，HTML/Handlebars 等模板编辑；不等同于 UReport 单元格交互 [J5][J6] | 官方常规 Studio 为 Eclipse 桌面设计器；网页设计不是 Library 自带 UI [P1][P3] |
| 数据接口 | 有 Spring Bean 数据源及 `ReportProvider`，可做受控数据与存储适配；原接口不包含 Blade 租户/数据权限语义 [U4][U5] | HTTP 渲染可传 `data`；模板对象 ACL 支持 read/edit，不能据此推定业务数据行已隔离 [J7][J8] | 可用 `JRDataSource`/Bean 集合填充；传 JDBC Connection 时会走模板查询，项目建议只提供授权结果集 [P4] |
| 设计器认证 | 所查 `UReportServlet` 是路由分发，未实现 Blade Token 验证；外层安全链仍需项目建立，不能据局部源码断言整个部署无认证 [U6] | authentication 扩展提供 Cookie/Basic/外部授权服务器方案；官方文档将外部授权服务器集成标为 preview，需验证 Hydra/现有登录适配 [J9] | Library 没有本工程网页登录入口；自建管理/模板上传由 Go 认证，若另购网页产品则重新评估 SSO [P1][P3] |
| 输出 | 官方 `ExportManager` 有 HTML/PDF/Excel/Word 接口；实际模板、中文字体和格式保真需样本验证 [U7] | HTML、Chrome PDF、XLSX 等 recipe；XLSX 的模板与编辑规则单独验证，不能把 PDF 布局承诺为同样的 Excel 输出 [J2][J10] | 官方列出 HTML/PDF/Excel/Word 等输出；具体格式和可选模块按锁定版本验证 [P1] |
| 版本与维护证据 | 官方 Releases 页面当日标 Latest 2.2.9；master core POM 是 2.3.0-SNAPSHOT，仍列旧 Spring 等依赖；未核实目标版本、修复分支及维护 SLA，不能写“已停止维护”或“已支持当前 JDK” [U3][U8] | 官方 Releases 当日可见 4.15.0 与依赖/安全修复记录；这证明有发布记录，不证明已适配本工程或不存在漏洞 [J11] | 官方 Releases 当日可见 7.1.1；7.0.0 明确引入模板兼容性变化，需固定编译器/渲染器组合 [P5][P6] |
| 迁移成本判断 | 有存量 XML 时改造较集中；没有存量时仍要维护额外 Java 体系、保护全套设计端点 | 新模板可直接按 Go 数据契约制作；旧 UReport XML 不可按地址改动直接转换 | 需重做 JRXML；若坚持网页设计则需增加另一产品/自研设计器，范围最大 |

jsreport 价格页当日说明 Enterprise 按实例、Scale 覆盖多个实例；本研究不固化报价，评审应按实际模板数、生产/UAT 副本和交付方式确认授权。官方 core 许可与完整发行版商业规则是不同层面；不建议通过改变存储方式推定可以规避授权。[价格与实例规则](https://jsreport.net/buy)、[发行版规则](https://github.com/jsreport/jsreport/blob/master/README.md#licensing)、[core LICENSE](https://github.com/jsreport/jsreport/blob/master/packages/jsreport-core/LICENSE)

## 4. 推荐的最小安全与数据边界（设计提案）

```mermaid
flowchart LR
    A[Saber] --> B[Gateway：登录与精确权限]
    B --> C[Report：目录、版本、运行授权]
    C --> D[业务服务：TenantID 与 DataScope 过滤]
    D --> C
    C --> E[隔离渲染器：批准模板与数据]
    E --> C
    C --> F[Resource：私有结果文件]
```

1. 每份报表用雪花 ID 识别，目录保存 `tenant_id`、业务编码、引擎、引擎内部模板引用、版本、数据集键及审计字段。引擎名称/文件路径只作内部映射，前端不能提交任意 `_u`、模板路径或引擎 URL。目录与模板绑定的 `(tenant_id, id, revision)` 每次校验。
2. 报表服务通过契约 RPC 取得业务服务已按当前身份、TenantID、DataScope 过滤的数据。不能绕过业务服务直接读别的服务私有表，也不能认为在 Go 上下文设置 DataScope 后外部引擎的 SQL 会自动被过滤。首个样板只支持一个后端注册的数据集，参数白名单、类型和范围由服务端定义；不向设计器发送数据库连接串、密码或自由 SQL。
3. 引擎内部管理身份只能由受控适配器使用；租户管理员不获得全局引擎管理员账号。设计会话绑定用户、租户、报表、revision、允许动作及短有效期，每次读写再次校验。原生编辑器若允许切换模板、编辑脚本或数据源，必须连同所有相关 API 建立白名单与资源绑定校验；只保护入口页面不足以满足隔离。
4. 新窗口导航不能附加 Blade Token。建议先以现有认证 Header 调 `POST /designer/session`，服务端设置限定路径的 HttpOnly、Secure 会话 Cookie；再打开返回的同源相对路径。写操作校验 CSRF；路径里的随机会话 ID 只是定位信息，单独持有它不能访问。登出/撤权/租户切换后会话失效，过期返回登录恢复提示，不重放保存。
5. HTML 输出在单独来源或受限 sandbox 容器预览；渲染器不继承业务网段访问和数据库凭据，只允许固定资产来源，限制 CPU、内存、并发、输入行数及超时。模板被当作可执行内容治理；UReport 的 Bean 扩展或 jsreport 的脚本能力都不能作为任意租户代码执行入口。jsreport 官方说明独立进程默认沙箱不提供资源用量限制，其 Docker workers 可提供容器资源限制；是否使用该扩展仍需核对部署权限和版本。[jsreport Docker workers](https://jsreport.net/learn/docker-workers)、[模板引擎与 helper 机制](https://jsreport.net/learn/templating-engines)
6. 缓存键至少含租户、报表 revision、数据集版本、用户/数据权限版本及标准化参数；不能跨用户复用有行权限差异的结果。渲染输出经 Resource 私有附件访问，不返回可绕过业务授权的永久公开 URL。日志仅记录标识、状态、耗时和脱敏摘要，不记录原始数据集或会话凭据。
7. 删除目录与引擎模板通常跨进程，不能假装是一个数据库事务。先做权限检查与可重试删除状态，再清理引擎模板；单项返回 `deleted/already_deleted/cleanup_pending/failed`。超时保留映射和重试信息，不能先删目录而丢失模板定位。按不可重用 ID 保存必要 tombstone，重复删除可判定，不把“未知/别租户 ID”当成已成功删除。

## 5. 最小契约提案及可复核样例

本节全部为**拟定契约**，当前 OpenAPI/Proto 中不存在这些能力。采用引擎后再正式增加 `api/proto/report/v1`、OpenAPI、网关泛型桥接及路由覆盖测试；本研究不提交占位可调用接口。

| 阶段 | HTTP 提案 | RPC/语义 | 权限提案 |
| --- | --- | --- | --- |
| 38 | `GET /blade-report/report/list?current=1&size=10&name=月报` | `ListReports`；服务端分页、name 过滤，返回 `IPage`；最大 size 100 | `report:view` |
| 38 | `GET /blade-report/report/detail?id=...` | `GetReport`；返回目录、参数 schema、revision 和服务端 actions，不返回连接凭据或引擎管理地址 | `report:view` |
| 38 | `POST /blade-report/report/remove` | `DeleteReports`；JSON id 列表及客户端 request_id，限制批量数，逐项结果；不沿用 query.ids 的模糊结果 | `report:delete` |
| 39-预览 | `POST /blade-report/report/preview` | `CreatePreview`；固定 report_id/revision/format/参数；重新获取当前权限数据；小报表有界同步 | `report:preview` |
| 39-预览 | `GET /blade-report/report/content?id=...` | `GetPreviewContent` 或通过 Resource 受权内容访问；鉴权后再取当前租户结果 | `report:preview` + 结果所有者/授权 |
| 39-设计 | `POST /blade-report/report/designer/session` | `CreateDesignerSession`；建立前述 Cookie 会话；入口只返回同源相对路径 | `report:design` |
| 39-设计 | `GET /blade-report/report/design?id=...`、`POST /blade-report/report/design/save` | `GetDesign/SaveDesign`；引擎类型、内容格式白名单、base_revision CAS，保存成功生成新 revision | `report:design` |

权限名为待批准提案，前端按钮对应 `report_view/report_delete/report_preview/report_design`，需随实际菜单、后端精确权限和角色种子一起建立，不能只加前端隐藏逻辑。`actions` 是显示提示，服务端仍逐次校验。全部雪花 ID 在 JSON 中为 string；RPC 用 int64，网关 VO 用 `snowflake.ID`。租户只取已认证上下文，正文没有可供越权指定的 tenant_id。

### 5.1 列表/详情

请求示意：`GET /blade-report/report/list?current=1&size=10&name=%E6%9C%88%E6%8A%A5`，携带既有 `Blade-Auth` 与 `Blade-Tenant-Id` Header。示例 ID 为合成数据。

```json
{
  "code": 200,
  "success": true,
  "msg": "操作成功",
  "data": {
    "records": [{
      "id": "1890000000000000001",
      "name": "部门月报",
      "engine": "jsreport",
      "revision": 3,
      "state": "ready",
      "create_time": "2026-11-09 10:00:00",
      "update_time": "2026-11-09 11:00:00",
      "actions": ["preview", "design", "delete"]
    }],
    "total": 1,
    "size": 10,
    "current": 1,
    "pages": 1
  }
}
```

详情增加 `dataset_key: "department-monthly-v1"` 和参数定义，例如 `month` 是必填 `YYYY-MM`、最长 7 字符；服务端限制可查询月份。不要支持浏览器传任意列名、数据集 URL、SQL 或用户/部门权限范围。

### 5.2 删除及部分失败

```json
{
  "ids": ["1890000000000000001", "1890000000000000002"],
  "request_id": "sample-report-delete-01"
}
```

```json
{
  "code": 200,
  "success": true,
  "msg": "批量操作已处理，请核对逐项结果",
  "data": {
    "affected": 1,
    "results": [
      {"id": "1890000000000000001", "state": "deleted", "retryable": false},
      {"id": "1890000000000000002", "state": "cleanup_pending", "retryable": true, "message": "模板清理待重试"}
    ]
  }
}
```

外层成功仅表示批次已处理，前端必须依据逐项状态显示成功/待清理，失败项保留可重试状态。引擎故障不能反馈“全部删除成功”。未授权整批请求走统一 403；别租户/不存在的单项用同一种 `not_found`，不泄露存在性。相同 request_id 与相同正文重放返回原结果；相同键不同正文返回冲突；重试 pending 要有明确的独立清理动作或新请求，不能把重放误当新尝试。

### 5.3 预览与设计会话

```json
{
  "report_id": "1890000000000000001",
  "revision": 3,
  "format": "html",
  "parameters": {"month": "2026-10"}
}
```

```json
{
  "code": 200,
  "success": true,
  "msg": "操作成功",
  "data": {
    "preview_id": "1890000000000000091",
    "revision": 3,
    "content_path": "/blade-report/report/content?id=1890000000000000091",
    "expires_in": 300
  }
}
```

此 `content_path` 仍要求会话或 Header 鉴权，不是持有 URL 即可访问的签名链接。`revision` 已过期返回 409，不静默改为新模板。无效参数返回 400，无权访问 403，未知/别租户 ID 统一 404，引擎未配置/不可用 503，超时 504；未知内部异常统一安全提示。

设计会话请求为 `{"report_id":"1890000000000000001","base_revision":3}`；响应数据建议为 `{"entry_path":"/blade-report/designer/sessions/example-session","expires_in":300,"base_revision":3}`，同时由服务端设置限定路径 Cookie。会话 ID 不代替 Cookie/用户验证，不能把 access_token、refresh_token 或引擎管理密钥放进 URL。原生 UReport/jsreport Studio 的 API 与路径不同，这里的端点是项目适配层提案，不能直接转发全部厂商 API。

保存请求最小字段为 `report_id/base_revision/content_format/content`。以 jsreport 为例，content 应是明确白名单的 `html-handlebars` 模板，而非任意 Node 项目；以 UReport 为例仅接受验证后的 XML 与允许的数据源/Bean 引用。成功返回新 revision，冲突保留用户输入供比较。确切字段大小、模板校验器与引擎集成应由 39 的设计工单验证后冻结。

## 6. 38/39 拆分建议

原 38 的 2–4 人日、39 的 5–9 人日是未选型前估计；不包含下表新发现的 SSO、模板安全和兼容验证成本。完成第一个验证后重新估算，不把原估算作为当前交付承诺。

| 子项提案 | 依赖 | 单一交付与退出条件 |
| --- | --- | --- |
| 38-A：目录契约与租户存储 | 引擎/版本候选、06 | Proto/OpenAPI、目录及权限种子、真实分页/detail；双租户和最小权限自动测试通过；没有模板时返回真实空列表 |
| 38-B：引擎目录映射与删除 | 38-A、代表模板与实际引擎 | 稳定 ID 映射、一次性目录导入规则、删除状态机和重试；引擎不可用、部分成功、并发/重复删除、未知/跨租户 ID 有证据 |
| 38-C：Saber 列表闭环 | 38-A/B | 新 API/DTO、权限按钮、分页筛选、逐项删除反馈；取消/失败保留查询与选择；正式业务验收另执行 |
| 39-A：一个受权数据集与预览 | 38-A/B、业务数据所有者 | 固定数据集、参数 schema、TenantID/DataScope 实时过滤、HTML 预览；两个用户权限不同且结果不串缓存 |
| 39-B：设计入口与会话 | 39-A、编辑体验决定、认证方案 | 同源安全会话及完整原生 API 白名单；过期、登出、切租户、直接改模板 ID、CSRF 与跨域/iframe约束验证 |
| 39-C：保存与版本冲突 | 39-B | 一种模板类型、校验后的保存、CAS revision、失败保留草稿、并发编辑冲突；不可跨租户引用模板/资源 |
| 39-D：一种 PDF 输出 | 39-A/C、字体/许可决定 | 单个中文样板、页码与字体、下载鉴权、限制与超时；通过后再另拆 XLSX/Word/复杂交叉表 |
| 后续独立项 | 首轮验收之后 | 大报表异步任务/取消、调度、订阅邮件、图表、导出格式扩展和批量模板迁移均另定范围及估计 |

每个实现项仍须遵守现有 context、中文 Godoc、pkg 复用、统一响应、雪花 ID、契约优先和网关桥接要求。真实目标环境测试应涵盖两租户、普通/管理用户、撤权、引擎不可用、无数据、重复删除、特殊字符名称、中文字体、存储故障和保存冲突；没有执行环境时保持未执行，不能由静态源码或 type-check 推断通过。

## 7. 开工 38/39 前的待决问题

| 决策/资料 | 建议默认值 | 缺少时的影响 |
| --- | --- | --- |
| 是否有必须保留的 UReport XML、模板数及代表样本 | 先盘点，不假定存在或可自动迁移 | 不能决定是否值得维护 UReport 桥接，不能估迁移量 |
| 设计者是技术人员还是业务人员；必须网页单元格设计吗 | 新建候选先用技术模板设计验证 | 决定 jsreport 是否满足产品能力，Jasper 桌面设计能否接受 |
| 允许的部署栈和维护责任 | Go 业务域 + 独立私有渲染服务 | 没有 JVM/Node/Chrome 运维与补丁负责人时不能选对应方案 |
| 实际商业授权及交付模式 | 按固定版本、依赖、实例数与权利人条款确认 | UReport iText、jsreport 发行版、Jaspersoft 附加产品均不能只凭仓库标签通过 |
| 首个数据域、参数、必需导出格式和数据量 | 一份部门月度列表，HTML + PDF，有限行数 | 没有可执行样板，无法评估保真/资源预算与 DataScope |
| 可接入验证环境和同源入口/SSO | 不使用生产数据；受控同源入口 | 无法证明设计器保存、跨域、会话失效与跨租户安全 |
| 是否需要调度/邮件/大报表 | 首轮不纳入 | 若需要须增加异步作业和额外权限/运维工单 |

## 8. 研究方法与一手资料

执行了本地源码/契约/需求静态核查及官方网页检索、源码阅读。未运行外部系统，未执行端到端业务验收，未扫描实际部署依赖，未获取模板或许可证。UReport 官方 GitHub 页面部分日期省略年份且分支 POM 与 release 版本不同，因此本文不据此给出最后维护年份；jsreport/JasperReports 发布页仅是当日观察，落地时须再次确认版本与支持周期。以下所有资料核对日期均为 **2026-11-09**。

| 编号 | 一手来源 | 本文使用的事实 |
| --- | --- | --- |
| U1 | [youseries/ureport README](https://github.com/youseries/ureport) | Java/Spring、网页设计器、Servlet 集成方向 |
| U2 | [UReport LICENSE](https://github.com/youseries/ureport/blob/master/LICENSE.txt) | 主仓 Apache-2.0 |
| U3 | [UReport core POM](https://github.com/youseries/ureport/blob/master/ureport2-core/pom.xml) | 2.3.0-SNAPSHOT 及 Spring/iText 等声明；不代表目标部署包 |
| U4 | [SpringBeanDatasourceDefinition](https://github.com/youseries/ureport/blob/master/ureport2-core/src/main/java/com/bstek/ureport/definition/datasource/SpringBeanDatasourceDefinition.java) | Bean 数据源扩展 |
| U5 | [ReportProvider](https://github.com/youseries/ureport/blob/master/ureport2-core/src/main/java/com/bstek/ureport/provider/report/ReportProvider.java) | load/list/save/delete、prefix 扩展接口；未定义 Blade 租户语义 |
| U6 | [UReportServlet](https://github.com/youseries/ureport/blob/master/ureport2-console/src/main/java/com/bstek/ureport/console/UReportServlet.java) | 所查入口的分发与异常行为；不能据此覆盖外层安全链 |
| U7 | [ExportManager](https://github.com/youseries/ureport/blob/master/ureport2-core/src/main/java/com/bstek/ureport/export/ExportManager.java) | HTML/PDF/Excel/Word 方法 |
| U8 | [UReport Releases](https://github.com/youseries/ureport/releases) | 当日页面标识的发布版本；不外推 SLA |
| I1 | [iText AGPL/商业许可说明](https://itextpdf.com/how-buy/AGPLv3-license) | iText 5 及后续许可模式 |
| J1 | [jsreport Docker](https://jsreport.net/learn/docker) | 官方镜像、配置与模板持久化 |
| J2 | [jsreport Chrome PDF](https://jsreport.net/learn/chrome-pdf) | Headless Chrome PDF 与字体/分页设置 |
| J3 | [jsreport-core LICENSE](https://github.com/jsreport/jsreport/blob/master/packages/jsreport-core/LICENSE) | core LGPLv3 |
| J4 | [jsreport README Licensing](https://github.com/jsreport/jsreport/blob/master/README.md#licensing)、[购买页](https://jsreport.net/buy) | 完整发行版模板数量/实例许可规则 |
| J5 | [jsreport Studio](https://jsreport.net/learn/studio) | 浏览器 UI、渲染 profile 可包含输入数据的事实，需控制调试数据暴露 |
| J6 | [Templating engines](https://jsreport.net/learn/templating-engines) | HTML/Handlebars 等模板、helper 和模块能力 |
| J7 | [jsreport API](https://jsreport.net/learn/api) | 渲染 data、模板和 OData CRUD；项目不会原样开放 |
| J8 | [Authorization](https://jsreport.net/learn/authorization) | 对象 read/edit 与目录继承；不是业务数据行权限 |
| J9 | [Authentication](https://jsreport.net/learn/authentication) | Cookie/API 认证与授权服务器功能的 preview 状态 |
| J10 | [XLSX recipe](https://jsreport.net/learn/xlsx) | XLSX 模板/Handlebars 路径及能力边界 |
| J11 | [jsreport Releases](https://github.com/jsreport/jsreport/releases) | 当日发布与依赖修复记录 |
| J12 | [Docker workers](https://jsreport.net/learn/docker-workers) | 默认沙箱资源限制边界、独立容器选项 |
| P1 | [JasperReports README](https://github.com/Jaspersoft/jasperreports) | Java Library、桌面 Studio、输出与产品区分 |
| P2 | [JasperReports LICENSE](https://github.com/Jaspersoft/jasperreports/blob/master/LICENSE) | Library LGPLv3 |
| P3 | [Jaspersoft 版本比较](https://www.jaspersoft.com/resources/jaspersoft-commercial-vs-community-edition) | Library/Studio 与商业网页产品的许可范围不同 |
| P4 | [JasperReports Data Source 官方样例](https://jasperreports.sourceforge.net/sample.reference/datasource/README.html) | JRDataSource 与 JDBC Connection 的填充路径 |
| P5 | [JasperReports Releases](https://github.com/Jaspersoft/jasperreports/releases) | 当日可见版本 |
| P6 | [JasperReports 7.0.0 Release](https://github.com/Jaspersoft/jasperreports/releases/tag/7.0.0) | 编译模板/源模板兼容性变化 |

本文没有引用第三方测评来支持能力、许可或维护结论。费用、支持周期和目标版本的法律适用性保留给采用方案时按实际软件清单确认；这些未知不妨碍本次研究交付，但阻止将推荐直接标记为已实施。
