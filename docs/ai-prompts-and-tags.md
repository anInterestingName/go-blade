# 标签与 AI 提示词（Batch 4B）

工单24–28的业务入口由 Gateway 提供，完整请求和响应见 [OpenAPI](../api/openapi/openapi.yaml)。标签归 System，提示词草稿和发布版本归 AI；AI 通过 System `GetUser` RPC 获取实时权限和数据范围，不读取系统业务表。

## 配置与部署

新增 `services/ai` 工作区模块，HTTP 默认8892、gRPC默认9005。使用本地配置可运行 `go run ./services/ai/cmd/api -config-mode local -f services/ai/etc/ai.yaml`；Nacos薄配置和服务配置分别位于 `deploy/nacos/bootstrap-dev.yaml` 与 `deploy/nacos/dev/ai-api-dev.yaml`。

Nacos 配置文件需要先发布到引导文件对应的命名空间与分组，本地存在模板不代表远端已配置。AI 的缺失检查、补发命令和网关上游配置要求见 [Nacos 配置发布说明](../deploy/nacos/README.md)。

- AI：`Upstreams.System.Target`，环境变量 `UPSTREAM_SYSTEM_TARGET`。
- Gateway：`Upstreams.AI.Target`，环境变量 `UPSTREAM_AI_TARGET`。
- 持久化：按既有版本化迁移入口执行至 `000010_batch4b_tags_and_ai_prompts.up.sql`。该迁移创建四张业务表、菜单与完整 action，仅为默认管理员初始化授权。
- 最小 Compose、Kubernetes、Nacos配置及检查脚本已包含 AI。普通角色仍须显式授予对应菜单和 action。

本轮隔离 MySQL 已按当前完整迁移集合验证；生产发布未执行。部署时先应用迁移和 System 契约，再启动 AI 与 Gateway，最后开放前端菜单。回退先关闭新入口与调用方再回退应用，保留业务表、迁移记录和历史快照。

## 标签规则

分类编码在租户内唯一，标签编码在同租户同分类内唯一；统一小写，创建后不可修改，逻辑删除后不可复用。名称最多100字，说明最多500字，排序非负。单选最多1项，多选上限100项。

标签树最多8层，父节点必须属于同租户同分类，禁止自指与循环。结构写入锁定分类聚合；移动时同步更新后代路径、深度和锁版本。分类包含标签或标签包含子项时拒绝删除。停用不级联修改子项，读取有效选项时过滤停用分类、停用节点及其后代。当前没有外部业务引用关系；后续引入关联必须同步设计引用保护。

## 提示词规则

类型为 `GENERAL/SYSTEM/TEXT/IMAGE`，发布模式为1普通、2自动。普通模式保存草稿；自动模式要求发布权限及变更说明，并在事务内保存及发布。ALL可管理本租户全部提示词，其他有效范围保守收敛为OWN；缺少有效范围或权限服务时拒绝操作。SYSTEM及保留策略还要求 `ai:prompt:system-manage` 和ALL，回滚也检查目标快照的类型。

变量为TEXT、MULTILINE_TEXT、NUMBER或BOOLEAN。后端校验名称、类型、默认值、必填和长度；普通草稿允许未声明引用作为警告，发布及预览进行严格校验。渲染采用字面量单次替换，不执行模板代码，不递归展开变量值，不调用模型。任意变量键不做全局改写。

发布生成不可变快照并切换当前版本。停用后新运行时调用失败，历史保留。回滚要求同租户同提示词的非当前历史版本，生成V(n+1)，恢复已发布状态，保留当前草稿并标记待发布。快照保存来源修订、回滚来源、发布人/时间与SHA-256摘要；摘要包含类型和字段边界。

所有修改携带详情读取的 `lockVersion`；旧版本拒绝且不自动重试，避免重复发布及覆盖。`draftRevision`、`lockVersion`和雪花ID向浏览器传递字符串。前端保留冲突输入、提供当前生效内容与回滚目标比较，并在异步校验后再次检查提交锁。

## 工程验证与正式验收

`scripts/check.ps1` 执行八模块的格式、vet和测试，`scripts/check-proto.ps1` 校验生成物。System标签、AI状态机及Gateway真实gRPC集成测试覆盖租户、权限、树约束、不可变历史、并发发布/编辑/回滚与撤权。Saber运行类型检查、生产构建和本批离线行为检查。

2026-11-10 补充：统一运行入口已纳入独立 AI 服务；默认 Redis/MQ 与 minimal 均实测提示词草稿、预览、发布、版本查询、停用、回滚、不可变快照、普通角色/双租户/过期令牌/撤权，以及真实 MySQL 标签防环、过期版本与非空删除。迁移执行器兼容 MySQL 历史同表 UPDATE 和可选索引语法，保留原文件校验和；新增 000012 补齐用户岗位字段。证据见 [Batch 6](../.scratch/frontend-microservices-integration/batch6-execution.md)。目标业务库与完整锁竞争、浏览器的23项正式用例、主题及视口仍待验收；不以 HTTP 或工程结果替代页面通过。
