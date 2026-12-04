> 2026-11-11更新：59中保留独立API Scope的旧方向已被取消33的决定替代，接口操作权限统一使用现有RBAC。57/58样板及协议实测证据继续保留。当前范围见[工单总览](../../.scratch/frontend-microservices-integration/ticket-plan.md)，下方为11月10日记录。

# Batch 6 已确认方向与真实候选样板

日期：2026-11-10。用户已明确选择继续jsreport HTML样板、协议客户端由Auth代理Hydra、保留只收紧RBAC的独立策略。随后用户要求结束自动测试、后续自行验收。本文记录已经取得的证据与已确认方向，不新增测试或生产部署。

## 57：jsreport HTML样板通过，正式接入仍待实现

用户确认不要求兼容历史UReport XML或网页单元格设计。实际运行官方`jsreport/jsreport:4.15.0`，Node v22.23.4，镜像摘要`sha256:b4a4a5cfd9e3e8aebbcdfd035851b4aaeb9b04bc88a64a59c0596654ec9ccbf9`。

[可重跑脚本](../../.scratch/frontend-microservices-integration/report-sample/verify_jsreport.py)在两个独立临时实例验证：真实GORM TenantPlugin/DataScopePlugin过滤后的A/B合成输入、内联HTML渲染、模板保存/再读/按存储模板渲染、编辑保存、匿名及错实例Basic凭据401、跨实例模板ID空结果、停机两秒有界失败及重启恢复。结果与清理均PASS：[实际报告](../../.scratch/frontend-microservices-integration/report-sample/runtime/20261110-060525-44728/result.json)。首次脚本将缺失实体预期为404，实测OData为200加`value:[]`；按空结果内容校验后通过，未将该断言差异误报为产品缺陷。

边界：引擎信任合法管理调用者提交的任意`data`，不会自动应用Blade租户权限。双实例隔离和Basic认证不等于正式Blade设计会话；服务端必须解析身份、加载授权数据、拒绝浏览器覆盖template/data、保存CAS版本、映射有界503。Studio浏览器编辑、同一引擎多租户映射、商业交付许可、生产部署均未通过本样板。首期限定一份部门月报、一种HTML模板、受控数据集、同源预览与版本保存；PDF、XLSX、Word及旧XML迁移不进入首期。

38建议拆为目录读写/带清理状态删除；39拆为受权HTML预览、绑定租户/用户/报表的设计会话、CAS版本保存。每片需要真实权限负例和失败恢复，不能仅恢复旧UReport外链。

主源：[固定版本官方发布](https://github.com/jsreport/jsreport/releases/tag/4.15.0)、[官方Docker](https://jsreport.net/learn/docker)、[HTML recipe](https://jsreport.net/learn/html)、[官方认证](https://jsreport.net/learn/authentication)。生产许可继续按固定版本许可与实际使用范围核对，本轮不作采购或授权接受。

## 58 / 32：协议客户端由Auth代理Hydra

模型决定已完成；不会将旧页面的OAuth字段改为无协议效果的应用元数据。正式32承载完整客户端管理，首个可独立交付片可先做confidential机器客户端的`client_credentials`，下一片交付confidential Web应用的authorization_code/精确redirect；后者仍属于32未完成范围。public SPA、完整PKCE浏览器登录继续由52等后续片管理。

实际运行官方`oryd/hydra:v2.3.0`，摘要`sha256:b94007e19a1f7f78157e7f4ea340da8a55b5f104a0f1198755c256f38ef32b4b`，仅本地内存独立实例。客户端以`client_secret_basic`、`client_credentials`、`blade.api.read`进行协议探针：[脚本](../../.scratch/frontend-microservices-integration/hydra-client-sample.py)、[实际结果](../../.scratch/frontend-microservices-integration/hydra-client-sample/20261110-070328-37428/result.json)。11项均通过，容器已清理：

- 创建201、元数据详情200且不回传secret；真实换Token成功。
- PATCH替换secret成功；旧secret换Token401，新secret成功。
- 原opaque Token内省为active；显式`DELETE /admin/oauth2/tokens?client_id=...`返回204后内省inactive。
- DELETE客户端204，删除后不能再换Token。

这仅验证Hydra原语，没有实现Gateway→Auth受控代理、本地租户归属、一次展示、权限审计或失败恢复。`blade.api.read`在探针中只是协议scope，未映射为Blade业务RBAC权限；不能据此宣称机器Token可访问现有Blade API。没有验证已签发JWT立即失效、authorization_code回调、公共客户端或真实外部账号。Hydra的客户端结构没有通用disabled开关，不能仅改本地status就宣称阻断直连协议端点。

实现32时：Auth维护本地tenant/record/client_id映射及操作状态，Hydra只作为协议内核；Gateway经泛型助手转发、System实时权限RPC鉴别操作者；列表/详情不返secret，创建/轮换只展示一次；稳定操作键和client_id回查处理远端成功、本地失败，不静默重建未知凭据。禁用/删除与存量Token处置须分别实现并验证，不推定删除注册就撤销所有JWT。

主源：[v2.3.0 OpenAPI](https://github.com/ory/hydra/blob/v2.3.0/spec/api.json)、[v2.3.0客户端处理器](https://github.com/ory/hydra/blob/v2.3.0/client/handler.go)、[Ory客户端指南](https://www.ory.com/docs/hydra/guides/oauth2-clients)。ADR0001的“全面切换浏览器登录”仍是原提案范围；用户本轮批准客户端管理代理，并未批准全面替换本地JWT登录。

## 59 / 33：保留独立策略，最小范围已确认

首个纵向片仅保护现有`GET /blade-system/user/export`。服务端维护exact method/path目录，不接受任意正则/通配符；现有RBAC仍先执行。附加策略只收紧：任一当前角色命中deny即403，无deny且至少一条allow才允许；角色启用策略后无匹配拒绝。超级管理员同样受附加deny约束，策略管理通道不纳入该首片，以保留恢复路径。

策略、角色分配和base_revision均按认证租户隔离，提供全量分配与回读/CAS冲突；空分配不自动关闭策略。首片每次向System查询，暂不加策略缓存；System不可用503，不回退旧allow。双Gateway下一请求必须看到撤权，业务Tenant/DataScope仍照常执行。首片包括管理UI、审计和实际请求效果，33未实现，不以CRUD或本决策视为完成。

八类必要负例、优先级与边界沿用[原决策稿](batch6-decision-gates.md#若保留首期执行语义必须一次写清)，其“待确认保留/替代”文字仅代表历史提案。用户已确认保留，43继续将33列为未完成业务前置。

## 页面验收已停止

[页面执行记录](../../.scratch/frontend-microservices-integration/browser-acceptance/execution.md)记录实际子步骤及BROWSER6-001待复核问题；未继续发布提示词。23/54–56尚未全量验收。用户后续自行测试，不重复请求已有验证码授权，也不在其停止要求后继续测试。
