# Marzban 官方服务 API 能力与限制

查证日期：2026-11-17。目标项目为 [Gozargah/Marzban](https://github.com/Gozargah/Marzban)，不包含 Marzneshin 或第三方 fork。本次仅浏览官方文档和公开实现验证接口语义，没有下载、迁入或修改上游源码，也没有对运行实例执行写操作。

本文提供上游能力依据；随后已对香港现有实例做只读核查，确认版本为 **v0.8.4** 并取得 OpenAPI 摘要，详情见 [核心管理接入评估](marzban-core-integration-evaluation-2026-11-17.md)。下列源码链接固定到 **v0.8.4**，源码语义核查不等于现场写操作或集成验收。

## 1. 版本与接口入口

- 查证时官方 Releases 将 [v0.8.4](https://github.com/Gozargah/Marzban/releases/tag/v0.8.4) 标记为 Latest，对应提交缩写 `7f396db`。[master 提交历史](https://github.com/Gozargah/Marzban/commits/master/) 的该提交日期为 2025-01-09；这一事实不能推出项目已停止维护，也不能用未合并 PR 证明功能已交付。
- 官方 [API 文档](https://gozargah.github.io/marzban/en/docs/api) 要求设置 `DOCS=True` 后查看 `/docs`；[配置说明](https://gozargah.github.io/marzban/en/docs/configuration) 同时列出 `/redoc`。v0.8.4 [FastAPI 初始化](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/__init__.py) 仅按该变量开关两个文档页面，未显式关闭默认 OpenAPI 路由。应在目标实例读取 `/openapi.json`，核对反向代理是否允许访问，保存脱敏的契约快照和哈希。
- 官方 [v0.7.0 发布说明](https://github.com/Gozargah/Marzban/releases/tag/v0.7.0) 明确记录管理员、节点、用户等 API 的 breaking changes。集成需要锁定版本/镜像摘要、契约差异检查和升级回归；不可依赖浮动 `latest`。

## 2. 可直接组合的服务能力

| 能力 | 已查证接口或数据 | 对增强功能的意义 |
| --- | --- | --- |
| 管理员认证 | `POST /api/admin/token` 使用 OAuth2 password 表单，返回 Bearer access token；管理员 CRUD 与列表存在，管理他人及敏感操作需 sudo。[管理员路由](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/admin.py) | 服务端持有专用集成账号，管理接口不直接交给浏览器。Blade JWT 不会自动成为有效 Marzban token。 |
| 用户生命周期 | 用户创建、查询、修改、删除；列表支持分页/搜索/状态；有单用户流量重置、订阅吊销、下一套餐激活和 owner 设置接口。[用户路由](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/user.py) | 能实现开通、续期、加流量、停复机、重置和订阅换发；上层订单与交付状态仍须自行持久化。 |
| 配额与到期 | `data_limit` 为 bytes、`expire` 为时间戳；模型重置枚举为 `no_reset/day/week/month/year`；状态包含 active、disabled、limited、expired、on_hold；有 `next_plan`。[用户模型](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/models/user.py) | 足够表达基础权益。router 注释中的 daily/weekly/monthly 不等于真实枚举；编码以现场 schema 和验证为准。`0`、null、缺省的语义应分开。 |
| 用户模板 | 模板接口包含名称、流量、有效时长、inbounds；创建/修改/删除需 sudo。[模板路由](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/user_template.py) | 可作资源模板；未见价格、支付、优惠或退款字段，不能把它当完整商品/交易系统。 |
| 订阅输出 | `/{subscription_path}/{token}` 支持 UA 协商；`/{token}/{client_type}` 支持 sing-box、clash-meta、clash、outline、v2ray、v2ray-json；路径由配置决定。[订阅路由](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/subscription.py) | 可自建用户中心和订阅聚合入口。客户端请求通常没有 Blade Authorization，需专门设计不可预测、可吊销的订阅凭证。 |
| 节点运维 | 节点增删改查、连接状态、重连、时间窗口流量及日志 WebSocket；相关管理接口要求 sudo。[节点路由](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/node.py) | 能做跨面板资源盘点、故障告警和受控操作。API 登记节点不等于能自动采购服务器、安装节点或配置网络。 |
| 节点状态/倍率 | 节点模型有 connected/connecting/error/disabled、Xray 版本、状态消息与 `usage_coefficient`。[节点模型](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/models/node.py) | 面板间汇总前应统一倍率、单位与时间口径，保留采样时间及来源。 |
| 系统与内核 | `/api/system` 返回版本、CPU/内存、用户统计与带宽；内核配置与重启 API 存在，修改配置会重启 core 及已连接节点。[系统路由](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/system.py)、[内核路由](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/core.py) | 能做概览与运维台；全局配置下发具有面板级影响，应单独授权和记录审计。 |

未在所查 [路由集合](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/__init__.py) 中发现商品订单、支付退款、财务账本、设备配额或带宽速率策略的专用 API。这是对该版本公开 API 的观察，不排除另行配置外部系统；不能承诺仅封装这些接口即可获得上述能力。

现场 OpenAPI 进一步确认：查询状态 `UserStatus` 包含 active/disabled/limited/expired/on_hold，但 `UserStatusModify` 只允许 active/disabled/on_hold，`UserStatusCreate` 只允许 active/on_hold。不可把响应枚举直接作为创建/修改输入；limited/expired 需要按上游实际规则计算，不能直接作为任意可写状态。

## 3. 多租户和节点权限的实际边界

**已证实：** 用户访问校验为 sudo 或用户 owner 的管理员；订阅通过自身 token 校验用户及吊销时间。[依赖校验](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/dependencies.py) 管理员对象主要包含 username、is_sudo、通知信息和用量，未定义 Blade 式 tenant_id / RBAC / DataScope。[管理员模型](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/models/admin.py)

**评估推断：** 可用每租户独立非 sudo 管理员增加用户 owner 隔离，但节点、core、hosts 等仍是面板级共享资源；这不能替代完整租户隔离。可采用平台统一持有面板凭据、Blade 映射表与逐操作授权；需要更强边界时，把租户或资源池划分到独立 Marzban 实例。仅添加租户名前缀、传递 `Blade-Tenant-Id` 或隐藏前端菜单都不足以构成隔离。

**已证实：** 用户 add/update 按 inbound tag 向主 core 和所有已连接、已启动节点下发账户；节点连接/重启使用包含数据库用户的配置。[Xray 操作实现](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/xray/operations.py)

**评估推断：** “某套餐只展示特定地区节点”可以做订阅筛选，但“该账户无法连接其他节点”需要数据面权限证据，不能仅用订阅过滤证明。按节点出售独占权益、隔离资源池和防跨节点使用时，应先验证独立面板/配置边界；在不改上游前提下，不承诺任意用户对任意节点的独立 ACL。

## 4. 流量统计与计费约束

- [采样任务](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/jobs/record_usages.py) 将用户上下行统计合并为用量，应用节点倍率，并按 UTC 小时桶记录用户/节点历史；节点历史记录可被配置关闭。因此累计用量不是天然的财务流水，分钟以下精度也不能由该历史直接恢复。
- [用量查询实现](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/db/crud.py#L277) 对 start/end 窗口按节点合计，返回值没有时间桶。能查询某段时间的各节点用量，不能据此认定现成提供连续时序曲线。上层曲线需要按窗口采样/查询，明确桶边界、倍率变更、用户重置及删除造成的断点。
- [订阅响应](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/subscription.py#L34) 将 `subscription-userinfo` 的 upload 填为 0，download 填为 `used_traffic`。不能把该头拆解成真实上下行计费明细。
- [用户检查任务](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/jobs/review_users.py) 周期检查流量/到期并调整状态，`next_plan` 可在满足条件时自动切换。额度停止具有采样与调度延迟；不能承诺跨面板总配额的逐字节原子扣减。商业权益应记录本地账本并对账，避免与上游自动续套餐、自动重置同时争用同一字段。

## 5. Webhook 与一致性

**已证实：** [通知模型](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/utils/notification.py) 覆盖用户变更、限额、到期、重置、订阅吊销和阈值提醒；入队为进程内 `deque`，未见持久事件 ID。部分通知包含完整 UserResponse，接收与日志脱敏须按敏感资料处理。

**已证实：** [发送任务](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/jobs/send_notifications.py) 发出 JSON **数组**，使用静态 `x-webhook-secret`；失败会有限重试。配置多个地址时，任意一个地址成功就将整批视为成功。与 README 展示的单对象样例有差异，接收器应以现场抓取/契约验证为准。

**评估推断：** Webhook 可用于加速刷新，不能作为账务、订单或权限状态的唯一真相。建议校验 secret、绑定已登记面板、持久接收入站消息后 ACK、去重、限流，再按用户 API 拉取当前状态；配合周期对账覆盖丢失、重复及乱序。不能假设事件具有 exactly-once、持久重放或各地址独立重试保证。

**已证实：** 用户 REST 写操作通常先写数据库，再把 Xray 同步加入 BackgroundTasks。[用户路由](https://github.com/Gozargah/Marzban/blob/v0.8.4/app/routers/user.py) **评估推断：** HTTP 2xx 只能确认控制面接受/记录了操作，不能证明所有节点已经生效。上层开通状态应允许待同步、重试、失败和人工处理；停机/吊销还应做节点或受控数据面验证。

## 6. 许可证事实与部署检查

官方仓库及 [v0.8.4 LICENSE](https://github.com/Gozargah/Marzban/blob/v0.8.4/LICENSE) 声明 AGPL-3.0。本文不对“通过 HTTP 调用就必然无需开源”作法律结论；对外分发镜像、修改上游或组合交付前，按实际部署和分发方式核对义务。

部署核查应记录以下结果，不在文档中保存密码、token、订阅内容、用户身份或服务器公网地址：

1. 运行版本、镜像摘要、是否第三方 fork，以及当前 OpenAPI 的路径/字段/枚举/响应码。
2. 管理 API 连通性、TLS/反向代理边界、专用账号可执行范围、token 有效期及轮换方式。
3. 多租户用户 owner 归属、现有用户导入映射、重名处理、未知远端用户的处理策略。
4. 周期重置、next_plan、自动清理、采样间隔、倍率和历史记录开关的实际配置。
5. webhook 接收格式、secret 配置、通知开关与网络可达性；不主动触发生产业务事件。
6. 另设测试用户/环境后，验证超时重试、重复创建、重复续期/重置、断线节点同步、订阅换发和权限越界。

本轮完成文档研究与现场只读核查，未运行 gofmt/vet/test；这些检查不验证远端 Marzban 功能。实际集成验收需补充目标版本的契约测试及上述场景测试。
