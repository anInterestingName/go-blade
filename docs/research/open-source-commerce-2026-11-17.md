# 数字商品与自动发卡项目选型

核对日期：2026-11-17（Asia/Shanghai）。范围：卡密、兑换码、数字资料销售，以及接入当前 go-blade / Saber 的可行性。资料来自项目官方仓库、源码、许可证与发行记录；本轮未安装候选系统、运行其测试或验证真实支付。

## 1. 建议

**先验证 ZCard-Next，同时以 Dujiao-Next 对照业务流程。** ZCard 的主仓许可证为 MIT，具备商品、订单、卡密、支付与供货接口；其后端采用 Go / Kratos / Ent，并不能直接当作本工程的 GORM 业务模块导入。Dujiao-Next 使用 Go / Gin / GORM，与现有持久层技术较接近，但当前许可证为 GPL-3.0，且当前主分支的配置明确只列 SQLite / PostgreSQL。两者都需要身份、租户、权限和接口契约适配。[ZCard README](https://github.com/NovaWorks/zcard-next)、[ZCard LICENSE](https://github.com/NovaWorks/zcard-next/blob/main/LICENSE)、[ZCard go.mod](https://github.com/NovaWorks/zcard-next/blob/main/server/go.mod)、[Dujiao README](https://github.com/dujiao-next/dujiao-next)、[Dujiao LICENSE](https://github.com/dujiao-next/dujiao-next/blob/main/LICENSE)、[Dujiao 配置](https://github.com/dujiao-next/dujiao-next/blob/main/config.yml.example)

以上是选型建议，不代表已经集成或完成生产验收。功能表是上游公开能力；后文的接入成本和本工程设计属于工程判断。落地时应固定具体 tag / commit，再对照该版本源码和依赖核查，不能混用官网旧文档与新主分支。

## 2. 候选比较

| 项目 | 已核实的栈与能力 | 许可证及维护证据 | 对当前项目的判断 |
| --- | --- | --- | --- |
| **[ZCard-Next](https://github.com/NovaWorks/zcard-next)** | Go、Kratos v3、Ent / Atlas；Vue 3 管理端与商城。自动发卡、商品 / 订单 / 支付、上下游供货、开放 API；支持 SQLite / MySQL / PostgreSQL。[架构与功能](https://github.com/NovaWorks/zcard-next#开发与架构) | 主仓 [MIT](https://github.com/NovaWorks/zcard-next/blob/main/LICENSE)，[NOTICE](https://github.com/NovaWorks/zcard-next/blob/main/NOTICE) 单列 soybean-admin 等第三方来源；本次 Releases 页面标记 Latest 为 [v1.2.116](https://github.com/NovaWorks/zcard-next/releases/tag/v1.2.116)，存在近期持续发布记录。 | **首个验证候选**。语言和产品方向契合；Ent 与 GORM 不同，迁入时需重做存储适配，不能直接复用 Blade GORM 插件。分销、多商户等功能可以延后。 |
| **[Dujiao-Next](https://github.com/dujiao-next/dujiao-next)** | Go、Gin、GORM；Vue 3 / TypeScript；数字商品、自动或人工交付、订单 / 支付、前后台分离。[官方产品说明](https://dujiao-next.com/intro/about)、[当前 README](https://github.com/dujiao-next/dujiao-next/blob/main/README.md) | [GPL-3.0](https://github.com/dujiao-next/dujiao-next/blob/main/LICENSE)；当前 Latest 为 [v1.5.2](https://github.com/dujiao-next/dujiao-next/releases/tag/v1.5.2)，发行说明包含支付状态一致性修复。 | **Go 业务流程对照候选**。当前配置仅列 SQLite / PostgreSQL，不能据 GORM 间接依赖认定业务已支持 MySQL。[配置证据](https://github.com/dujiao-next/dujiao-next/blob/main/config.yml.example) 代码复用前需结合交付方式核对 GPL 条款，不能把 GPL 理解为禁止商业使用。 |
| **[CardVerse](https://github.com/JenkinWoo/CardVerse)** | NestJS 11 / Prisma / MySQL，Vue 3 / Naive UI；卡密导入、自动 / 手动发货、优惠券、邮件、Swagger 和业务 webhook。[README](https://github.com/JenkinWoo/CardVerse/blob/master/README.md) | [ISC](https://github.com/JenkinWoo/CardVerse/blob/master/LICENSE)；仓库可读且未显示归档，但本轮未确认稳定发行或长期维护承诺。 | **轻量产品与 webhook 参照**。若独立部署，需要额外 Node.js 运行时；不适合直接迁入 Go 服务。业务 webhook 能通知外围系统，不等于已提供可靠交付、幂等和权限集成。 |
| **[异次元 acg-faka](https://github.com/lizhipay/acg-faka)** | PHP 8 + MySQL；自动发卡、SKU、优惠券、余额、插件支付、店铺对接、分站等。[README](https://github.com/lizhipay/acg-faka/blob/main/README.md) | 当前 [LICENSE](https://github.com/lizhipay/acg-faka/blob/main/LICENSE) 为 MIT **带专有组件例外**：`kernel/Plugin.php` 不属于 MIT、以加密形式提供；最新可见 [3.8.6](https://github.com/lizhipay/acg-faka/releases/tag/3.8.6)。 | **现成运营流程参照 / 独立站备选**。需要 PHP 体系和接口桥接；不能把整仓及付费插件统称为纯 MIT，具体版本、插件范围须分别核查。 |
| **[原版独角数卡 dujiaoka](https://github.com/assimon/dujiaoka)** | 历史 PHP 自动售货项目；当前 master 的 README 指向 Dujiao-Next。 | 当前官方仓库显示归档，README 明确停止更新维护；master 当前只显示 README，不能仅凭残留 MIT 徽章核实某个历史源码包许可。[官方停更说明](https://github.com/assimon/dujiaoka/blob/master/README.md) | **不作为新集成基础**。保留作历史对照，优先查看正在维护的新候选。 |

## 3. 当前工程实际可复用的部分

本地 `go.work` 当前有八个模块，已包括 `services/ai`。检索 `services/` 与 `api/proto/` 未发现现成商城、订单、支付、卡密交付业务服务，因此需要新增业务域，而非只挂一个已有菜单。Saber 是 Vue 3 / Vite / TypeScript / Element Plus，可复用页面组织与管理端权限机制；候选商城的消费者前台应单独保留其购买流程。

| 当前能力 | 集成用途 | 尚需新增的业务保证 |
| --- | --- | --- |
| `pkg/jwt`、`pkg/tenant`、`pkg/database` | 认证、租户过滤、审计与数据权限 | 买家身份与订单归属；服务端逐次检查“当前买家已购买该商品”，不能只靠后台 RBAC。 |
| `pkg/crypto` 的 `EncryptedString` / `BlindIndex` | 卡密加密与查重索引 | 生产须通过 `SetGlobalKey` 注入独立、持久的主密钥，不能沿用包内默认密钥；卡密仅在授权查看时解密，日志不得泄漏完整卡密。 |
| `pkg/mq.ExecuteInTx` 与事务发件箱 | 支付后通知、邮件 / 推送等异步动作 | 订单支付、库存占用 / 发放仍需数据库事务、条件更新与唯一约束，不能仅靠 Redis 锁或 MQ 消费一次性。 |
| `pkg/excel` | 批量 CSV 导入卡密与导入错误定位 | 租户、商品 / SKU、重复卡密、空行及失败重试规则。 |
| Resource / OSS / `GetPresignedURL` | 私有数字资料存储与短期签名链接 | Resource 现有附件访问不等于商城购买权益；签名前需由商城核对订单、权益、租户和退款状态。 |

本节依据当前工作区代码，不代表上述能力已绑定任何候选系统；加密默认值见 [crypto.go](../../pkg/crypto/crypto.go)，附件归属检查见 [storage.go](../../services/resource/internal/server/storage.go)。

## 4. 两种接入方式

**长期集成优先采用新增 `services/commerce` 的方式。** 参考候选的业务模型与流程，按现有规范建立 `api/proto/commerce/v1`、OpenAPI 与 Gateway 泛型桥接；商品、订单、卡密和交付状态先收敛在一个业务服务内，以本地数据库事务维持一致性。管理页接入 Saber，消费者商城使用独立前台。ZCard 可提供较多业务参考，但其 Kratos / Ent 实现需要适配到项目既有契约与 GORM 底座，整仓复制不会自动获得 Blade 的租户与审计保证。

**若首先要验证能否运营，可独立部署候选商城，再由 Go 建立受控 API 适配。** 接入用户映射、商品 / 订单查询与交付事件，后续再按验证结果迁移。此方式可以较快保留上游购买体验，仍需处理独立账号、权限和数据边界，并按具体采用版本保留许可声明。

两种方式均属于后续提案，本轮未新增服务、支付路由或数据库表。

## 5. 建议首期闭环

1. 管理员创建商品 / SKU，选择“卡密 / 兑换码”或“数字资料”交付方式。
2. 卡密批量导入并加密；数字资料进入私有对象存储并绑定商品，公开区只放商品封面与描述。
3. 买家下单时冻结价格和商品快照，使用整数最小货币单位；首期接一种实际需要的支付渠道。
4. 支付通知验签后核对订单、金额、币种及支付流水；重复通知幂等。数据库事务确保同一卡密不会发给多个订单，付款与取消竞争有明确规则。
5. 已付款买家在订单详情取卡；数字资料每次下载先查购买权益，再签发短期 URL。通知使用事务发件箱，重试不重复发卡。
6. 记录失败交付和补单入口；明确未付款释放库存、退款后的权益变化、以及已披露卡密不自动回库的规则。

第一轮验证应覆盖租户隔离、越权取卡 / 下载、重复支付回调、并发购买最后一份库存、付款与取消竞争，以及发货后通知失败的恢复。这些是本工程的验收要求，尚非候选系统已通过的结果。分销、分站、多商户、钱包和复杂营销可在这一闭环稳定后再评估。
