# ZCard Next：Commerce来源与改写清单

日期：2026-11-17；REQ-2026-024 / A批次01。此表为拟迁入清单，业务代码尚未复制。

固定仓库：[NovaWorks/zcard-next](https://github.com/NovaWorks/zcard-next/tree/110a488dd9e5c89fbde622da91475ce3638967d2)；版本标签v1.2.116，源码以提交`110a488dd9e5c89fbde622da91475ce3638967d2`为准。

只读下载并核对以下15个固定提交文件；SHA-256按原始字节计算。临时源码位于忽略的dist验证目录，不作为本项目源文件发布。

| 固定提交原文件 | 处置 | 本地落点/差异及负责工单 | 原始SHA-256 |
| --- | --- | --- | --- |
| [LICENSE](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/LICENSE) | 原文保留 | docs/third-party/zcard-next-LICENSE.txt，A已复制许可证，未迁入业务代码 | `2525d99ba29e9dd1712c65113058c3ef9e861e8af5e4c794a923088d2e75083e` |
| [server/go.mod](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/go.mod) | 仅核对 | 不复制Ent、Kratos、Wire等运行依赖；02沿用本工程技术栈 | `5eb4442e3eacf5ab7b0f5f7e4747fd44032128e664f9d5904a4ef42ce561eedd` |
| [server/internal/mods/order/biz.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/order/biz.go) | 规则参考后重写 | 07内部redemption；仅完成态，排除待支付/退款/父子单状态机 | `8157881000ca05541ed18db6f430ae3464b93f71fd9b54c815563fcab685018e` |
| [server/internal/mods/order/data_create.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/order/data_create.go) | 必须重写 | 07 GORM本地原子兑换，排除渠道支付、分站、外部采购与库存租约；不可机械移植Ent | `5b37739c06563621c5a242402cef28ae48ac3516a962fbaa0640e595be99afd2` |
| [server/internal/mods/order/port/port.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/order/port/port.go) | 接口规则参考 | 07内部共享事务句柄，不照搬上游支付编排或预建策略层 | `4a67f3f5c2528c8b2bca8f837c3901d5d0ba529ba065c4b6c9afcc3429712fdd` |
| [server/internal/mods/inventory/biz.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/inventory/biz.go) | 选择性改写 | 06内部CardCipher：AAD扩为tenant/product/SKU，独立稳定HMAC密钥及版本化加密；状态只可售/已售/停用 | `ff9712772e99229491a0bf6b01938b6c6d3582ecb47763a1f154e02d28714283` |
| [server/internal/mods/inventory/data_lock.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/inventory/data_lock.go) | 必须重写 | 06/07 GORM确定锁序、条件更新与影响行数；不迁入reserved TTL/MarkUsedAndDelete，不删除已售卡 | `d8710197009c6870647fb3ae7c248a06dccc543e0b4eab51d5765089436b92bf` |
| [server/internal/mods/inventory/port/port.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/inventory/port/port.go) | 接口规则参考 | 06内部库存调用面，不引入跨进程预留/释放协议 | `dfb75fcd9f02db48e617c5d64955bcc9492bec0b4ec5ec1890168f15d957e399` |
| [server/internal/mods/inventory/inventory_test.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/inventory/inventory_test.go) | 测试场景参考后重写 | 06/07测试AAD、防重复、库存竞争；使用本工程模型、租户和真实MySQL | `f26844500df76c81dc74097516544514360f3735a7c5f70cbcfcd19dd792bfde` |
| [server/internal/mods/fulfillment/data_fulfill.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/fulfillment/data_fulfill.go) | 必须重写 | 07/08本地卡密交付，09权益；首期无异步跨服务核心履约、自动退款或裸交付Token | `2fc9405bfcec3a1fca7786c89f96ebd79580654731726abed98af779ede2935b` |
| [server/internal/mods/fulfillment/data_access_token_test.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/mods/fulfillment/data_access_token_test.go) | 安全场景参考后重写 | 08/09验证本人/tenant/版本及短签名；不沿用上游单独交付Token作为身份 | `0cac1a433c0f1bfb4cb998909e5be80c748ac744e7147bbf4c0d4a706d2f33b0` |
| [server/internal/platform/crypto/crypto.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/platform/crypto/crypto.go) | 拟选择性迁入算法原语并改写 | 06 pkg/crypto通用AES-256-GCM AAD；保留密码学结构，错误按Blade安全语义；业务AAD留internal | `fcf8f1bf885692acbe6e06315693c82b4a5e50565e118e264940cbf8889602e8` |
| [server/internal/bootstrap/security.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/bootstrap/security.go) | 明确排除 | 不复制临时随机密钥或第二套JWT；02/06持久密钥缺失安全失败 | `cfb23e8180f2305b7ca31da83d5949b9462a7be8af68175ef0d716858c7f66a2` |
| [server/internal/data/data.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/data/data.go) | 事务规则参考后重写 | 07复用同一GORM tx，禁止另开事务；不复制Ent context client/Wire | `c5b6ffa1626fcb1bd220a3428981595d325d0079925de59a62c5ad9367b192d7` |
| [server/internal/data/outbox.go](https://github.com/NovaWorks/zcard-next/blob/110a488dd9e5c89fbde622da91475ce3638967d2/server/internal/data/outbox.go) | 明确排除实现 | 已有pkg/mq Transactional Outbox；显式启用才写，核心兑换无MQ依赖 | `8998b4fcf11713b879b0a2d11ca1f169ffbdeaea2851e33d4d919ed51423f5bd` |

## 本工程保留与明确改动

上游库存加密绑定product/subsite，HMAC基于卡密key，存在reserved/used状态及预留释放；本期改为tenant/product/SKU归属、独立盲索引密钥、持久版本化密钥及同事务直接出售。上游支付驱动的订单/交付状态不能作为积分首期已实现状态。解密失败必须阻止提交，不能降级为空值后记作交付成功。

积分账户、不可变账本、冲正与长期业务请求凭据是本工程新设计，不宣称从上游现成取得。所有Ent实体、事务、查询与租户过滤必须按GORM及go-blade §3.5重写；不整体vendor上游server或web。

## MIT与NOTICE保留方式

[MIT原文](zcard-next-LICENSE.txt)按固定提交原字节保留；[NOTICE](NOTICE.md)保存版权、版本与改写说明。后续06等实际迁入时，每个复制/实质改写文件保留上游copyright/license，添加固定URL、原路径、修改日期及差异，并将最终本地文件路径补回本表。新写的业务规则可以引用来源，不冒称已经复制。发布镜像须包含NOTICE和MIT全文，18验证分发物。

本票没有上游存量数据迁移；未来若接管已有卡密，须保留原密钥及AAD，先验证解密，再以新归属重新加密并做数据库去重，另立工单，不直接搬密文列。

## 关联文档

- [正式需求](../../../Saber/doc/requirements/REQ-2026-024-commerce-points.md)、[详细设计](../../../Saber/doc/design/DESIGN-REQ-2026-024-commerce-points.md)、[数据库](../../../Saber/doc/design/DB-REQ-2026-024-commerce-points.md)、[测试](../../../Saber/doc/test/TEST-REQ-2026-024-commerce-points.md)。
- [原始规格](../../.scratch/commerce-points/spec.md)、[数据库规划](../../.scratch/commerce-points/database-plan.md)、[工单01](../../.scratch/commerce-points/issues/01-requirements-and-contract.md)、[源码评估](../research/zcard-core-integration-evaluation-2026-11-17.md)。
