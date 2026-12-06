# ADR 0003: Commerce 合并商品与交易，首期积分兑换

- **状态**: 已采纳并落地 (Accepted)
- **日期**: 2026-11-17
- **决策人**: 架构团队、go-blade 核心维护者

---

用户已确认自营单店、保留租户隔离、商品与交易合并，并选择先做积分、预留余额、暂不建设支付服务。首期新增 Commerce，持有商品、卡密库存、订单、积分账户/账本和交付权益，使扣分与交付在同一本地事务中完成；沿用 GORM、现有认证与技术底座，按固定版本选择性迁入 ZCard 业务规则并保留来源。

后续余额与外部支付通过明确的结算方法、单位及结算事实扩展（已于 [ADR 0004](0004-commerce-points-recharge.md) 落地人民币分充值与原路退款）；积分仍不按人民币金额解释。核心兑换不依赖 MQ，外围通知遵循 Transactional Outbox 约定。实施与架构交接详见 [D 批次交接](../database/commerce-points-d.md) 与 [商城充值契约](../commerce-payment-recharge-contract.md)。
