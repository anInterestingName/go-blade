# ADR 0004: Commerce 支持现金充值积分

- **状态**: 已采纳并落地 (Accepted)
- **日期**: 2026-12-01
- **决策人**: 架构团队、go-blade 核心维护者

---

在 ADR 0003 的积分兑换基础上，Commerce 以人民币整数分收取固定档位的充值款，在确认实收后使用现有积分账本入账。渠道支付和整笔原路退款由 Commerce 持有，以保持资金事实、积分账户与补偿任务可追溯，并在本地事务内协调到账、退款占用及恢复。商城商品仍以积分兑换，现金收款的适用范围是积分充值。 [ADR 0003](0003-commerce-points-first.md) · [充值契约](../commerce-payment-recharge-contract.md)
