# Commerce v1 契约基线

本目录包含商城 RPC 及对应 HTTP 契约，全部接口复用网关 RBAC 和 System 实时授权。部署配置见[商城 RPC 说明](../../../../docs/database/commerce-rpc.md)。

- [正式需求REQ-2026-024](../../../../../Saber/doc/requirements/REQ-2026-024-commerce-points.md)
- [详细设计：授权、DTO校验、错误码与事务锁序](../../../../../Saber/doc/design/DESIGN-REQ-2026-024-commerce-points.md)
- [数据库设计及完整DDL](../../../../../Saber/doc/design/DB-REQ-2026-024-commerce-points.md)
- [测试文档：26项全部未执行](../../../../../Saber/doc/test/TEST-REQ-2026-024-commerce-points.md)
- HTTP 映射、权限动作与 OpenAPI 契约现统一由 `.proto` `blade.v1` 注解声明并经 `scripts/gen-gateway.go` 与 `scripts/gen-openapi.go` 自动生成（见[ADR-0005](../../../../docs/adr/0005-proto-contract-driven-gateway-and-rpc-policy.md)）。

ID、积分、delta 和修订在本契约中为十进制字符串。所有请求都受经营租户、有效身份和角色权限约束。买家接口按本人归属查询资产、订单与交付，后台接口应用角色数据范围。具体校验见请求字段注释和详细设计。

后续变更只增加字段，不复用既有编号。删除字段时用 `reserved` 保留编号。标准生成入口为根目录 `scripts/check-proto.ps1` 或 `check-proto.sh` 要求的固定工具版本。

充值工单使用同一模块内的 `CommercePaymentService`。对应的 HTTP 路由、DTO 和权限见充值契约。 [Proto](payment.proto) · [OpenAPI](../../../openapi/openapi.yaml) · [持久化与状态约定](../../../../docs/commerce-payment-recharge-contract.md)
