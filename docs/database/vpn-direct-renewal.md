# VPN 同商品直接续期发布与恢复

## 契约与持久化

Commerce 从受信 SKU 取得商品 ID。成交后，订单项的商品、不可变权益版本、购买约定和固定履约任务与扣款一起提交。VPN 在账户锁内复核原订阅、商品、套餐、原到期和绝对目标。旧任务可以缺省商品字段并沿用原预约。

`direct_renewal` 与旧 `period` 互斥。VPN 仅在 `DELIVERED` 返回经面板确认的 `renewed_expires_at`，此时资源 ID 对应原订阅。预约时段和下次回查时间继续独立。

PostgreSQL `000008` 扩展已有的 VPN 订阅与任务表。固定履约 ID 沿用 `(tenant_id, source, create_user, request_id)` 唯一约束，商城固定使用 `source = 'commerce'` 和 `create_user = 0`。

| 字段 | 类型与缺省 | 用途 |
| --- | --- | --- |
| `product_id` | `BIGINT NOT NULL DEFAULT 0` | 成交商品。0 表示没有已核实的归属 |
| `service_expires_at` | `BIGINT NOT NULL DEFAULT 0` | 主订阅已确认的 Unix 秒。缺省回退到原 `expires_at` |
| `request_digest` | `VARCHAR(64) COLLATE "C" NOT NULL DEFAULT ''` | 校验固定 ID 重投的成交快照 |
| `renewal_subscription_id` | `BIGINT NULL` | 目标主订阅。续期行保留原履约 ID、时长、配额及流量周期 |
| `renewal_conversion` | `BOOLEAN NOT NULL DEFAULT false` | 由旧预约转换的任务 |
| `traffic_state` | `SMALLINT NOT NULL DEFAULT 0` | 0 等待，1 绝对额度已持久化待核实，2 已确认发放，3 已过期 |
| `traffic_next_attempt` | `TIMESTAMP(3) WITHOUT TIME ZONE NULL` | UTC 流量任务到期与回查时间 |

迁移保留原日期和账本，历史商品归属由商城证据核对。新增检查约束校验直接续期记录的范围和形状。两个部分索引分别用于按租户、原订阅读取有效流量周期和扫描到期任务。

## 发布顺序

1. 通过 `commerce.fulfillment.vpn.sales_enabled` 暂停 VPN 新兑换。保留 VPN 履约开关和 Worker，让已成交订单继续处理。
2. 备份数据库并通过部署入口应用 `000008`。迁移事务失败时修复原因，再重试同一版本。
3. 依次发布 VPN、Commerce、Gateway、Saber。所有 VPN Worker 副本升级后，再执行存量转换或启用新兑换。
4. 核对旧订单可回查。试跑存量并分别登记可转换、保留和待核实的记录。用隔离 PostgreSQL、测试面板和浏览器核对新续期的扣款、有效期、原订阅链接和下次流量刷新。通过目标环境验收后开启新兑换。

## 存量试跑与应用

Commerce 使用 `BLADE_COMMERCE_RENEWAL_DSN` 导出指定租户、买家已扣款且未冲正的订单和履约结果。VPN 使用 `BLADE_VPN_RENEWAL_DSN` 核对同一买家的原订阅及预约。凭据及导出文件由获授权的操作者保管。

```powershell
go run ./services/commerce/cmd/vpn-renewal-audit -tenant $tenantId -buyer $buyerId > $evidencePath
go run ./services/vpn/cmd/renewal-audit -tenant $tenantId -buyer $buyerId -evidence $evidencePath
# 复核报告后排入第一笔可转换的原预约
go run ./services/vpn/cmd/renewal-audit -tenant $tenantId -buyer $buyerId -evidence $evidencePath -apply
# VPN 确认后，可按原履约 ID 提前执行商城回查
go run ./services/commerce/cmd/vpn-renewal-audit -tenant $tenantId -buyer $buyerId -wake $fulfillmentId
```

试跑返回原有效期、可合并范围及停止原因。应用在账户锁内复核，一次排入一笔。等当前笔面板确认后重新导出和试跑，再处理下一笔。面板确认后，旧预约由同一条记录承担未来流量发放，其订单仍可按原履约 ID 回查。若确认续期写入未发生，Worker 恢复原预约。结果未知时保留原 ID 和绝对目标持续读回。

示例中的「测试套餐 V1」在成交商品、结算及周期核实后可把有效期从 2026-12-27 延至 2027-01-26，下一次流量刷新仍为 2026-12-27。「月卡 V2」需单独核实。

## 回退

先暂停新兑换。Gateway 与 Saber 可独立回退。已成交的直接续期任务由支持对应快照的 Commerce 完成派发、核实和退款。直接续期、转换中的预约和未来流量权益由新版 VPN Worker 处理。保留数据库迁移和已确认有效期。按原履约 ID 回查远端已写而本地待确认的任务，结果未知时维持待核实。旧 Worker 不得重放已转换的预约。

## 验收入口

```powershell
.\scripts\check-proto.ps1
.\scripts\check.ps1
go test -tags=integration ./services/vpn/internal/server -run '^TestPostgreSQLVPN'
go test -tags=integration ./services/commerce/...
```

设置 `BLADE_TEST_POSTGRES_DSN`，使用支持创建临时库的隔离 PostgreSQL 18。Saber 执行 `pnpm run type-check`、`pnpm run test:i18n`、`pnpm run build:prod`。隔离 HTTP 用例使用模拟 Marzban 0.8.4 的 HTTPS 服务。真实面板和目标环境各自验收。
