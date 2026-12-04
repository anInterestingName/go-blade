# VPN 一人一账户迁移

同一租户用户最多有一条未删除的 VPN 账户绑定。手动开户、认领、运营发放和商城履约按租户及用户串行受理。未确认的远端开户继续占用名额，回查使用原面板、用户名和创建标记。

## PostgreSQL 000004

- 租户业务表 `blade_vpn_account` 新增 `uk_vpn_account_owner` 部分唯一索引，按区分大小写的租户 ID 和用户 ID 约束未删除绑定。面板用户名的原唯一约束继续覆盖历史行。
- `blade_vpn_subscription.vpn_account_id` 是可空 BIGINT，外键指向 VPN 账户 ID。历史已交付行按原有同 ID、同租户、同用户关系回填。已交付行必须持有账户引用。首次开户中的订阅在确认开户的事务中补齐关联。
- `usage_baseline` 为非负 BIGINT，默认 0。复用账户时记录生效前的累计用量，持久化新周期起止时间。面板接收本周期配额加累计用量得到的绝对上限。显示本周期流量时扣除基线，回查重试使用同一绝对目标。VPN 管理的面板账户使用 `no_reset`，面板侧运营需保持累计用量连续。
- 已有的开通状态值和占位唯一键继续使用。提前购买的周期占用已预约的时间区间，到期接续时领取生效名额。运营发放和商城兑换在同一账户的已有周期后排期。商城在生效确认前显示处理中，并按开通方提供的时间回查。
- 账户原面板须有目标套餐的有效绑定。首次选面板用套餐默认路由，已有账户使用原面板。原面板不兼容时返回明确原因。
- 增加租户与账户的周期查询索引，以及手动开户待确认状态的部分索引。

## 发布与恢复

1. 备份数据库并暂停所有旧版 VPN 写入，包含手动开户、认领、运营发放、商城履约和后台任务。先核实已受理的开户任务，再停止旧版实例。
2. 使用下列查询找出冲突归属。查看历史订单、用量及用户正在使用的链接，经确认后保留一个绑定并归档多余绑定。保留历史账户行供原订阅回填，避免物理删除。仍在使用中的权益和订阅链接由运营逐条核对。

   ```sql
   WITH ownership AS (
       SELECT tenant_id COLLATE "C", owner_user_id
       FROM blade_vpn_account WHERE is_deleted = 0
       UNION ALL
       SELECT tenant_id COLLATE "C", owner_user_id
       FROM blade_vpn_account_operation
       WHERE is_deleted = 0 AND action = 'create' AND status IN (1, 2, 3)
       UNION ALL
       SELECT tenant_id, owner_user_id
       FROM blade_vpn_subscription WHERE is_deleted = 0 AND status BETWEEN 1 AND 4
   )
   SELECT tenant_id, owner_user_id, count(*) FROM ownership
   GROUP BY tenant_id, owner_user_id HAVING count(*) > 1;
   ```

3. 通过部署迁移执行 `000004`。发现冲突归属或无法回填的已交付历史记录时，迁移事务回滚。核对并修正对应归属后重试。
4. 迁移成功后启动新版 VPN 和 Commerce，再发布 Saber。先用已认领用户核对开通复用，然后核对已有用户续期、面板链接和用量。恢复写入后，新周期依赖显式账户关联，应用问题采用前向修复。若写入恢复前需要回退，使用发布前数据库备份和对应的旧版应用。
