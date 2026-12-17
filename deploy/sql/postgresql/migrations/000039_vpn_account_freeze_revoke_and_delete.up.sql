-- 000039_vpn_account_freeze_revoke_and_delete.up.sql
-- VPN 服务专属冻结、订阅吊销与受控删除增量迁移：
-- 1. blade_vpn_account 新增 frozen、freeze_reason 列与 idx_vpn_account_frozen 局部索引（保持 status 列定义不变）；
-- 2. blade_menu 新增删除账户按钮权限 (vpn:account:delete)，并仅向默认管理员角色幂等授权。
-- 3. blade_vpn_account_operation 保存预冻结前状态，供请求重试或进程重启后恢复。
-- 严守架构红线：0 外键、0 业务 CHECK、0 触发器、0 生成列。

ALTER TABLE blade_vpn_account
    ADD COLUMN IF NOT EXISTS frozen smallint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS freeze_reason varchar(255) NOT NULL DEFAULT '';

COMMENT ON COLUMN blade_vpn_account.frozen IS 'VPN服务冻结状态(0正常 1已冻结)';
COMMENT ON COLUMN blade_vpn_account.freeze_reason IS 'VPN服务冻结原因';

CREATE INDEX IF NOT EXISTS idx_vpn_account_frozen
    ON blade_vpn_account (tenant_id, frozen, id DESC)
    WHERE is_deleted = 0;

ALTER TABLE blade_vpn_account_operation
    ADD COLUMN IF NOT EXISTS prev_frozen smallint,
    ADD COLUMN IF NOT EXISTS prev_freeze_reason varchar(255) NOT NULL DEFAULT '';

COMMENT ON COLUMN blade_vpn_account_operation.prev_frozen IS '预冻结前的本地冻结状态，NULL 表示未记录快照';
COMMENT ON COLUMN blade_vpn_account_operation.prev_freeze_reason IS '预冻结前的本地冻结原因';

INSERT INTO blade_menu (id, parent_id, code, name, alias, path, component, icon, sort, category, action, status, is_deleted) VALUES
    (1123598815738681530, 1123598815738681302, 'vpn_account_delete', '删除账户', '', '', '', '', 8, 2, 'vpn:account:delete', 1, 0)
ON CONFLICT (id) DO NOTHING;

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT GREATEST(1123598817738900000::bigint, COALESCE((SELECT MAX(id) FROM blade_role_menu), 0))
       + row_number() OVER (ORDER BY admin_roles.role_id),
       admin_roles.role_id,
       1123598815738681530::bigint
FROM (
    SELECT r.id AS role_id
    FROM blade_role AS r
    WHERE r.is_deleted = 0
      AND (r.id = 1123598816738675201 OR lower(trim(r.role_alias)) IN ('administrator', 'admin'))
) AS admin_roles
WHERE NOT EXISTS (
    SELECT 1
    FROM blade_role_menu AS existing
    WHERE existing.role_id = admin_roles.role_id
      AND existing.menu_id = 1123598815738681530
);
