-- Batch 5：附件原存储绑定、跨副本排他启用及资源管理导航。
-- 存量附件不猜测原存储，storage_fingerprint 为空时由管理员核对归属。
ALTER TABLE blade_attach ADD COLUMN storage_config_id bigint NOT NULL DEFAULT 0;
ALTER TABLE blade_attach ADD COLUMN storage_fingerprint varchar(64) NOT NULL DEFAULT '';
CREATE INDEX idx_attach_storage_config ON blade_attach (tenant_id, storage_config_id, is_deleted);
ALTER TABLE blade_oss ADD COLUMN active_tenant varchar(12) NULL;
-- 修复历史重复启用：保留每租户 ID 最大的记录，与原解析规则一致。
UPDATE blade_oss SET status = 1 WHERE status = 2 AND is_deleted = 0 AND id NOT IN (
 SELECT selected_id FROM (SELECT MAX(id) AS selected_id FROM blade_oss WHERE status = 2 AND is_deleted = 0 GROUP BY tenant_id) AS active_rows
);
UPDATE blade_oss SET active_tenant = tenant_id WHERE status = 2 AND is_deleted = 0;
CREATE UNIQUE INDEX ux_oss_active_tenant ON blade_oss (active_tenant);

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action)
SELECT 1123598815738675376,0,'resource_management','资源管理','/resource','Layout','el-icon-FolderOpened',7,1,''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675376);

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action)
SELECT 1123598815738675377,1123598815738675376,'resource_oss','OSS配置','/resource/oss','views/resource/oss','el-icon-Setting',1,1,''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675377);

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action)
SELECT 1123598815738675378,1123598815738675376,'resource_attach','附件管理','/resource/attach','views/resource/attach','el-icon-Document',2,1,''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675378);

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action)
SELECT 1123598815738675379,1123598815738675378,'resource_attach_list','附件查询','','','',1,2,'attach:list'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675379);

UPDATE blade_menu SET parent_id = 1123598815738675377 WHERE action IN ('oss:list','oss:add','oss:delete') AND is_deleted = 0;
UPDATE blade_menu SET parent_id = 1123598815738675378 WHERE action = 'attach:delete' AND is_deleted = 0;

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738675237,r.id,1123598815738675376 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675376)
 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675237);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738675238,r.id,1123598815738675377 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675377)
 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675238);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738675239,r.id,1123598815738675378 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675378)
 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675239);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738675240,r.id,1123598815738675379 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675379)
 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675240);
