-- ReportService首期由Desk托管，目录和设计会话都按租户隔离。
CREATE TABLE IF NOT EXISTS blade_report (
 id bigint PRIMARY KEY, tenant_id varchar(12) NOT NULL, creation_key varchar(80) NOT NULL,
 name varchar(100) NOT NULL, content text, revision bigint NOT NULL DEFAULT 0,
 state varchar(24) NOT NULL, operation_key varchar(80) NOT NULL DEFAULT '', operation_owner bigint NOT NULL,
 pending_name varchar(100) NOT NULL DEFAULT '', pending_content text, lease_until bigint NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX uk_report_create ON blade_report(tenant_id,creation_key);
CREATE TABLE IF NOT EXISTS blade_report_design_session (
 digest varchar(64) PRIMARY KEY, tenant_id varchar(12) NOT NULL, user_id bigint NOT NULL,
 report_id bigint NOT NULL, revision bigint NOT NULL, token_id varchar(255) NOT NULL, expires_at bigint NOT NULL
);
CREATE INDEX idx_report_design_expiry ON blade_report_design_session(tenant_id,expires_at);

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action) SELECT 1123598815738675420,0,'report_management','报表管理','/report/reportlist','views/report/reportlist','el-icon-Document',10,1,'' WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738675420);
INSERT INTO blade_role_menu(id,role_id,menu_id) SELECT 1123598817738675420,r.id,1123598815738675420 FROM blade_role r WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738675420);

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action) SELECT 1123598815738675421,1123598815738675420,'report_management_view','查看目录','','','el-icon-Document',10,2,'report:view' WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738675421);
INSERT INTO blade_role_menu(id,role_id,menu_id) SELECT 1123598817738675421,r.id,1123598815738675421 FROM blade_role r WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738675421);

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action) SELECT 1123598815738675422,1123598815738675420,'report_management_create','创建报表','','','el-icon-Document',10,2,'report:create' WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738675422);
INSERT INTO blade_role_menu(id,role_id,menu_id) SELECT 1123598817738675422,r.id,1123598815738675422 FROM blade_role r WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738675422);

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action) SELECT 1123598815738675423,1123598815738675420,'report_management_design','设计报表','','','el-icon-Document',10,2,'report:design' WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738675423);
INSERT INTO blade_role_menu(id,role_id,menu_id) SELECT 1123598817738675423,r.id,1123598815738675423 FROM blade_role r WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738675423);

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action) SELECT 1123598815738675424,1123598815738675420,'report_management_preview','预览报表','','','el-icon-Document',10,2,'report:preview' WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738675424);
INSERT INTO blade_role_menu(id,role_id,menu_id) SELECT 1123598817738675424,r.id,1123598815738675424 FROM blade_role r WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738675424);

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action) SELECT 1123598815738675425,1123598815738675420,'report_management_delete','删除报表','','','el-icon-Document',10,2,'report:delete' WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738675425);
INSERT INTO blade_role_menu(id,role_id,menu_id) SELECT 1123598817738675425,r.id,1123598815738675425 FROM blade_role r WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738675425);
