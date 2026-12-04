-- 客户端目录、可恢复操作和共享邮箱验证码；既有资料邮箱不自动绑定。
ALTER TABLE blade_user ADD COLUMN email_revision bigint NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS blade_auth_client (
 id bigint PRIMARY KEY, tenant_id varchar(12) NOT NULL, client_id varchar(100) NOT NULL,
 metadata text NOT NULL, revision bigint NOT NULL DEFAULT 0, state varchar(20) NOT NULL,
 operation_key varchar(80) NOT NULL DEFAULT '', operation_action varchar(20) NOT NULL DEFAULT '', lease_until bigint NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX uk_auth_client_id ON blade_auth_client(client_id);
CREATE INDEX idx_auth_client_tenant ON blade_auth_client(tenant_id);
CREATE TABLE IF NOT EXISTS blade_auth_client_operation (
 id bigint PRIMARY KEY, tenant_id varchar(12) NOT NULL, operation_key varchar(80) NOT NULL,
 record_id bigint NOT NULL, request_hash varchar(64) NOT NULL, request_body text NOT NULL,
 state varchar(20) NOT NULL, actor_id bigint NOT NULL
);
CREATE UNIQUE INDEX uk_client_operation ON blade_auth_client_operation(tenant_id,operation_key);
CREATE TABLE IF NOT EXISTS blade_auth_email_binding (
 id bigint PRIMARY KEY, tenant_id varchar(12) NOT NULL, email varchar(254) NOT NULL,
 user_id bigint NOT NULL, profile_revision bigint NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX uk_email_binding ON blade_auth_email_binding(tenant_id,email);
CREATE UNIQUE INDEX uk_email_user ON blade_auth_email_binding(tenant_id,user_id);
CREATE TABLE IF NOT EXISTS blade_auth_email_code (
 `key` varchar(64) PRIMARY KEY, tenant_id varchar(12) NOT NULL, user_id bigint NOT NULL,
 profile_revision bigint NOT NULL DEFAULT 0, digest varchar(64) NOT NULL, nonce varchar(64) NOT NULL,
 expires_at bigint NOT NULL, attempts int NOT NULL DEFAULT 0
);
CREATE INDEX idx_email_code_user ON blade_auth_email_code(tenant_id,user_id);
CREATE TABLE IF NOT EXISTS blade_auth_email_rate (
 `key` varchar(64) PRIMARY KEY, tenant_id varchar(12) NOT NULL, count bigint NOT NULL, expires_at bigint NOT NULL
);

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action) SELECT 1123598815738675400,1123598815738675200,'client_management','客户端管理','/system/client','views/system/client','el-icon-Document',10,1,'' WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738675400);
INSERT INTO blade_role_menu(id,role_id,menu_id) SELECT 1123598817738675400,r.id,1123598815738675400 FROM blade_role r WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738675400);

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action) SELECT 1123598815738675401,1123598815738675400,'client_management_view','查看客户端','','','el-icon-Document',10,2,'client:view' WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738675401);
INSERT INTO blade_role_menu(id,role_id,menu_id) SELECT 1123598817738675401,r.id,1123598815738675401 FROM blade_role r WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738675401);

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action) SELECT 1123598815738675402,1123598815738675400,'client_management_create','创建客户端','','','el-icon-Document',10,2,'client:create' WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738675402);
INSERT INTO blade_role_menu(id,role_id,menu_id) SELECT 1123598817738675402,r.id,1123598815738675402 FROM blade_role r WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738675402);

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action) SELECT 1123598815738675403,1123598815738675400,'client_management_edit','编辑客户端','','','el-icon-Document',10,2,'client:edit' WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738675403);
INSERT INTO blade_role_menu(id,role_id,menu_id) SELECT 1123598817738675403,r.id,1123598815738675403 FROM blade_role r WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738675403);

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action) SELECT 1123598815738675404,1123598815738675400,'client_management_rotate','轮换与撤销','','','el-icon-Document',10,2,'client:rotate' WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738675404);
INSERT INTO blade_role_menu(id,role_id,menu_id) SELECT 1123598817738675404,r.id,1123598815738675404 FROM blade_role r WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738675404);

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action) SELECT 1123598815738675405,1123598815738675400,'client_management_delete','删除客户端','','','el-icon-Document',10,2,'client:delete' WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738675405);
INSERT INTO blade_role_menu(id,role_id,menu_id) SELECT 1123598817738675405,r.id,1123598815738675405 FROM blade_role r WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0 AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738675405);
