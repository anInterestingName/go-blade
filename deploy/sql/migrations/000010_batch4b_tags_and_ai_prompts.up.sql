-- 000010_batch4b_tags_and_ai_prompts.up.sql
-- Batch 4B（工单 24–28）：标签分类/标签树与 AI 提示词草稿/发布/回滚表、导航菜单及细粒度 RBAC 权限种子（仅授权默认管理员，不扩权普通角色）。

CREATE TABLE IF NOT EXISTS blade_tag_category (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  category_code varchar(64) NOT NULL,
  category_name varchar(100) NOT NULL,
  selection_mode smallint NOT NULL DEFAULT 1,
  max_select_count int NOT NULL DEFAULT 1,
  sort int NOT NULL DEFAULT 0,
  remark varchar(500) DEFAULT '',
  lock_version bigint NOT NULL DEFAULT 0,
  create_user bigint DEFAULT 0,
  create_dept bigint DEFAULT 0,
  create_time datetime DEFAULT CURRENT_TIMESTAMP,
  update_user bigint DEFAULT 0,
  update_time datetime DEFAULT CURRENT_TIMESTAMP,
  status smallint NOT NULL DEFAULT 1,
  is_deleted smallint NOT NULL DEFAULT 0,
  PRIMARY KEY (id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uk_blade_tag_category_tenant_code
  ON blade_tag_category (tenant_id, category_code);

CREATE TABLE IF NOT EXISTS blade_tag (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  category_id bigint NOT NULL,
  parent_id bigint NOT NULL DEFAULT 0,
  ancestors varchar(512) NOT NULL DEFAULT '0',
  depth smallint NOT NULL DEFAULT 1,
  tag_code varchar(64) NOT NULL,
  tag_name varchar(100) NOT NULL,
  sort int NOT NULL DEFAULT 0,
  remark varchar(500) DEFAULT '',
  lock_version bigint NOT NULL DEFAULT 0,
  create_user bigint DEFAULT 0,
  create_dept bigint DEFAULT 0,
  create_time datetime DEFAULT CURRENT_TIMESTAMP,
  update_user bigint DEFAULT 0,
  update_time datetime DEFAULT CURRENT_TIMESTAMP,
  status smallint NOT NULL DEFAULT 1,
  is_deleted smallint NOT NULL DEFAULT 0,
  PRIMARY KEY (id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uk_blade_tag_tenant_category_code
  ON blade_tag (tenant_id, category_id, tag_code);

CREATE TABLE IF NOT EXISTS blade_ai_prompt (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  prompt_code varchar(64) NOT NULL,
  prompt_name varchar(100) NOT NULL,
  prompt_type varchar(32) NOT NULL DEFAULT 'GENERAL',
  publish_mode smallint NOT NULL DEFAULT 1,
  fixed_instruction text,
  user_template text,
  variable_schema text NOT NULL,
  draft_revision bigint NOT NULL DEFAULT 1,
  draft_dirty smallint NOT NULL DEFAULT 1,
  current_version_id bigint DEFAULT NULL,
  current_version_no int NOT NULL DEFAULT 0,
  lock_version bigint NOT NULL DEFAULT 0,
  create_user bigint NOT NULL DEFAULT 0,
  create_dept bigint DEFAULT 0,
  create_time datetime DEFAULT CURRENT_TIMESTAMP,
  update_user bigint DEFAULT 0,
  update_time datetime DEFAULT CURRENT_TIMESTAMP,
  status smallint NOT NULL DEFAULT 0,
  is_deleted smallint NOT NULL DEFAULT 0,
  PRIMARY KEY (id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uk_blade_ai_prompt_tenant_code
  ON blade_ai_prompt (tenant_id, prompt_code);

CREATE TABLE IF NOT EXISTS blade_ai_prompt_version (
  id bigint NOT NULL,
  tenant_id varchar(12) NOT NULL DEFAULT '000000',
  prompt_id bigint NOT NULL,
  version_no int NOT NULL,
  prompt_code varchar(64) NOT NULL,
  prompt_name varchar(100) NOT NULL,
  prompt_type varchar(32) NOT NULL DEFAULT 'GENERAL',
  fixed_instruction text,
  user_template text,
  variable_schema text NOT NULL,
  source_type int NOT NULL DEFAULT 1,
  source_version_id bigint DEFAULT NULL,
  source_draft_revision bigint DEFAULT NULL,
  content_hash varchar(64) NOT NULL,
  change_note varchar(500) NOT NULL DEFAULT '',
  publish_user bigint NOT NULL DEFAULT 0,
  publish_time datetime DEFAULT CURRENT_TIMESTAMP,
  create_user bigint DEFAULT 0,
  create_dept bigint DEFAULT 0,
  create_time datetime DEFAULT CURRENT_TIMESTAMP,
  update_user bigint DEFAULT 0,
  update_time datetime DEFAULT CURRENT_TIMESTAMP,
  status smallint NOT NULL DEFAULT 1,
  is_deleted smallint NOT NULL DEFAULT 0,
  PRIMARY KEY (id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uk_blade_ai_prompt_version_no
  ON blade_ai_prompt_version (tenant_id, prompt_id, version_no);

-- 菜单导航：标签管理 (/system/tag) 与 资产管理 -> 提示词管理 (/asset/prompt)
INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675216, 1123598815738675200, 'tag_manage', '标签管理', '/system/tag', 'views/system/tag', 'el-icon-PriceTag', 10, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675216);

INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675217, 0, 'asset', '资产管理', '/asset', 'Layout', 'el-icon-Collection', 5, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675217);

INSERT INTO blade_menu (id, parent_id, code, name, path, component, icon, sort, category, action)
SELECT 1123598815738675218, 1123598815738675217, 'prompt', '提示词管理', '/asset/prompt', 'views/asset/prompt', 'el-icon-Document', 1, 1, ''
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675218);

-- 标签分类与标签树 RBAC 动作权限按钮
INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675356, 1123598815738675216, 'tag_category_view', '分类查看', 2, 1, 'system:tag-category:view'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675356);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675357, 1123598815738675216, 'tag_category_add', '分类新增', 2, 2, 'system:tag-category:create'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675357);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675358, 1123598815738675216, 'tag_category_edit', '分类编辑', 2, 3, 'system:tag-category:edit'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675358);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675359, 1123598815738675216, 'tag_category_status', '分类状态', 2, 4, 'system:tag-category:status'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675359);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675360, 1123598815738675216, 'tag_category_delete', '分类删除', 2, 5, 'system:tag-category:delete'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675360);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675361, 1123598815738675216, 'tag_view', '标签查看', 2, 6, 'system:tag:view'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675361);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675362, 1123598815738675216, 'tag_add', '标签新增', 2, 7, 'system:tag:create'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675362);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675363, 1123598815738675216, 'tag_edit', '标签编辑', 2, 8, 'system:tag:edit'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675363);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675364, 1123598815738675216, 'tag_status', '标签状态', 2, 9, 'system:tag:status'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675364);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675365, 1123598815738675216, 'tag_delete', '标签删除', 2, 10, 'system:tag:delete'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675365);

-- AI 提示词管理 RBAC 动作权限按钮
INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675366, 1123598815738675218, 'prompt_view', '提示词查看', 2, 1, 'ai:prompt:view'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675366);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675367, 1123598815738675218, 'prompt_add', '提示词新增', 2, 2, 'ai:prompt:create'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675367);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675368, 1123598815738675218, 'prompt_edit', '提示词编辑', 2, 3, 'ai:prompt:edit'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675368);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675369, 1123598815738675218, 'prompt_copy', '提示词复制', 2, 4, 'ai:prompt:copy'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675369);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675370, 1123598815738675218, 'prompt_delete', '提示词删除', 2, 5, 'ai:prompt:delete'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675370);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675371, 1123598815738675218, 'prompt_preview', '提示词预览', 2, 6, 'ai:prompt:preview'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675371);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675372, 1123598815738675218, 'prompt_publish', '提示词发布', 2, 7, 'ai:prompt:publish'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675372);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675373, 1123598815738675218, 'prompt_disable', '提示词停用', 2, 8, 'ai:prompt:disable'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675373);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675374, 1123598815738675218, 'prompt_rollback', '提示词回滚', 2, 9, 'ai:prompt:rollback'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675374);

INSERT INTO blade_menu (id, parent_id, code, name, category, sort, action)
SELECT 1123598815738675375, 1123598815738675218, 'prompt_system_manage', '系统提示词策略管理', 2, 10, 'ai:prompt:system-manage'
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id = 1123598815738675375);

-- 仅授予默认管理租户 (000000) 的超级管理员角色 (administrator)
INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675214, r.id, 1123598815738675216 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675216)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675214);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675215, r.id, 1123598815738675217 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675217)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675215);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675216, r.id, 1123598815738675218 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675218)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675216);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675217, r.id, 1123598815738675356 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675356)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675217);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675218, r.id, 1123598815738675357 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675357)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675218);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675219, r.id, 1123598815738675358 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675358)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675219);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675220, r.id, 1123598815738675359 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675359)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675220);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675221, r.id, 1123598815738675360 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675360)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675221);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675222, r.id, 1123598815738675361 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675361)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675222);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675223, r.id, 1123598815738675362 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675362)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675223);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675224, r.id, 1123598815738675363 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675363)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675224);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675225, r.id, 1123598815738675364 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675364)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675225);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675226, r.id, 1123598815738675365 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675365)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675226);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675227, r.id, 1123598815738675366 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675366)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675227);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675228, r.id, 1123598815738675367 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675367)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675228);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675229, r.id, 1123598815738675368 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675368)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675229);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675230, r.id, 1123598815738675369 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675369)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675230);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675231, r.id, 1123598815738675370 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675370)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675231);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675232, r.id, 1123598815738675371 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675371)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675232);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675233, r.id, 1123598815738675372 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675372)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675233);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675234, r.id, 1123598815738675373 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675373)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675234);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675235, r.id, 1123598815738675374 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675374)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675235);

INSERT INTO blade_role_menu (id, role_id, menu_id)
SELECT 1123598817738675236, r.id, 1123598815738675375 FROM blade_role r
WHERE r.id = 1123598816738675201 AND r.tenant_id = '000000' AND r.role_alias = 'administrator' AND r.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id = r.id AND menu_id = 1123598815738675375)
  AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id = 1123598817738675236);
