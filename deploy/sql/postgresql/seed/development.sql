-- 仅用于隔离开发和联调。按顺序先应用 PostgreSQL 结构与参考种子。

INSERT INTO blade_dept (id, tenant_id, parent_id, dept_name, full_name, sort, remark, status, is_deleted) VALUES
    (1123598813738675201, '000000', 0, '总部', 'go-blade 集团总部', 1, '顶级总部机构', 1, 0),
    (1123598813738675202, '000000', 1123598813738675201, '研发部', '云原生平台研发部', 2, '核心技术研发部门', 1, 0)
ON CONFLICT (id) DO NOTHING;

INSERT INTO blade_user (id, tenant_id, account, password, name, real_name, avatar, email, phone, dept_id, role_id, status, is_deleted) VALUES
    (1123598821738675201, '000000', 'admin@goblade.io', '$2a$10$jcV1t6Hr03Ma0wddRitEPOBkG8cI6LeDI1jOGlmydT6HmyGKudPDa', '管理员', '系统管理员', '', 'admin@goblade.io', '18888888888', 1123598813738675201, '1123598816738675201', 1, 0)
ON CONFLICT (id) DO NOTHING;

INSERT INTO blade_post (id, tenant_id, category, post_code, post_name, sort, remark, status, is_deleted) VALUES
    (1123598820738675201, '000000', 1, 'CEO', '首席执行官', 1, '集团高层管理岗', 1, 0),
    (1123598820738675202, '000000', 2, 'CTO', '首席技术官', 2, '技术研发负责人', 1, 0),
    (1123598820738675203, '000000', 3, 'DEV', '高级研发工程师', 3, '核心微服务研发岗', 1, 0)
ON CONFLICT (id) DO NOTHING;

INSERT INTO blade_notice (id, tenant_id, title, category, release_time, content, status, is_deleted) VALUES
    (1123598818738675201, '000000', '欢迎使用 go-blade 云原生微服务开发平台', 1, '2026-10-27 09:00:00', '欢迎使用 go-blade 生产级微服务底座！系统已内置多租户物理隔离、RBAC 菜单与按钮权限、DataScope 五级行级数据权限、OpenTelemetry 全链路追踪及高可用治理能力。', 1, 0)
ON CONFLICT (id) DO NOTHING;

INSERT INTO blade_param (id, tenant_id, param_name, param_key, param_value, remark, status, is_deleted) VALUES
    (1123598819738675201, '000000', '账号初始密码', 'account.initPassword', '123456', '新增用户未指定密码时的默认初始密码', 1, 0)
ON CONFLICT (id) DO NOTHING;
