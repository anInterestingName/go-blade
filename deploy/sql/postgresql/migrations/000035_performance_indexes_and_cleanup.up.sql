-- 000035_performance_indexes_and_cleanup.up.sql
-- PERF-BE-06: 清理历史 PAD SPACE 尾随空格数据与 61 个冗余索引，无隙重建 3 个 rtrim 部分唯一索引，
-- 补充 VPN 取消独立退避列 cancel_next_attempt 并回填，补齐高频业务列表/对账/后台队列部分与复合索引。

-- ============================================================================
-- 1. 清洗存量数据尾随空格（39 表 59 列，在保留既有 rtrim 唯一索引护航下执行）
-- ============================================================================

UPDATE blade_ai_prompt
SET tenant_id = rtrim(tenant_id), prompt_code = rtrim(prompt_code)
WHERE tenant_id <> rtrim(tenant_id) OR prompt_code <> rtrim(prompt_code);

UPDATE blade_ai_prompt_version
SET tenant_id = rtrim(tenant_id)
WHERE tenant_id <> rtrim(tenant_id);

UPDATE blade_auth_browser_session
SET id = rtrim(id), family_id = rtrim(family_id)
WHERE id <> rtrim(id) OR family_id <> rtrim(family_id);

UPDATE blade_auth_client
SET client_id = rtrim(client_id)
WHERE client_id <> rtrim(client_id);

UPDATE blade_auth_client_operation
SET tenant_id = rtrim(tenant_id), operation_key = rtrim(operation_key)
WHERE tenant_id <> rtrim(tenant_id) OR operation_key <> rtrim(operation_key);

UPDATE blade_auth_email_binding
SET tenant_id = rtrim(tenant_id), email = rtrim(email)
WHERE tenant_id <> rtrim(tenant_id) OR email <> rtrim(email);

UPDATE blade_auth_email_code
SET key = rtrim(key)
WHERE key <> rtrim(key);

UPDATE blade_auth_email_flow
SET key = rtrim(key), slot = rtrim(slot)
WHERE key <> rtrim(key) OR slot <> rtrim(slot);

UPDATE blade_auth_email_rate
SET key = rtrim(key)
WHERE key <> rtrim(key);

UPDATE blade_auth_session_consumed
SET session_id = rtrim(session_id), digest = rtrim(digest)
WHERE session_id <> rtrim(session_id) OR digest <> rtrim(digest);

UPDATE blade_commerce_asset_account
SET tenant_id = rtrim(tenant_id), asset_type = rtrim(asset_type)
WHERE tenant_id <> rtrim(tenant_id) OR asset_type <> rtrim(asset_type);

UPDATE blade_commerce_asset_entry
SET tenant_id = rtrim(tenant_id), source_type = rtrim(source_type)
WHERE tenant_id <> rtrim(tenant_id) OR source_type <> rtrim(source_type);

UPDATE blade_commerce_card
SET tenant_id = rtrim(tenant_id)
WHERE tenant_id <> rtrim(tenant_id);

UPDATE blade_commerce_delivery
SET tenant_id = rtrim(tenant_id)
WHERE tenant_id <> rtrim(tenant_id);

UPDATE blade_commerce_entitlement
SET tenant_id = rtrim(tenant_id)
WHERE tenant_id <> rtrim(tenant_id);

UPDATE blade_commerce_fulfillment_task
SET tenant_id = rtrim(tenant_id)
WHERE tenant_id <> rtrim(tenant_id);

UPDATE blade_commerce_order
SET order_no = rtrim(order_no)
WHERE order_no <> rtrim(order_no);

UPDATE blade_commerce_order_item
SET tenant_id = rtrim(tenant_id)
WHERE tenant_id <> rtrim(tenant_id);

UPDATE blade_commerce_product
SET tenant_id = rtrim(tenant_id), code = rtrim(code)
WHERE tenant_id <> rtrim(tenant_id) OR code <> rtrim(code);

UPDATE blade_commerce_product_asset
SET tenant_id = rtrim(tenant_id)
WHERE tenant_id <> rtrim(tenant_id);

UPDATE blade_commerce_request
SET tenant_id = rtrim(tenant_id), operation = rtrim(operation), request_id = rtrim(request_id)
WHERE tenant_id <> rtrim(tenant_id) OR operation <> rtrim(operation) OR request_id <> rtrim(request_id);

UPDATE blade_commerce_service_binding
SET tenant_id = rtrim(tenant_id)
WHERE tenant_id <> rtrim(tenant_id);

UPDATE blade_commerce_settlement
SET tenant_id = rtrim(tenant_id)
WHERE tenant_id <> rtrim(tenant_id);

UPDATE blade_commerce_sku
SET tenant_id = rtrim(tenant_id), code = rtrim(code)
WHERE tenant_id <> rtrim(tenant_id) OR code <> rtrim(code);

UPDATE blade_oss
SET active_tenant = rtrim(active_tenant)
WHERE active_tenant IS NOT NULL AND active_tenant <> rtrim(active_tenant);

UPDATE blade_param
SET tenant_id = rtrim(tenant_id)
WHERE tenant_id <> rtrim(tenant_id);

UPDATE blade_region
SET code = rtrim(code)
WHERE code <> rtrim(code);

UPDATE blade_report
SET tenant_id = rtrim(tenant_id), creation_key = rtrim(creation_key)
WHERE tenant_id <> rtrim(tenant_id) OR creation_key <> rtrim(creation_key);

UPDATE blade_report_design_session
SET digest = rtrim(digest)
WHERE digest <> rtrim(digest);

UPDATE blade_setting_audit
SET tenant_id = rtrim(tenant_id), setting_key = rtrim(setting_key)
WHERE tenant_id <> rtrim(tenant_id) OR setting_key <> rtrim(setting_key);

UPDATE blade_tag
SET tenant_id = rtrim(tenant_id), tag_code = rtrim(tag_code)
WHERE tenant_id <> rtrim(tenant_id) OR tag_code <> rtrim(tag_code);

UPDATE blade_tag_category
SET tenant_id = rtrim(tenant_id), category_code = rtrim(category_code)
WHERE tenant_id <> rtrim(tenant_id) OR category_code <> rtrim(category_code);

UPDATE blade_tenant
SET tenant_id = rtrim(tenant_id)
WHERE tenant_id <> rtrim(tenant_id);

UPDATE blade_user
SET tenant_id = rtrim(tenant_id), account = rtrim(account)
WHERE tenant_id <> rtrim(tenant_id) OR account <> rtrim(account);

UPDATE blade_vpn_account
SET panel_key = rtrim(panel_key), username = rtrim(username)
WHERE panel_key <> rtrim(panel_key) OR username <> rtrim(username);

UPDATE blade_vpn_account_operation
SET request_id = rtrim(request_id)
WHERE request_id <> rtrim(request_id);

UPDATE blade_vpn_panel
SET panel_key = rtrim(panel_key)
WHERE panel_key <> rtrim(panel_key);

UPDATE blade_vpn_plan
SET code = rtrim(code)
WHERE code <> rtrim(code);

UPDATE blade_vpn_subscription
SET tenant_id = rtrim(tenant_id), source = rtrim(source), request_id = rtrim(request_id)
WHERE tenant_id <> rtrim(tenant_id) OR source <> rtrim(source) OR request_id <> rtrim(request_id);

-- ============================================================================
-- 2. 删除 61 个冗余索引（46 个 *_padspace + 13 个 idx_*_is_deleted + 2 个 blade_log_usual）
-- ============================================================================

DROP INDEX IF EXISTS uk_tenant_id_padspace;
DROP INDEX IF EXISTS uk_user_active_account_padspace;
DROP INDEX IF EXISTS uk_param_tenant_managed_key_padspace;
DROP INDEX IF EXISTS uk_setting_audit_tenant_key_ver_padspace;
DROP INDEX IF EXISTS ux_oss_active_tenant_padspace;
DROP INDEX IF EXISTS blade_region_pkey_padspace;
DROP INDEX IF EXISTS uk_blade_tag_category_tenant_code_padspace;
DROP INDEX IF EXISTS uk_blade_tag_tenant_category_code_padspace;
DROP INDEX IF EXISTS uk_blade_ai_prompt_tenant_code_padspace;
DROP INDEX IF EXISTS uk_blade_ai_prompt_version_no_padspace;
DROP INDEX IF EXISTS uk_auth_client_id_padspace;
DROP INDEX IF EXISTS uk_report_create_padspace;
DROP INDEX IF EXISTS uq_c_product_code_padspace;
DROP INDEX IF EXISTS uq_c_sku_code_padspace;
DROP INDEX IF EXISTS uq_c_product_asset_version_padspace;
DROP INDEX IF EXISTS uq_c_asset_account_owner_padspace;
DROP INDEX IF EXISTS uq_c_order_no_padspace;
DROP INDEX IF EXISTS uq_c_order_item_order_padspace;
DROP INDEX IF EXISTS uq_c_asset_entry_revision_padspace;
DROP INDEX IF EXISTS uq_c_asset_entry_source_padspace;
DROP INDEX IF EXISTS uq_c_asset_entry_reversal_padspace;
DROP INDEX IF EXISTS uq_c_settlement_order_padspace;
DROP INDEX IF EXISTS uq_c_entitlement_item_padspace;
DROP INDEX IF EXISTS uq_c_delivery_unit_padspace;
DROP INDEX IF EXISTS uq_c_delivery_card_padspace;
DROP INDEX IF EXISTS uq_c_delivery_entitlement_padspace;
DROP INDEX IF EXISTS blade_commerce_service_binding_pkey_padspace;
DROP INDEX IF EXISTS uk_c_fulfillment_order_padspace;
DROP INDEX IF EXISTS uq_c_request_key_padspace;
DROP INDEX IF EXISTS uk_vpn_account_remote_padspace;
DROP INDEX IF EXISTS uk_vpn_operation_request_padspace;
DROP INDEX IF EXISTS uk_vpn_plan_code_padspace;
DROP INDEX IF EXISTS uk_vpn_panel_key_padspace;
DROP INDEX IF EXISTS uk_email_binding_padspace;
DROP INDEX IF EXISTS uk_email_user_padspace;
DROP INDEX IF EXISTS blade_auth_email_code_pkey_padspace;
DROP INDEX IF EXISTS blade_auth_email_rate_pkey_padspace;
DROP INDEX IF EXISTS blade_auth_email_flow_pkey_padspace;
DROP INDEX IF EXISTS uk_email_flow_slot_padspace;
DROP INDEX IF EXISTS blade_auth_browser_session_pkey_padspace;
DROP INDEX IF EXISTS uk_browser_session_family_padspace;
DROP INDEX IF EXISTS blade_auth_session_consumed_pkey_padspace;
DROP INDEX IF EXISTS uk_vpn_sub_request_padspace;
DROP INDEX IF EXISTS uk_vpn_sub_active_owner_padspace;
DROP INDEX IF EXISTS uk_client_operation_padspace;
DROP INDEX IF EXISTS blade_report_design_session_pkey_padspace;

DROP INDEX IF EXISTS idx_tenant_is_deleted;
DROP INDEX IF EXISTS idx_user_is_deleted;
DROP INDEX IF EXISTS idx_dept_is_deleted;
DROP INDEX IF EXISTS idx_role_is_deleted;
DROP INDEX IF EXISTS idx_menu_is_deleted;
DROP INDEX IF EXISTS idx_dict_is_deleted;
DROP INDEX IF EXISTS idx_notice_is_deleted;
DROP INDEX IF EXISTS idx_param_is_deleted;
DROP INDEX IF EXISTS idx_attach_is_deleted;
DROP INDEX IF EXISTS idx_oss_is_deleted;
DROP INDEX IF EXISTS idx_post_is_deleted;
DROP INDEX IF EXISTS idx_region_is_deleted;
DROP INDEX IF EXISTS idx_top_menu_is_deleted;

DROP INDEX IF EXISTS idx_log_usual_tenant_time;
DROP INDEX IF EXISTS idx_log_usual_level;

-- ============================================================================
-- 3. 无隙重建 3 个无孪生 rtrim 部分唯一索引（保持原索引名）
-- ============================================================================

DROP INDEX IF EXISTS uq_c_asset_entry_payment_source_new;
CREATE UNIQUE INDEX uq_c_asset_entry_payment_source_new
    ON blade_commerce_asset_entry (tenant_id, source_type, source_id)
    WHERE source_type IN ('RECHARGE', 'DIRECT_PAY', 'REFUND_HOLD', 'REFUND_RELEASE');
DROP INDEX IF EXISTS uq_c_asset_entry_payment_source;
ALTER INDEX uq_c_asset_entry_payment_source_new RENAME TO uq_c_asset_entry_payment_source;

DROP INDEX IF EXISTS uq_c_card_hash_live_new;
CREATE UNIQUE INDEX uq_c_card_hash_live_new
    ON blade_commerce_card (tenant_id, sku_id, content_hash)
    WHERE is_deleted = 0;
DROP INDEX IF EXISTS uq_c_card_hash_live;
ALTER INDEX uq_c_card_hash_live_new RENAME TO uq_c_card_hash_live;

DROP INDEX IF EXISTS uq_c_settlement_entry_active_new;
CREATE UNIQUE INDEX uq_c_settlement_entry_active_new
    ON blade_commerce_settlement (tenant_id, asset_entry_id)
    WHERE asset_entry_id IS NOT NULL;
DROP INDEX IF EXISTS uq_c_settlement_entry_active;
ALTER INDEX uq_c_settlement_entry_active_new RENAME TO uq_c_settlement_entry_active;

-- ============================================================================
-- 4. blade_vpn_subscription 新增独立取消退避列 cancel_next_attempt 并回填
-- ============================================================================

ALTER TABLE blade_vpn_subscription
    ADD COLUMN IF NOT EXISTS cancel_next_attempt timestamp(3) without time zone NULL DEFAULT NULL;

UPDATE blade_vpn_subscription
SET cancel_next_attempt = next_attempt,
    next_attempt = NULL
WHERE cancel_state = 1
  AND next_attempt IS NOT NULL
  AND status = 5
  AND is_deleted = 0;

-- ============================================================================
-- 5. 补齐缺失复合与部分索引，并替换无 tenant_id 前导/非部分队列索引
-- ============================================================================

CREATE INDEX IF NOT EXISTS ix_attach_tenant_file_name
    ON blade_attach (tenant_id, name)
    WHERE is_deleted = 0;

CREATE INDEX IF NOT EXISTS idx_dict_code_c_sort_id
    ON blade_dict (code COLLATE "C", sort, id)
    WHERE is_deleted = 0;

CREATE INDEX IF NOT EXISTS ix_desk_inbox_open_recipient
    ON blade_desk_inbox (tenant_id, recipient_user_id, create_time DESC, id DESC)
    WHERE is_deleted = 0 AND action_status = 'OPEN';

CREATE INDEX IF NOT EXISTS idx_ai_prompt_tenant_updated_id
    ON blade_ai_prompt (tenant_id, update_time DESC, id DESC)
    WHERE is_deleted = 0;

CREATE INDEX IF NOT EXISTS idx_user_tenant_id_desc
    ON blade_user (tenant_id, id DESC)
    WHERE is_deleted = 0;

CREATE INDEX IF NOT EXISTS idx_user_tenant_dept_id_desc
    ON blade_user (tenant_id, dept_id, id DESC)
    WHERE is_deleted = 0;

DROP INDEX IF EXISTS idx_outbox_status_next;
CREATE INDEX IF NOT EXISTS idx_mq_outbox_pending_due
    ON blade_mq_outbox (next_retry_at, id)
    WHERE status = 0;

DROP INDEX IF EXISTS idx_c_fulfillment_due;
CREATE INDEX IF NOT EXISTS idx_c_fulfillment_due
    ON blade_commerce_fulfillment_task (tenant_id, next_attempt, id)
    WHERE next_attempt IS NOT NULL;

DROP INDEX IF EXISTS ix_c_recharge_order_credit;
CREATE INDEX IF NOT EXISTS ix_c_recharge_order_credit
    ON blade_commerce_recharge_order (tenant_id, next_credit_at, id)
    WHERE is_deleted = 0 AND credit_state = 'PENDING';

DROP INDEX IF EXISTS ix_c_payment_order_check;
CREATE INDEX IF NOT EXISTS ix_c_payment_order_check
    ON blade_commerce_payment_order (tenant_id, next_check_at, id)
    WHERE state IN ('CREATED', 'UNKNOWN', 'PENDING');

CREATE INDEX IF NOT EXISTS ix_c_payment_order_reconcile_paid
    ON blade_commerce_payment_order (tenant_id, merchant_id, paid_at, id)
    WHERE state = 'PAID';

DROP INDEX IF EXISTS ix_c_payment_refund_check;
CREATE INDEX IF NOT EXISTS ix_c_payment_refund_check
    ON blade_commerce_payment_refund (tenant_id, next_check_at, id)
    WHERE state IN ('PENDING', 'UNKNOWN', 'RESTORE_PENDING');

CREATE INDEX IF NOT EXISTS ix_c_payment_refund_reconcile
    ON blade_commerce_payment_refund (tenant_id, merchant_id, refunded_at, id)
    WHERE state = 'SUCCEEDED';

CREATE INDEX IF NOT EXISTS ix_c_payment_refund_tenant_list
    ON blade_commerce_payment_refund (tenant_id, create_time DESC, id DESC);

CREATE INDEX IF NOT EXISTS ix_c_payment_refund_payment_list
    ON blade_commerce_payment_refund (tenant_id, payment_id, create_time DESC, id DESC);

DROP INDEX IF EXISTS idx_vpn_sub_due;
CREATE INDEX IF NOT EXISTS idx_vpn_sub_provision_due
    ON blade_vpn_subscription (next_attempt, id)
    WHERE is_deleted = 0 AND status BETWEEN 1 AND 4 AND next_attempt IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_vpn_sub_cancel_due
    ON blade_vpn_subscription (cancel_next_attempt, id)
    WHERE is_deleted = 0 AND cancel_state = 1;

CREATE INDEX IF NOT EXISTS ix_c_order_admin_completed
    ON blade_commerce_order (tenant_id, completed_time DESC, id DESC)
    WHERE is_deleted = 0;

CREATE INDEX IF NOT EXISTS ix_c_card_tenant_status_id_desc
    ON blade_commerce_card (tenant_id, status, id DESC)
    WHERE is_deleted = 0;

CREATE INDEX IF NOT EXISTS ix_c_card_tenant_id_desc
    ON blade_commerce_card (tenant_id, id DESC)
    WHERE is_deleted = 0;

CREATE INDEX IF NOT EXISTS ix_c_direct_purchase_fallback_alert
    ON blade_commerce_direct_purchase (tenant_id, fulfilled_at)
    WHERE is_deleted = 0 AND intent_state = 'FALLBACK_CREDITED';
