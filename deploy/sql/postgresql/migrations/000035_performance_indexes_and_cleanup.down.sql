-- 000035_performance_indexes_and_cleanup.down.sql
-- 回滚 000035 新增/替换索引与 cancel_next_attempt 列，并恢复原 rtrim 部分唯一索引与既有冗余索引。

DROP INDEX IF EXISTS ix_c_direct_purchase_fallback_alert;
DROP INDEX IF EXISTS ix_c_card_tenant_id_desc;
DROP INDEX IF EXISTS ix_c_card_tenant_status_id_desc;
DROP INDEX IF EXISTS ix_c_order_admin_completed;
DROP INDEX IF EXISTS idx_vpn_sub_cancel_due;
DROP INDEX IF EXISTS idx_vpn_sub_provision_due;
DROP INDEX IF EXISTS ix_c_payment_refund_payment_list;
DROP INDEX IF EXISTS ix_c_payment_refund_tenant_list;
DROP INDEX IF EXISTS ix_c_payment_refund_reconcile;
DROP INDEX IF EXISTS ix_c_payment_order_reconcile_paid;
DROP INDEX IF EXISTS idx_mq_outbox_pending_due;
DROP INDEX IF EXISTS idx_user_tenant_dept_id_desc;
DROP INDEX IF EXISTS idx_user_tenant_id_desc;
DROP INDEX IF EXISTS idx_ai_prompt_tenant_updated_id;
DROP INDEX IF EXISTS ix_desk_inbox_open_recipient;
DROP INDEX IF EXISTS idx_dict_code_c_sort_id;
DROP INDEX IF EXISTS ix_attach_tenant_file_name;

DROP INDEX IF EXISTS ix_c_payment_refund_check;
CREATE INDEX ix_c_payment_refund_check
    ON blade_commerce_payment_refund (next_check_at, id)
    WHERE state IN ('PENDING', 'UNKNOWN', 'RESTORE_PENDING');

DROP INDEX IF EXISTS ix_c_payment_order_check;
CREATE INDEX ix_c_payment_order_check
    ON blade_commerce_payment_order (next_check_at, id)
    WHERE state IN ('CREATED', 'UNKNOWN', 'PENDING');

DROP INDEX IF EXISTS ix_c_recharge_order_credit;
CREATE INDEX ix_c_recharge_order_credit
    ON blade_commerce_recharge_order (next_credit_at, id)
    WHERE credit_state = 'PENDING';

DROP INDEX IF EXISTS idx_c_fulfillment_due;
CREATE INDEX idx_c_fulfillment_due
    ON blade_commerce_fulfillment_task (tenant_id, next_attempt, id);

CREATE INDEX IF NOT EXISTS idx_outbox_status_next
    ON blade_mq_outbox (status, next_retry_at);

CREATE INDEX IF NOT EXISTS idx_vpn_sub_due
    ON blade_vpn_subscription (next_attempt, id);

UPDATE blade_vpn_subscription
SET next_attempt = COALESCE(next_attempt, cancel_next_attempt)
WHERE cancel_state = 1
  AND cancel_next_attempt IS NOT NULL
  AND status = 5
  AND is_deleted = 0;

ALTER TABLE blade_vpn_subscription
    DROP COLUMN IF EXISTS cancel_next_attempt;

DROP INDEX IF EXISTS uq_c_settlement_entry_active_old;
CREATE UNIQUE INDEX uq_c_settlement_entry_active_old
    ON blade_commerce_settlement (rtrim(tenant_id), asset_entry_id)
    WHERE asset_entry_id IS NOT NULL;
DROP INDEX IF EXISTS uq_c_settlement_entry_active;
ALTER INDEX uq_c_settlement_entry_active_old RENAME TO uq_c_settlement_entry_active;

DROP INDEX IF EXISTS uq_c_card_hash_live_old;
CREATE UNIQUE INDEX uq_c_card_hash_live_old
    ON blade_commerce_card (rtrim(tenant_id), sku_id, content_hash)
    WHERE is_deleted = 0;
DROP INDEX IF EXISTS uq_c_card_hash_live;
ALTER INDEX uq_c_card_hash_live_old RENAME TO uq_c_card_hash_live;

DROP INDEX IF EXISTS uq_c_asset_entry_payment_source_old;
CREATE UNIQUE INDEX uq_c_asset_entry_payment_source_old
    ON blade_commerce_asset_entry (rtrim(tenant_id), source_type, source_id)
    WHERE source_type IN ('RECHARGE', 'DIRECT_PAY', 'REFUND_HOLD', 'REFUND_RELEASE');
DROP INDEX IF EXISTS uq_c_asset_entry_payment_source;
ALTER INDEX uq_c_asset_entry_payment_source_old RENAME TO uq_c_asset_entry_payment_source;

CREATE INDEX IF NOT EXISTS idx_log_usual_tenant_time ON blade_log_usual (tenant_id, create_time);
CREATE INDEX IF NOT EXISTS idx_log_usual_level ON blade_log_usual (log_level);

CREATE INDEX IF NOT EXISTS idx_tenant_is_deleted ON blade_tenant (is_deleted);
CREATE INDEX IF NOT EXISTS idx_user_is_deleted ON blade_user (is_deleted);
CREATE INDEX IF NOT EXISTS idx_dept_is_deleted ON blade_dept (is_deleted);
CREATE INDEX IF NOT EXISTS idx_role_is_deleted ON blade_role (is_deleted);
CREATE INDEX IF NOT EXISTS idx_menu_is_deleted ON blade_menu (is_deleted);
CREATE INDEX IF NOT EXISTS idx_dict_is_deleted ON blade_dict (is_deleted);
CREATE INDEX IF NOT EXISTS idx_notice_is_deleted ON blade_notice (is_deleted);
CREATE INDEX IF NOT EXISTS idx_param_is_deleted ON blade_param (is_deleted);
CREATE INDEX IF NOT EXISTS idx_attach_is_deleted ON blade_attach (is_deleted);
CREATE INDEX IF NOT EXISTS idx_oss_is_deleted ON blade_oss (is_deleted);
CREATE INDEX IF NOT EXISTS idx_post_is_deleted ON blade_post (is_deleted);
CREATE INDEX IF NOT EXISTS idx_region_is_deleted ON blade_region (is_deleted);
CREATE INDEX IF NOT EXISTS idx_top_menu_is_deleted ON blade_top_menu (is_deleted);

CREATE UNIQUE INDEX IF NOT EXISTS uk_tenant_id_padspace ON blade_tenant (rtrim(tenant_id));
CREATE UNIQUE INDEX IF NOT EXISTS uk_user_active_account_padspace ON blade_user (rtrim(tenant_id), lower(trim(account)) COLLATE blade_ci_ai) WHERE is_deleted = 0;
CREATE UNIQUE INDEX IF NOT EXISTS uk_param_tenant_managed_key_padspace ON blade_param (rtrim(tenant_id), lower(regexp_replace(param_key, '\s+', '', 'g'))) WHERE is_deleted = 0 AND regexp_replace(param_key, '\s+', '', 'g') ~* '^settings\.';
CREATE UNIQUE INDEX IF NOT EXISTS uk_setting_audit_tenant_key_ver_padspace ON blade_setting_audit (rtrim(tenant_id), rtrim(setting_key), version);
CREATE UNIQUE INDEX IF NOT EXISTS ux_oss_active_tenant_padspace ON blade_oss (rtrim(active_tenant));
CREATE UNIQUE INDEX IF NOT EXISTS blade_region_pkey_padspace ON blade_region (rtrim(code));
CREATE UNIQUE INDEX IF NOT EXISTS uk_blade_tag_category_tenant_code_padspace ON blade_tag_category (rtrim(tenant_id), rtrim(category_code));
CREATE UNIQUE INDEX IF NOT EXISTS uk_blade_tag_tenant_category_code_padspace ON blade_tag (rtrim(tenant_id), category_id, rtrim(tag_code));
CREATE UNIQUE INDEX IF NOT EXISTS uk_blade_ai_prompt_tenant_code_padspace ON blade_ai_prompt (rtrim(tenant_id), rtrim(prompt_code));
CREATE UNIQUE INDEX IF NOT EXISTS uk_blade_ai_prompt_version_no_padspace ON blade_ai_prompt_version (rtrim(tenant_id), prompt_id, version_no);
CREATE UNIQUE INDEX IF NOT EXISTS uk_auth_client_id_padspace ON blade_auth_client (rtrim(client_id));
CREATE UNIQUE INDEX IF NOT EXISTS uk_report_create_padspace ON blade_report (rtrim(tenant_id), rtrim(creation_key));
CREATE UNIQUE INDEX IF NOT EXISTS uq_c_product_code_padspace ON blade_commerce_product (rtrim(tenant_id), rtrim(code));
CREATE UNIQUE INDEX IF NOT EXISTS uq_c_sku_code_padspace ON blade_commerce_sku (rtrim(tenant_id), rtrim(code));
CREATE UNIQUE INDEX IF NOT EXISTS uq_c_product_asset_version_padspace ON blade_commerce_product_asset (rtrim(tenant_id), asset_id, revision);
CREATE UNIQUE INDEX IF NOT EXISTS uq_c_asset_account_owner_padspace ON blade_commerce_asset_account (rtrim(tenant_id), owner_id, rtrim(asset_type));
CREATE UNIQUE INDEX IF NOT EXISTS uq_c_order_no_padspace ON blade_commerce_order (rtrim(order_no));
CREATE UNIQUE INDEX IF NOT EXISTS uq_c_order_item_order_padspace ON blade_commerce_order_item (rtrim(tenant_id), order_id);
CREATE UNIQUE INDEX IF NOT EXISTS uq_c_asset_entry_revision_padspace ON blade_commerce_asset_entry (rtrim(tenant_id), account_id, account_revision);
CREATE UNIQUE INDEX IF NOT EXISTS uq_c_asset_entry_source_padspace ON blade_commerce_asset_entry (rtrim(tenant_id), rtrim(source_type), source_id);
CREATE UNIQUE INDEX IF NOT EXISTS uq_c_asset_entry_reversal_padspace ON blade_commerce_asset_entry (rtrim(tenant_id), reversal_of_id);
CREATE UNIQUE INDEX IF NOT EXISTS uq_c_settlement_order_padspace ON blade_commerce_settlement (rtrim(tenant_id), order_id);
CREATE UNIQUE INDEX IF NOT EXISTS uq_c_entitlement_item_padspace ON blade_commerce_entitlement (rtrim(tenant_id), order_item_id);
CREATE UNIQUE INDEX IF NOT EXISTS uq_c_delivery_unit_padspace ON blade_commerce_delivery (rtrim(tenant_id), entitlement_id, unit_no);
CREATE UNIQUE INDEX IF NOT EXISTS uq_c_delivery_card_padspace ON blade_commerce_delivery (rtrim(tenant_id), card_id);
CREATE UNIQUE INDEX IF NOT EXISTS uq_c_delivery_entitlement_padspace ON blade_commerce_delivery (rtrim(tenant_id), entitlement_id);
CREATE UNIQUE INDEX IF NOT EXISTS blade_commerce_service_binding_pkey_padspace ON blade_commerce_service_binding (rtrim(tenant_id), sku_id);
CREATE UNIQUE INDEX IF NOT EXISTS uk_c_fulfillment_order_padspace ON blade_commerce_fulfillment_task (rtrim(tenant_id), order_id);
CREATE UNIQUE INDEX IF NOT EXISTS uq_c_request_key_padspace ON blade_commerce_request (rtrim(tenant_id), rtrim(operation), actor_id, rtrim(request_id));
CREATE UNIQUE INDEX IF NOT EXISTS uk_vpn_account_remote_padspace ON blade_vpn_account (rtrim(panel_key), rtrim(username));
CREATE UNIQUE INDEX IF NOT EXISTS uk_vpn_operation_request_padspace ON blade_vpn_account_operation (rtrim(request_id));
CREATE UNIQUE INDEX IF NOT EXISTS uk_vpn_plan_code_padspace ON blade_vpn_plan (tenant_id, rtrim(code));
CREATE UNIQUE INDEX IF NOT EXISTS uk_vpn_panel_key_padspace ON blade_vpn_panel (rtrim(panel_key));
CREATE UNIQUE INDEX IF NOT EXISTS uk_email_binding_padspace ON blade_auth_email_binding (rtrim(tenant_id), rtrim(email));
CREATE UNIQUE INDEX IF NOT EXISTS uk_email_user_padspace ON blade_auth_email_binding (rtrim(tenant_id), user_id);
CREATE UNIQUE INDEX IF NOT EXISTS blade_auth_email_code_pkey_padspace ON blade_auth_email_code (rtrim(key));
CREATE UNIQUE INDEX IF NOT EXISTS blade_auth_email_rate_pkey_padspace ON blade_auth_email_rate (rtrim(key));
CREATE UNIQUE INDEX IF NOT EXISTS blade_auth_email_flow_pkey_padspace ON blade_auth_email_flow (rtrim(key));
CREATE UNIQUE INDEX IF NOT EXISTS uk_email_flow_slot_padspace ON blade_auth_email_flow (rtrim(slot));
CREATE UNIQUE INDEX IF NOT EXISTS blade_auth_browser_session_pkey_padspace ON blade_auth_browser_session (rtrim(id));
CREATE UNIQUE INDEX IF NOT EXISTS uk_browser_session_family_padspace ON blade_auth_browser_session (rtrim(family_id));
CREATE UNIQUE INDEX IF NOT EXISTS blade_auth_session_consumed_pkey_padspace ON blade_auth_session_consumed (rtrim(session_id), rtrim(digest));
CREATE UNIQUE INDEX IF NOT EXISTS uk_vpn_sub_request_padspace ON blade_vpn_subscription (rtrim(tenant_id), rtrim(source), rtrim(request_id));
CREATE UNIQUE INDEX IF NOT EXISTS uk_vpn_sub_active_owner_padspace ON blade_vpn_subscription (rtrim(tenant_id), owner_user_id) WHERE is_deleted = 0 AND holds_slot = 1;
CREATE UNIQUE INDEX IF NOT EXISTS uk_client_operation_padspace ON blade_auth_client_operation (rtrim(tenant_id), rtrim(operation_key));
CREATE UNIQUE INDEX IF NOT EXISTS blade_report_design_session_pkey_padspace ON blade_report_design_session (rtrim(digest));
