-- 将充值动作加入角色授权树。由租户运营明确授予角色。
INSERT INTO blade_menu (id,parent_id,code,name,sort,category,action,status,is_deleted) VALUES
    (1123598815738681401,1123598815738681327,'commerce_payment_settings_view','查看支付设置',3,2,'commerce:payment:settings:view',1,0),
    (1123598815738681402,1123598815738681327,'commerce_payment_settings_edit','配置支付与充值档位',4,2,'commerce:payment:settings:edit',1,0),
    (1123598815738681403,1123598815738681201,'commerce_me_recharge','积分充值与本人查询',2,2,'commerce:me:recharge',1,0),
    (1123598815738681404,1123598815738681004,'commerce_payment_recharge_view','查看充值订单',1,2,'commerce:payment:recharge:view',1,0),
    (1123598815738681405,1123598815738681004,'commerce_payment_refund','发起充值退款',2,2,'commerce:payment:refund',1,0),
    (1123598815738681406,1123598815738681005,'commerce_payment_reconcile_view','查看支付对账',1,2,'commerce:payment:reconcile:view',1,0),
    (1123598815738681407,1123598815738681005,'commerce_payment_reconcile_resolve','处理支付差异',2,2,'commerce:payment:reconcile:resolve',1,0);
