-- E 批次：复用已存在的商城父菜单，仅注册资源；不默认向任何角色授权。

UPDATE blade_menu SET component='Layout',update_time=CURRENT_TIMESTAMP
WHERE id=1123598815738681000 AND path='/commerce' AND parent_id=0 AND component='' AND is_deleted=0;

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681200,1123598815738681000,'shop','商品兑换','/commerce/shop','views/commerce/shop','el-icon-Goods',10,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681000 AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681200 OR path='/commerce/shop');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681201,1123598815738681000,'my-assets','我的积分','/commerce/my-assets','views/commerce/my-assets','el-icon-Goods',11,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681000 AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681201 OR path='/commerce/my-assets');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681202,1123598815738681000,'my-orders','我的订单','/commerce/my-orders','views/commerce/my-orders','el-icon-Goods',12,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681000 AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681202 OR path='/commerce/my-orders');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681210,1123598815738681200,'commerce_shop_view','浏览可兑换商品','','','',1,2,'commerce:shop:view',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681200 AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681210 OR action='commerce:shop:view');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681211,1123598815738681200,'commerce_shop_redeem','提交兑换','','','',2,2,'commerce:shop:redeem',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681200 AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681211 OR action='commerce:shop:redeem');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681212,1123598815738681201,'commerce_me_assets','查阅本人积分','','','',1,2,'commerce:me:assets',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681201 AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681212 OR action='commerce:me:assets');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681213,1123598815738681202,'commerce_me_orders','查阅本人订单','','','',1,2,'commerce:me:orders',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681202 AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681213 OR action='commerce:me:orders');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681214,1123598815738681202,'commerce_me_delivery','查看本人交付','','','',2,2,'commerce:me:delivery',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681202 AND is_deleted=0)
AND NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681214 OR action='commerce:me:delivery');
