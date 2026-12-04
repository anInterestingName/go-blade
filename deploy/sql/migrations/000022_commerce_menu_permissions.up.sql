-- Commerce D：新增全局菜单和精确action；仅默认管理租户管理员授权，不扩权普通买家。
-- 系统主体0；菜单编码与action永久保留，重复执行不覆盖已有配置。
INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681000,0,'commerce','商城','/commerce','','el-icon-Goods',1,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681000 OR code='commerce' AND path='/commerce');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681001,1123598815738681000,'catalog','商品管理','/commerce/catalog','views/commerce/catalog','el-icon-Goods',2,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681001 OR code='catalog' AND path='/commerce/catalog');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681002,1123598815738681000,'inventory','卡密库存','/commerce/inventory','views/commerce/inventory','el-icon-Goods',3,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681002 OR code='inventory' AND path='/commerce/inventory');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681003,1123598815738681000,'points','积分账户','/commerce/points','views/commerce/points','el-icon-Goods',4,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681003 OR code='points' AND path='/commerce/points');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681004,1123598815738681000,'orders','兑换订单','/commerce/orders','views/commerce/orders','el-icon-Goods',5,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681004 OR code='orders' AND path='/commerce/orders');

INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681005,1123598815738681000,'reconciliation','只读核对','/commerce/reconciliation','views/commerce/reconciliation','el-icon-Goods',6,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681005 OR code='reconciliation' AND path='/commerce/reconciliation');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681100,1123598815738681001,'commerce_catalog_view','commerce_catalog_view',2,1,'commerce:catalog:view',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681100 OR action='commerce:catalog:view');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681101,1123598815738681001,'commerce_catalog_edit','commerce_catalog_edit',2,2,'commerce:catalog:edit',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681101 OR action='commerce:catalog:edit');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681102,1123598815738681001,'commerce_catalog_delete','commerce_catalog_delete',2,3,'commerce:catalog:delete',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681102 OR action='commerce:catalog:delete');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681103,1123598815738681001,'commerce_catalog_publish','commerce_catalog_publish',2,4,'commerce:catalog:publish',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681103 OR action='commerce:catalog:publish');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681104,1123598815738681001,'commerce_catalog_file','commerce_catalog_file',2,5,'commerce:catalog:file',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681104 OR action='commerce:catalog:file');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681105,1123598815738681002,'commerce_inventory_view','commerce_inventory_view',2,6,'commerce:inventory:view',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681105 OR action='commerce:inventory:view');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681106,1123598815738681002,'commerce_inventory_import','commerce_inventory_import',2,7,'commerce:inventory:import',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681106 OR action='commerce:inventory:import');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681107,1123598815738681002,'commerce_inventory_edit','commerce_inventory_edit',2,8,'commerce:inventory:edit',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681107 OR action='commerce:inventory:edit');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681108,1123598815738681003,'commerce_asset_view','commerce_asset_view',2,9,'commerce:asset:view',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681108 OR action='commerce:asset:view');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681109,1123598815738681003,'commerce_asset_adjust','commerce_asset_adjust',2,10,'commerce:asset:adjust',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681109 OR action='commerce:asset:adjust');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681110,1123598815738681003,'commerce_asset_reverse','commerce_asset_reverse',2,11,'commerce:asset:reverse',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681110 OR action='commerce:asset:reverse');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681111,1123598815738681003,'commerce_asset_freeze','commerce_asset_freeze',2,12,'commerce:asset:freeze',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681111 OR action='commerce:asset:freeze');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681112,1123598815738681004,'commerce_order_view','commerce_order_view',2,13,'commerce:order:view',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681112 OR action='commerce:order:view');

INSERT INTO blade_menu (id,parent_id,code,name,category,sort,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681113,1123598815738681005,'commerce_reconcile_view','commerce_reconcile_view',2,14,'commerce:reconcile:view',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681113 OR action='commerce:reconcile:view');

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681000,r.id,1123598815738681000 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681000)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681000)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681000);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681001,r.id,1123598815738681001 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681001)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681001)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681001);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681002,r.id,1123598815738681002 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681002)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681002)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681002);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681003,r.id,1123598815738681003 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681003)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681003)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681003);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681004,r.id,1123598815738681004 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681004)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681004)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681004);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681005,r.id,1123598815738681005 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681005)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681005)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681005);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681006,r.id,1123598815738681100 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681100)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681100)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681006);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681007,r.id,1123598815738681101 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681101)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681101)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681007);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681008,r.id,1123598815738681102 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681102)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681102)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681008);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681009,r.id,1123598815738681103 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681103)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681103)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681009);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681010,r.id,1123598815738681104 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681104)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681104)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681010);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681011,r.id,1123598815738681105 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681105)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681105)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681011);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681012,r.id,1123598815738681106 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681106)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681106)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681012);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681013,r.id,1123598815738681107 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681107)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681107)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681013);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681014,r.id,1123598815738681108 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681108)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681108)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681014);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681015,r.id,1123598815738681109 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681109)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681109)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681015);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681016,r.id,1123598815738681110 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681110)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681110)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681016);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681017,r.id,1123598815738681111 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681111)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681111)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681017);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681018,r.id,1123598815738681112 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681112)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681112)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681018);

INSERT INTO blade_role_menu (id,role_id,menu_id)
SELECT 1123598817738681019,r.id,1123598815738681113 FROM blade_role r
WHERE r.id=1123598816738675201 AND r.tenant_id='000000' AND r.role_alias='administrator' AND r.is_deleted=0
AND EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681113)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE role_id=r.id AND menu_id=1123598815738681113)
AND NOT EXISTS (SELECT 1 FROM blade_role_menu WHERE id=1123598817738681019);

