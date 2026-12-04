-- 新增 VPN 导航目录，沿用原页面和按钮 ID。
INSERT INTO blade_menu (id,parent_id,code,name,path,component,icon,sort,category,action,status,is_deleted,create_user,create_dept,create_time,update_user,update_time)
SELECT 1123598815738681330,0,'vpn','VPN','/vpn','Layout','el-icon-Connection',20,1,'',1,0,0,0,CURRENT_TIMESTAMP,0,CURRENT_TIMESTAMP
WHERE NOT EXISTS (SELECT 1 FROM blade_menu WHERE id=1123598815738681330 OR path='/vpn');

-- LIMIT 保留目录查询的独立结果，避免 MySQL 合并同表更新的子查询。
WITH vpn_group AS (
  SELECT id FROM blade_menu
  WHERE path='/vpn' AND parent_id=0 AND component='Layout'
    AND category=1 AND action='' AND status=1 AND is_deleted=0
  ORDER BY id LIMIT 1
)
UPDATE blade_menu
SET parent_id=(SELECT id FROM vpn_group),update_user=0,update_time=CURRENT_TIMESTAMP
WHERE path IN ('/vpn/panel','/vpn/accounts','/vpn/plans','/vpn/my-subscriptions','/vpn/settings')
  AND category=1 AND is_deleted=0 AND COALESCE(parent_id,0) <> (SELECT id FROM vpn_group);
