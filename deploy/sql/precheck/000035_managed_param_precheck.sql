-- 发布前只读预检：检查 blade_param 中保留前缀 `settings.` 的占用、租户内重复及异常记录。
-- 发现结果非空时，必须按维护决策人工清理或归档后再执行 000035_managed_param_storage.up.sql。

-- 1. 列出所有规范化后落入保留前缀 `settings.` 的历史参数记录（含大小写、空白变体及已逻辑删除记录）。
SELECT
  id,
  tenant_id,
  param_key,
  LOWER(TRIM(REPLACE(REPLACE(REPLACE(param_key, '\t', ' '), '\r', ' '), '\n', ' '))) AS normalized_key,
  param_value,
  status,
  is_deleted
FROM blade_param
WHERE LOWER(TRIM(REPLACE(REPLACE(REPLACE(param_key, '\t', ' '), '\r', ' '), '\n', ' '))) LIKE 'settings.%'
ORDER BY tenant_id, normalized_key, id;

-- 2. 检测同租户下规范化后重复的有效受管配置键（会导致 uk_param_tenant_managed_key 创建报 1062 失败）。
SELECT
  tenant_id,
  LOWER(TRIM(REPLACE(REPLACE(REPLACE(param_key, '\t', ' '), '\r', ' '), '\n', ' '))) AS normalized_key,
  COUNT(*) AS row_count,
  GROUP_CONCAT(id ORDER BY id SEPARATOR ',') AS conflicting_ids
FROM blade_param
WHERE is_deleted = 0
  AND LOWER(TRIM(REPLACE(REPLACE(REPLACE(param_key, '\t', ' '), '\r', ' '), '\n', ' '))) LIKE 'settings.%'
GROUP BY tenant_id, normalized_key
HAVING COUNT(*) > 1;

-- 3. 检测有效受管配置中的格式、状态或布尔值异常记录。
SELECT
  id,
  tenant_id,
  param_key,
  param_value,
  status,
  is_deleted
FROM blade_param
WHERE is_deleted = 0
  AND LOWER(TRIM(REPLACE(REPLACE(REPLACE(param_key, '\t', ' '), '\r', ' '), '\n', ' '))) LIKE 'settings.%'
  AND (
    param_key <> LOWER(TRIM(REPLACE(REPLACE(REPLACE(param_key, '\t', ' '), '\r', ' '), '\n', ' ')))
    OR status <> 1
    OR param_value NOT IN ('true', 'false')
  )
ORDER BY tenant_id, id;
