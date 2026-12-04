# 邮箱账号发布与回退

## 迁移前

备份用户表，盘点所有未删除账号。以下查询只返回数量，部署负责人用受限数据库会话核验具体账号。

```sql
SELECT COUNT(*) AS duplicate_groups FROM (
  SELECT active_email FROM blade_user WHERE active_email IS NOT NULL
  GROUP BY active_email HAVING COUNT(*) > 1
) duplicates;

SELECT COUNT(*) AS missing_email FROM blade_user
WHERE is_deleted = 0 AND (email IS NULL OR TRIM(email) = '');
```

先人工处理重复、缺失和未验证邮箱，优先核对管理员。保留用户 ID、密码哈希、角色和租户。开发初始数据使用 `admin@goblade.io`，目标环境管理员使用经核验的实际地址。暂停注册、后台写用户和换绑后执行数据库迁移。

## 发布

1. 使用迁移器应用 `000031`、`000032`。全站唯一索引加锁期间要预留 DDL 窗口。`000032` 只回填当前有效且无冲突的已验证邮箱，并增量更新安全修订号。
2. 核对存量账号的 `account` 和 `email` 均为相同的已确认地址。仍未同步的账号由运营核验归属后按用户 ID 更新两列，记录修改人与时间并递增安全修订号。旧绑定与新地址冲突时使用 Auth 恢复流程。
3. 发布 Auth、System、Gateway 和 Saber。新流程下 Auth 与 System 的 `LegacyUserIdentity` 为 `false`，Auth 的 `PasswordEmailRequired` 为 `false`。确保浏览器会话在 Auth 和 Gateway 均启用。通过真实邮件确认注册发码后开放自助注册。

## 失败与回退

- 如果 `000031` 因邮箱冲突失败，人工核验冲突再重跑。`000032` 的扩容及有条件回填均可重试，失败后先核对迁移记录和已修改的数据。
- 应用回退时暂停注册，恢复对应前端及旧认证配置。保留扩容和唯一索引，按审核的迁移前备份处理确实需要恢复的账号。用户 ID 和租户不变。
