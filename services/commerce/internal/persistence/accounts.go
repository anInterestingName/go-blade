// Package persistence 管理商城积分账户的初始化与部门快照。
package persistence

import (
	"context"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/model"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// EnsureUserAccounts 使用已验证的经营租户用户目录补齐零积分账户。
// 系统同步以 0 记录操作者，开户部门在首次真实记账之前跟随用户部门。
func (s *Store) EnsureUserAccounts(ctx context.Context, users []model.AssetAccount) error {
	if s.db == nil || s.operatingTenant == "" || tenant.FromTenant(ctx) != s.operatingTenant {
		return ErrTenant
	}
	if len(users) == 0 {
		return nil
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	ownerIDs := make([]snowflake.ID, 0, len(users))
	for _, user := range users {
		if user.OwnerID <= 0 || user.OwnerDeptID < 0 {
			return ErrInvalidWrite
		}
		ownerIDs = append(ownerIDs, user.OwnerID)
	}
	ctx = database.WithDataScope(database.WithSensitiveSQL(ctx), database.DataScope{Type: database.DataScopeAll})
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		q := func(db *gorm.DB) *gorm.DB {
			return db.Table((model.AssetAccount{}).TableName()).Where("tenant_id = ? AND asset_type = ? AND is_deleted = 0", s.operatingTenant, model.AssetPoints)
		}
		var existing []model.AssetAccount
		// 周期性同步大部分轮次无新增或部门变更，先以 SkipTracing 探测已有账户避免空查询 Span 刷屏，
		// 仅在存在真实部门修正或新开户写入时沿用正常追踪上下文。
		if err := q(tx.WithContext(database.WithSkipTracing(ctx))).Select("owner_id", "owner_dept_id", "lock_version").Where("owner_id IN ?", ownerIDs).Find(&existing).Error; err != nil {
			return err
		}
		byOwner := make(map[snowflake.ID]model.AssetAccount, len(existing))
		for _, row := range existing {
			byOwner[row.OwnerID] = row
		}
		missing := make([]model.AssetAccount, 0, len(users)-len(existing))
		for _, user := range users {
			if row, ok := byOwner[user.OwnerID]; ok {
				if row.LockVersion == 0 && row.OwnerDeptID != user.OwnerDeptID {
					err := q(tx).Where("owner_id = ? AND lock_version = 0 AND owner_dept_id = ?", user.OwnerID, row.OwnerDeptID).Updates(map[string]any{"owner_dept_id": user.OwnerDeptID, "update_time": now, "update_user": 0}).Error
					if err != nil {
						return err
					}
				}
				continue
			}
			missing = append(missing, model.AssetAccount{
				ID: snowflake.NextID(), OwnerID: user.OwnerID, OwnerDeptID: user.OwnerDeptID,
				TenantID: s.operatingTenant, AssetType: model.AssetPoints, Status: model.AccountActive,
				StateRevision: 1, CreateTime: now, UpdateTime: now,
			})
		}
		if len(missing) == 0 {
			return nil
		}
		return tx.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "tenant_id"}, {Name: "owner_id"}, {Name: "asset_type"}}, DoNothing: true}).Create(&missing).Error
	})
}
