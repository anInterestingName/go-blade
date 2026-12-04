package server

import (
	"context"
	"errors"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func lockAccountOwner(ctx context.Context, tx *gorm.DB, owner snowflake.ID) error {
	return tx.WithContext(ctx).Exec(
		`SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended('blade:vpn:owner:' || ? || ':' || CAST(? AS text), 0))`,
		tenant.FromTenant(ctx), owner,
	).Error
}

func ownerAccounts(ctx context.Context, db *gorm.DB, owner snowflake.ID) *gorm.DB {
	ctx = database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	return db.WithContext(ctx).Model(&accountBinding{}).
		Where(`tenant_id COLLATE "C" = ? AND owner_user_id = ? AND is_deleted = 0`, tenant.FromTenant(ctx), owner)
}

func pendingManualCreation(ctx context.Context, tx *gorm.DB, owner snowflake.ID) (bool, error) {
	ctx = database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	var count int64
	err := tx.WithContext(ctx).Model(&accountOperation{}).
		Where(`tenant_id COLLATE "C" = ? AND owner_user_id = ? AND is_deleted = 0`, tenant.FromTenant(ctx), owner).
		Where("action = 'create' AND status IN ?", []int16{operationQueued, operationDispatching, operationUnverified}).
		Count(&count).Error
	return count > 0, err
}

func requireAvailableAccountOwner(ctx context.Context, tx *gorm.DB, owner snowflake.ID) error {
	var binding accountBinding
	err := ownerAccounts(ctx, tx, owner).Select("id").Take(&binding).Error
	if err == nil {
		return status.Error(codes.AlreadyExists, "该用户已绑定 VPN 账户")
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	pending, err := pendingManualCreation(ctx, tx, owner)
	if err != nil {
		return err
	}
	if pending {
		return status.Error(codes.AlreadyExists, "该用户已有待确认的 VPN 开户")
	}
	var count int64
	err = subscriptionRows(ctx, tx).Where("owner_user_id = ? AND status BETWEEN ? AND ?",
		owner, subscriptionQueued, subscriptionConfirming).Count(&count).Error
	if err == nil && count > 0 {
		return status.Error(codes.AlreadyExists, "该用户已有待确认的 VPN 开户")
	}
	return err
}
