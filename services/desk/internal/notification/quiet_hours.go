package notification

import (
	"context"
	"errors"
	"time"

	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/desk/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func defaultQuietHoursResp() *notificationv1.QuietHoursConfig {
	return &notificationv1.QuietHoursConfig{
		QuietHoursEnabled: false,
		QuietStartMin:     int32(DefaultQuietStartMin),
		QuietEndMin:       int32(DefaultQuietEndMin),
		Timezone:          DefaultQuietTimezone,
	}
}

// GetQuietHours 查询当前登录用户的免打扰时段与时区配置（只读免打扰列，避免可空 notice_read_watermark 扫描异常）。
func (s *NotificationServer) GetQuietHours(
	ctx context.Context,
	_ *notificationv1.GetQuietHoursRequest,
) (*notificationv1.QuietHoursConfig, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	dbCtx := tenant.WithTenant(ctx, claims.TenantID)

	var row struct {
		QuietHoursEnabled bool
		QuietStartMin     int16
		QuietEndMin       int16
		Timezone          string
	}
	findErr := s.svcCtx.DB.WithContext(dbCtx).
		Model(&model.NotifUserState{}).
		Select("quiet_hours_enabled, quiet_start_min, quiet_end_min, timezone").
		Where("tenant_id = ? AND user_id = ? AND is_deleted = 0", claims.TenantID, claims.UserID).
		Take(&row).Error
	if findErr != nil {
		if errors.Is(findErr, gorm.ErrRecordNotFound) {
			return defaultQuietHoursResp(), nil
		}
		logger.Component("desk.notif").Error(dbCtx, "get quiet hours failed",
			logger.Event("desk.notif.quiet_hours.get.failed"),
			logger.Err(findErr),
		)
		return nil, status.Error(codes.Internal, "get quiet hours failed")
	}

	tz := row.Timezone
	if tz == "" {
		tz = DefaultQuietTimezone
	}
	return &notificationv1.QuietHoursConfig{
		QuietHoursEnabled: row.QuietHoursEnabled,
		QuietStartMin:     int32(row.QuietStartMin),
		QuietEndMin:       int32(row.QuietEndMin),
		Timezone:          tz,
	}, nil
}

// SaveQuietHours 保存当前登录用户的免打扰时段与 IANA 时区配置，严禁覆写既有 notice_read_watermark。
func (s *NotificationServer) SaveQuietHours(
	ctx context.Context,
	req *notificationv1.SaveQuietHoursRequest,
) (*notificationv1.QuietHoursConfig, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifQuietHoursInvalid))
	}
	tz, err := ValidateQuietHours(req.QuietHoursEnabled, req.QuietStartMin, req.QuietEndMin, req.Timezone)
	if err != nil {
		return nil, xerr.ToGrpcError(err)
	}

	dbCtx := tenant.WithTenant(ctx, claims.TenantID)
	now := time.Now().UTC().Truncate(time.Millisecond)
	updates := map[string]any{
		"quiet_hours_enabled": req.QuietHoursEnabled,
		"quiet_start_min":     int16(req.QuietStartMin),
		"quiet_end_min":       int16(req.QuietEndMin),
		"timezone":            tz,
		"update_user":         snowflake.ID(claims.UserID),
		"update_time":         now,
	}

	txErr := s.svcCtx.DB.WithContext(dbCtx).Transaction(func(tx *gorm.DB) error {
		// PostgreSQL 使用部分唯一索引单句原子 upsert，避免 23505 中止事务（25P02）且绝不覆写 notice_read_watermark。
		if tx.Dialector != nil && tx.Dialector.Name() == database.DriverPostgres {
			const upsertPG = `
INSERT INTO blade_notif_user_state (
    id, user_id, notice_read_watermark, quiet_hours_enabled, quiet_start_min, quiet_end_min, timezone,
    tenant_id, create_user, create_dept, create_time, update_user, update_time, status, is_deleted
) VALUES (?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 0)
ON CONFLICT (tenant_id, user_id) WHERE is_deleted = 0
DO UPDATE SET
    quiet_hours_enabled = EXCLUDED.quiet_hours_enabled,
    quiet_start_min = EXCLUDED.quiet_start_min,
    quiet_end_min = EXCLUDED.quiet_end_min,
    timezone = EXCLUDED.timezone,
    update_user = EXCLUDED.update_user,
    update_time = EXCLUDED.update_time`
			return tx.Exec(
				upsertPG,
				snowflake.NextID().Int64(),
				claims.UserID,
				req.QuietHoursEnabled,
				int16(req.QuietStartMin),
				int16(req.QuietEndMin),
				tz,
				claims.TenantID,
				claims.UserID,
				claims.DeptID,
				now,
				claims.UserID,
				now,
			).Error
		}

		// 非 PG 环境先尝试更新有效行（不触及 notice_read_watermark）；无行时在 SavePoint 子事务内插入，遇并发冲突后安全重试更新。
		res := tx.Model(&model.NotifUserState{}).
			Where("tenant_id = ? AND user_id = ? AND is_deleted = 0", claims.TenantID, claims.UserID).
			Updates(updates)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected > 0 {
			return nil
		}

		state := model.NotifUserState{
			ID:                  snowflake.NextID(),
			UserID:              snowflake.ID(claims.UserID),
			NoticeReadWatermark: nil,
			QuietHoursEnabled:   req.QuietHoursEnabled,
			QuietStartMin:       int16(req.QuietStartMin),
			QuietEndMin:         int16(req.QuietEndMin),
			Timezone:            tz,
			TenantID:            claims.TenantID,
			CreateUser:          snowflake.ID(claims.UserID),
			CreateDept:          snowflake.ID(claims.DeptID),
			CreateTime:          now,
			UpdateUser:          snowflake.ID(claims.UserID),
			UpdateTime:          now,
			Status:              1,
			IsDeleted:           0,
		}
		createErr := tx.Transaction(func(sp *gorm.DB) error {
			return sp.Select("*").Create(&state).Error
		})
		if createErr == nil {
			return nil
		}
		if database.ClassifyError(createErr) == database.ErrorDuplicateKey {
			retry := tx.Model(&model.NotifUserState{}).
				Where("tenant_id = ? AND user_id = ? AND is_deleted = 0", claims.TenantID, claims.UserID).
				Updates(updates)
			return retry.Error
		}
		return createErr
	})
	if txErr != nil {
		logger.Component("desk.notif").Error(dbCtx, "save quiet hours failed",
			logger.Event("desk.notif.quiet_hours.save.failed"),
			logger.Err(txErr),
		)
		return nil, status.Error(codes.Internal, "save quiet hours failed")
	}

	return &notificationv1.QuietHoursConfig{
		QuietHoursEnabled: req.QuietHoursEnabled,
		QuietStartMin:     req.QuietStartMin,
		QuietEndMin:       req.QuietEndMin,
		Timezone:          tz,
	}, nil
}
