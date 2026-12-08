// Package server 提供基于 blade_param 与 blade_setting_audit 的受管配置原子持久化实现。
package server

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type settingsActor struct {
	UserID  int64
	DeptID  int64
	Account string
	TraceID string
}

type managedSettingWriteResult struct {
	Record  settings.BoolResult
	Changed bool
}

type managedSettingStore interface {
	Read(ctx context.Context, tenantID string, def settings.Definition) (settings.BoolResult, error)
	Update(ctx context.Context, tenantID string, actor settingsActor, def settings.Definition, value bool, expectedVersion int64) (managedSettingWriteResult, error)
}

type gormManagedSettingStore struct {
	db              *gorm.DB
	beforeAuditHook func(tx *gorm.DB) error
}

func newGormManagedSettingStore(db *gorm.DB) *gormManagedSettingStore {
	return &gormManagedSettingStore{db: db}
}

func (s *gormManagedSettingStore) Read(ctx context.Context, tenantID string, def settings.Definition) (settings.BoolResult, error) {
	if s == nil || s.db == nil {
		return settings.BoolResult{}, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsUnavailable, xerr.MapErrMsg(xerr.SettingsUnavailable)))
	}
	readCtx := database.WithDataScope(tenant.WithTenant(ctx, tenantID), database.DataScope{Type: database.DataScopeAll})
	var rows []model.Param
	q := paramTenantFilter(s.db, s.db.WithContext(readCtx).Model(&model.Param{}), tenantID).Where("is_deleted = 0")
	q = managedParamKeyFilter(s.db, q, def.StorageKey())
	if err := q.Limit(2).Find(&rows).Error; err != nil {
		return settings.BoolResult{}, mapSettingsStoreErr(ctx, err)
	}
	if len(rows) == 0 {
		return settings.BoolResult{
			Key:     def.Key,
			Value:   def.DefaultBool,
			Source:  settings.SourceDefault,
			Version: 0,
		}, nil
	}
	if len(rows) > 1 {
		return settings.BoolResult{}, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsInvalidData, "同一租户存在重复的受管配置记录"))
	}
	return validateManagedParamRow(def, rows[0])
}

func (s *gormManagedSettingStore) Update(ctx context.Context, tenantID string, actor settingsActor, def settings.Definition, value bool, expectedVersion int64) (managedSettingWriteResult, error) {
	if s == nil || s.db == nil {
		return managedSettingWriteResult{}, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsUnavailable, xerr.MapErrMsg(xerr.SettingsUnavailable)))
	}
	if expectedVersion < 0 {
		return managedSettingWriteResult{}, xerr.ToGrpcError(xerr.NewCodeError(xerr.RequestParamError, "期望版本号不能为负数"))
	}

	writeCtx := database.WithDataScope(tenant.WithTenant(ctx, tenantID), database.DataScope{Type: database.DataScopeAll})
	var out managedSettingWriteResult
	err := s.db.WithContext(writeCtx).Transaction(func(tx *gorm.DB) error {
		var rows []model.Param
		q := paramTenantFilter(tx, tx.Model(&model.Param{}), tenantID).Where("is_deleted = 0")
		q = managedParamKeyFilter(tx, q, def.StorageKey())
		q = q.Clauses(clause.Locking{Strength: "UPDATE"})
		if err := q.Limit(2).Find(&rows).Error; err != nil {
			return mapSettingsStoreErr(ctx, err)
		}
		if len(rows) > 1 {
			return xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsInvalidData, "同一租户存在重复的受管配置记录"))
		}

		now := time.Now().UTC()
		afterStr := settings.FormatBoolStorageValue(value)

		if len(rows) == 0 {
			if expectedVersion != 0 {
				return xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsConflict, xerr.MapErrMsg(xerr.SettingsConflict)))
			}
			param := model.Param{
				ID:          snowflake.NextID(),
				TenantID:    tenantID,
				ParamName:   def.DisplayName,
				ParamKey:    def.StorageKey(),
				ParamValue:  afterStr,
				Remark:      def.Description,
				LockVersion: 1,
				Status:      1,
				IsDeleted:   0,
				CreateUser:  snowflake.ID(actor.UserID),
				CreateDept:  snowflake.ID(actor.DeptID),
				UpdateUser:  snowflake.ID(actor.UserID),
				CreateTime:  now,
				UpdateTime:  now,
			}
			if err := tx.Create(&param).Error; err != nil {
				if isUniqueConstraintErr(err) {
					return xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsConflict, xerr.MapErrMsg(xerr.SettingsConflict)))
				}
				return mapSettingsStoreErr(ctx, err)
			}
			audit := buildSettingAudit(def, param.ID, tenantID, actor, "default", settings.FormatBoolStorageValue(def.DefaultBool), afterStr, 0, 1, now)
			if s.beforeAuditHook != nil {
				if err := s.beforeAuditHook(tx); err != nil {
					return err
				}
			}
			if err := tx.Create(&audit).Error; err != nil {
				if isUniqueConstraintErr(err) {
					return xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsConflict, xerr.MapErrMsg(xerr.SettingsConflict)))
				}
				return mapSettingsStoreErr(ctx, err)
			}
			out = managedSettingWriteResult{
				Record: settings.BoolResult{
					Key:       def.Key,
					Value:     value,
					Source:    settings.SourceExplicit,
					Version:   1,
					UpdatedAt: now.Format(time.RFC3339Nano),
					UpdatedBy: actor.UserID,
				},
				Changed: true,
			}
			return nil
		}

		existing := rows[0]
		parsedExisting, err := validateManagedParamRow(def, existing)
		if err != nil {
			return err
		}
		if existing.LockVersion != expectedVersion {
			return xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsConflict, xerr.MapErrMsg(xerr.SettingsConflict)))
		}
		if parsedExisting.Value == value {
			out = managedSettingWriteResult{
				Record:  parsedExisting,
				Changed: false,
			}
			return nil
		}

		nextVersion := existing.LockVersion + 1
		res := paramTenantFilter(tx, tx.Model(&model.Param{}), tenantID).
			Where("id = ? AND is_deleted = 0 AND lock_version = ?", existing.ID, expectedVersion).
			Updates(map[string]any{
				"param_name":   def.DisplayName,
				"param_value":  afterStr,
				"remark":       def.Description,
				"lock_version": nextVersion,
				"update_user":  snowflake.ID(actor.UserID),
				"update_time":  now,
			})
		if res.Error != nil {
			return mapSettingsStoreErr(ctx, res.Error)
		}
		if res.RowsAffected != 1 {
			return xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsConflict, xerr.MapErrMsg(xerr.SettingsConflict)))
		}

		audit := buildSettingAudit(def, existing.ID, tenantID, actor, "explicit", existing.ParamValue, afterStr, existing.LockVersion, nextVersion, now)
		if s.beforeAuditHook != nil {
			if err := s.beforeAuditHook(tx); err != nil {
				return err
			}
		}
		if err := tx.Create(&audit).Error; err != nil {
			if isUniqueConstraintErr(err) {
				return xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsConflict, xerr.MapErrMsg(xerr.SettingsConflict)))
			}
			return mapSettingsStoreErr(ctx, err)
		}

		out = managedSettingWriteResult{
			Record: settings.BoolResult{
				Key:       def.Key,
				Value:     value,
				Source:    settings.SourceExplicit,
				Version:   nextVersion,
				UpdatedAt: now.Format(time.RFC3339Nano),
				UpdatedBy: actor.UserID,
			},
			Changed: true,
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		if _, ok := status.FromError(err); !ok {
			return managedSettingWriteResult{}, mapSettingsStoreErr(ctx, err)
		}
		return managedSettingWriteResult{}, err
	}
	return out, nil
}

func mapSettingsStoreErr(ctx context.Context, err error) error {
	if errors.Is(err, context.DeadlineExceeded) || (ctx != nil && errors.Is(ctx.Err(), context.DeadlineExceeded)) {
		return status.Error(codes.DeadlineExceeded, "读取或保存配置超时")
	}
	if errors.Is(err, context.Canceled) || (ctx != nil && errors.Is(ctx.Err(), context.Canceled)) {
		return status.Error(codes.Canceled, "配置请求已取消")
	}
	return xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsUnavailable, xerr.MapErrMsg(xerr.SettingsUnavailable)))
}

func validateManagedParamRow(def settings.Definition, row model.Param) (settings.BoolResult, error) {
	if row.ParamKey != def.StorageKey() || row.Status != 1 || row.LockVersion <= 0 {
		return settings.BoolResult{}, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsInvalidData, "受管配置记录状态、键名或版本号无效"))
	}
	val, err := settings.ParseBoolStorageValue(row.ParamValue)
	if err != nil {
		return settings.BoolResult{}, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsInvalidData, "受管配置存储值不是有效布尔值"))
	}
	updatedAt := ""
	if !row.UpdateTime.IsZero() {
		updatedAt = row.UpdateTime.UTC().Format(time.RFC3339Nano)
	}
	return settings.BoolResult{
		Key:       def.Key,
		Value:     val,
		Source:    settings.SourceExplicit,
		Version:   row.LockVersion,
		UpdatedAt: updatedAt,
		UpdatedBy: row.UpdateUser.Int64(),
	}, nil
}

func buildSettingAudit(
	def settings.Definition,
	paramID snowflake.ID,
	tenantID string,
	actor settingsActor,
	beforeSource string,
	beforeValue string,
	afterValue string,
	beforeVersion int64,
	afterVersion int64,
	now time.Time,
) model.SettingAudit {
	return model.SettingAudit{
		ID:              snowflake.NextID(),
		SettingKey:      def.Key,
		StorageKey:      def.StorageKey(),
		ParamID:         paramID,
		BeforeSource:    beforeSource,
		BeforeValue:     beforeValue,
		AfterSource:     "explicit",
		AfterValue:      afterValue,
		BeforeVersion:   beforeVersion,
		AfterVersion:    afterVersion,
		OperatorUserID:  snowflake.ID(actor.UserID),
		OperatorDeptID:  snowflake.ID(actor.DeptID),
		OperatorAccount: actor.Account,
		TraceID:         actor.TraceID,
		TenantID:        tenantID,
		CreateTime:      now,
	}
}
