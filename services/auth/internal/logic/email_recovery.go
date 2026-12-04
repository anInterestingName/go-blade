// Package logic 实现有人工核验记录、不可自助提权的邮箱恢复。
package logic

import (
	"context"
	"regexp"
	"strings"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var recoveryReference = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/-]{5,79}$`)

func emailAdminRoles(roles []string) bool {
	for _, role := range roles {
		role = strings.TrimSpace(role)
		if strings.EqualFold(role, "admin") || strings.EqualFold(role, "administrator") {
			return true
		}
	}
	return false
}

func emailAdminTarget(ctx context.Context, db *gorm.DB, user *model.User) (bool, error) {
	var count int64
	err := db.WithContext(ctx).Model(&model.Role{}).Where("tenant_id = ? AND id IN ? AND LOWER(TRIM(role_alias)) IN ? AND is_deleted = 0", user.TenantID, parseRoleIDs(user.RoleID), []string{"admin", "administrator"}).Count(&count).Error
	return count > 0, err
}

// RecoverEmail 重新验证管理员密码与实时角色，拒绝自恢复及线上恢复管理员。
func (s *EmailLogic) RecoverEmail(ctx context.Context, req *authv1.RecoverEmailRequest) (*authv1.RecoverEmailResponse, error) {
	if (s.svcCtx.Config.Auth.LegacyUserIdentity && !s.svcCtx.Config.Auth.PasswordEmailRequired) || s.svcCtx.DB == nil || s.svcCtx.SystemClient == nil {
		return nil, status.Error(codes.FailedPrecondition, "恢复服务不可用")
	}
	if req == nil || req.UserId <= 0 || !recoveryReference.MatchString(req.Reference) {
		return nil, flowInvalid(ctx)
	}
	c := jwt.FromClaims(ctx)
	if c == nil || c.TenantID != tenant.FromTenant(ctx) || c.UserID <= 0 || c.UserID == req.UserId {
		return nil, status.Error(codes.PermissionDenied, "管理员本人须由部署负责人线下恢复")
	}
	actor, err := s.emailActor(ctx, req.Password)
	if err != nil {
		return nil, err
	}
	live, err := s.svcCtx.SystemClient.GetUser(ctx, &systemv1.GetUserRequest{UserId: c.UserID})
	if err != nil {
		return nil, status.Error(codes.Unavailable, "管理员身份复核失败")
	}
	if live == nil || live.User == nil || live.User.Id != c.UserID || live.User.TenantId != c.TenantID || live.User.Status != 1 || !emailAdminRoles(live.Roles) {
		return nil, status.Error(codes.PermissionDenied, "仅授权管理员可以恢复凭据")
	}
	var u model.User
	if err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id = ? AND is_deleted = 0", c.TenantID, req.UserId).First(&u).Error; err != nil {
		return nil, flowInvalid(ctx)
	}
	roles, err := NewTokenLogic(ctx, s.svcCtx).resolveRoleName(ctx, u)
	if err != nil {
		return nil, err
	}
	if emailAdminRoles(strings.Split(roles, ",")) {
		return nil, status.Error(codes.PermissionDenied, "管理员凭据须由部署负责人线下恢复")
	}
	expires, err := s.grantRecovery(ctx, req.UserId, actor.ID.Int64(), req.Reference)
	if err != nil {
		return nil, err
	}
	return &authv1.RecoverEmailResponse{ExpiresAt: expires}, nil
}

// RecoverEmailOffline 供持有数据库运维权限的部署负责人执行线下恢复并持久化审计。
func (s *EmailLogic) RecoverEmailOffline(ctx context.Context, userID int64, reference string) (int64, error) {
	if s.svcCtx.DB == nil || userID <= 0 || !recoveryReference.MatchString(reference) {
		return 0, flowInvalid(ctx)
	}
	return s.grantRecovery(ctx, userID, 0, reference)
}

func (s *EmailLogic) grantRecovery(ctx context.Context, userID, actorID int64, reference string) (int64, error) {
	expires := time.Now().Add(15 * time.Minute).Unix()
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var u model.User
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id = ? AND id = ? AND is_deleted = 0 AND status = 1", tenant.FromTenant(ctx), userID).First(&u).Error; err != nil {
			return flowInvalid(ctx)
		}
		if actorID > 0 {
			admin, err := emailAdminTarget(ctx, tx, &u)
			if err != nil {
				return err
			}
			if admin {
				return status.Error(codes.PermissionDenied, "管理员凭据须由部署负责人线下恢复")
			}
		}
		updated := tx.Model(&model.User{}).Where("tenant_id = ? AND id = ? AND email_revision = ?", u.TenantID, u.ID, u.EmailRevision).UpdateColumn("email_revision", gorm.Expr("email_revision + 1"))
		if updated.Error != nil {
			return updated.Error
		}
		if updated.RowsAffected != 1 {
			return flowInvalid(ctx)
		}
		if err := tx.Where("tenant_id = ? AND user_id = ?", u.TenantID, u.ID).Delete(&model.EmailBinding{}).Error; err != nil {
			return err
		}
		if err := tx.Where("tenant_id = ? AND user_id = ?", u.TenantID, u.ID).Delete(&model.EmailCode{}).Error; err != nil {
			return err
		}
		if err := tx.Where("tenant_id = ? AND user_id = ?", u.TenantID, u.ID).Delete(&model.EmailFlow{}).Error; err != nil {
			return err
		}
		return tx.Create(&model.EmailRecovery{ID: snowflake.NextID(), TenantID: u.TenantID, UserID: u.ID, ActorID: snowflake.ID(actorID), Revision: u.EmailRevision + 1, Reference: reference, CreatedAt: time.Now().Unix(), ExpiresAt: expires}).Error
	})
	if err != nil {
		if status.Code(err) != codes.Unknown {
			return 0, err
		}
		return 0, status.Error(codes.Unavailable, "恢复授权失败")
	}
	return expires, nil
}
