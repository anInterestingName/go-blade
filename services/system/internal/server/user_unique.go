// Package server 统一用户维护入口的规范化与租户内唯一性检查。
package server

import (
	"context"
	"net/mail"
	"strings"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func normalizeUserEmail(raw string) (string, error) {
	value := strings.ToLower(strings.TrimSpace(raw))
	if value == "" {
		return "", nil
	}
	parsed, err := mail.ParseAddress(value)
	if err != nil || parsed.Address != value || len(value) > 254 || strings.ContainsAny(value, "\r\n") {
		return "", status.Error(codes.InvalidArgument, "电子邮箱格式无效")
	}
	return value, nil
}

func (s *SystemServer) validateUserUniqueness(ctx context.Context, id int64, account, email string) error {
	for field, value := range map[string]string{"account": strings.ToLower(strings.TrimSpace(account)), "email": email} {
		if value == "" {
			continue
		}
		var count int64
		// field 来自上述固定白名单，查询必须显式保留租户和未删除条件。
		err := s.svcCtx.DB.WithContext(ctx).Model(&model.User{}).
			Where("tenant_id = ? AND id <> ? AND is_deleted = 0", tenant.FromTenant(ctx), id).
			Where("LOWER(TRIM("+field+")) = ?", value).Count(&count).Error
		if err != nil {
			return status.Error(codes.Internal, "暂时无法检查用户信息")
		}
		if count > 0 {
			message := "账号已被使用"
			if field == "email" {
				message = "邮箱已被使用"
			}
			return xerr.ToGrpcError(xerr.NewCodeError(xerr.DataAlreadyExist, message))
		}
	}
	return nil
}

func userUniqueWriteError(err error) error {
	if !isUniqueConstraintErr(err) {
		return err
	}
	message := "账号已被使用"
	if key := database.DuplicateKeyName(err); strings.HasPrefix(key, "uk_user_active_email") ||
		(key == "" && strings.Contains(strings.ToLower(err.Error()), "unique constraint failed: blade_user.email")) {
		message = "邮箱已被使用"
	}
	return xerr.ToGrpcError(xerr.NewCodeError(xerr.DataAlreadyExist, message))
}
