// Package server 提供商城所需的最小用户目录投影。
package server

import (
	"context"
	"strings"
	"time"
	"unicode/utf8"

	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	v1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const commerceUserPageSize = 100

// ListCommerceUsers 返回同租户的商城用户摘要，机器读取需要专用授权。
func (s *SystemServer) ListCommerceUsers(ctx context.Context, req *v1.ListCommerceUsersRequest) (*v1.ListCommerceUsersResponse, error) {
	if req == nil || req.AfterId < 0 || req.OwnerId < 0 || req.UpdatedAfterUnixMs < 0 || len(req.OwnerIds) > commerceUserPageSize || utf8.RuneCountInString(req.Keyword) > 254 {
		return nil, status.Error(codes.InvalidArgument, "用户搜索参数无效")
	}
	for _, id := range req.OwnerIds {
		if id <= 0 {
			return nil, status.Error(codes.InvalidArgument, "用户搜索参数无效")
		}
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "用户目录暂不可用")
	}
	caller := rpc.MachineCaller(ctx) != "" && jwt.FromClaims(ctx) == nil
	if caller {
		_, tenantID, err := rpc.AuthorizeServiceNamespace(ctx, "commerce-roster", s.settingsCallers)
		if err != nil {
			return nil, err
		}
		if tenantID == "" {
			return nil, status.Error(codes.PermissionDenied, "商城用户目录租户未授权")
		}
	} else if err := validateBusinessIdentity(ctx); err != nil {
		return nil, err
	}
	ctx = database.WithSensitiveSQL(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}))
	tenantID := tenant.FromTenant(ctx)
	var policy *v1.ResolveBusinessAccessResponse
	if caller {
		if err := s.checkBusinessTargetTenant(ctx, tenantID); err != nil {
			return nil, err
		}
	} else {
		var err error
		policy, err = s.resolveBusinessAccess(ctx, &v1.ResolveBusinessAccessRequest{Permission: commercev1.PermissionAssetView})
		if err != nil {
			return nil, err
		}
	}

	queryStart := time.Now().UTC()
	out := &v1.ListCommerceUsersResponse{ServerTimeUnixMs: queryStart.UnixMilli()}
	q := s.svcCtx.DB.WithContext(ctx).Model(&model.User{}).Select("id", "dept_id", "account", "name", "status").Where("tenant_id = ? AND is_deleted = 0 AND id > ?", tenantID, req.AfterId)
	if req.UpdatedAfterUnixMs > 0 {
		q = q.Where("update_time >= ?", time.UnixMilli(req.UpdatedAfterUnixMs).UTC())
	}
	if !caller && !policy.AllData {
		var self int64
		if policy.IncludeSelf {
			self = policy.UserId
		}
		q = q.Where("(dept_id IN ? OR id = ?)", policy.DeptIds, self)
	}
	if req.OwnerId > 0 {
		q = q.Where("id = ?", req.OwnerId)
	}
	if len(req.OwnerIds) > 0 {
		q = q.Where("id IN ?", req.OwnerIds)
	}
	keyword := strings.ToLower(strings.TrimSpace(req.Keyword))
	if strings.Contains(keyword, "@") {
		if _, err := normalizeUserEmail(keyword); err != nil {
			return out, nil
		}
		q = q.Where("(LOWER(TRIM(email)) = ? OR LOWER(TRIM(account)) = ?)", keyword, keyword)
	} else if keyword != "" {
		pattern := vpnOptionEscape.Replace(keyword) + "%"
		q = q.Where("((LOWER(account) LIKE ? ESCAPE '!' AND account NOT LIKE '%@%') OR LOWER(name) LIKE ? ESCAPE '!')", pattern, pattern)
	}
	var rows []model.User
	if err := q.Order("id ASC").Limit(commerceUserPageSize + 1).Find(&rows).Error; err != nil {
		return nil, status.Error(codes.Unavailable, "用户目录暂不可用")
	}
	if len(rows) > commerceUserPageSize {
		rows = rows[:commerceUserPageSize]
		out.NextAfterId = rows[len(rows)-1].ID.Int64()
	}
	for _, row := range rows {
		account := row.Account
		if strings.Contains(account, "@") {
			account = crypto.MaskEmail(account)
		}
		out.Users = append(out.Users, &v1.CommerceUser{Id: row.ID.Int64(), DeptId: row.DeptID.Int64(), Account: account, Name: row.Name, Status: int32(row.Status)})
	}
	return out, nil
}
