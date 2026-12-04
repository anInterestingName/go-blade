// Package server 提供商城所需的最小用户目录投影。
package server

import (
	"context"
	"database/sql"
	"strings"
	"unicode/utf8"

	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	v1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const commerceUserPageSize = 100

// ListCommerceUsers 返回同租户的商城用户摘要，机器读取需要专用授权。
func (s *SystemServer) ListCommerceUsers(ctx context.Context, req *v1.ListCommerceUsersRequest) (*v1.ListCommerceUsersResponse, error) {
	if req == nil || req.AfterId < 0 || req.OwnerId < 0 || len(req.OwnerIds) > commerceUserPageSize || utf8.RuneCountInString(req.Keyword) > 254 {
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
	md, _ := metadata.FromIncomingContext(ctx)
	oauthMachine := rpc.MachineCaller(ctx) != "" && jwt.FromClaims(ctx) == nil
	caller := oauthMachine || len(md.Get(rpc.MetadataServiceCaller)) != 0
	if caller {
		name, tenantID, err := rpc.AuthorizeServiceNamespace(ctx, "commerce-roster", s.settingsCallers)
		if err != nil {
			return nil, err
		}
		policy := s.settingsCallers[name]
		if (!oauthMachine && len(policy.AllowedTenants) == 0) || tenantID == "" {
			return nil, status.Error(codes.PermissionDenied, "商城用户目录租户未授权")
		}
	} else if err := validateBusinessIdentity(ctx); err != nil {
		return nil, err
	}
	ctx = database.WithSensitiveSQL(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}))
	out := &v1.ListCommerceUsersResponse{}
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		bound := NewSystemServer(&svc.ServiceContext{DB: tx})
		tenantID := tenant.FromTenant(ctx)
		q := tx.Model(&model.User{}).Select("id", "dept_id", "account", "name", "status").Where("tenant_id = ? AND is_deleted = 0 AND id > ?", tenantID, req.AfterId)
		if caller {
			if err := bound.checkBusinessTargetTenant(ctx, tenantID); err != nil {
				return err
			}
		} else {
			policy, err := bound.resolveBusinessAccess(ctx, &v1.ResolveBusinessAccessRequest{Permission: commercev1.PermissionAssetView})
			if err != nil {
				return err
			}
			if !policy.AllData {
				var self int64
				if policy.IncludeSelf {
					self = policy.UserId
				}
				q = q.Where("(dept_id IN ? OR id = ?)", policy.DeptIds, self)
			}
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
				return nil
			}
			q = q.Where("(LOWER(TRIM(email)) = ? OR LOWER(TRIM(account)) = ?)", keyword, keyword)
		} else if keyword != "" {
			pattern := vpnOptionEscape.Replace(keyword) + "%"
			q = q.Where("((LOWER(account) LIKE ? ESCAPE '!' AND account NOT LIKE '%@%') OR LOWER(name) LIKE ? ESCAPE '!')", pattern, pattern)
		}
		var rows []model.User
		if err := q.Order("id ASC").Limit(commerceUserPageSize + 1).Find(&rows).Error; err != nil {
			return err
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
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Error(codes.Unavailable, "用户目录暂不可用")
	}
	return out, nil
}
