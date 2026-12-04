// Package server 提供符合 VPN 操作权限的选择项。
package server

import (
	"context"
	"database/sql"
	"regexp"
	"strings"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const vpnOptionLimit = 30

var (
	vpnOptionTenant = regexp.MustCompile(`^[A-Za-z0-9_-]{1,12}$`)
	vpnOptionEscape = strings.NewReplacer("!", "!!", "%", "!%", "_", "!_")
)

// ListVPNOptions 查询允许参与指定 VPN 操作的租户或用户。
func (s *SystemServer) ListVPNOptions(ctx context.Context, req *v1.ListVPNOptionsRequest) (*v1.ListVPNOptionsResponse, error) {
	if err := validateBusinessIdentity(ctx); err != nil {
		return nil, err
	}
	permission, target := req.GetPermission(), req.GetTargetTenantId()
	keyword := strings.TrimSpace(req.GetKeyword())
	if utf8.RuneCountInString(keyword) > 80 || (target != "" && !vpnOptionTenant.MatchString(target)) {
		return nil, status.Error(codes.InvalidArgument, "搜索词或目标租户无效")
	}
	switch permission {
	case vpnv1.PermissionAccountBind:
	case vpnv1.PermissionAccountCreate, vpnv1.PermissionSubscriptionGrant, vpnv1.PermissionPanelPlanView:
		if target != "" {
			return nil, status.Error(codes.InvalidArgument, "此操作不可指定目标租户")
		}
	default:
		return nil, status.Error(codes.InvalidArgument, "VPN 选择项操作无效")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "VPN 选择项暂不可用")
	}
	ctx = database.WithSensitiveSQL(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}))
	out := &v1.ListVPNOptionsResponse{}
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		policy, err := NewSystemServer(&svc.ServiceContext{DB: tx}).resolveBusinessAccess(ctx, &v1.ResolveBusinessAccessRequest{
			Permission: permission, TargetTenantId: target,
		})
		if err != nil {
			return err
		}
		selectScopedUsers := permission == vpnv1.PermissionAccountCreate || permission == vpnv1.PermissionSubscriptionGrant
		if selectScopedUsers {
			target = tenant.FromTenant(ctx)
		}
		if target == "" {
			out.Tenants, err = listVPNTenantOptions(ctx, tx, keyword)
		} else {
			out.Users, err = listVPNUserOptions(ctx, tx, target, keyword, policy, selectScopedUsers)
		}
		return err
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Error(codes.Unavailable, "VPN 选择项暂不可用")
	}
	return out, nil
}

func listVPNTenantOptions(ctx context.Context, db *gorm.DB, keyword string) ([]*v1.VPNTenantOption, error) {
	query := db.WithContext(ctx).Model(&model.Tenant{}).Select("tenant_id", "tenant_name").Where("status = 1 AND is_deleted = 0")
	if keyword != "" {
		pattern := "%" + vpnOptionEscape.Replace(keyword) + "%"
		query = query.Where("(tenant_name LIKE ? ESCAPE '!' OR tenant_id LIKE ? ESCAPE '!')", pattern, pattern)
	}
	var rows []model.Tenant
	if err := query.Order("tenant_name, tenant_id").Limit(vpnOptionLimit).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]*v1.VPNTenantOption, 0, len(rows))
	for _, row := range rows {
		out = append(out, &v1.VPNTenantOption{TenantId: row.TenantID, TenantName: row.TenantName})
	}
	return out, nil
}

func listVPNUserOptions(ctx context.Context, db *gorm.DB, target, keyword string, policy *v1.ResolveBusinessAccessResponse, restrictScope bool) ([]*v1.VPNUserOption, error) {
	query := db.WithContext(tenant.WithTenant(ctx, target)).Model(&model.User{}).Select("id", "account", "name", "real_name").
		Where("tenant_id = ? AND status = 1 AND is_deleted = 0 AND id > 0", target)
	if restrictScope && !policy.GetAllData() {
		var self int64
		if policy.GetIncludeSelf() {
			self = policy.GetUserId()
		}
		query = query.Where("(dept_id IN ? OR id = ?)", policy.GetDeptIds(), self)
	}
	if keyword != "" {
		pattern := "%" + vpnOptionEscape.Replace(keyword) + "%"
		query = query.Where("(account LIKE ? ESCAPE '!' OR name LIKE ? ESCAPE '!' OR real_name LIKE ? ESCAPE '!')", pattern, pattern, pattern)
	}
	var rows []model.User
	if err := query.Order("account, id").Limit(vpnOptionLimit).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]*v1.VPNUserOption, 0, len(rows))
	for _, row := range rows {
		name := row.RealName
		if strings.TrimSpace(name) == "" {
			name = row.Name
		}
		out = append(out, &v1.VPNUserOption{Id: row.ID.Int64(), Account: row.Account, Name: name})
	}
	return out, nil
}
