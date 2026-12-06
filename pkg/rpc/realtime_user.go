package rpc

import (
	"context"
	"reflect"
	"slices"
	"strings"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// UserIdentityClient 定义调用 System.GetUser 实时核验用户身份与权限的最小客户端接口。
type UserIdentityClient interface {
	// GetUser 按用户主键读取实时账号状态、角色与权限信息。
	GetUser(context.Context, *systemv1.GetUserRequest, ...grpc.CallOption) (*systemv1.GetUserResponse, error)
}

// VerifiedUserIdentity 表示经 System.GetUser 实时核验通过的用户身份、角色、权限与数据范围摘要。
type VerifiedUserIdentity struct {
	// Claims 发起请求的租户与用户声明。
	Claims *jwt.BladeClaims
	// Response System.GetUser 返回的原始用户响应。
	Response *systemv1.GetUserResponse
	// User 实时查询到的用户基础信息。
	User *systemv1.UserInfo
	// Roles 用户当前生效的角色别名列表。
	Roles []string
	// Permissions 用户当前生效的权限码列表（IdentityOnly 为 true 时通常为空）。
	Permissions []string
	// IsSuperAdmin 当前用户是否具备超级管理员角色。
	IsSuperAdmin bool
	// AllDataScope 当前用户是否具备全租户数据范围（或超级管理员角色）。
	AllDataScope bool
}

// HasPermission 判断已核验身份是否具备目标权限码（超级管理员自动放行）。
func (v *VerifiedUserIdentity) HasPermission(permission string) bool {
	if v == nil || permission == "" {
		return false
	}
	return v.IsSuperAdmin || jwt.HasPermission(v.Permissions, permission)
}

// HasRole 判断已核验身份是否拥有指定角色别名。
func (v *VerifiedUserIdentity) HasRole(roleAlias string) bool {
	if v == nil || roleAlias == "" {
		return false
	}
	return slices.Contains(v.Roles, roleAlias)
}

// ResolveRealtimeUserIdentity 通过 System.GetUser 实时核验当前请求用户身份、租户归属与启用状态。
func ResolveRealtimeUserIdentity(
	ctx context.Context,
	client UserIdentityClient,
	identityOnly bool,
) (*VerifiedUserIdentity, error) {
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	if isNilUserIdentityClient(client) {
		return nil, status.Error(codes.Unavailable, i18n.Text(ctx, "系统权限服务不可用", "System permission service is unavailable"))
	}
	resp, err := client.GetUser(ctx, &systemv1.GetUserRequest{
		UserId:       claims.UserID,
		IdentityOnly: identityOnly,
	})
	if err != nil {
		return nil, err
	}
	user := resp.GetUser()
	if user == nil || user.GetId() != claims.UserID || user.GetTenantId() != claims.TenantID || user.GetStatus() != 1 {
		return nil, status.Error(codes.PermissionDenied, i18n.Text(ctx, "账号不可用", "Account is unavailable"))
	}
	roles := append([]string(nil), resp.GetRoles()...)
	perms := append([]string(nil), resp.GetPermissions()...)
	isSuper := jwt.IsSuperAdminRole(strings.Join(roles, ","))
	allScope := isSuper
	for _, scopeType := range resp.GetDataScopeTypes() {
		if scopeType == int32(database.DataScopeAll) {
			allScope = true
			break
		}
	}
	return &VerifiedUserIdentity{
		Claims:       claims,
		Response:     resp,
		User:         user,
		Roles:        roles,
		Permissions:  perms,
		IsSuperAdmin: isSuper,
		AllDataScope: allScope,
	}, nil
}

// AuthorizeRealtimeUser 实时核验当前请求用户身份，并在指定 requiredPerm 非空时校验权限码。
func AuthorizeRealtimeUser(
	ctx context.Context,
	client UserIdentityClient,
	requiredPerm string,
	deniedMsg string,
) (*VerifiedUserIdentity, error) {
	identity, err := ResolveRealtimeUserIdentity(ctx, client, false)
	if err != nil {
		return nil, err
	}
	if requiredPerm != "" && !identity.HasPermission(requiredPerm) {
		if strings.TrimSpace(deniedMsg) == "" {
			deniedMsg = i18n.Text(ctx, "无操作权限", "You do not have permission to perform this action")
		}
		return nil, status.Error(codes.PermissionDenied, deniedMsg)
	}
	return identity, nil
}

func isNilUserIdentityClient(client UserIdentityClient) bool {
	if client == nil {
		return true
	}
	v := reflect.ValueOf(client)
	switch v.Kind() {
	case reflect.Ptr, reflect.Interface, reflect.Func, reflect.Map, reflect.Slice, reflect.Chan:
		return v.IsNil()
	default:
		return false
	}
}
