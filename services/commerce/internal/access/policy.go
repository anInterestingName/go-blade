// Package access 对接 System 实时业务授权与数据范围解析底座。
package access

import (
	"context"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"google.golang.org/grpc"
)

// SystemPolicyClient 读取当前租户内操作者精确权限、数据范围与目标用户状态。
type SystemPolicyClient interface {
	// ResolveBusinessAccess 实时查询目标动作的权限、数据范围及目标用户校验结果。
	ResolveBusinessAccess(context.Context, *systemv1.ResolveBusinessAccessRequest, ...grpc.CallOption) (*systemv1.ResolveBusinessAccessResponse, error)
}

// BusinessPolicy 将 System 实时授权结果适配为商城数据范围。
type BusinessPolicy struct {
	// System 提供实时业务权限查询的 System gRPC 客户端。
	System SystemPolicyClient
}

// Authorize 实时核验操作者与目标身份，并注入权限对应的数据范围。
func (p BusinessPolicy) Authorize(ctx context.Context, action string, target snowflake.ID) (context.Context, snowflake.ID, error) {
	return p.authorizer().Authorize(ctx, []string{action}, contract.PermissionModeAll, target)
}

// HasContractPermission 判断当前上下文是否已由契约鉴权拦截器完成指定权限、目标用户与数据范围授权。
func HasContractPermission(ctx context.Context, permission string, targetUserID snowflake.ID) bool {
	return rpc.HasContractPermission(ctx, permission, targetUserID)
}

// ContractAuthorizer 将 BusinessPolicy 适配为 pkg/rpc 契约鉴权拦截器所需的 BusinessAuthorizer。
type ContractAuthorizer struct {
	// Policy 被适配的商城实时业务授权策略。
	Policy BusinessPolicy
}

// ContractAuthorizer 返回适配 pkg/rpc.BusinessAuthorizer 契约的适配器实例。
func (p BusinessPolicy) ContractAuthorizer() ContractAuthorizer {
	return ContractAuthorizer{Policy: p}
}

// Authorize 按契约权限模式与目标用户完成实时业务权限校验并注入数据范围上下文。
func (a ContractAuthorizer) Authorize(ctx context.Context, permissions []string, mode contract.PermissionMode, targetUserID snowflake.ID) (context.Context, snowflake.ID, error) {
	return a.Policy.authorizer().Authorize(ctx, permissions, mode, targetUserID)
}

func (p BusinessPolicy) authorizer() rpc.BusinessAuthorizer {
	return rpc.NewBusinessAuthorizer(rpc.BusinessAuthorizerOptions{Client: p.System})
}
