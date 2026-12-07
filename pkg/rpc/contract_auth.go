// Package rpc 提供基于契约注册表的服务端声明式分级鉴权拦截器。
package rpc

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const healthServiceFullName = "grpc.health.v1.Health"
const healthMethodPrefix = "/grpc.health.v1.Health/"

var userIdentityMetadataKeys = []string{
	MetadataUserID,
	MetadataDeptID,
	MetadataRoleID,
	MetadataRoleName,
	MetadataAccount,
	MetadataUserName,
	MetadataNickName,
}

type targetDeptKey struct{}

// BusinessAuthorizer 定义基于实时业务授权服务的动作权限、数据范围与目标用户校验契约。
type BusinessAuthorizer interface {
	// Authorize 校验当前用户是否具备指定权限集合并解析可信数据范围与目标用户部门。
	Authorize(ctx context.Context, permissions []string, mode contract.PermissionMode, targetUserID snowflake.ID) (context.Context, snowflake.ID, error)
}

// ContractAuthOptions 定义服务端声明式契约分级鉴权拦截器的装配选项。
type ContractAuthOptions struct {
	// Registry 已通过完整性校验的契约注册表（必填）。
	Registry *contract.Registry
	// Services 当前 gRPC 进程受保护的 Protobuf Service 全名列表（至少声明一项且须存在于 Registry）。
	Services []string
	// FixedTenant 可选固定经营租户编号（如 "000000"）；非空时强制入站请求租户与其一致。
	FixedTenant string
	// Authorizer 业务实时授权器；当 Services 中存在任意 REALTIME_RESOLVE 方法时必填。
	Authorizer BusinessAuthorizer
}

type protectedMethod struct {
	service contract.ServiceSpec
	method  contract.MethodSpec
}

// NewServiceContractAuthInterceptor 加载指定的 Protobuf 契约描述符并构建服务端契约分级鉴权拦截器。
func NewServiceContractAuthInterceptor(opts ContractAuthOptions, files ...protoreflect.FileDescriptor) (grpc.UnaryServerInterceptor, error) {
	reg, err := contract.Load(files...)
	if err != nil {
		return nil, err
	}
	opts.Registry = reg
	return NewContractAuthInterceptor(opts)
}

// NewContractAuthInterceptor 构造基于契约注册表的服务端一元分级鉴权拦截器。
func NewContractAuthInterceptor(opts ContractAuthOptions) (grpc.UnaryServerInterceptor, error) {
	if opts.Registry == nil {
		return nil, errors.New("rpc: ContractAuthOptions.Registry is required")
	}
	if len(opts.Services) == 0 {
		return nil, errors.New("rpc: ContractAuthOptions.Services must declare at least one service")
	}
	if opts.FixedTenant != "" && jwt.RPCTenantScope(opts.FixedTenant) == "" {
		return nil, fmt.Errorf("rpc: ContractAuthOptions.FixedTenant %q is invalid", opts.FixedTenant)
	}

	seenServices := make(map[string]struct{}, len(opts.Services))
	protectedMethods := make(map[string]protectedMethod)
	needsAuthorizer := false
	healthProtected := false

	for i, rawName := range opts.Services {
		svcName := strings.TrimSpace(rawName)
		if svcName == "" || svcName != rawName {
			return nil, fmt.Errorf("rpc: ContractAuthOptions.Services[%d] %q cannot be blank or padded with whitespace", i, rawName)
		}
		if _, dup := seenServices[svcName]; dup {
			continue
		}
		seenServices[svcName] = struct{}{}

		svcSpec, ok := opts.Registry.Service(svcName)
		if !ok || svcSpec == nil {
			return nil, fmt.Errorf("rpc: service %q is not registered in contract.Registry", svcName)
		}
		if svcName == healthServiceFullName {
			healthProtected = true
		}

		for _, m := range svcSpec.Methods {
			if m.RPC.Identity != contract.RpcIdentityUser &&
				m.RPC.Identity != contract.RpcIdentityMachine &&
				m.RPC.Identity != contract.RpcIdentityEither {
				return nil, fmt.Errorf("rpc: method %s has unsupported rpc.identity %v", m.FullMethod, m.RPC.Identity)
			}
			if m.Auth.BackendAuthMode != contract.BackendAuthRealtimeResolve &&
				m.Auth.BackendAuthMode != contract.BackendAuthGatewayDelegated {
				return nil, fmt.Errorf("rpc: method %s has unsupported backend_auth_mode %v", m.FullMethod, m.Auth.BackendAuthMode)
			}
			if m.Auth.BackendAuthMode == contract.BackendAuthRealtimeResolve {
				needsAuthorizer = true
			}
			protectedMethods[m.FullMethod] = protectedMethod{
				service: *svcSpec,
				method:  m,
			}
		}
	}

	if needsAuthorizer && isNilAuthorizer(opts.Authorizer) {
		return nil, errors.New("rpc: ContractAuthOptions.Authorizer is required when any protected method uses REALTIME_RESOLVE")
	}

	fixedTenant := opts.FixedTenant
	authorizer := opts.Authorizer

	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if ctx == nil {
			ctx = context.Background()
		}
		fullMethod := ""
		if info != nil {
			fullMethod = info.FullMethod
		}

		if !healthProtected && strings.HasPrefix(fullMethod, healthMethodPrefix) {
			return handler(ctx, req)
		}

		pm, ok := protectedMethods[fullMethod]
		if !ok {
			logContractAuthDenied(ctx, fullMethod, "", MachineCaller(ctx), "", "unregistered_method", codes.PermissionDenied)
			return nil, status.Error(codes.PermissionDenied, i18n.Text(ctx, "未声明的 RPC 方法拒绝访问", "Undeclared RPC method access denied"))
		}

		md, _ := metadata.FromIncomingContext(ctx)
		caller := MachineCaller(ctx)

		effectiveIdentity := pm.method.RPC.Identity
		if effectiveIdentity == contract.RpcIdentityEither {
			if HasUserIdentityMetadata(md) {
				effectiveIdentity = contract.RpcIdentityUser
			} else {
				effectiveIdentity = contract.RpcIdentityMachine
			}
		}

		switch effectiveIdentity {
		case contract.RpcIdentityMachine:
			var err error
			ctx, err = authenticateMachineCall(ctx, md, pm, caller, fixedTenant)
			if err != nil {
				return nil, err
			}
		case contract.RpcIdentityUser:
			var err error
			ctx, err = authenticateUserCall(ctx, md, pm, caller, fixedTenant)
			if err != nil {
				return nil, err
			}
		default:
			logContractAuthDenied(ctx, fullMethod, pm.service.FullName, caller, "", "identity_mode_invalid", codes.PermissionDenied)
			return nil, status.Error(codes.PermissionDenied, i18n.Text(ctx, "调用方身份策略无效", "Invalid caller identity policy"))
		}

		if pm.method.Auth.BackendAuthMode == contract.BackendAuthRealtimeResolve &&
			pm.method.Auth.Access == contract.AccessPermission {
			var err error
			ctx, err = authorizeRealtimeResolve(ctx, req, pm, caller, authorizer)
			if err != nil {
				return nil, err
			}
		}

		return handler(ctx, req)
	}, nil
}

// TargetDeptFromContext 从上下文中提取由 REALTIME_RESOLVE 授权解析出的目标用户所属部门主键。
func TargetDeptFromContext(ctx context.Context) snowflake.ID {
	if ctx == nil {
		return 0
	}
	deptID, _ := ctx.Value(targetDeptKey{}).(snowflake.ID)
	return deptID
}

func isNilAuthorizer(authorizer BusinessAuthorizer) bool {
	if authorizer == nil {
		return true
	}
	v := reflect.ValueOf(authorizer)
	switch v.Kind() {
	case reflect.Ptr, reflect.Interface, reflect.Func, reflect.Map, reflect.Slice, reflect.Chan:
		return v.IsNil()
	default:
		return false
	}
}

func isAllowedContractCaller(svc contract.ServiceSpec, m contract.MethodSpec, caller string) bool {
	if caller == "" {
		return false
	}
	if svc.GatewayExposed && caller == "gateway" {
		return m.HasHTTP || len(m.RPC.Callers) == 0 || slices.Contains(m.RPC.Callers, "gateway")
	}
	return slices.Contains(m.RPC.Callers, caller)
}

func authenticateMachineCall(
	ctx context.Context,
	md metadata.MD,
	pm protectedMethod,
	caller string,
	fixedTenant string,
) (context.Context, error) {
	if !isAllowedContractCaller(pm.service, pm.method, caller) {
		logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, firstMDValue(md, MetadataTenantID), "caller_forbidden", codes.PermissionDenied)
		return ctx, status.Error(codes.PermissionDenied, i18n.Text(ctx, "调用方无机器 RPC 访问权限", "Caller is not permitted for machine RPC"))
	}
	if HasUserIdentityMetadata(md) || jwt.FromClaims(ctx) != nil {
		logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, firstMDValue(md, MetadataTenantID), "machine_forbids_user", codes.PermissionDenied)
		return ctx, status.Error(codes.PermissionDenied, i18n.Text(ctx, "机器身份接口禁止携带用户上下文", "Machine identity RPC forbids user context"))
	}
	tids := md.Get(MetadataTenantID)
	if len(tids) != 1 || jwt.RPCTenantScope(tids[0]) == "" {
		logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, firstMDValue(md, MetadataTenantID), "tenant_header_invalid", codes.PermissionDenied)
		return ctx, status.Error(codes.PermissionDenied, i18n.Text(ctx, "租户标识无效", "Invalid tenant header"))
	}
	if pm.method.Auth.TenantMode == contract.TenantModePlatformOnly && tids[0] != tenant.DefaultTenantID {
		logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, tids[0], "platform_tenant_required", codes.PermissionDenied)
		return ctx, status.Error(codes.PermissionDenied, i18n.Text(ctx, "仅平台租户允许访问该接口", "Platform tenant required"))
	}
	if fixedTenant != "" && tids[0] != fixedTenant {
		logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, tids[0], "fixed_tenant_mismatch", codes.PermissionDenied)
		return ctx, status.Error(codes.PermissionDenied, i18n.Text(ctx, "经营租户不匹配", "Tenant mismatch"))
	}
	return tenant.WithTenant(ctx, tids[0]), nil
}

func authenticateUserCall(
	ctx context.Context,
	md metadata.MD,
	pm protectedMethod,
	caller string,
	fixedTenant string,
) (context.Context, error) {
	if (MachineAuthenticationEnabled() || caller != "") && !isAllowedContractCaller(pm.service, pm.method, caller) {
		logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, firstMDValue(md, MetadataTenantID), "caller_forbidden", codes.PermissionDenied)
		return ctx, status.Error(codes.PermissionDenied, i18n.Text(ctx, "调用方无用户委托访问权限", "Caller is not permitted for delegated user RPC"))
	}
	tids := md.Get(MetadataTenantID)
	if len(tids) != 1 || jwt.RPCTenantScope(tids[0]) == "" {
		logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, firstMDValue(md, MetadataTenantID), "tenant_header_invalid", codes.Unauthenticated)
		return ctx, status.Error(codes.Unauthenticated, i18n.Text(ctx, "缺少明确租户身份", "Missing valid tenant header"))
	}
	for _, key := range userIdentityMetadataKeys {
		if len(md.Get(key)) > 1 {
			logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, tids[0], "user_identity_invalid", codes.Unauthenticated)
			return ctx, status.Error(codes.Unauthenticated, i18n.Text(ctx, "用户身份元数据重复", "Duplicate user identity metadata"))
		}
	}
	uids := md.Get(MetadataUserID)
	if len(uids) == 0 {
		logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, tids[0], "user_identity_missing", codes.Unauthenticated)
		return ctx, status.Error(codes.Unauthenticated, i18n.Text(ctx, "缺少明确用户身份", "Missing user identity"))
	}
	uid, err := strconv.ParseInt(uids[0], 10, 64)
	if err != nil || uid <= 0 || strconv.FormatInt(uid, 10) != uids[0] {
		logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, tids[0], "user_identity_invalid", codes.Unauthenticated)
		return ctx, status.Error(codes.Unauthenticated, i18n.Text(ctx, "用户身份无效", "Invalid user identity"))
	}

	var deptID int64
	if deptStr := firstMDValue(md, MetadataDeptID); deptStr != "" {
		parsedDept, err := strconv.ParseInt(deptStr, 10, 64)
		if err != nil || parsedDept < 0 || strconv.FormatInt(parsedDept, 10) != deptStr {
			logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, tids[0], "user_identity_invalid", codes.Unauthenticated)
			return ctx, status.Error(codes.Unauthenticated, i18n.Text(ctx, "部门身份无效", "Invalid department identity"))
		}
		deptID = parsedDept
	}

	if pm.method.Auth.TenantMode == contract.TenantModePlatformOnly && tids[0] != tenant.DefaultTenantID {
		logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, tids[0], "platform_tenant_required", codes.PermissionDenied)
		return ctx, status.Error(codes.PermissionDenied, i18n.Text(ctx, "仅平台租户允许访问该接口", "Platform tenant required"))
	}
	if fixedTenant != "" && tids[0] != fixedTenant {
		logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, tids[0], "fixed_tenant_mismatch", codes.PermissionDenied)
		return ctx, status.Error(codes.PermissionDenied, i18n.Text(ctx, "经营租户不匹配", "Tenant mismatch"))
	}

	claims := &jwt.BladeClaims{
		TenantID: tids[0],
		UserID:   uid,
		Account:  unescapeMetadataValue(firstMDValue(md, MetadataAccount)),
		UserName: unescapeMetadataValue(firstMDValue(md, MetadataUserName)),
		NickName: unescapeMetadataValue(firstMDValue(md, MetadataNickName)),
		Category: jwt.TokenTypeAccess,
	}
	if pm.method.Auth.BackendAuthMode == contract.BackendAuthGatewayDelegated {
		claims.DeptID = deptID
		claims.RoleID = unescapeMetadataValue(firstMDValue(md, MetadataRoleID))
		claims.RoleName = unescapeMetadataValue(firstMDValue(md, MetadataRoleName))
	}

	ctx = tenant.WithTenant(ctx, tids[0])
	ctx = jwt.WithClaims(ctx, claims)
	return ctx, nil
}

func authorizeRealtimeResolve(
	ctx context.Context,
	req any,
	pm protectedMethod,
	caller string,
	authorizer BusinessAuthorizer,
) (context.Context, error) {
	claims := jwt.FromClaims(ctx)
	tenantID := tenant.FromTenant(ctx)
	if claims == nil || claims.UserID <= 0 {
		logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, tenantID, "user_identity_missing", codes.Unauthenticated)
		return ctx, status.Error(codes.Unauthenticated, i18n.Text(ctx, "缺少明确用户身份", "Missing user identity"))
	}
	if len(pm.method.Auth.Permissions) == 0 {
		logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, tenantID, "permissions_missing", codes.PermissionDenied)
		return ctx, status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限", "You do not have permission to perform this action"))
	}

	targetUserID, err := extractTargetUserID(ctx, req, pm.method.Auth.TargetUserField)
	if err != nil {
		logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, tenantID, "invalid_target_user", codes.InvalidArgument)
		return ctx, err
	}

	nextCtx, targetDept, err := authorizer.Authorize(ctx, slices.Clone(pm.method.Auth.Permissions), pm.method.Auth.PermissionMode, targetUserID)
	if err != nil {
		logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, tenantID, "authorizer_denied", status.Code(err))
		return ctx, err
	}

	if !validAuthorizedContext(nextCtx, claims, tenantID, targetDept) {
		logContractAuthDenied(ctx, pm.method.FullMethod, pm.service.FullName, caller, tenantID, "authorizer_context_invalid", codes.PermissionDenied)
		return ctx, status.Error(codes.PermissionDenied, i18n.Text(ctx, "数据范围不可用", "The data scope could not be verified"))
	}

	if pm.method.Auth.PermissionMode != contract.PermissionModeAny {
		nextCtx = ensureContractAuthRecord(nextCtx, tenantID, claims.UserID, targetUserID, targetDept, pm.method.Auth.Permissions)
	}
	return context.WithValue(nextCtx, targetDeptKey{}, targetDept), nil
}

func validAuthorizedContext(nextCtx context.Context, before *jwt.BladeClaims, tenantID string, targetDept snowflake.ID) bool {
	if nextCtx == nil || before == nil || targetDept < 0 {
		return false
	}
	scope, ok := database.FromDataScope(nextCtx)
	if !ok || scope.Type == 0 {
		return false
	}
	after := jwt.FromClaims(nextCtx)
	if after == nil || after.UserID != before.UserID || after.TenantID != before.TenantID {
		return false
	}
	return tenant.FromTenant(nextCtx) == tenantID
}

func extractTargetUserID(ctx context.Context, req any, fieldPath string) (snowflake.ID, error) {
	if fieldPath == "" || req == nil {
		return 0, nil
	}
	rv := reflect.ValueOf(req)
	if rv.Kind() == reflect.Ptr && rv.IsNil() {
		return 0, nil
	}
	msg, ok := req.(proto.Message)
	if !ok {
		return 0, status.Error(codes.InvalidArgument, i18n.Text(ctx, "目标用户参数无效", "Invalid target user parameter"))
	}
	cur := msg.ProtoReflect()
	if cur == nil || !cur.IsValid() {
		return 0, nil
	}

	segments := strings.Split(fieldPath, ".")
	for i, seg := range segments {
		fd := cur.Descriptor().Fields().ByName(protoreflect.Name(seg))
		if fd == nil {
			return 0, status.Error(codes.InvalidArgument, i18n.Text(ctx, "目标用户参数无效", "Invalid target user parameter"))
		}
		if i < len(segments)-1 {
			if fd.IsMap() || fd.IsList() || fd.Kind() != protoreflect.MessageKind {
				return 0, status.Error(codes.InvalidArgument, i18n.Text(ctx, "目标用户参数无效", "Invalid target user parameter"))
			}
			if !cur.Has(fd) {
				return 0, nil
			}
			sub := cur.Get(fd).Message()
			if !sub.IsValid() {
				return 0, nil
			}
			cur = sub
			continue
		}

		if fd.IsMap() || fd.IsList() {
			return 0, status.Error(codes.InvalidArgument, i18n.Text(ctx, "目标用户参数无效", "Invalid target user parameter"))
		}

		switch fd.Kind() {
		case protoreflect.StringKind:
			raw := cur.Get(fd).String()
			if raw == "" {
				return 0, nil
			}
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || n <= 0 || strconv.FormatInt(n, 10) != raw {
				return 0, status.Error(codes.InvalidArgument, i18n.Text(ctx, "目标用户参数无效", "Invalid target user parameter"))
			}
			return snowflake.ID(n), nil

		case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind,
			protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
			n := cur.Get(fd).Int()
			if n == 0 {
				return 0, nil
			}
			if n < 0 {
				return 0, status.Error(codes.InvalidArgument, i18n.Text(ctx, "目标用户参数无效", "Invalid target user parameter"))
			}
			return snowflake.ID(n), nil

		case protoreflect.Uint32Kind, protoreflect.Fixed32Kind,
			protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
			u := cur.Get(fd).Uint()
			if u == 0 {
				return 0, nil
			}
			if u > math.MaxInt64 {
				return 0, status.Error(codes.InvalidArgument, i18n.Text(ctx, "目标用户参数无效", "Invalid target user parameter"))
			}
			return snowflake.ID(int64(u)), nil

		default:
			return 0, status.Error(codes.InvalidArgument, i18n.Text(ctx, "目标用户参数无效", "Invalid target user parameter"))
		}
	}
	return 0, nil
}

func unescapeMetadataValue(raw string) string {
	if raw == "" {
		return ""
	}
	unescaped, err := url.QueryUnescape(raw)
	if err != nil {
		return ""
	}
	return unescaped
}

func sanitizeTenantForLog(tenantID string) string {
	if tenantID == "" {
		return ""
	}
	if jwt.RPCTenantScope(tenantID) != "" {
		return tenantID
	}
	return "<invalid>"
}

func logContractAuthDenied(ctx context.Context, fullMethod, service, caller, tenantID, reason string, code codes.Code) {
	attrs := []logger.Attr{
		logger.Event("grpc.contract_auth.denied"),
		logger.String("direction", "incoming"),
		logger.String(logger.FieldRPCMethod, fullMethod),
		logger.String("rpc_service", service),
		logger.String("rpc_caller", caller),
		logger.String(logger.FieldTenantID, sanitizeTenantForLog(tenantID)),
		logger.String(logger.FieldGRPCCode, code.String()),
		logger.String("reason", reason),
	}
	authLog := logger.Component("grpc.contract_auth")
	switch code {
	case codes.Internal, codes.Unavailable, codes.DeadlineExceeded:
		authLog.Error(ctx, "服务端契约鉴权失败", attrs...)
	default:
		authLog.Warn(ctx, "服务端契约鉴权拒绝", attrs...)
	}
}
