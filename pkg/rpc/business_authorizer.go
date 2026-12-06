package rpc

import (
	"context"
	"reflect"
	"strings"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const defaultBusinessAccessTimeout = 5 * time.Second

// BusinessAccessClient 定义调用 System.ResolveBusinessAccess 的最小客户端契约。
type BusinessAccessClient interface {
	// ResolveBusinessAccess 实时核对调用方权限、数据范围与目标用户归属。
	ResolveBusinessAccess(context.Context, *systemv1.ResolveBusinessAccessRequest, ...grpc.CallOption) (*systemv1.ResolveBusinessAccessResponse, error)
}

// BusinessAuthorizerOptions 配置通用业务权限与数据范围解析器的扩展行为。
type BusinessAuthorizerOptions struct {
	// Client 为 System 实时业务授权客户端（必填）。
	Client BusinessAccessClient
	// DeptColumn 指定 DataScope 使用的部门列名（为空时沿用 database 默认 dept_id）。
	DeptColumn string
	// UserColumn 指定 DataScope 使用的用户列名（为空时沿用 database 默认 create_user）。
	UserColumn string
	// CallTimeout 指定上游无截止时间时的单次 RPC 默认超时（默认 5 秒）。
	CallTimeout time.Duration
	// PrepareRequest 可在发起 RPC 前补充或改写请求字段，或在 PermissionModeAny 模式下显式跳过当前权限。
	PrepareRequest func(ctx context.Context, mode contract.PermissionMode, req *systemv1.ResolveBusinessAccessRequest) (skip bool, err error)
	// AdjustScope 可在校验数据范围空集前按业务语义调整构造出的 DataScope（例如补充 IncludeSelf）。
	AdjustScope func(req *systemv1.ResolveBusinessAccessRequest, resp *systemv1.ResolveBusinessAccessResponse, scope *database.DataScope)
}

type contractAuthKey struct{}

type contractAuthCacheKey struct {
	permission          string
	targetTenantID      string
	targetUserID        int64
	checkPermissionOnly bool
}

type contractAuthRecord struct {
	tenantID     string
	userID       int64
	targetUserID snowflake.ID
	targetDept   snowflake.ID
	permissions  map[string]struct{}
	responses    map[contractAuthCacheKey]*systemv1.ResolveBusinessAccessResponse
}

type systemBusinessAuthorizer struct {
	opts BusinessAuthorizerOptions
}

// NewBusinessAuthorizer 构造基于 System.ResolveBusinessAccess 的通用 BusinessAuthorizer。
// 解析成功后会在上下文注入 DataScope、更新 Claims.DeptID，并写入防伪造的契约授权快照供下游处理器复用。
func NewBusinessAuthorizer(opts BusinessAuthorizerOptions) BusinessAuthorizer {
	return &systemBusinessAuthorizer{opts: opts}
}

// Authorize 按契约权限模式（ALL/ANY）执行一次或多次实时权限核对并装配 DataScope。
func (a *systemBusinessAuthorizer) Authorize(
	ctx context.Context,
	permissions []string,
	mode contract.PermissionMode,
	targetUserID snowflake.ID,
) (context.Context, snowflake.ID, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if a == nil || isNilBusinessAccessClient(a.opts.Client) {
		return ctx, 0, status.Error(codes.Unavailable, i18n.Text(ctx, "权限服务暂不可用", "Permission service is unavailable"))
	}
	if len(permissions) == 0 {
		return ctx, 0, status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限", "You do not have permission to perform this action"))
	}
	if targetUserID < 0 {
		return ctx, 0, status.Error(codes.InvalidArgument, i18n.Text(ctx, "目标用户标识无效", "Invalid target user ID"))
	}
	for _, perm := range permissions {
		if strings.TrimSpace(perm) == "" {
			return ctx, 0, status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限", "You do not have permission to perform this action"))
		}
	}

	switch mode {
	case contract.PermissionModeAll, contract.PermissionModeUnspecified:
		currentCtx := ctx
		var lastTargetDept snowflake.ID
		for _, perm := range permissions {
			nextCtx, targetDept, err := a.authorizeSingle(currentCtx, mode, perm, targetUserID)
			if err != nil {
				return ctx, 0, err
			}
			currentCtx = nextCtx
			lastTargetDept = targetDept
		}
		return currentCtx, lastTargetDept, nil

	case contract.PermissionModeAny:
		var firstOtherErr error
		var lastDeniedErr error
		for _, perm := range permissions {
			nextCtx, targetDept, skip, err := a.authorizeSingleWithSkip(ctx, mode, perm, targetUserID)
			if skip {
				if lastDeniedErr == nil {
					lastDeniedErr = status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限", "You do not have permission to perform this action"))
				}
				continue
			}
			if err == nil {
				return nextCtx, targetDept, nil
			}
			switch status.Code(err) {
			case codes.Unauthenticated:
				return ctx, 0, err
			case codes.PermissionDenied:
				lastDeniedErr = err
			default:
				if firstOtherErr == nil {
					firstOtherErr = err
				}
			}
		}
		if firstOtherErr != nil {
			return ctx, 0, firstOtherErr
		}
		if lastDeniedErr != nil {
			return ctx, 0, lastDeniedErr
		}
		return ctx, 0, status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限", "You do not have permission to perform this action"))

	default:
		return ctx, 0, status.Error(codes.PermissionDenied, i18n.Text(ctx, "未知权限组合模式", "Unknown permission combination mode"))
	}
}

func (a *systemBusinessAuthorizer) authorizeSingle(
	ctx context.Context,
	mode contract.PermissionMode,
	permission string,
	targetUserID snowflake.ID,
) (context.Context, snowflake.ID, error) {
	nextCtx, targetDept, skip, err := a.authorizeSingleWithSkip(ctx, mode, permission, targetUserID)
	if skip {
		return ctx, 0, status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限", "You do not have permission to perform this action"))
	}
	return nextCtx, targetDept, err
}

func (a *systemBusinessAuthorizer) authorizeSingleWithSkip(
	ctx context.Context,
	mode contract.PermissionMode,
	permission string,
	targetUserID snowflake.ID,
) (context.Context, snowflake.ID, bool, error) {
	if targetUserID < 0 {
		return ctx, 0, false, status.Error(codes.InvalidArgument, i18n.Text(ctx, "目标用户标识无效", "Invalid target user ID"))
	}
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return ctx, 0, false, status.Error(codes.Unauthenticated, i18n.Text(ctx, "缺少明确身份", "Missing verified identity"))
	}
	if strings.TrimSpace(permission) == "" {
		return ctx, 0, false, status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限", "You do not have permission to perform this action"))
	}

	req := &systemv1.ResolveBusinessAccessRequest{
		Permission:   permission,
		TargetUserId: targetUserID.Int64(),
	}
	if a.opts.PrepareRequest != nil {
		skip, prepErr := a.opts.PrepareRequest(ctx, mode, req)
		if prepErr != nil {
			return ctx, 0, false, prepErr
		}
		if skip {
			return ctx, 0, true, nil
		}
	}

	callCtx := ctx
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		timeout := a.opts.CallTimeout
		if timeout <= 0 {
			timeout = defaultBusinessAccessTimeout
		}
		var cancel context.CancelFunc
		callCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	resp, err := a.opts.Client.ResolveBusinessAccess(callCtx, req)
	if err != nil {
		switch status.Code(err) {
		case codes.PermissionDenied, codes.Unauthenticated, codes.InvalidArgument:
			return ctx, 0, false, err
		default:
			return ctx, 0, false, status.Error(codes.Unavailable, i18n.Text(ctx, "权限服务暂不可用", "Permission service is unavailable"))
		}
	}
	if resp == nil || !resp.GetAllowed() || resp.GetUserId() != claims.UserID || resp.GetDeptId() < 0 {
		return ctx, 0, false, status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限", "You do not have permission to perform this action"))
	}
	if req.GetTargetUserId() > 0 && (!resp.GetTargetUserValid() || resp.GetTargetDeptId() < 0) {
		return ctx, 0, false, status.Error(codes.PermissionDenied, i18n.Text(ctx, "目标用户不可用", "The target user is unavailable"))
	}

	scope := database.DataScope{
		Type:        database.DataScopeUnion,
		DeptIDs:     append([]int64(nil), resp.GetDeptIds()...),
		IncludeSelf: resp.GetIncludeSelf(),
		UserID:      resp.GetUserId(),
		DeptColumn:  a.opts.DeptColumn,
		UserColumn:  a.opts.UserColumn,
	}
	if resp.GetAllData() {
		scope.Type = database.DataScopeAll
	}
	if a.opts.AdjustScope != nil {
		a.opts.AdjustScope(req, resp, &scope)
	}
	if scope.Type != database.DataScopeAll {
		for _, id := range scope.DeptIDs {
			if id <= 0 {
				return ctx, 0, false, status.Error(codes.PermissionDenied, i18n.Text(ctx, "数据范围不可用", "The data scope could not be verified"))
			}
		}
		if len(scope.DeptIDs) == 0 && !scope.IncludeSelf {
			return ctx, 0, false, status.Error(codes.PermissionDenied, i18n.Text(ctx, "数据范围不可用", "The data scope could not be verified"))
		}
	}

	updated := *claims
	updated.DeptID = resp.GetDeptId()
	nextCtx := jwt.WithClaims(ctx, &updated)
	nextCtx = database.WithDataScope(nextCtx, scope)

	targetDept := snowflake.ID(resp.GetTargetDeptId())
	nextCtx = recordContractAuthorization(nextCtx, claims.TenantID, claims.UserID, targetUserID, targetDept, req, resp)
	nextCtx = context.WithValue(nextCtx, targetDeptKey{}, targetDept)
	return nextCtx, targetDept, false, nil
}

// HasContractPermission 判断当前上下文是否已由契约鉴权拦截器完成指定权限、目标用户与数据范围授权。
func HasContractPermission(ctx context.Context, permission string, targetUserID snowflake.ID) bool {
	if ctx == nil || permission == "" {
		return false
	}
	record, ok := validContractAuthRecord(ctx)
	if !ok || record.targetUserID != targetUserID {
		return false
	}
	_, allowed := record.permissions[permission]
	return allowed
}

// ResolvedBusinessAccess 从当前上下文的契约授权快照中读取与请求参数精确匹配的实时授权响应。
// 若未命中快照或上下文身份/租户已被篡改，返回 nil, false 以回退到真实 ResolveBusinessAccess RPC。
func ResolvedBusinessAccess(ctx context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, bool) {
	if ctx == nil || req == nil || strings.TrimSpace(req.GetPermission()) == "" {
		return nil, false
	}
	record, ok := validContractAuthRecord(ctx)
	if !ok {
		return nil, false
	}
	key := contractAuthCacheKey{
		permission:          req.GetPermission(),
		targetTenantID:      req.GetTargetTenantId(),
		targetUserID:        req.GetTargetUserId(),
		checkPermissionOnly: req.GetCheckPermissionOnly(),
	}
	cached, found := record.responses[key]
	if !found || cached == nil {
		return nil, false
	}
	cloned, ok := proto.Clone(cached).(*systemv1.ResolveBusinessAccessResponse)
	if !ok || cloned == nil {
		return nil, false
	}
	return cloned, true
}

func validContractAuthRecord(ctx context.Context) (*contractAuthRecord, bool) {
	record, ok := ctx.Value(contractAuthKey{}).(*contractAuthRecord)
	if !ok || record == nil {
		return nil, false
	}
	claims := jwt.FromClaims(ctx)
	if claims == nil || claims.UserID <= 0 || claims.TenantID == "" || tenant.FromTenant(ctx) != claims.TenantID {
		return nil, false
	}
	if record.tenantID != claims.TenantID || record.userID != claims.UserID {
		return nil, false
	}
	scope, ok := database.FromDataScope(ctx)
	if !ok || scope.Type == 0 {
		return nil, false
	}
	return record, true
}

func recordContractAuthorization(
	ctx context.Context,
	tenantID string,
	userID int64,
	targetUserID snowflake.ID,
	targetDept snowflake.ID,
	req *systemv1.ResolveBusinessAccessRequest,
	resp *systemv1.ResolveBusinessAccessResponse,
) context.Context {
	existing, _ := ctx.Value(contractAuthKey{}).(*contractAuthRecord)
	record := &contractAuthRecord{
		tenantID:     tenantID,
		userID:       userID,
		targetUserID: targetUserID,
		targetDept:   targetDept,
		permissions:  make(map[string]struct{}),
		responses:    make(map[contractAuthCacheKey]*systemv1.ResolveBusinessAccessResponse),
	}
	if existing != nil && existing.tenantID == tenantID && existing.userID == userID && existing.targetUserID == targetUserID {
		for k := range existing.permissions {
			record.permissions[k] = struct{}{}
		}
		for k, v := range existing.responses {
			record.responses[k] = v
		}
	}
	if req != nil && req.GetPermission() != "" {
		record.permissions[req.GetPermission()] = struct{}{}
		if resp != nil {
			key := contractAuthCacheKey{
				permission:          req.GetPermission(),
				targetTenantID:      req.GetTargetTenantId(),
				targetUserID:        req.GetTargetUserId(),
				checkPermissionOnly: req.GetCheckPermissionOnly(),
			}
			if cloned, ok := proto.Clone(resp).(*systemv1.ResolveBusinessAccessResponse); ok && cloned != nil {
				record.responses[key] = cloned
			}
		}
	}
	return context.WithValue(ctx, contractAuthKey{}, record)
}

func ensureContractAuthRecord(
	ctx context.Context,
	tenantID string,
	userID int64,
	targetUserID snowflake.ID,
	targetDept snowflake.ID,
	permissions []string,
) context.Context {
	existing, _ := ctx.Value(contractAuthKey{}).(*contractAuthRecord)
	if existing != nil && existing.tenantID == tenantID && existing.userID == userID && existing.targetUserID == targetUserID && len(existing.permissions) > 0 {
		return ctx
	}
	record := &contractAuthRecord{
		tenantID:     tenantID,
		userID:       userID,
		targetUserID: targetUserID,
		targetDept:   targetDept,
		permissions:  make(map[string]struct{}, len(permissions)),
		responses:    make(map[contractAuthCacheKey]*systemv1.ResolveBusinessAccessResponse),
	}
	for _, perm := range permissions {
		if perm != "" {
			record.permissions[perm] = struct{}{}
		}
	}
	return context.WithValue(ctx, contractAuthKey{}, record)
}

func isNilBusinessAccessClient(client BusinessAccessClient) bool {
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
