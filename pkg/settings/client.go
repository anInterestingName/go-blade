// Package settings 提供运行时受管配置的统一声明校验、类型化读取客户端与错误语义映射。
package settings

import (
	"context"
	"strings"

	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// ClientConfig 定义内网运行期调用 SettingsService 所需的调用方身份标识与凭证。
type ClientConfig struct {
	// Caller 调用方服务名称（如 "service-vpn"）。
	Caller string
	// Credential 对应调用方的 32 字节 Base64URL 服务凭证。
	Credential string
}

// Client 封装基于 pkg/rpc 复用已有 gRPC 连接的类型化配置读取与管理更新客户端。
type Client struct {
	upstream settingsv1.SettingsServiceClient
	cfg      ClientConfig
}

// NewClientFromConn 基于已有 gRPC 连接构造受管设置客户端；推荐业务微服务复用现有 System 连接接入。
func NewClientFromConn(conn grpc.ClientConnInterface, cfg ClientConfig) *Client {
	if conn == nil {
		return nil
	}
	return NewClient(settingsv1.NewSettingsServiceClient(conn), cfg)
}

// NewClient 基于 gRPC SettingsServiceClient 存根构造类型化配置客户端。
func NewClient(upstream settingsv1.SettingsServiceClient, cfg ClientConfig) *Client {
	if upstream == nil {
		return nil
	}
	cfg.Caller = strings.TrimSpace(cfg.Caller)
	cfg.Credential = strings.TrimSpace(cfg.Credential)
	return &Client{
		upstream: upstream,
		cfg:      cfg,
	}
}

// Dial 从配置与密钥文件初始化独立的内网 gRPC 连接与配置客户端，关闭连接由调用方负责。
func Dial(rpcCfg rpc.ClientConfig, caller, credentialFile string) (*Client, *grpc.ClientConn, error) {
	credential, err := rpc.LoadServiceCredential(credentialFile)
	if err != nil {
		return nil, nil, newError("dial", "", ErrUnauthenticated, "加载设置服务调用凭证失败", err)
	}
	conn, err := rpc.DialUpstream(rpcCfg)
	if err != nil {
		return nil, nil, newError("dial", "", ErrUnavailable, "建立设置服务连接失败", err)
	}
	return NewClientFromConn(conn, ClientConfig{Caller: caller, Credential: credential}), conn, nil
}

// GetBool 在运行期按声明与读模式读取当前租户的布尔受管设置。
// 该方法会校验调用上下文、服务凭证与返回记录完整性，确保缺省与显式 false、损坏数据及依赖故障均具备明确语义。
func (c *Client) GetBool(ctx context.Context, def Definition, mode ReadMode) (BoolResult, error) {
	const op = "GetRuntimeSetting"
	if err := validateUserContext(ctx, def, op); err != nil {
		return BoolResult{}, err
	}
	return c.getRuntimeBool(ctx, def, mode)
}

// GetServiceBool 使用服务凭证和显式租户读取允许机器主体访问的布尔设置。
func (c *Client) GetServiceBool(ctx context.Context, def Definition, mode ReadMode) (BoolResult, error) {
	const op = "GetRuntimeSetting"
	if !def.AllowServicePrincipal {
		return BoolResult{}, newError(op, def.Key, ErrPermissionDenied, "设置未允许机器主体读取", nil)
	}
	if _, ok := tenant.ExplicitFromTenant(ctx); !ok {
		return BoolResult{}, newError(op, def.Key, ErrUnauthenticated, "机器主体必须声明租户", nil)
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	if jwt.FromClaims(ctx) != nil || rpc.HasUserIdentityMetadata(md) {
		return BoolResult{}, newError(op, def.Key, ErrUnauthenticated, "机器主体请求包含用户身份", nil)
	}
	return c.getRuntimeBool(ctx, def, mode)
}

func (c *Client) getRuntimeBool(ctx context.Context, def Definition, mode ReadMode) (BoolResult, error) {
	const op = "GetRuntimeSetting"
	resolvedMode, err := validateBoolReadInput(def, mode, op)
	if err != nil {
		return BoolResult{}, err
	}
	if c == nil || c.upstream == nil {
		return BoolResult{}, newError(op, def.Key, ErrUnavailable, "设置客户端未初始化", nil)
	}
	if !rpc.MachineAuthenticationEnabled() && (c.cfg.Caller == "" || c.cfg.Credential == "") {
		return BoolResult{}, newError(op, def.Key, ErrUnauthenticated, "缺少内网服务调用方身份凭证", nil)
	}

	callCtx := ctx
	if c.cfg.Credential != "" && !rpc.MachineAuthenticationEnabled() {
		callCtx = rpc.WithServiceCaller(ctx, c.cfg.Caller, c.cfg.Credential)
	}
	resp, rpcErr := c.upstream.GetRuntimeSetting(callCtx, &settingsv1.GetRuntimeSettingRequest{
		Key:      def.Key,
		ReadMode: resolvedMode,
	})
	if rpcErr != nil {
		return BoolResult{}, MapGRPCError(op, def.Key, rpcErr)
	}
	return validateBoolRecord(op, def, resp.GetRecord())
}

// GetManagedBool 供管理端（如网关）在用户授权上下文下读取布尔受管设置与版本号。
func (c *Client) GetManagedBool(ctx context.Context, def Definition, mode ReadMode) (BoolResult, error) {
	const op = "GetManagedSetting"
	if err := validateUserContext(ctx, def, op); err != nil {
		return BoolResult{}, err
	}
	resolvedMode, err := validateBoolReadInput(def, mode, op)
	if err != nil {
		return BoolResult{}, err
	}
	if c == nil || c.upstream == nil {
		return BoolResult{}, newError(op, def.Key, ErrUnavailable, "设置客户端未初始化", nil)
	}

	callCtx := ctx
	if c.cfg.Caller != "" && c.cfg.Credential != "" {
		callCtx = rpc.WithServiceCaller(ctx, c.cfg.Caller, c.cfg.Credential)
	}
	resp, rpcErr := c.upstream.GetManagedSetting(callCtx, &settingsv1.GetManagedSettingRequest{
		Key:      def.Key,
		ReadMode: resolvedMode,
	})
	if rpcErr != nil {
		return BoolResult{}, MapGRPCError(op, def.Key, rpcErr)
	}
	return validateBoolRecord(op, def, resp.GetRecord())
}

// UpdateManagedBool 供管理端携带期望版本号原子提交布尔受管设置。
// 该方法禁用 RPC 自动重试，防止版本更新在网络超时场景产生预期外重放。
func (c *Client) UpdateManagedBool(ctx context.Context, def Definition, value bool, expectedVersion int64) (BoolResult, error) {
	const op = "UpdateManagedSetting"
	if err := validateBoolDefinition(def, op); err != nil {
		return BoolResult{}, err
	}
	if err := validateUserContext(ctx, def, op); err != nil {
		return BoolResult{}, err
	}
	if expectedVersion < 0 {
		return BoolResult{}, newError(op, def.Key, ErrInvalidDefinition, "期望版本号不能为负数", nil)
	}
	if c == nil || c.upstream == nil {
		return BoolResult{}, newError(op, def.Key, ErrUnavailable, "设置客户端未初始化", nil)
	}

	callCtx := ctx
	if c.cfg.Caller != "" && c.cfg.Credential != "" {
		callCtx = rpc.WithServiceCaller(ctx, c.cfg.Caller, c.cfg.Credential)
	}
	resp, rpcErr := c.upstream.UpdateManagedSetting(callCtx, &settingsv1.UpdateManagedSettingRequest{
		Key:             def.Key,
		ExpectedVersion: expectedVersion,
		Value:           &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: value},
	}, rpc.WithoutRetry())
	if rpcErr != nil {
		return BoolResult{}, MapGRPCError(op, def.Key, rpcErr)
	}
	res, err := validateBoolRecord(op, def, resp.GetRecord())
	if err != nil {
		return BoolResult{}, err
	}
	if res.Source != SourceExplicit || res.Value != value || res.Version < 1 || res.Version < expectedVersion {
		return BoolResult{}, newError(op, def.Key, ErrInvalidData, "更新设置返回结果与预期状态不一致", nil)
	}
	return res, nil
}

func validateBoolReadInput(def Definition, mode ReadMode, op string) (ReadMode, error) {
	if err := validateBoolDefinition(def, op); err != nil {
		return ReadUnspecified, err
	}
	resolved, err := def.ResolveReadMode(mode)
	if err != nil {
		return ReadUnspecified, newError(op, def.Key, ErrReadModeNotAllowed, err.Error(), err)
	}
	return resolved, nil
}

func validateBoolDefinition(def Definition, op string) error {
	if def.Type != TypeBool && def.Type != settingsv1.ValueType_VALUE_TYPE_UNSPECIFIED {
		return newError(op, def.Key, ErrTypeMismatch, "设置声明值类型不是布尔类型", nil)
	}
	if err := def.Validate(); err != nil {
		return newError(op, def.Key, ErrInvalidDefinition, err.Error(), err)
	}
	return nil
}

func validateUserContext(ctx context.Context, def Definition, op string) error {
	if ctx == nil {
		return newError(op, def.Key, ErrUnauthenticated, "请求上下文不能为空", nil)
	}
	claims := jwt.FromClaims(ctx)
	if claims == nil || claims.UserID <= 0 {
		return newError(op, def.Key, ErrUnauthenticated, "缺少有效操作者身份声明", nil)
	}
	ctxTenant := tenant.FromTenant(ctx)
	if claims.TenantID == "" || claims.TenantID != ctxTenant {
		return newError(op, def.Key, ErrPermissionDenied, "操作者身份租户与当前上下文租户不一致", nil)
	}
	return nil
}

func validateBoolRecord(op string, def Definition, rec *settingsv1.SettingRecord) (BoolResult, error) {
	if rec == nil || rec.GetKey() != def.Key || rec.GetValueType() != TypeBool {
		return BoolResult{}, newError(op, def.Key, ErrInvalidData, "设置响应记录缺失或键类型不匹配", nil)
	}
	boolVal, ok := rec.Value.(*settingsv1.SettingRecord_BoolValue)
	if !ok || boolVal == nil {
		return BoolResult{}, newError(op, def.Key, ErrInvalidData, "设置响应缺少布尔值载荷", nil)
	}
	switch rec.GetSource() {
	case SourceDefault:
		if rec.GetVersion() != 0 || boolVal.BoolValue != def.DefaultBool {
			return BoolResult{}, newError(op, def.Key, ErrInvalidData, "缺省配置响应与声明默认值或版本号约定不符", nil)
		}
	case SourceExplicit:
		if rec.GetVersion() < 1 {
			return BoolResult{}, newError(op, def.Key, ErrInvalidData, "显式配置响应版本号必须大于或等于 1", nil)
		}
	default:
		return BoolResult{}, newError(op, def.Key, ErrInvalidData, "设置响应缺少有效的来源枚举", nil)
	}

	return BoolResult{
		Key:       rec.GetKey(),
		Value:     boolVal.BoolValue,
		Source:    rec.GetSource(),
		Version:   rec.GetVersion(),
		UpdatedAt: rec.GetUpdatedAt(),
		UpdatedBy: rec.GetUpdatedBy(),
	}, nil
}
