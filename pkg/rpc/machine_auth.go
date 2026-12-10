// Package rpc 对 TLS 连接上的机器身份、动作和用户委托执行统一校验。
package rpc

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/discovery"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const authorizationMD = MetadataAuthorization

const outboundPolicyDeniedMessage = "出站内网 RPC 未获授权"

// outboundPolicyDeniedError 标记本地出站内网 RPC 策略缺失或机器凭据未配置错误，
// 同时兼容 gRPC Unimplemented 状态与结构化 OutboundPolicyDenied() 接口。
type outboundPolicyDeniedError struct{}

func (outboundPolicyDeniedError) Error() string {
	return outboundPolicyDeniedMessage
}

func (outboundPolicyDeniedError) GRPCStatus() *status.Status {
	return status.New(codes.Unimplemented, outboundPolicyDeniedMessage)
}

// OutboundPolicyDenied 供上层通过结构化接口识别出站策略拦截错误，避免依赖文案字符串匹配。
func (outboundPolicyDeniedError) OutboundPolicyDenied() bool {
	return true
}

// IsOutboundPolicyError 判断错误是否由本地出站内网 RPC 策略缺失或机器凭据未配置触发。
func IsOutboundPolicyError(err error) bool {
	var marker interface {
		OutboundPolicyDenied() bool
	}
	if errors.As(err, &marker) && marker.OutboundPolicyDenied() {
		return true
	}
	st, ok := status.FromError(err)
	return ok && st.Code() == codes.Unimplemented && st.Message() == outboundPolicyDeniedMessage
}

// MachineRule 描述一条内网机器鉴权规则，语义与 deploy/rpc/policies.json 对齐。
type MachineRule struct {
	Target   string   `json:"target"`
	Methods  []string `json:"methods"`
	Scope    string   `json:"scope"`
	Callers  []string `json:"callers"`
	Identity string   `json:"identity"`
}

type machineRule = MachineRule

// ScopedMachineSecurity 表示独立于进程级全局状态的作用域内网机器鉴权实例。
type ScopedMachineSecurity struct {
	inner *machineSecurity
}

// NewScopedMachineSecurity 构建独立于进程级全局状态的作用域机器鉴权实例，供测试夹具或隔离场景使用。
func NewScopedMachineSecurity(profile, service, issuer string, rules []MachineRule, clients map[string]string, secret string) (*ScopedMachineSecurity, error) {
	inner, err := newMachineSecurity(profile, nil, service, issuer, slices.Clone(rules), maps.Clone(clients), secret)
	if err != nil {
		return nil, err
	}
	return &ScopedMachineSecurity{inner: inner}, nil
}

// Authorize 校验入站 RPC 上下文的机器访问令牌、动作授权、租户作用域与委托用户身份。
func (s *ScopedMachineSecurity) Authorize(ctx context.Context, method string) (context.Context, error) {
	if s == nil || s.inner == nil {
		return ctx, status.Error(codes.Internal, "作用域机器鉴权未初始化")
	}
	return s.inner.authorize(ctx, method)
}

// UnaryServerInterceptor 返回使用当前作用域机器鉴权实例校验入站请求的服务端一元拦截器。
func (s *ScopedMachineSecurity) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		authCtx, err := s.Authorize(ctx, info.FullMethod)
		if err != nil {
			return nil, err
		}
		return handler(authCtx, req)
	}
}

// UnaryClientInterceptor 返回使用当前作用域机器鉴权实例签发并注入出站机器令牌的客户端一元拦截器。
func (s *ScopedMachineSecurity) UnaryClientInterceptor(targetService string) grpc.UnaryClientInterceptor {
	if s == nil || s.inner == nil {
		return func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			return status.Error(codes.Internal, "作用域机器鉴权未初始化")
		}
	}
	return s.inner.outgoing(discovery.ServiceName(targetService))
}

type machineSecurity struct {
	service  string
	keys     *jwt.MachineValidator
	token    *jwt.MachineTokenSource
	policies []machineRule
	callers  map[string]string
}

type machineCallerKey struct{}

var processMachine atomic.Pointer[machineSecurity]
var serviceLabel = regexp.MustCompile(`^[a-z][a-z0-9-]{0,39}$`)
var callerID = regexp.MustCompile(`^[A-Za-z0-9._~-]{1,100}$`)
var actionScope = regexp.MustCompile(`^blade\.rpc\.[a-z0-9.-]+$`)

func newMachineSecurity(profile string, transport *internalTransport, service, issuer string, policies []machineRule, clients map[string]string, secret string) (*machineSecurity, error) {
	if !config.IsValidServiceName(service) {
		return nil, errors.New("内网 OAuth2 逻辑服务名无效")
	}
	effProfile, err := config.ParseProfile(profile)
	if err != nil {
		return nil, err
	}
	isDev := effProfile == config.ProfileDev

	u, err := url.Parse(issuer)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Path != "/" {
		return nil, errors.New("内网 OAuth2 签发方必须为以 / 结尾且不含查询参数或凭据的根地址")
	}
	httpTransport := &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     30 * time.Second,
	}
	if !isDev {
		if u.Scheme != "https" || transport == nil {
			return nil, errors.New("内网 OAuth2 需要 TLS 和以 / 结尾的 HTTPS 签发方")
		}
		httpTransport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: transport.roots}
	} else {
		switch u.Scheme {
		case "https":
			tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
			if transport != nil {
				tlsCfg.RootCAs = transport.roots
			}
			httpTransport.TLSClientConfig = tlsCfg
		case "http":
			if err := config.ValidateDevPlaintextHost(context.Background(), u.Hostname()); err != nil {
				return nil, fmt.Errorf("dev 环境内网 OAuth2 明文签发方必须为回环或私有内网地址: %w", err)
			}
			httpTransport.DialContext = config.NewDevPrivateDialContext(&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second})
		default:
			return nil, errors.New("内网 OAuth2 签发方协议仅允许 https（dev 私有内网允许 http）")
		}
	}

	p := &machineSecurity{service: service, callers: make(map[string]string), policies: policies}
	for label, id := range clients {
		if !serviceLabel.MatchString(label) || !callerID.MatchString(id) || p.callers[id] != "" {
			return nil, errors.New("内网 OAuth2 调用方标识无效或重复")
		}
		p.callers[id] = label
	}
	if len(p.policies) == 0 {
		return nil, errors.New("缺少内网 OAuth2 方法权限")
	}
	for _, rule := range p.policies {
		if !serviceLabel.MatchString(rule.Target) || len(rule.Methods) == 0 || len(rule.Callers) == 0 ||
			!actionScope.MatchString(rule.Scope) || rule.Scope == jwt.RPCMachineScope ||
			!slices.Contains([]string{"user", "machine", "either"}, rule.Identity) {
			return nil, errors.New("内网 OAuth2 方法权限无效")
		}
		for _, method := range rule.Methods {
			if !strings.HasPrefix(method, "/") || strings.Count(method, "/") != 2 || (strings.Contains(method, "*") && !strings.HasSuffix(method, "/*")) {
				return nil, errors.New("内网 OAuth2 方法声明无效")
			}
		}
		for _, label := range rule.Callers {
			if !serviceLabel.MatchString(label) {
				return nil, errors.New("内网 OAuth2 调用方名称无效")
			}
		}
	}
	httpClient := &http.Client{
		Timeout:       5 * time.Second,
		Transport:     httpTransport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	p.keys = jwt.NewMachineValidator(issuer+".well-known/jwks.json", issuer, httpClient)
	if secret != "" {
		if clients[service] == "" {
			return nil, errors.New("内网 OAuth2 客户端身份不可用")
		}
		tokenSource, srcErr := jwt.NewMachineTokenSource(
			jwt.MachineTokenSourceConfig{
				TokenEndpoint: issuer + "oauth2/token",
				Issuer:        issuer,
				JWKSURL:       issuer + ".well-known/jwks.json",
				ClientID:      clients[service],
				ClientSecret:  secret,
			},
			jwt.WithMachineHTTPClient(httpClient),
			jwt.WithMachineValidator(p.keys),
		)
		if srcErr != nil {
			return nil, srcErr
		}
		p.token = tokenSource
	} else {
		for _, rule := range p.policies {
			if slices.Contains(rule.Callers, service) {
				return nil, errors.New("发起内网 RPC 的服务缺少 OAuth2 客户端密钥")
			}
		}
	}
	return p, nil
}

// MachineAuthenticationEnabled 报告进程是否启用了受保护的 RPC 模式。
func MachineAuthenticationEnabled() bool { return processMachine.Load() != nil }

// MachineCaller 返回接收端已认证的部署服务名。
func MachineCaller(ctx context.Context) string {
	caller, _ := ctx.Value(machineCallerKey{}).(string)
	return caller
}

func (p *machineSecurity) rule(target, method, caller string) (machineRule, bool) {
	var fallback machineRule
	var foundFallback, exactMethod bool
	for _, r := range p.policies {
		if r.Target != target {
			continue
		}
		allowed := slices.Contains(r.Callers, caller)
		for _, pattern := range r.Methods {
			if pattern == method {
				if allowed {
					return r, true
				}
				exactMethod = true
			}
			if !foundFallback && allowed && strings.HasSuffix(pattern, "/*") && strings.HasPrefix(method, strings.TrimSuffix(pattern, "*")) {
				fallback, foundFallback = r, true
			}
		}
	}
	return fallback, foundFallback && !exactMethod
}

func hasScopes(claims *jwt.MachineClaims, scopes ...string) bool {
	for _, scope := range scopes {
		if scope == "" || !slices.Contains(claims.Scopes, scope) {
			return false
		}
	}
	return true
}

func (p *machineSecurity) authorize(ctx context.Context, method string) (context.Context, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	if method == healthv1.Health_Check_FullMethodName {
		return metadata.NewIncomingContext(ctx, nil), nil
	}
	auth := md.Get(authorizationMD)
	if len(auth) != 1 {
		return ctx, status.Error(codes.Unauthenticated, "缺少有效的机器令牌")
	}
	scheme, token, ok := strings.Cut(auth[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return ctx, status.Error(codes.Unauthenticated, "机器令牌格式无效")
	}
	claims, err := p.keys.Validate(ctx, token, discovery.ServiceName(p.service))
	if err != nil {
		return ctx, status.Error(codes.Unauthenticated, "机器令牌无效或已过期")
	}
	caller := p.callers[claims.ClientID]
	rule, ok := p.rule(p.service, method, caller)
	tenants := md.Get(MetadataTenantID)
	if !ok || len(tenants) != 1 || !hasScopes(claims, rule.Scope, jwt.RPCTenantScope(tenants[0])) {
		reason := "scope_missing"
		if !ok {
			reason = "policy_missing"
		} else if len(tenants) != 1 {
			reason = "tenant_header_invalid"
		}
		logger.Component("grpc.machine_auth").Warn(ctx, "入站内网 RPC 策略拒绝",
			logger.Event("grpc.machine_auth.policy_denied"),
			logger.String("direction", "incoming"),
			logger.String(logger.FieldRPCMethod, method),
			logger.String("rpc_service", p.service),
			logger.String("rpc_caller", caller),
			logger.String(logger.FieldTenantID, sanitizeTenantForLog(firstMDValue(md, MetadataTenantID))),
			logger.String("reason", reason),
		)
		return ctx, status.Error(codes.PermissionDenied, "调用方无动作或租户授权")
	}
	hasUser := HasUserIdentityMetadata(md)
	if (rule.Identity == "machine" && hasUser) || (rule.Identity == "user" && !hasUser) || (hasUser && !validDelegatedIdentity(md)) {
		reason := "delegated_identity_invalid"
		if rule.Identity == "machine" && hasUser {
			reason = "machine_forbids_user"
		} else if rule.Identity == "user" && !hasUser {
			reason = "user_required"
		}
		logger.Component("grpc.machine_auth").Warn(ctx, "入站内网 RPC 委托身份拒绝",
			logger.Event("grpc.machine_auth.identity_denied"),
			logger.String("direction", "incoming"),
			logger.String(logger.FieldRPCMethod, method),
			logger.String("rpc_service", p.service),
			logger.String("rpc_caller", caller),
			logger.String(logger.FieldTenantID, sanitizeTenantForLog(tenants[0])),
			logger.String("reason", reason),
		)
		return ctx, status.Error(codes.PermissionDenied, "调用方无此用户委托权限或身份无效")
	}
	md.Delete(authorizationMD)
	return metadata.NewIncomingContext(context.WithValue(ctx, machineCallerKey{}, caller), md), nil
}

func validDelegatedIdentity(md metadata.MD) bool {
	for _, key := range []string{MetadataUserID, MetadataDeptID, MetadataRoleID, MetadataRoleName, MetadataAccount, MetadataUserName, MetadataNickName} {
		if len(md.Get(key)) > 1 {
			return false
		}
	}
	id := firstMDValue(md, MetadataUserID)
	user, err := strconv.ParseInt(id, 10, 64)
	return err == nil && user > 0 && strconv.FormatInt(user, 10) == id
}

func (p *machineSecurity) outgoing(audience string) grpc.UnaryClientInterceptor {
	target := strings.TrimPrefix(audience, "service-")
	return func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		md, _ := metadata.FromOutgoingContext(ctx)
		if md == nil {
			md = metadata.MD{}
		}
		md.Delete(authorizationMD)
		if method != healthv1.Health_Check_FullMethodName {
			rule, ok := p.rule(target, method, p.service)
			if !ok || p.token == nil {
				reason := "policy_missing"
				if ok && p.token == nil {
					reason = "client_secret_missing"
				}
				logger.Component("grpc.machine_auth").Error(ctx, "出站内网 RPC 策略未授权",
					logger.Event("grpc.machine_auth.outbound_denied"),
					logger.String("direction", "outgoing"),
					logger.String(logger.FieldRPCMethod, method),
					logger.String("target", target),
					logger.String("rpc_caller", p.service),
					logger.String("reason", reason),
				)
				return outboundPolicyDeniedError{}
			}
			tid := tenant.FromTenant(ctx)
			if claims := jwt.FromClaims(ctx); claims != nil {
				if explicit, ok := tenant.ExplicitFromTenant(ctx); ok && claims.TenantID != explicit {
					logger.Component("grpc.machine_auth").Warn(ctx, "出站内网 RPC 租户不一致",
						logger.Event("grpc.machine_auth.tenant_mismatch"),
						logger.String("direction", "outgoing"),
						logger.String(logger.FieldRPCMethod, method),
						logger.String("target", target),
						logger.String("rpc_caller", p.service),
						logger.String("reason", "tenant_mismatch"),
					)
					return status.Error(codes.PermissionDenied, "用户和出站调用租户不一致")
				}
				tid = claims.TenantID
			}
			scope := jwt.RPCTenantScope(tid)
			if scope == "" {
				logger.Component("grpc.machine_auth").Warn(ctx, "出站内网 RPC 租户无效",
					logger.Event("grpc.machine_auth.tenant_invalid"),
					logger.String("direction", "outgoing"),
					logger.String(logger.FieldRPCMethod, method),
					logger.String("target", target),
					logger.String("rpc_caller", p.service),
					logger.String("reason", "tenant_invalid"),
				)
				return status.Error(codes.PermissionDenied, "出站内网 RPC 租户无效")
			}
			token, err := p.token.Token(ctx, jwt.MachineTokenRequest{
				Audience: audience,
				Scopes:   []string{jwt.RPCMachineScope, rule.Scope, scope},
			})
			if err != nil {
				if ctx.Err() != nil {
					return status.FromContextError(ctx.Err()).Err()
				}
				var failure *jwt.MachineTokenError
				if errors.As(err, &failure) {
					logger.Component("grpc.machine_auth").Error(ctx, "出站 RPC 机器令牌获取失败",
						logger.Event("grpc.machine_auth.token_failed"),
						logger.String(logger.FieldRPCMethod, method),
						logger.String("audience", audience),
						logger.String("scope", rule.Scope),
						logger.String(logger.FieldTenantID, tid),
						logger.String("reason", failure.Reason),
						logger.Int(logger.FieldHTTPStatus, failure.HTTPStatus),
					)
				}
				return status.Error(codes.Unavailable, "机器令牌服务不可用")
			}
			md.Set(authorizationMD, "Bearer "+token)
		}
		return invoke(metadata.NewOutgoingContext(ctx, md), method, req, reply, conn, opts...)
	}
}

type metadataFreeStream struct {
	grpc.ServerStream
}

func (s metadataFreeStream) Context() context.Context {
	return metadata.NewIncomingContext(s.ServerStream.Context(), nil)
}

func protectedStream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	if info.FullMethod != healthv1.Health_Watch_FullMethodName {
		return status.Error(codes.PermissionDenied, "未声明流式 RPC 授权")
	}
	return handler(srv, metadataFreeStream{stream})
}
