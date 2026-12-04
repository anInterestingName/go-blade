// Package rpc 对 TLS 连接上的机器身份、动作和用户委托执行统一校验。
package rpc

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-blade/pkg/discovery"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const authorizationMD = "authorization"

const outboundPolicyDeniedMessage = "出站内网 RPC 未获授权"

// IsOutboundPolicyError 判断错误是否由本地出站内网 RPC 策略缺失或机器凭据未配置触发。
func IsOutboundPolicyError(err error) bool {
	st, ok := status.FromError(err)
	return ok && st.Code() == codes.Unimplemented && st.Message() == outboundPolicyDeniedMessage
}

type machineRule struct {
	Target   string   `json:"target"`
	Methods  []string `json:"methods"`
	Scope    string   `json:"scope"`
	Callers  []string `json:"callers"`
	Identity string   `json:"identity"`
}

type machineSecurity struct {
	service  string
	keys     *jwt.MachineValidator
	token    *machineTokenSource
	policies []machineRule
	callers  map[string]string
}

type machineCallerKey struct{}

var processMachine atomic.Pointer[machineSecurity]
var serviceLabel = regexp.MustCompile(`^[a-z][a-z0-9-]{0,39}$`)
var callerID = regexp.MustCompile(`^[A-Za-z0-9._~-]{1,100}$`)
var actionScope = regexp.MustCompile(`^blade\.rpc\.[a-z0-9.-]+$`)

// ConfigureMachineAuthentication 装配部署指定的 OAuth2 签发方、调用方身份和方法权限。
func ConfigureMachineAuthentication(service string) error {
	issuer := os.Getenv("BLADE_RPC_ISSUER")
	if issuer == "" {
		for _, name := range []string{"BLADE_RPC_POLICY_FILE", "BLADE_RPC_CLIENTS_FILE", "BLADE_RPC_CLIENT_SECRET_FILE"} {
			if os.Getenv(name) != "" {
				return errors.New("内网 OAuth2 签发方未配置")
			}
		}
		return nil
	}
	transport := processTransport.Load()
	var policies []machineRule
	if err := loadMachineConfig(os.Getenv("BLADE_RPC_POLICY_FILE"), &policies); err != nil {
		return err
	}
	clients := make(map[string]string)
	if err := loadMachineConfig(os.Getenv("BLADE_RPC_CLIENTS_FILE"), &clients); err != nil {
		return err
	}
	var secret string
	if file := os.Getenv("BLADE_RPC_CLIENT_SECRET_FILE"); file != "" {
		raw, err := os.ReadFile(file)
		secret = strings.TrimSpace(string(raw))
		if err != nil || secret == "" {
			return errors.New("内网 OAuth2 客户端密钥不可用")
		}
	}
	security, err := newMachineSecurity(transport, service, issuer, policies, clients, secret)
	if err != nil {
		return err
	}
	processMachine.Store(security)
	return nil
}

func newMachineSecurity(transport *internalTransport, service, issuer string, policies []machineRule, clients map[string]string, secret string) (*machineSecurity, error) {
	u, err := url.Parse(issuer)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Path != "/" || transport == nil {
		return nil, errors.New("内网 OAuth2 需要 TLS 和以 / 结尾的 HTTPS 签发方")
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
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: transport.roots},
			MaxIdleConns:    16, IdleConnTimeout: 30 * time.Second,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	p.keys = jwt.NewMachineValidator(issuer+".well-known/jwks.json", issuer, httpClient)
	if secret != "" {
		if clients[service] == "" {
			return nil, errors.New("内网 OAuth2 客户端身份不可用")
		}
		p.token = &machineTokenSource{
			client: httpClient, validate: p.keys, endpoint: issuer + "oauth2/token",
			clientID: clients[service], secret: secret,
			cache: make(map[machineTokenKey]cachedMachineToken),
		}
	} else {
		for _, rule := range p.policies {
			if slices.Contains(rule.Callers, service) {
				return nil, errors.New("发起内网 RPC 的服务缺少 OAuth2 客户端密钥")
			}
		}
	}
	return p, nil
}

func loadMachineConfig(file string, dst any) error {
	raw, err := os.ReadFile(file)
	if err != nil || json.Unmarshal(raw, dst) != nil {
		return errors.New("内网 OAuth2 权限文件不可用")
	}
	return nil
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
		logx.WithContext(ctx).Errorw("入站内网 RPC 策略拒绝",
			logx.Field("direction", "incoming"),
			logx.Field("rpc_method", method),
			logx.Field("service", p.service),
			logx.Field("rpc_caller", caller),
			logx.Field("tenant_id", firstMDValue(md, MetadataTenantID)),
			logx.Field("reason", reason))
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
		logx.WithContext(ctx).Errorw("入站内网 RPC 委托身份拒绝",
			logx.Field("direction", "incoming"),
			logx.Field("rpc_method", method),
			logx.Field("service", p.service),
			logx.Field("rpc_caller", caller),
			logx.Field("tenant_id", tenants[0]),
			logx.Field("reason", reason))
		return ctx, status.Error(codes.PermissionDenied, "调用方无此用户委托权限或身份无效")
	}
	md.Delete(authorizationMD)
	md.Delete(serviceCredentialKey)
	md.Delete(MetadataServiceCaller)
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
		md.Delete(serviceCredentialKey)
		md.Delete(MetadataServiceCaller)
		if method != healthv1.Health_Check_FullMethodName {
			rule, ok := p.rule(target, method, p.service)
			if !ok || p.token == nil {
				reason := "policy_missing"
				if ok && p.token == nil {
					reason = "client_secret_missing"
				}
				logx.WithContext(ctx).Errorw("出站内网 RPC 策略未授权",
					logx.Field("direction", "outgoing"),
					logx.Field("rpc_method", method),
					logx.Field("target", target),
					logx.Field("rpc_caller", p.service),
					logx.Field("reason", reason))
				return status.Error(codes.Unimplemented, outboundPolicyDeniedMessage)
			}
			tid := tenant.FromTenant(ctx)
			if claims := jwt.FromClaims(ctx); claims != nil {
				if explicit, ok := tenant.ExplicitFromTenant(ctx); ok && claims.TenantID != explicit {
					logx.WithContext(ctx).Errorw("出站内网 RPC 租户不一致",
						logx.Field("direction", "outgoing"),
						logx.Field("rpc_method", method),
						logx.Field("target", target),
						logx.Field("rpc_caller", p.service),
						logx.Field("reason", "tenant_mismatch"))
					return status.Error(codes.PermissionDenied, "用户和出站调用租户不一致")
				}
				tid = claims.TenantID
			}
			scope := jwt.RPCTenantScope(tid)
			if scope == "" {
				logx.WithContext(ctx).Errorw("出站内网 RPC 租户无效",
					logx.Field("direction", "outgoing"),
					logx.Field("rpc_method", method),
					logx.Field("target", target),
					logx.Field("rpc_caller", p.service),
					logx.Field("reason", "tenant_invalid"))
				return status.Error(codes.PermissionDenied, "出站内网 RPC 租户无效")
			}
			token, err := p.token.token(ctx, machineTokenKey{audience: audience, scope: rule.Scope, tenant: scope})
			if err != nil {
				if ctx.Err() != nil {
					return status.FromContextError(ctx.Err()).Err()
				}
				var failure *machineTokenError
				if errors.As(err, &failure) {
					logx.WithContext(ctx).Errorw("出站 RPC 机器令牌获取失败",
						logx.Field("rpc_method", method), logx.Field("audience", audience),
						logx.Field("scope", rule.Scope), logx.Field("tenant_id", tid),
						logx.Field("reason", failure.reason), logx.Field("http_status", failure.httpStatus))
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
