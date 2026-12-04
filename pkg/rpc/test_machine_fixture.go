// Package rpc 提供面向单测与进程内集成测试的内存 RSA JWK 机器鉴权夹具。
package rpc

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/discovery"
	"github.com/go-blade/pkg/jwt"
	gojwt "github.com/golang-jwt/jwt/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// TestMachineRule 描述测试夹具中的一条内网机器鉴权规则，语义与 deploy/rpc/policies.json 对齐。
type TestMachineRule struct {
	Target   string   `json:"target"`
	Methods  []string `json:"methods"`
	Scope    string   `json:"scope"`
	Callers  []string `json:"callers"`
	Identity string   `json:"identity"`
}

// TestMachineRulesFromContract 将契约编译产物转换为测试机器鉴权规则切片。
func TestMachineRulesFromContract(rules []contract.PolicyRule) []TestMachineRule {
	out := make([]TestMachineRule, 0, len(rules))
	for _, r := range rules {
		out = append(out, TestMachineRule{
			Target:   r.Target,
			Methods:  slices.Clone(r.Methods),
			Scope:    r.Scope,
			Callers:  slices.Clone(r.Callers),
			Identity: r.Identity,
		})
	}
	return out
}

// TestMachineIssuer 是免外部 Hydra 容器的进程内内存 RSA JWK 机器令牌签发与验签夹具。
// 通过本地回环 HTTP 端点提供 /.well-known/jwks.json 与 /oauth2/token，支持 dev 分级策略与自动状态还原。
type TestMachineIssuer struct {
	key     *rsa.PrivateKey
	kid     string
	server  *httptest.Server
	mu      sync.RWMutex
	clients map[string]string
	secrets map[string]string
}

// NewTestMachineIssuer 创建并启动进程内内存 RSA JWK 机器令牌签发夹具，测试结束时自动关闭。
func NewTestMachineIssuer(tb testing.TB, services ...string) *TestMachineIssuer {
	tb.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		tb.Fatalf("生成测试 RSA 密钥失败: %v", err)
	}
	f := &TestMachineIssuer{
		key:     key,
		kid:     "test-machine-k1",
		clients: make(map[string]string),
		secrets: make(map[string]string),
	}
	for _, svc := range services {
		svc = strings.TrimSpace(svc)
		if svc != "" {
			f.RegisterService(svc, "blade-rpc-"+svc, "test-secret-"+svc)
		}
	}
	f.server = httptest.NewServer(http.HandlerFunc(f.handleHTTP))
	tb.Cleanup(f.server.Close)
	return f
}

// InstallTestMachineSecurity 创建内存 RSA JWK 签发夹具并为指定服务安装进程级机器鉴权状态。
// 测试结束时自动通过 tb.Cleanup 还原进程原有的传输与机器鉴权配置。
func InstallTestMachineSecurity(tb testing.TB, service string, servesRPC bool, rules []TestMachineRule, extraServices ...string) *TestMachineIssuer {
	tb.Helper()
	svcSet := map[string]struct{}{}
	var list []string
	addSvc := func(name string) {
		name = strings.TrimSpace(name)
		if name == "" {
			return
		}
		if _, ok := svcSet[name]; ok {
			return
		}
		svcSet[name] = struct{}{}
		list = append(list, name)
	}
	addSvc(service)
	for _, r := range rules {
		for _, c := range r.Callers {
			addSvc(c)
		}
	}
	for _, s := range extraServices {
		addSvc(s)
	}
	issuer := NewTestMachineIssuer(tb, list...)
	issuer.InstallProcessSecurity(tb, service, servesRPC, rules)
	return issuer
}

// RegisterService 在夹具中注册一个逻辑服务对应的 OAuth2 客户端 ID 与密钥。
func (f *TestMachineIssuer) RegisterService(service, clientID, secret string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.clients[service] = clientID
	f.secrets[clientID] = secret
}

// IssuerURL 返回以 / 结尾的本地签发方 URL。
func (f *TestMachineIssuer) IssuerURL() string {
	return f.server.URL + "/"
}

// ClientID 返回指定逻辑服务在夹具中的 OAuth2 客户端 ID。
func (f *TestMachineIssuer) ClientID(service string) string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.clients[service]
}

// ClientSecret 返回指定逻辑服务在夹具中的 OAuth2 客户端密钥。
func (f *TestMachineIssuer) ClientSecret(service string) string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	id := f.clients[service]
	return f.secrets[id]
}

// ClientsMap 返回逻辑服务名到客户端 ID 的映射副本。
func (f *TestMachineIssuer) ClientsMap() map[string]string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	out := make(map[string]string, len(f.clients))
	for k, v := range f.clients {
		out[k] = v
	}
	return out
}

// SignToken 为已注册逻辑服务签发有效的 RS256 机器访问令牌。
func (f *TestMachineIssuer) SignToken(tb testing.TB, service, audience string, scopes ...string) string {
	tb.Helper()
	clientID := f.ClientID(service)
	if clientID == "" {
		tb.Fatalf("测试夹具中未注册逻辑服务 %q", service)
	}
	now := time.Now()
	return f.SignClientToken(tb, clientID, clientID, audience, scopes, now.Add(-10*time.Second), now.Add(2*time.Minute))
}

// SignClientToken 按指定声明签发 RS256 机器访问令牌，便于构造过期、错误受众、错误主体等负向用例。
func (f *TestMachineIssuer) SignClientToken(tb testing.TB, clientID, subject, audience string, scopes []string, issuedAt, expiresAt time.Time) string {
	tb.Helper()
	raw, err := f.signRaw(clientID, subject, audience, scopes, issuedAt, expiresAt)
	if err != nil {
		tb.Fatalf("签发测试机器令牌失败: %v", err)
	}
	return raw
}

// InstallProcessSecurity 按 dev 免证书模式将机器鉴权状态安装至当前进程，并在 tb.Cleanup 中自动还原。
func (f *TestMachineIssuer) InstallProcessSecurity(tb testing.TB, service string, servesRPC bool, rules []TestMachineRule) {
	tb.Helper()
	shared, cred := f.marshalNacosPayload(tb, service, rules)
	ConfigureTestNacosSecurity(tb, config.ProfileDev, service, servesRPC, shared, cred)
}

// ConfigureTestNacosSecurity 按指定环境等级在内存中装配 Nacos RPC 安全配置，并在 tb.Cleanup 中自动还原进程级状态。
func ConfigureTestNacosSecurity(tb testing.TB, profile, service string, servesRPC bool, shared, credential []byte) {
	tb.Helper()
	prevTransport := processTransport.Load()
	prevMachine := processMachine.Load()
	tb.Cleanup(func() {
		processTransport.Store(prevTransport)
		processMachine.Store(prevMachine)
	})
	if err := ConfigureNacosSecurity(profile, service, servesRPC, shared, credential); err != nil {
		tb.Fatalf("装配测试 Nacos RPC 安全配置失败: %v", err)
	}
}

// ServerInterceptor 创建独立于进程级全局变量的入站机器鉴权拦截器，适用于同进程多微服务集成测试。
func (f *TestMachineIssuer) ServerInterceptor(tb testing.TB, service string, rules []TestMachineRule) grpc.UnaryServerInterceptor {
	tb.Helper()
	sec := f.buildScopedSecurity(tb, service, rules, false)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		authCtx, err := sec.authorize(ctx, info.FullMethod)
		if err != nil {
			return nil, err
		}
		return handler(authCtx, req)
	}
}

// ClientInterceptor 创建独立于进程级全局变量的出站机器令牌拦截器，适用于同进程多微服务集成测试。
func (f *TestMachineIssuer) ClientInterceptor(tb testing.TB, callerService, targetService string, rules []TestMachineRule) grpc.UnaryClientInterceptor {
	tb.Helper()
	sec := f.buildScopedSecurity(tb, callerService, rules, true)
	return sec.outgoing(discovery.ServiceName(targetService))
}

// WithMachineBearerToken 向 gRPC 出站上下文注入机器访问令牌 Bearer 头。
func WithMachineBearerToken(ctx context.Context, token string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, authorizationMD, "Bearer "+token)
}

func (f *TestMachineIssuer) buildScopedSecurity(tb testing.TB, service string, rules []TestMachineRule, needSecret bool) *machineSecurity {
	tb.Helper()
	internalRules := toInternalRules(rules)
	secret := ""
	if needSecret {
		secret = f.ClientSecret(service)
		if secret == "" {
			f.RegisterService(service, "blade-rpc-"+service, "test-secret-"+service)
			secret = f.ClientSecret(service)
		}
	} else {
		for _, r := range internalRules {
			if slices.Contains(r.Callers, service) {
				secret = f.ClientSecret(service)
				if secret == "" {
					f.RegisterService(service, "blade-rpc-"+service, "test-secret-"+service)
					secret = f.ClientSecret(service)
				}
				break
			}
		}
	}
	sec, err := newMachineSecurity(config.ProfileDev, nil, service, f.IssuerURL(), internalRules, f.ClientsMap(), secret)
	if err != nil {
		tb.Fatalf("构造测试机器鉴权实例失败: %v", err)
	}
	return sec
}

func (f *TestMachineIssuer) marshalNacosPayload(tb testing.TB, service string, rules []TestMachineRule) (shared, cred []byte) {
	tb.Helper()
	var err error
	shared, err = json.Marshal(map[string]any{
		"Issuer":   f.IssuerURL(),
		"Policies": toInternalRules(rules),
		"Clients":  f.ClientsMap(),
	})
	if err != nil {
		tb.Fatalf("序列化测试共享 RPC 配置失败: %v", err)
	}
	credMap := map[string]string{}
	for _, r := range rules {
		if slices.Contains(r.Callers, service) {
			if sec := f.ClientSecret(service); sec != "" {
				credMap["ClientSecret"] = sec
			}
			break
		}
	}
	cred, err = json.Marshal(credMap)
	if err != nil {
		tb.Fatalf("序列化测试服务凭据失败: %v", err)
	}
	return shared, cred
}

func toInternalRules(rules []TestMachineRule) []machineRule {
	out := make([]machineRule, len(rules))
	for i, r := range rules {
		out[i] = machineRule{
			Target:   r.Target,
			Methods:  slices.Clone(r.Methods),
			Scope:    r.Scope,
			Callers:  slices.Clone(r.Callers),
			Identity: r.Identity,
		}
	}
	return out
}

func (f *TestMachineIssuer) handleHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/.well-known/jwks.json":
		_ = json.NewEncoder(w).Encode(jwt.JSONWebKeySet{
			Keys: []jwt.JSONWebKey{{
				Kid: f.kid,
				Kty: "RSA",
				Use: "sig",
				Alg: "RS256",
				N:   base64.RawURLEncoding.EncodeToString(f.key.N.Bytes()),
				E:   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(f.key.E)).Bytes()),
			}},
		})
	case "/oauth2/token":
		id, secret, ok := r.BasicAuth()
		if !ok || r.ParseForm() != nil || r.Form.Get("grant_type") != "client_credentials" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		f.mu.RLock()
		wantSecret, exists := f.secrets[id]
		f.mu.RUnlock()
		if !exists || wantSecret != secret {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		now := time.Now()
		tok, err := f.signRaw(id, id, r.Form.Get("audience"), strings.Fields(r.Form.Get("scope")), now.Add(-5*time.Second), now.Add(2*time.Minute))
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{
			"access_token": tok,
			"token_type":   "Bearer",
		})
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *TestMachineIssuer) signRaw(clientID, subject, audience string, scopes []string, issuedAt, expiresAt time.Time) (string, error) {
	token := gojwt.NewWithClaims(gojwt.SigningMethodRS256, jwt.MachineClaims{
		ClientID: clientID,
		Scopes:   scopes,
		RegisteredClaims: gojwt.RegisteredClaims{
			Issuer:    f.IssuerURL(),
			Subject:   subject,
			Audience:  gojwt.ClaimStrings{audience},
			IssuedAt:  gojwt.NewNumericDate(issuedAt),
			ExpiresAt: gojwt.NewNumericDate(expiresAt),
		},
	})
	token.Header["kid"] = f.kid
	return token.SignedString(f.key)
}
