// Package rpc 验证机器 JWT、令牌缓存和方法委托边界。
package rpc

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-blade/pkg/jwt"
	gojwt "github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/logx"
	oteltrace "go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const machineTestAudience = "service-vpn"
const machineTestAction = "blade.rpc.vpn.fulfillment"
const machineTestMethod = "/fulfillment.v1.FulfillmentService/SubmitFulfillment"
const machineTestIdentity = "client-commerce"

// TestMachineAuthentication 验证调用方、受众、动作、租户、令牌类型和委托身份。
func TestMachineAuthentication(t *testing.T) {
	issuer := newMachineIssuer(t)
	auth := machineSecurity{
		service: "vpn", keys: issuer.validator,
		callers: map[string]string{machineTestIdentity: "commerce", "unprivileged-id": "gateway"},
		policies: []machineRule{
			{Target: "vpn", Methods: []string{"/fulfillment.v1.FulfillmentService/*"}, Scope: machineTestAction, Callers: []string{"gateway"}, Identity: "either"},
			{Target: "vpn", Methods: []string{machineTestMethod}, Scope: machineTestAction, Callers: []string{"commerce"}, Identity: "machine"},
		},
	}
	goodScopes := []string{jwt.RPCMachineScope, machineTestAction, jwt.RPCTenantScope("shop")}
	good := issuer.sign(machineTestIdentity, machineTestIdentity, machineTestAudience, goodScopes, time.Now().Add(time.Minute))
	cases := []struct {
		name, token, tenant string
		want                codes.Code
		md                  []string
	}{
		{"valid", good, "shop", codes.OK, nil},
		{"wrong tenant", good, "other", codes.PermissionDenied, nil},
		{"no tenant", good, "", codes.PermissionDenied, nil},
		{"duplicate tenant", good, "shop", codes.PermissionDenied, []string{MetadataTenantID, "other"}},
		{"forged user", good, "shop", codes.PermissionDenied, []string{MetadataUserID, "44"}},
		{"wrong audience", issuer.sign(machineTestIdentity, machineTestIdentity, "service-system", goodScopes, time.Now().Add(time.Minute)), "shop", codes.Unauthenticated, nil},
		{"wrong action", issuer.sign(machineTestIdentity, machineTestIdentity, machineTestAudience, []string{jwt.RPCMachineScope, jwt.RPCTenantScope("shop")}, time.Now().Add(time.Minute)), "shop", codes.PermissionDenied, nil},
		{"user token", issuer.sign(machineTestIdentity, "shop:44", machineTestAudience, goodScopes, time.Now().Add(time.Minute)), "shop", codes.Unauthenticated, nil},
		{"wrong token type", issuer.sign(machineTestIdentity, machineTestIdentity, machineTestAudience, goodScopes[1:], time.Now().Add(time.Minute)), "shop", codes.Unauthenticated, nil},
		{"service without permission", issuer.sign("unprivileged-id", "unprivileged-id", machineTestAudience, goodScopes, time.Now().Add(time.Minute)), "shop", codes.PermissionDenied, nil},
		{"expired", issuer.sign(machineTestIdentity, machineTestIdentity, machineTestAudience, goodScopes, time.Now().Add(-time.Second)), "shop", codes.Unauthenticated, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			md := metadata.Pairs(authorizationMD, "Bearer "+tc.token, MetadataTenantID, tc.tenant)
			for i := 0; i < len(tc.md); i += 2 {
				md.Append(tc.md[i], tc.md[i+1])
			}
			ctx, err := auth.authorize(metadata.NewIncomingContext(t.Context(), md), machineTestMethod)
			require.Equal(t, tc.want, status.Code(err))
			if tc.want == codes.OK {
				require.Equal(t, "commerce", MachineCaller(ctx))
				forwarded, _ := metadata.FromIncomingContext(ctx)
				require.Empty(t, forwarded.Get(authorizationMD))
			}
		})
	}
	_, err := auth.authorize(t.Context(), machineTestMethod)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	auth.policies[1].Identity = "user"
	md := metadata.Pairs(authorizationMD, "Bearer "+good, MetadataTenantID, "shop")
	_, err = auth.authorize(metadata.NewIncomingContext(t.Context(), md), machineTestMethod)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	md.Set(MetadataUserID, "4")
	_, err = auth.authorize(metadata.NewIncomingContext(t.Context(), md), machineTestMethod)
	require.NoError(t, err)
	delete(auth.callers, machineTestIdentity)
	_, err = auth.authorize(metadata.NewIncomingContext(t.Context(), md), machineTestMethod)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

// TestMachineTokenCache 验证并发合并、按权限隔离、续取和 JWKS 轮换。
func TestMachineTokenCache(t *testing.T) {
	issuer := newMachineIssuer(t)
	const secretValue = "isolated-test-credential"
	source, err := jwt.NewMachineTokenSource(
		jwt.MachineTokenSourceConfig{
			TokenEndpoint: issuer.server.URL + "/oauth2/token",
			Issuer:        issuer.server.URL + "/",
			JWKSURL:       issuer.server.URL + "/jwks",
			ClientID:      machineTestIdentity,
			ClientSecret:  secretValue,
		},
		jwt.WithMachineHTTPClient(issuer.server.Client()),
		jwt.WithMachineValidator(issuer.validator),
	)
	require.NoError(t, err)
	req := jwt.MachineTokenRequest{
		Audience: machineTestAudience,
		Scopes:   []string{jwt.RPCMachineScope, machineTestAction, jwt.RPCTenantScope("shop")},
	}
	var work sync.WaitGroup
	for range 24 {
		work.Go(func() {
			if _, err := source.Token(t.Context(), req); err != nil {
				t.Error(err)
			}
		})
	}
	work.Wait()
	require.EqualValues(t, 1, issuer.requests.Load())
	original, err := source.Token(t.Context(), req)
	require.NoError(t, err)
	other := jwt.MachineTokenRequest{
		Audience: machineTestAudience,
		Scopes:   []string{jwt.RPCMachineScope, machineTestAction, jwt.RPCTenantScope("other")},
	}
	_, err = source.Token(t.Context(), other)
	require.NoError(t, err)
	require.EqualValues(t, 2, issuer.requests.Load())
	// 关闭测试夹具冷却窗口，验证同一秒内发生 JWKS 轮换时可立即拉取新公钥。
	issuer.validator.SetRefreshCooldown(0)
	issuer.generation.Store(1)
	freshSource, err := jwt.NewMachineTokenSource(
		jwt.MachineTokenSourceConfig{
			TokenEndpoint: issuer.server.URL + "/oauth2/token",
			Issuer:        issuer.server.URL + "/",
			JWKSURL:       issuer.server.URL + "/jwks",
			ClientID:      machineTestIdentity,
			ClientSecret:  secretValue,
		},
		jwt.WithMachineHTTPClient(issuer.server.Client()),
		jwt.WithMachineValidator(issuer.validator),
	)
	require.NoError(t, err)
	rotated, err := freshSource.Token(t.Context(), req)
	require.NoError(t, err)
	require.EqualValues(t, 3, issuer.requests.Load())
	require.True(t, original != rotated, "轮换后必须取得新令牌")
	_, err = issuer.validator.Validate(t.Context(), original, machineTestAudience)
	require.Error(t, err)
	issuer.offline.Store(true)
	_, err = freshSource.Token(t.Context(), other)
	require.Error(t, err)
	require.NotContains(t, err.Error(), secretValue)
}

// TestMachineTokenFailureDiagnostics 验证签发链路失败时的服务端诊断和对外错误边界。
func TestMachineTokenFailureDiagnostics(t *testing.T) {
	issuer := newMachineIssuer(t)
	const privateDetail = "do-not-log-test-credential-or-response"
	var output bytes.Buffer
	previous := logx.Reset()
	logx.SetWriter(logx.NewWriter(&output))
	t.Cleanup(func() { logx.SetWriter(previous) })
	traceID := oteltrace.TraceID{1}
	ctx := oteltrace.ContextWithSpanContext(t.Context(), oteltrace.NewSpanContext(oteltrace.SpanContextConfig{
		TraceID: traceID, SpanID: oteltrace.SpanID{1},
	}))

	for _, tc := range []struct {
		name   string
		reason string
	}{
		{"transport", "token_transport"},
		{"timeout", "token_transport_timeout"},
		{"certificate", "token_transport_tls_certificate"},
		{"rejected", "token_endpoint_status"},
		{"malformed", "token_response_invalid"},
		{"jwks", "token_jwks_unavailable"},
		{"future", "token_not_active"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			output.Reset()
			transport := issuer.server.Client().Transport
			client := &http.Client{Transport: machineTestTransport(func(r *http.Request) (*http.Response, error) {
				switch {
				case tc.name == "transport" || (tc.name == "jwks" && r.URL.Path == "/jwks"):
					return nil, errors.New(privateDetail)
				case tc.name == "timeout":
					return nil, context.DeadlineExceeded
				case tc.name == "certificate":
					return nil, &tls.CertificateVerificationError{Err: errors.New(privateDetail)}
				case tc.name == "rejected":
					return &http.Response{StatusCode: http.StatusUnauthorized, Body: io.NopCloser(strings.NewReader(privateDetail))}, nil
				case tc.name == "malformed":
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(privateDetail))}, nil
				case tc.name == "future" && r.URL.Path == "/oauth2/token":
					now := time.Now()
					scopes := []string{jwt.RPCMachineScope, machineTestAction, jwt.RPCTenantScope("000000")}
					token := issuer.signAt(machineTestIdentity, machineTestIdentity, machineTestAudience, scopes, now.Add(time.Minute), now.Add(2*time.Minute))
					body := strings.NewReader(`{"access_token":"` + token + `","token_type":"Bearer"}`)
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(body)}, nil
				}
				return transport.RoundTrip(r)
			})}
			const testSecret = "isolated-test-credential"
			tokSrc, srcErr := jwt.NewMachineTokenSource(
				jwt.MachineTokenSourceConfig{
					TokenEndpoint: issuer.server.URL + "/oauth2/token",
					Issuer:        issuer.server.URL + "/",
					JWKSURL:       issuer.server.URL + "/jwks",
					ClientID:      machineTestIdentity,
					ClientSecret:  testSecret,
				},
				jwt.WithMachineHTTPClient(client),
				jwt.WithMachineValidator(jwt.NewMachineValidator(issuer.server.URL+"/jwks", issuer.server.URL+"/", client)),
			)
			require.NoError(t, srcErr)
			auth := machineSecurity{
				service: "commerce",
				policies: []machineRule{{
					Target: "vpn", Methods: []string{machineTestMethod}, Scope: machineTestAction,
					Callers: []string{"commerce"}, Identity: "machine",
				}},
				token: tokSrc,
			}
			err := auth.outgoing(machineTestAudience)(ctx, machineTestMethod, nil, nil, nil,
				func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
					t.Error("机器令牌获取失败时不应发送业务 RPC")
					return nil
				})
			require.Equal(t, codes.Unavailable, status.Code(err))
			require.Equal(t, "机器令牌服务不可用", status.Convert(err).Message())
			logged := output.String()
			require.Contains(t, logged, tc.reason)
			require.Contains(t, logged, machineTestMethod)
			require.Contains(t, logged, traceID.String())
			if tc.name == "rejected" {
				require.Contains(t, logged, `"http_status":401`)
			}
			require.NotContains(t, logged, privateDetail)
			require.NotContains(t, logged, testSecret)
		})
	}
}

// TestMachinePolicyRejectionDiagnostics 验证出站策略缺失返回不触发重试/熔断的配置故障码，且入站/出站均输出脱敏诊断日志。
func TestMachinePolicyRejectionDiagnostics(t *testing.T) {
	issuer := newMachineIssuer(t)
	var output bytes.Buffer
	previous := logx.Reset()
	logx.SetWriter(logx.NewWriter(&output))
	t.Cleanup(func() { logx.SetWriter(previous) })

	const secretValue = "do-not-log-rpc-client-secret"
	tokSrc, err := jwt.NewMachineTokenSource(
		jwt.MachineTokenSourceConfig{
			TokenEndpoint: issuer.server.URL + "/oauth2/token",
			Issuer:        issuer.server.URL + "/",
			JWKSURL:       issuer.server.URL + "/jwks",
			ClientID:      machineTestIdentity,
			ClientSecret:  secretValue,
		},
		jwt.WithMachineHTTPClient(issuer.server.Client()),
		jwt.WithMachineValidator(issuer.validator),
	)
	require.NoError(t, err)
	auth := machineSecurity{
		service: "gateway",
		keys:    issuer.validator,
		callers: map[string]string{machineTestIdentity: "gateway"},
		policies: []machineRule{
			{Target: "commerce", Methods: []string{"/commerce.v1.CommercePaymentService/NotifyPayment"}, Scope: "blade.rpc.commerce.access", Callers: []string{"gateway"}, Identity: "machine"},
			{Target: "commerce", Methods: []string{"/commerce.v1.CommercePaymentService/*"}, Scope: "blade.rpc.commerce.access", Callers: []string{"gateway"}, Identity: "user"},
		},
		token: tokSrc,
	}

	// 1. 出站缺失策略：返回 codes.Unimplemented，不触发熔断或重试，并输出结构化诊断日志。
	err = auth.outgoing("service-commerce")(t.Context(), "/commerce.v1.UnknownService/Op", nil, nil, nil,
		func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			t.Error("未授权的出站 RPC 不应发起网络调用")
			return nil
		})
	require.Equal(t, codes.Unimplemented, status.Code(err))
	require.True(t, IsOutboundPolicyError(err))
	var policyDenied interface{ OutboundPolicyDenied() bool }
	require.ErrorAs(t, err, &policyDenied)
	require.True(t, policyDenied.OutboundPolicyDenied())
	require.False(t, IsSystemFailure(err))
	logged := output.String()
	require.Contains(t, logged, `"direction":"outgoing"`)
	require.Contains(t, logged, `"rpc_caller":"gateway"`)
	require.Contains(t, logged, `"reason":"policy_missing"`)
	require.Contains(t, logged, `/commerce.v1.UnknownService/Op`)
	require.NotContains(t, logged, secretValue)

	// 2. 出站缺少客户端密钥：同样归类为出站策略故障并记录 client_secret_missing。
	output.Reset()
	noSecret := auth
	noSecret.token = nil
	err = noSecret.outgoing("service-commerce")(t.Context(), "/commerce.v1.CommercePaymentService/SaveCustomRechargePolicy", nil, nil, nil,
		func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			t.Error("缺少机器密钥时不应发起网络调用")
			return nil
		})
	require.True(t, IsOutboundPolicyError(err))
	require.Contains(t, output.String(), `"reason":"client_secret_missing"`)

	// 3. 入站策略匹配：NotifyPayment 精确命中 machine（拒绝携带用户身份），其余支付方法通配命中 user。
	serverAuth := auth
	serverAuth.service = "commerce"
	goodScopes := []string{jwt.RPCMachineScope, "blade.rpc.commerce.access", jwt.RPCTenantScope("000000")}
	token := issuer.sign(machineTestIdentity, machineTestIdentity, "service-commerce", goodScopes, time.Now().Add(time.Minute))

	output.Reset()
	notifyWithUser := metadata.Pairs(authorizationMD, "Bearer "+token, MetadataTenantID, "000000", MetadataUserID, "7")
	_, err = serverAuth.authorize(metadata.NewIncomingContext(t.Context(), notifyWithUser), "/commerce.v1.CommercePaymentService/NotifyPayment")
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	require.Contains(t, output.String(), `"direction":"incoming"`)
	require.Contains(t, output.String(), `"rpc_caller":"gateway"`)
	require.Contains(t, output.String(), `"reason":"machine_forbids_user"`)
	require.NotContains(t, output.String(), token)

	notifyMachineOnly := metadata.Pairs(authorizationMD, "Bearer "+token, MetadataTenantID, "000000")
	_, err = serverAuth.authorize(metadata.NewIncomingContext(t.Context(), notifyMachineOnly), "/commerce.v1.CommercePaymentService/NotifyPayment")
	require.NoError(t, err)

	for _, userMethod := range []string{
		"/commerce.v1.CommercePaymentService/SaveCustomRechargePolicy",
		"/commerce.v1.CommercePaymentService/TestPaymentMerchant",
	} {
		userMD := metadata.Pairs(authorizationMD, "Bearer "+token, MetadataTenantID, "000000", MetadataUserID, "7")
		_, err = serverAuth.authorize(metadata.NewIncomingContext(t.Context(), userMD), userMethod)
		require.NoError(t, err, userMethod)

		noUserMD := metadata.Pairs(authorizationMD, "Bearer "+token, MetadataTenantID, "000000")
		_, err = serverAuth.authorize(metadata.NewIncomingContext(t.Context(), noUserMD), userMethod)
		require.Equal(t, codes.PermissionDenied, status.Code(err), userMethod)
	}
}

type machineTestTransport func(*http.Request) (*http.Response, error)

// RoundTrip 执行测试指定的 HTTP 传输行为。
func (f machineTestTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

type machineIssuer struct {
	t          *testing.T
	server     *httptest.Server
	validator  *jwt.MachineValidator
	keys       [2]*rsa.PrivateKey
	generation atomic.Int32
	requests   atomic.Int32
	offline    atomic.Bool
}

func newMachineIssuer(t *testing.T) *machineIssuer {
	t.Helper()
	f := &machineIssuer{t: t}
	for i := range f.keys {
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		require.NoError(t, err)
		f.keys[i] = key
	}
	f.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/jwks":
			index := f.generation.Load()
			key := f.keys[index].PublicKey
			_ = json.NewEncoder(w).Encode(jwt.JSONWebKeySet{Keys: []jwt.JSONWebKey{{
				Kid: string(rune('a' + index)), Kty: "RSA", Use: "sig", Alg: "RS256",
				N: base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
				E: base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
			}}})
		case "/oauth2/token":
			f.requests.Add(1)
			id, secret, hasBasic := r.BasicAuth()
			if f.offline.Load() || !hasBasic || id != machineTestIdentity || secret != "isolated-test-credential" || r.ParseForm() != nil || r.Form.Get("grant_type") != "client_credentials" {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			token := f.sign(id, id, r.Form.Get("audience"), strings.Fields(r.Form.Get("scope")), time.Now().Add(time.Minute))
			_ = json.NewEncoder(w).Encode(map[string]string{"access_token": token, "token_type": "Bearer"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(f.server.Close)
	f.validator = jwt.NewMachineValidator(f.server.URL+"/jwks", f.server.URL+"/", f.server.Client())
	return f
}

func (f *machineIssuer) sign(id, sub, audience string, scopes []string, expiry time.Time) string {
	return f.signAt(id, sub, audience, scopes, time.Now().Add(-time.Minute), expiry)
}

func (f *machineIssuer) signAt(id, sub, audience string, scopes []string, issued, expiry time.Time) string {
	index := f.generation.Load()
	token := gojwt.NewWithClaims(gojwt.SigningMethodRS256, jwt.MachineClaims{
		ClientID: id, Scopes: scopes,
		RegisteredClaims: gojwt.RegisteredClaims{
			Issuer: f.server.URL + "/", Subject: sub, Audience: gojwt.ClaimStrings{audience},
			IssuedAt: gojwt.NewNumericDate(issued), ExpiresAt: gojwt.NewNumericDate(expiry),
		},
	})
	token.Header["kid"] = string(rune('a' + index))
	raw, err := token.SignedString(f.keys[index])
	if err != nil {
		f.t.Error(err)
	}
	return raw
}
