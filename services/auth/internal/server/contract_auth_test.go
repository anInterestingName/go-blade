// Package server 验证 AuthService 契约驱动服务端鉴权拦截器的委托身份、双模调用、逐绑定覆写与 Fail-Closed 行为。
package server

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/contract"
	pkghealth "github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/jwt"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const authContractAuthSubprocessEnv = "GO_BLADE_AUTH_CONTRACT_AUTH_SUBPROCESS"

// TestAuthContractLoad_All29RPCsAndPerBindingOverrides 验证 auth.proto 全部 29 个 RPC 契约、6 路由扇入逐绑定覆写及 resource.proto GetFile 可选鉴权。
func TestAuthContractLoad_All29RPCsAndPerBindingOverrides(t *testing.T) {
	reg, err := contract.Load(authv1.File_api_proto_auth_v1_auth_proto, resourcev1.File_api_proto_resource_v1_resource_proto)
	require.NoError(t, err)

	svcSpec, ok := reg.Service(authv1.AuthService_ServiceDesc.ServiceName)
	require.True(t, ok)
	require.Equal(t, "auth", svcSpec.LogicalService)
	require.Equal(t, contract.BackendAuthGatewayDelegated, svcSpec.BackendAuthMode)
	require.Equal(t, contract.RpcIdentityEither, svcSpec.DefaultRPCIdentity)
	require.True(t, svcSpec.GatewayExposed)
	require.Len(t, svcSpec.Methods, 29)

	routeAuthByKey := make(map[string]contract.AuthSpec)
	for _, r := range reg.HTTPRoutes() {
		if r.Method != nil && r.Method.ServiceFullName == authv1.AuthService_ServiceDesc.ServiceName {
			routeAuthByKey[r.HTTPMethod+" "+r.NormalizedPath] = r.EffectiveAuth()
		}
	}

	// 6 路由扇入逐绑定权限与租户策略必须精确区分 PUBLIC+OPTIONAL 与 AUTHENTICATED+REQUIRED。
	for _, pubPath := range []string{
		"POST /blade-auth/email/code/send",
		"POST /blade-auth/email/enrollment/send",
		"POST /blade-auth/email/code/verify",
		"POST /blade-auth/email/enrollment/verify",
	} {
		authSpec, exists := routeAuthByKey[pubPath]
		require.True(t, exists, pubPath)
		require.Equal(t, contract.AccessPublic, authSpec.Access, pubPath)
		require.Equal(t, contract.TenantModeOptional, authSpec.TenantMode, pubPath)
	}
	for _, privPath := range []string{
		"POST /blade-auth/email/binding/send",
		"POST /blade-auth/email/binding/verify",
	} {
		authSpec, exists := routeAuthByKey[privPath]
		require.True(t, exists, privPath)
		require.Equal(t, contract.AccessAuthenticated, authSpec.Access, privPath)
		require.Equal(t, contract.TenantModeRequired, authSpec.TenantMode, privPath)
	}

	// 所有 AUTHENTICATED / PERMISSION 路由必须强制 REQUIRED 租户与 USER RPC 身份。
	for _, mFull := range []string{
		authv1.AuthService_GetEmailBinding_FullMethodName,
		authv1.AuthService_RemoveEmailBinding_FullMethodName,
		authv1.AuthService_RecoverEmail_FullMethodName,
		authv1.AuthService_ListClients_FullMethodName,
		authv1.AuthService_GetClient_FullMethodName,
		authv1.AuthService_MutateClient_FullMethodName,
		authv1.AuthService_UnlockAccounts_FullMethodName,
	} {
		m, exists := reg.Method(mFull)
		require.True(t, exists, mFull)
		require.Equal(t, contract.RpcIdentityUser, m.RPC.Identity, mFull)
		require.Equal(t, contract.TenantModeRequired, m.Auth.TenantMode, mFull)
	}

	// ValidateToken 与 UnlockAccounts 不应暴露 HTTP 路由。
	valMethod, ok := reg.Method(authv1.AuthService_ValidateToken_FullMethodName)
	require.True(t, ok)
	require.False(t, valMethod.HasHTTP)
	require.Equal(t, contract.RpcIdentityEither, valMethod.RPC.Identity)

	unlockMethod, ok := reg.Method(authv1.AuthService_UnlockAccounts_FullMethodName)
	require.True(t, ok)
	require.False(t, unlockMethod.HasHTTP)
	require.Equal(t, contract.RpcIdentityUser, unlockMethod.RPC.Identity)

	// ResourceService.GetFile 必须注册到 OptionalAuthPaths。
	optPaths := reg.OptionalAuthPaths()
	require.Contains(t, optPaths, "/blade-resource/attach/content")
}

// TestAuthContractAuthInterceptor 验证未知方法 Fail-Closed、健康检查放行、USER 缺失拦截、GATEWAY_DELEGATED 载荷注入与 EITHER 双模行为。
func TestAuthContractAuthInterceptor(t *testing.T) {
	ic, err := NewAuthContractAuthInterceptor()
	require.NoError(t, err)
	require.NotNil(t, ic)

	t.Run("health check bypasses contract auth", func(t *testing.T) {
		called := false
		_, err := ic(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"}, func(ctx context.Context, req any) (any, error) {
			called = true
			return "ok", nil
		})
		require.NoError(t, err)
		require.True(t, called)
	})

	t.Run("unknown methods fail closed with PermissionDenied", func(t *testing.T) {
		md := metadata.Pairs(pkgrpc.MetadataTenantID, "000000", pkgrpc.MetadataUserID, "1001")
		ctx := metadata.NewIncomingContext(t.Context(), md)
		for _, fullMethod := range []string{
			"/auth.v1.AuthService/DoesNotExist",
			"/system.v1.SystemService/GetUser",
			"malformed",
		} {
			called := false
			_, err := ic(ctx, nil, &grpc.UnaryServerInfo{FullMethod: fullMethod}, func(ctx context.Context, req any) (any, error) {
				called = true
				return nil, nil
			})
			require.False(t, called)
			require.Equal(t, codes.PermissionDenied, status.Code(err), fullMethod)
		}
	})

	t.Run("USER methods reject missing user identity or invalid tenant with Unauthenticated", func(t *testing.T) {
		userMethods := []string{
			authv1.AuthService_GetEmailBinding_FullMethodName,
			authv1.AuthService_RemoveEmailBinding_FullMethodName,
			authv1.AuthService_RecoverEmail_FullMethodName,
			authv1.AuthService_ListClients_FullMethodName,
			authv1.AuthService_GetClient_FullMethodName,
			authv1.AuthService_MutateClient_FullMethodName,
			authv1.AuthService_UnlockAccounts_FullMethodName,
		}
		for _, m := range userMethods {
			// 仅携带租户头而缺少 user_id -> Unauthenticated
			tenantOnlyCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(pkgrpc.MetadataTenantID, "000000"))
			_, err := ic(tenantOnlyCtx, nil, &grpc.UnaryServerInfo{FullMethod: m}, func(ctx context.Context, req any) (any, error) {
				return nil, nil
			})
			require.Equal(t, codes.Unauthenticated, status.Code(err), m)

			// 缺少租户头 -> Unauthenticated
			userOnlyCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(pkgrpc.MetadataUserID, "1001"))
			_, err = ic(userOnlyCtx, nil, &grpc.UnaryServerInfo{FullMethod: m}, func(ctx context.Context, req any) (any, error) {
				return nil, nil
			})
			require.Equal(t, codes.Unauthenticated, status.Code(err), m)
		}
	})

	t.Run("GATEWAY_DELEGATED propagates BladeClaims and TenantID on USER and EITHER methods", func(t *testing.T) {
		md := metadata.Pairs(
			pkgrpc.MetadataTenantID, "100001",
			pkgrpc.MetadataUserID, "2001",
			pkgrpc.MetadataDeptID, "3001",
			pkgrpc.MetadataRoleID, "10,11",
			pkgrpc.MetadataRoleName, "administrator",
			pkgrpc.MetadataAccount, "alice",
			pkgrpc.MetadataUserName, "Alice",
			pkgrpc.MetadataNickName, "Ali",
		)
		for _, m := range []string{
			authv1.AuthService_GetEmailBinding_FullMethodName,
			authv1.AuthService_ListClients_FullMethodName,
			authv1.AuthService_MutateClient_FullMethodName,
			authv1.AuthService_UnlockAccounts_FullMethodName,
			authv1.AuthService_SendEmailCode_FullMethodName,
			authv1.AuthService_VerifyEmailCode_FullMethodName,
		} {
			var gotTenant string
			var gotClaims *jwt.BladeClaims
			_, err := ic(metadata.NewIncomingContext(t.Context(), md), nil, &grpc.UnaryServerInfo{FullMethod: m}, func(ctx context.Context, req any) (any, error) {
				gotTenant = tenant.FromTenant(ctx)
				gotClaims = jwt.FromClaims(ctx)
				return "ok", nil
			})
			require.NoError(t, err, m)
			require.Equal(t, "100001", gotTenant, m)
			require.NotNil(t, gotClaims, m)
			require.Equal(t, "100001", gotClaims.TenantID)
			require.Equal(t, int64(2001), gotClaims.UserID)
			require.Equal(t, int64(3001), gotClaims.DeptID)
			require.Equal(t, "10,11", gotClaims.RoleID)
			require.Equal(t, "administrator", gotClaims.RoleName)
			require.Equal(t, "alice", gotClaims.Account)
			require.Equal(t, "Alice", gotClaims.UserName)
			require.Equal(t, "Ali", gotClaims.NickName)
		}
	})

	t.Run("EITHER anonymous call without machine caller fails closed with PermissionDenied", func(t *testing.T) {
		anonMD := metadata.Pairs(pkgrpc.MetadataTenantID, "000000")
		for _, m := range []string{
			authv1.AuthService_Login_FullMethodName,
			authv1.AuthService_GetCaptcha_FullMethodName,
			authv1.AuthService_SendEmailCode_FullMethodName,
			authv1.AuthService_ValidateToken_FullMethodName,
		} {
			_, err := ic(metadata.NewIncomingContext(t.Context(), anonMD), nil, &grpc.UnaryServerInfo{FullMethod: m}, func(ctx context.Context, req any) (any, error) {
				return nil, nil
			})
			require.Equal(t, codes.PermissionDenied, status.Code(err), m)
		}
	})
}

// TestAuthContractAuth_MachineCallerEnforced 在隔离进程中启用真实 TLS、JWKS 与编译后的 RPC 策略，验证 EITHER 匿名/用户双模与 USER/非网关调用方拦截。
func TestAuthContractAuth_MachineCallerEnforced(t *testing.T) {
	if os.Getenv(authContractAuthSubprocessEnv) == "1" {
		runAuthContractAuthSubprocess(t)
		return
	}

	tmpDir := t.TempDir()
	caCertPEM, _, srvCertPEM, srvKeyPEM, _ := generateAuthTestTLSBundle(t, "service-auth")
	caFile := filepath.Join(tmpDir, "ca.pem")
	certFile := filepath.Join(tmpDir, "auth.crt")
	keyFile := filepath.Join(tmpDir, "auth.key")
	require.NoError(t, os.WriteFile(certFile, srvCertPEM, 0o600))
	require.NoError(t, os.WriteFile(keyFile, srvKeyPEM, 0o600))

	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	jwksCaPEM, _, jwksSrvCertPEM, jwksSrvKeyPEM, _ := generateAuthTestTLSBundle(t, "127.0.0.1")
	combinedCA := append(append([]byte{}, caCertPEM...), jwksCaPEM...)
	require.NoError(t, os.WriteFile(caFile, combinedCA, 0o600))
	jwksPair, err := tls.X509KeyPair(jwksSrvCertPEM, jwksSrvKeyPEM)
	require.NoError(t, err)

	jwksSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/.well-known/jwks.json" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(jwt.JSONWebKeySet{
			Keys: []jwt.JSONWebKey{{
				Kid: "test-k1",
				Kty: "RSA",
				Use: "sig",
				Alg: "RS256",
				N:   base64.RawURLEncoding.EncodeToString(rsaKey.N.Bytes()),
				E:   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(rsaKey.E)).Bytes()),
			}},
		})
	}))
	jwksSrv.TLS = &tls.Config{Certificates: []tls.Certificate{jwksPair}}
	jwksSrv.StartTLS()
	defer jwksSrv.Close()

	reg, err := contract.Load(authv1.File_api_proto_auth_v1_auth_proto)
	require.NoError(t, err)
	rules, err := reg.CompileRPCPolicies(nil)
	require.NoError(t, err)
	policyBytes, err := json.Marshal(rules)
	require.NoError(t, err)
	policyFile := filepath.Join(tmpDir, "policies.json")
	require.NoError(t, os.WriteFile(policyFile, policyBytes, 0o600))

	clientsFile := filepath.Join(tmpDir, "clients.json")
	require.NoError(t, os.WriteFile(clientsFile, []byte(`{"gateway":"client-gateway","commerce":"client-commerce"}`), 0o600))

	keyBytes := x509.MarshalPKCS1PrivateKey(rsaKey)
	keyPEMFile := filepath.Join(tmpDir, "jwks-signing.key")
	require.NoError(t, os.WriteFile(keyPEMFile, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: keyBytes}), 0o600))

	cmd := exec.Command(os.Args[0], "-test.run=^TestAuthContractAuth_MachineCallerEnforced$", "-test.v")
	cmd.Env = append(os.Environ(),
		authContractAuthSubprocessEnv+"=1",
		"BLADE_RPC_CA_FILE="+caFile,
		"BLADE_RPC_CERT_FILE="+certFile,
		"BLADE_RPC_KEY_FILE="+keyFile,
		"BLADE_RPC_ISSUER="+jwksSrv.URL+"/",
		"BLADE_RPC_POLICY_FILE="+policyFile,
		"BLADE_RPC_CLIENTS_FILE="+clientsFile,
		"TEST_JWKS_KEY_FILE="+keyPEMFile,
		"TEST_CA_FILE="+caFile,
	)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "subprocess auth machine auth test failed:\n%s", string(out))
}

func runAuthContractAuthSubprocess(t *testing.T) {
	t.Helper()

	require.NoError(t, pkgrpc.ConfigureInternalTransport("auth", true))
	require.NoError(t, pkgrpc.ConfigureMachineAuthentication("auth"))

	authInterceptor, err := NewAuthContractAuthInterceptor()
	require.NoError(t, err)

	srv := &contractCaptureAuthServer{}
	grpcServer := pkgrpc.NewServer(grpc.ChainUnaryInterceptor(authInterceptor))
	authv1.RegisterAuthServiceServer(grpcServer, srv)
	pkghealth.RegisterGRPCHealthServer(grpcServer, pkghealth.NewChecker())

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()
	go func() { _ = grpcServer.Serve(lis) }()
	defer grpcServer.Stop()

	caPEM, err := os.ReadFile(os.Getenv("TEST_CA_FILE"))
	require.NoError(t, err)
	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(caPEM))

	creds := credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    roots,
		ServerName: "service-auth",
	})
	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(creds))
	require.NoError(t, err)
	defer conn.Close()

	client := authv1.NewAuthServiceClient(conn)

	keyPEM, err := os.ReadFile(os.Getenv("TEST_JWKS_KEY_FILE"))
	require.NoError(t, err)
	block, _ := pem.Decode(keyPEM)
	require.NotNil(t, block)
	rsaKey, err := x509.ParsePKCS1PrivateKey(block.Bytes)
	require.NoError(t, err)

	issuer := os.Getenv("BLADE_RPC_ISSUER")
	signMachineToken := func(clientID string, scopes ...string) string {
		now := time.Now()
		return signAuthRS256JWT(t, rsaKey, "test-k1", map[string]any{
			"iss":       issuer,
			"sub":       clientID,
			"aud":       []string{"service-auth"},
			"iat":       now.Add(-10 * time.Second).Unix(),
			"exp":       now.Add(2 * time.Minute).Unix(),
			"client_id": clientID,
			"scp":       scopes,
		})
	}

	gatewayAccessTok := signMachineToken("client-gateway", jwt.RPCMachineScope, "blade.rpc.auth.access", jwt.RPCTenantScope("000000"), jwt.RPCTenantScope("100001"))
	commerceAccessTok := signMachineToken("client-commerce", jwt.RPCMachineScope, "blade.rpc.auth.access", jwt.RPCTenantScope("000000"))

	withBearer := func(ctx context.Context, tok string) context.Context {
		return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+tok)
	}

	// 1. EITHER 方法在纯机器匿名模式（无用户上下文）下通过，且注入租户而不注入 BladeClaims。
	anonCtx := withBearer(tenant.WithTenant(t.Context(), "000000"), gatewayAccessTok)
	_, err = client.GetCaptcha(anonCtx, &authv1.GetCaptchaRequest{})
	require.NoError(t, err)
	require.False(t, srv.lastHadClaims)
	require.Equal(t, "000000", srv.lastTenant)

	_, err = client.SendEmailCode(anonCtx, &authv1.SendEmailCodeRequest{Purpose: "login"})
	require.NoError(t, err)
	require.False(t, srv.lastHadClaims)

	_, err = client.ValidateToken(anonCtx, &authv1.ValidateTokenRequest{Token: "tok"})
	require.NoError(t, err)
	require.False(t, srv.lastHadClaims)

	// 2. EITHER 方法携带用户委托身份时，拦截器切换为 USER 模式并注入 BladeClaims。
	userCtxBase := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   2001,
		DeptID:   3001,
		RoleID:   "10",
		RoleName: "admin",
		Account:  "alice",
	})
	userCtx := withBearer(userCtxBase, gatewayAccessTok)
	_, err = client.SendEmailCode(userCtx, &authv1.SendEmailCodeRequest{Purpose: "bind"})
	require.NoError(t, err)
	require.True(t, srv.lastHadClaims)
	require.Equal(t, int64(2001), srv.lastUserID)
	require.Equal(t, "100001", srv.lastTenant)

	// 3. USER 方法必须携带有效用户身份，开启机器认证时纯机器无用户调用返回 PermissionDenied，正常委托调用透传 BladeClaims。
	_, err = client.GetEmailBinding(anonCtx, &authv1.EmailConfigRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = client.ListClients(anonCtx, &authv1.ListClientsRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = client.UnlockAccounts(anonCtx, &authv1.UnlockAccountsRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	_, err = client.GetEmailBinding(userCtx, &authv1.EmailConfigRequest{})
	require.NoError(t, err)
	require.True(t, srv.lastHadClaims)
	require.Equal(t, int64(2001), srv.lastUserID)

	_, err = client.ListClients(userCtx, &authv1.ListClientsRequest{})
	require.NoError(t, err)
	require.True(t, srv.lastHadClaims)

	_, err = client.UnlockAccounts(userCtx, &authv1.UnlockAccountsRequest{TenantId: "100001", Accounts: []string{"alice"}})
	require.NoError(t, err)
	require.True(t, srv.lastHadClaims)

	// 4. 非网关调用方（commerce）调用 AuthService 必须被拒绝。
	_, err = client.GetCaptcha(withBearer(tenant.WithTenant(t.Context(), "000000"), commerceAccessTok), &authv1.GetCaptchaRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

type contractCaptureAuthServer struct {
	authv1.UnimplementedAuthServiceServer
	lastTenant    string
	lastHadClaims bool
	lastUserID    int64
}

func (s *contractCaptureAuthServer) capture(ctx context.Context) {
	s.lastTenant = tenant.FromTenant(ctx)
	claims := jwt.FromClaims(ctx)
	s.lastHadClaims = claims != nil
	if claims != nil {
		s.lastUserID = claims.UserID
	} else {
		s.lastUserID = 0
	}
}

func (s *contractCaptureAuthServer) GetCaptcha(ctx context.Context, _ *authv1.GetCaptchaRequest) (*authv1.GetCaptchaResponse, error) {
	s.capture(ctx)
	return &authv1.GetCaptchaResponse{}, nil
}

func (s *contractCaptureAuthServer) SendEmailCode(ctx context.Context, _ *authv1.SendEmailCodeRequest) (*authv1.EmailCodeResponse, error) {
	s.capture(ctx)
	return &authv1.EmailCodeResponse{Accepted: true}, nil
}

func (s *contractCaptureAuthServer) ValidateToken(ctx context.Context, _ *authv1.ValidateTokenRequest) (*authv1.ValidateTokenResponse, error) {
	s.capture(ctx)
	return &authv1.ValidateTokenResponse{}, nil
}

func (s *contractCaptureAuthServer) GetEmailBinding(ctx context.Context, _ *authv1.EmailConfigRequest) (*authv1.EmailBindingResponse, error) {
	s.capture(ctx)
	return &authv1.EmailBindingResponse{}, nil
}

func (s *contractCaptureAuthServer) ListClients(ctx context.Context, _ *authv1.ListClientsRequest) (*authv1.ListClientsResponse, error) {
	s.capture(ctx)
	return &authv1.ListClientsResponse{}, nil
}

func (s *contractCaptureAuthServer) UnlockAccounts(ctx context.Context, _ *authv1.UnlockAccountsRequest) (*authv1.UnlockAccountsResponse, error) {
	s.capture(ctx)
	return &authv1.UnlockAccountsResponse{}, nil
}

func signAuthRS256JWT(t *testing.T, key *rsa.PrivateKey, kid string, claims map[string]any) string {
	t.Helper()
	hdrJSON, err := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT", "kid": kid})
	require.NoError(t, err)
	claimsJSON, err := json.Marshal(claims)
	require.NoError(t, err)
	signingInput := base64.RawURLEncoding.EncodeToString(hdrJSON) + "." + base64.RawURLEncoding.EncodeToString(claimsJSON)
	sum := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, sum[:])
	require.NoError(t, err)
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func generateAuthTestTLSBundle(t *testing.T, dnsOrIP string) (caPEM []byte, caKey *rsa.PrivateKey, certPEM []byte, keyPEM []byte, pool *x509.CertPool) {
	t.Helper()
	var err error
	caKey, err = rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	now := time.Now()
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "go-blade-auth-test-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caCert, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)
	caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	srvKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: dnsOrIP},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	if ip := net.ParseIP(dnsOrIP); ip != nil {
		srvTmpl.IPAddresses = []net.IP{ip}
	} else {
		srvTmpl.DNSNames = []string{dnsOrIP}
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	require.NoError(t, err)
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(srvKey)})

	pool = x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(caPEM))
	return caPEM, caKey, certPEM, keyPEM, pool
}
