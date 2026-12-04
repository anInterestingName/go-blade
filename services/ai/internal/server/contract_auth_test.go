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
	"slices"
	"testing"
	"time"

	aiv1 "github.com/go-blade/api/proto/ai/v1"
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

func TestNewAIContractAuthInterceptor(t *testing.T) {
	reg, err := contract.Load(aiv1.File_api_proto_ai_v1_ai_proto)
	if err != nil {
		t.Fatalf("contract.Load(ai.proto) failed: %v", err)
	}
	svcSpec, ok := reg.Service(aiv1.AIService_ServiceDesc.ServiceName)
	if !ok || len(svcSpec.Methods) != 13 {
		t.Fatalf("expected 13 AIService methods, got ok=%v count=%d", ok, len(svcSpec.Methods))
	}
	renderSpec, ok := reg.Method(aiv1.AIService_RenderPrompt_FullMethodName)
	if !ok || renderSpec.HasHTTP || renderSpec.RPC.Identity != contract.RpcIdentityUser ||
		!slices.Equal(renderSpec.RPC.Callers, []string{"commerce", "desk", "system", "vpn"}) {
		t.Fatalf("unexpected RenderPrompt spec: ok=%v spec=%+v", ok, renderSpec)
	}

	ic, err := NewAIContractAuthInterceptor()
	if err != nil {
		t.Fatalf("NewAIContractAuthInterceptor() failed: %v", err)
	}

	// 1. 已声明的 HTTP 方法与内部 USER 方法在携带合法租户与用户元数据时放行并注入上下文
	for _, fullMethod := range []string{
		aiv1.AIService_ListPrompts_FullMethodName,
		aiv1.AIService_CreatePrompt_FullMethodName,
		aiv1.AIService_RenderPrompt_FullMethodName,
	} {
		md := metadata.Pairs(
			pkgrpc.MetadataTenantID, "100001",
			pkgrpc.MetadataUserID, "3001",
			pkgrpc.MetadataRoleName, "administrator",
		)
		ctx := metadata.NewIncomingContext(t.Context(), md)
		called := false
		_, err := ic(ctx, nil, &grpc.UnaryServerInfo{FullMethod: fullMethod}, func(ctx context.Context, req any) (any, error) {
			called = true
			if got := tenant.FromTenant(ctx); got != "100001" {
				t.Fatalf("expected tenant 100001, got %q", got)
			}
			claims := jwt.FromClaims(ctx)
			if claims == nil || claims.UserID != 3001 {
				t.Fatalf("expected claims UserID=3001, got %+v", claims)
			}
			return "ok", nil
		})
		if err != nil || !called {
			t.Fatalf("method %s failed: called=%v err=%v", fullMethod, called, err)
		}
	}

	// 2. 缺少用户身份时返回 Unauthenticated
	missingUserCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(pkgrpc.MetadataTenantID, "100001"))
	_, err = ic(missingUserCtx, nil, &grpc.UnaryServerInfo{FullMethod: aiv1.AIService_ListPrompts_FullMethodName}, func(ctx context.Context, req any) (any, error) {
		t.Fatal("handler should not be called without user identity")
		return nil, nil
	})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated, got %v (%v)", status.Code(err), err)
	}

	// 3. 未声明方法 Fail-Closed 拒绝
	validUserCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(pkgrpc.MetadataTenantID, "100001", pkgrpc.MetadataUserID, "3001"))
	_, err = ic(validUserCtx, nil, &grpc.UnaryServerInfo{FullMethod: "/ai.v1.AIService/UndeclaredMethod"}, func(ctx context.Context, req any) (any, error) {
		t.Fatal("handler should not be called for undeclared method")
		return nil, nil
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for undeclared method, got %v", status.Code(err))
	}

	// 4. gRPC 健康检查放行
	healthCalled := false
	_, err = ic(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"}, func(ctx context.Context, req any) (any, error) {
		healthCalled = true
		return "SERVING", nil
	})
	if err != nil || !healthCalled {
		t.Fatalf("expected health check passthrough, called=%v err=%v", healthCalled, err)
	}
}

const aiContractAuthSubprocessEnv = "GO_BLADE_AI_CONTRACT_AUTH_SUBPROCESS"

// TestAIContractAuth_MachineCallerEnforced 在隔离进程中启用真实 TLS、JWKS 与编译后的 RPC 策略，验证 RenderPrompt 拒绝 gateway 并放行授权内部服务。
func TestAIContractAuth_MachineCallerEnforced(t *testing.T) {
	if os.Getenv(aiContractAuthSubprocessEnv) == "1" {
		runAIContractAuthSubprocess(t)
		return
	}

	tmpDir := t.TempDir()
	caCertPEM, _, srvCertPEM, srvKeyPEM, _ := generateAITestTLSBundle(t, "service-ai")
	caFile := filepath.Join(tmpDir, "ca.crt")
	certFile := filepath.Join(tmpDir, "ai.crt")
	keyFile := filepath.Join(tmpDir, "ai.key")
	require.NoError(t, os.WriteFile(certFile, srvCertPEM, 0o600))
	require.NoError(t, os.WriteFile(keyFile, srvKeyPEM, 0o600))

	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	jwksCaPEM, _, jwksSrvCertPEM, jwksSrvKeyPEM, _ := generateAITestTLSBundle(t, "127.0.0.1")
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

	reg, err := contract.Load(aiv1.File_api_proto_ai_v1_ai_proto)
	require.NoError(t, err)
	rules, err := reg.CompileRPCPolicies(nil)
	require.NoError(t, err)
	policyBytes, err := json.Marshal(rules)
	require.NoError(t, err)
	policyFile := filepath.Join(tmpDir, "policies.json")
	require.NoError(t, os.WriteFile(policyFile, policyBytes, 0o600))

	clientsFile := filepath.Join(tmpDir, "clients.json")
	require.NoError(t, os.WriteFile(clientsFile, []byte(`{"gateway":"client-gateway","desk":"client-desk","commerce":"client-commerce"}`), 0o600))

	keyBytes := x509.MarshalPKCS1PrivateKey(rsaKey)
	keyPEMFile := filepath.Join(tmpDir, "jwks-signing.key")
	require.NoError(t, os.WriteFile(keyPEMFile, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: keyBytes}), 0o600))

	cmd := exec.Command(os.Args[0], "-test.run=^TestAIContractAuth_MachineCallerEnforced$", "-test.v")
	cmd.Env = append(os.Environ(),
		aiContractAuthSubprocessEnv+"=1",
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
	require.NoError(t, err, "subprocess AI machine auth test failed:\n%s", string(out))
}

func runAIContractAuthSubprocess(t *testing.T) {
	t.Helper()

	require.NoError(t, pkgrpc.ConfigureInternalTransport("ai", true))
	require.NoError(t, pkgrpc.ConfigureMachineAuthentication("ai"))

	authInterceptor, err := NewAIContractAuthInterceptor()
	require.NoError(t, err)

	srv := &contractCaptureAIServer{}
	grpcServer := pkgrpc.NewServer(grpc.ChainUnaryInterceptor(authInterceptor))
	aiv1.RegisterAIServiceServer(grpcServer, srv)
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
		ServerName: "service-ai",
	})
	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(creds))
	require.NoError(t, err)
	defer conn.Close()

	client := aiv1.NewAIServiceClient(conn)

	keyPEM, err := os.ReadFile(os.Getenv("TEST_JWKS_KEY_FILE"))
	require.NoError(t, err)
	block, _ := pem.Decode(keyPEM)
	require.NotNil(t, block)
	rsaKey, err := x509.ParsePKCS1PrivateKey(block.Bytes)
	require.NoError(t, err)

	issuer := os.Getenv("BLADE_RPC_ISSUER")
	signMachineToken := func(clientID string, scopes ...string) string {
		now := time.Now()
		return signAIRS256JWT(t, rsaKey, "test-k1", map[string]any{
			"iss":       issuer,
			"sub":       clientID,
			"aud":       []string{"service-ai"},
			"iat":       now.Add(-10 * time.Second).Unix(),
			"exp":       now.Add(2 * time.Minute).Unix(),
			"client_id": clientID,
			"scp":       scopes,
		})
	}

	gatewayTok := signMachineToken("client-gateway", jwt.RPCMachineScope, "blade.rpc.ai.access", jwt.RPCTenantScope("100001"))
	deskTok := signMachineToken("client-desk", jwt.RPCMachineScope, "blade.rpc.ai.access", jwt.RPCTenantScope("100001"))
	commerceTok := signMachineToken("client-commerce", jwt.RPCMachineScope, "blade.rpc.ai.access", jwt.RPCTenantScope("100001"))

	withBearer := func(ctx context.Context, tok string) context.Context {
		return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+tok)
	}
	userCtxBase := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   3001,
		RoleID:   "10",
		RoleName: "administrator",
		Account:  "alice",
	})

	// 1. RenderPrompt 必须拒绝 gateway，并放行授权内部服务（desk、commerce）携带 USER 上下文调用。
	_, err = client.RenderPrompt(withBearer(userCtxBase, gatewayTok), &aiv1.RenderPromptRequest{Code: "welcome"})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "gateway 不得调用内部 RenderPrompt")

	_, err = client.RenderPrompt(withBearer(userCtxBase, deskTok), &aiv1.RenderPromptRequest{Code: "welcome"})
	require.NoError(t, err)
	require.Equal(t, "100001", srv.lastTenant)
	require.Equal(t, int64(3001), srv.lastUserID)

	_, err = client.RenderPrompt(withBearer(userCtxBase, commerceTok), &aiv1.RenderPromptRequest{Code: "welcome"})
	require.NoError(t, err)

	// 2. RenderPrompt 为 USER 身份，内部服务缺少用户上下文时必须拒绝。
	_, err = client.RenderPrompt(withBearer(tenant.WithTenant(t.Context(), "100001"), deskTok), &aiv1.RenderPromptRequest{Code: "welcome"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 3. 普通 HTTP 方法 ListPrompts 允许 gateway，拒绝未授权内部调用方 commerce。
	_, err = client.ListPrompts(withBearer(userCtxBase, gatewayTok), &aiv1.ListPromptsRequest{})
	require.NoError(t, err)
	_, err = client.ListPrompts(withBearer(userCtxBase, commerceTok), &aiv1.ListPromptsRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

type contractCaptureAIServer struct {
	aiv1.UnimplementedAIServiceServer
	lastTenant string
	lastUserID int64
}

func (s *contractCaptureAIServer) capture(ctx context.Context) {
	s.lastTenant = tenant.FromTenant(ctx)
	if claims := jwt.FromClaims(ctx); claims != nil {
		s.lastUserID = claims.UserID
	} else {
		s.lastUserID = 0
	}
}

func (s *contractCaptureAIServer) ListPrompts(ctx context.Context, _ *aiv1.ListPromptsRequest) (*aiv1.ListPromptsResponse, error) {
	s.capture(ctx)
	return &aiv1.ListPromptsResponse{}, nil
}

func (s *contractCaptureAIServer) RenderPrompt(ctx context.Context, _ *aiv1.RenderPromptRequest) (*aiv1.PromptRenderResponse, error) {
	s.capture(ctx)
	return &aiv1.PromptRenderResponse{Valid: true}, nil
}

func signAIRS256JWT(t *testing.T, key *rsa.PrivateKey, kid string, claims map[string]any) string {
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

func generateAITestTLSBundle(t *testing.T, dnsOrIP string) (caPEM []byte, caKey *rsa.PrivateKey, certPEM []byte, keyPEM []byte, pool *x509.CertPool) {
	t.Helper()
	var err error
	caKey, err = rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	now := time.Now()
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "go-blade-test-ca"},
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
