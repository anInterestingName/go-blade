// Package server 验证 ResourceService 契约驱动服务端鉴权拦截器的委托身份、双模读取与 Fail-Closed 行为。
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
	"testing"
	"time"

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/contract"
	pkghealth "github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/jwt"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestResourceContractAuthInterceptor 验证无全局机器配置下的 Fail-Closed、健康检查放行与 GATEWAY_DELEGATED 用户委托注入。
func TestResourceContractAuthInterceptor(t *testing.T) {
	ic, err := NewResourceContractAuthInterceptor()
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

	t.Run("unregistered methods fail closed", func(t *testing.T) {
		md := metadata.Pairs(pkgrpc.MetadataTenantID, "000000", pkgrpc.MetadataUserID, "1001")
		ctx := metadata.NewIncomingContext(t.Context(), md)
		for _, fullMethod := range []string{
			"/resource.v1.ResourceService/DoesNotExist",
			"/commerce.v1.CommerceService/ListCategories",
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

	t.Run("GetFile accepts USER metadata and rejects anonymous unverified caller", func(t *testing.T) {
		userMD := metadata.Pairs(
			pkgrpc.MetadataTenantID, "100001",
			pkgrpc.MetadataUserID, "2001",
			pkgrpc.MetadataDeptID, "3001",
			pkgrpc.MetadataRoleID, "10",
			pkgrpc.MetadataRoleName, "admin",
			pkgrpc.MetadataAccount, "alice",
		)
		var gotTenant string
		var gotClaims *jwt.BladeClaims
		_, err := ic(metadata.NewIncomingContext(t.Context(), userMD), nil, &grpc.UnaryServerInfo{FullMethod: resourcev1.ResourceService_GetFile_FullMethodName}, func(ctx context.Context, req any) (any, error) {
			gotTenant = tenant.FromTenant(ctx)
			gotClaims = jwt.FromClaims(ctx)
			return "ok", nil
		})
		require.NoError(t, err)
		require.Equal(t, "100001", gotTenant)
		require.NotNil(t, gotClaims)
		require.Equal(t, int64(2001), gotClaims.UserID)
		require.Equal(t, int64(3001), gotClaims.DeptID)
		require.Equal(t, "admin", gotClaims.RoleName)

		// 无用户元数据时进入 MACHINE 分支，无已认证机器调用方必须拒绝。
		anonMD := metadata.Pairs(pkgrpc.MetadataTenantID, "100001")
		_, err = ic(metadata.NewIncomingContext(t.Context(), anonMD), nil, &grpc.UnaryServerInfo{FullMethod: resourcev1.ResourceService_GetFile_FullMethodName}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.Equal(t, codes.PermissionDenied, status.Code(err))

		// 缺少合法租户或用户标识时拒绝。
		badUserMD := metadata.Pairs(pkgrpc.MetadataTenantID, "100001", pkgrpc.MetadataUserID, "0")
		_, err = ic(metadata.NewIncomingContext(t.Context(), badUserMD), nil, &grpc.UnaryServerInfo{FullMethod: resourcev1.ResourceService_GetFile_FullMethodName}, func(ctx context.Context, req any) (any, error) {
			return nil, nil
		})
		require.Equal(t, codes.Unauthenticated, status.Code(err))
	})

	t.Run("GATEWAY_DELEGATED HTTP and internal methods inject BladeClaims for valid USER metadata", func(t *testing.T) {
		md := metadata.Pairs(
			pkgrpc.MetadataTenantID, "000000",
			pkgrpc.MetadataUserID, "1001",
			pkgrpc.MetadataDeptID, "100",
			pkgrpc.MetadataRoleID, "1",
			pkgrpc.MetadataRoleName, "administrator",
			pkgrpc.MetadataAccount, "admin",
		)
		for _, fullMethod := range []string{
			resourcev1.ResourceService_PutFile_FullMethodName,
			resourcev1.ResourceService_ListAttaches_FullMethodName,
			resourcev1.ResourceService_SaveOssConfig_FullMethodName,
			resourcev1.ResourceService_BindAttachmentStorage_FullMethodName,
			resourcev1.ResourceService_RegisterCommerceAsset_FullMethodName,
		} {
			var gotClaims *jwt.BladeClaims
			_, err := ic(metadata.NewIncomingContext(t.Context(), md), nil, &grpc.UnaryServerInfo{FullMethod: fullMethod}, func(ctx context.Context, req any) (any, error) {
				gotClaims = jwt.FromClaims(ctx)
				return "ok", nil
			})
			require.NoError(t, err, fullMethod)
			require.NotNil(t, gotClaims, fullMethod)
			require.Equal(t, int64(1001), gotClaims.UserID)
			require.Equal(t, int64(100), gotClaims.DeptID)
		}
	})
}

// TestResourceContractAuth_MachineCallerEnforced 启用真实 TLS 与 OAuth2 机器认证，验证调用方白名单与 GetFile 双模身份。
func TestResourceContractAuth_MachineCallerEnforced(t *testing.T) {
	caCertPEM, _, srvCertPEM, srvKeyPEM, _ := generateTestTLSBundle(t, "service-resource")
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	jwksCaPEM, _, jwksSrvCertPEM, jwksSrvKeyPEM, _ := generateTestTLSBundle(t, "127.0.0.1")
	combinedCA := append(append([]byte{}, caCertPEM...), jwksCaPEM...)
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

	// 从 resource.proto 真实编译内网 RPC 策略，禁止硬编码。
	reg, err := contract.Load(resourcev1.File_api_proto_resource_v1_resource_proto)
	require.NoError(t, err)
	rules, err := reg.CompileRPCPolicies(nil)
	require.NoError(t, err)

	issuer := jwksSrv.URL + "/"
	sharedJSON, err := json.Marshal(map[string]any{
		"CA":       string(combinedCA),
		"Issuer":   issuer,
		"Policies": rules,
		"Clients":  map[string]string{"gateway": "client-gateway", "commerce": "client-commerce"},
	})
	require.NoError(t, err)
	credJSON, err := json.Marshal(map[string]string{
		"Certificate": string(srvCertPEM),
		"PrivateKey":  string(srvKeyPEM),
	})
	require.NoError(t, err)
	rpctest.ConfigureTestNacosSecurity(t, pkgconfig.ProfileProd, "resource", true, sharedJSON, credJSON)

	authInterceptor, err := NewResourceContractAuthInterceptor()
	require.NoError(t, err)

	srv := &contractCaptureResourceServer{}
	grpcServer := pkgrpc.NewServer(grpc.ChainUnaryInterceptor(authInterceptor))
	resourcev1.RegisterResourceServiceServer(grpcServer, srv)
	pkghealth.RegisterGRPCHealthServer(grpcServer, pkghealth.NewChecker())

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()
	go func() { _ = grpcServer.Serve(lis) }()
	defer grpcServer.Stop()

	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(combinedCA))

	creds := credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    roots,
		ServerName: "service-resource",
	})
	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(creds))
	require.NoError(t, err)
	defer conn.Close()

	client := resourcev1.NewResourceServiceClient(conn)

	signMachineToken := func(clientID string, scopes ...string) string {
		now := time.Now()
		return signRS256JWT(t, rsaKey, "test-k1", map[string]any{
			"iss":       issuer,
			"sub":       clientID,
			"aud":       []string{"service-resource"},
			"iat":       now.Add(-10 * time.Second).Unix(),
			"exp":       now.Add(2 * time.Minute).Unix(),
			"client_id": clientID,
			"scp":       scopes,
		})
	}

	gatewayAccessTok := signMachineToken("client-gateway", jwt.RPCMachineScope, "blade.rpc.resource.access", jwt.RPCTenantScope("000000"))
	commerceAssetsTok := signMachineToken("client-commerce", jwt.RPCMachineScope, "blade.rpc.resource.commerce-assets", jwt.RPCTenantScope("000000"))
	commerceAccessTok := signMachineToken("client-commerce", jwt.RPCMachineScope, "blade.rpc.resource.access", jwt.RPCTenantScope("000000"))
	gatewayAssetsTok := signMachineToken("client-gateway", jwt.RPCMachineScope, "blade.rpc.resource.commerce-assets", jwt.RPCTenantScope("000000"))

	withBearer := func(ctx context.Context, tok string) context.Context {
		return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+tok)
	}

	// 1. GetFile 支持匿名 MACHINE（签名链接场景）与 USER（JWT 场景）。
	anonCtx := withBearer(tenant.WithTenant(t.Context(), "000000"), gatewayAccessTok)
	_, err = client.GetFile(anonCtx, &resourcev1.GetFileRequest{ObjectKey: "000000/20261203/a.txt", Expires: 9999999999, Signature: "sig"})
	require.NoError(t, err)
	require.False(t, srv.lastHadClaims)
	require.Equal(t, "000000", srv.lastTenant)

	userCtxBase := jwt.WithClaims(tenant.WithTenant(t.Context(), "000000"), &jwt.BladeClaims{TenantID: "000000", UserID: 1001, RoleID: "1", RoleName: "administrator", Account: "admin"})
	userCtx := withBearer(userCtxBase, gatewayAccessTok)
	_, err = client.GetFile(userCtx, &resourcev1.GetFileRequest{ObjectKey: "000000/20261203/a.txt"})
	require.NoError(t, err)
	require.True(t, srv.lastHadClaims)
	require.Equal(t, int64(1001), srv.lastUserID)

	// commerce 不允许调用 GetFile。
	_, err = client.GetFile(withBearer(tenant.WithTenant(t.Context(), "000000"), commerceAccessTok), &resourcev1.GetFileRequest{ObjectKey: "000000/20261203/a.txt", Expires: 9999999999, Signature: "sig"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 2. 5 个商城内部 RPC：允许 commerce (USER)，拒绝 gateway 与无 USER 上下文的调用。
	commerceUserCtx := withBearer(userCtxBase, commerceAssetsTok)
	gatewayUserAssetsCtx := withBearer(userCtxBase, gatewayAssetsTok)
	gatewayUserAccessCtx := withBearer(userCtxBase, gatewayAccessTok)
	commerceMachineOnlyCtx := withBearer(tenant.WithTenant(t.Context(), "000000"), commerceAssetsTok)

	_, err = client.RegisterCommerceAsset(commerceUserCtx, &resourcev1.RegisterCommerceAssetRequest{AttachId: 1})
	require.NoError(t, err)
	_, err = client.SignCommerceAsset(commerceUserCtx, &resourcev1.SignCommerceAssetRequest{AttachId: 1})
	require.NoError(t, err)
	_, err = client.ValidateCommerceCover(commerceUserCtx, &resourcev1.RegisterCommerceAssetRequest{AttachId: 1})
	require.NoError(t, err)
	_, err = client.PutCommerceCover(commerceUserCtx, &resourcev1.PutCommerceCoverRequest{Filename: "c.png"})
	require.NoError(t, err)
	_, err = client.GetCommerceCover(commerceUserCtx, &resourcev1.RegisterCommerceAssetRequest{AttachId: 1})
	require.NoError(t, err)

	// 拒绝 gateway（无论携带 access scope 还是 commerce-assets scope）。
	for _, gwCtx := range []context.Context{gatewayUserAssetsCtx, gatewayUserAccessCtx} {
		_, err = client.RegisterCommerceAsset(gwCtx, &resourcev1.RegisterCommerceAssetRequest{AttachId: 1})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
		_, err = client.SignCommerceAsset(gwCtx, &resourcev1.SignCommerceAssetRequest{AttachId: 1})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
		_, err = client.ValidateCommerceCover(gwCtx, &resourcev1.RegisterCommerceAssetRequest{AttachId: 1})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
		_, err = client.PutCommerceCover(gwCtx, &resourcev1.PutCommerceCoverRequest{Filename: "c.png"})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
		_, err = client.GetCommerceCover(gwCtx, &resourcev1.RegisterCommerceAssetRequest{AttachId: 1})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	}

	// 拒绝 commerce 纯机器无 USER 身份调用。
	_, err = client.RegisterCommerceAsset(commerceMachineOnlyCtx, &resourcev1.RegisterCommerceAssetRequest{AttachId: 1})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 3. 普通 HTTP RPC（如 PutFile）仅允许 gateway，拒绝 commerce。
	_, err = client.PutFile(withBearer(userCtxBase, gatewayAccessTok), &resourcev1.PutFileRequest{OriginalFilename: "a.txt"})
	require.NoError(t, err)
	_, err = client.PutFile(withBearer(userCtxBase, commerceAccessTok), &resourcev1.PutFileRequest{OriginalFilename: "a.txt"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 4. 未声明方法：gRPC 服务端拒绝未注册方法，且拦截器自身对未声明方法 Fail-Closed 返回 PermissionDenied。
	var out any
	err = conn.Invoke(withBearer(userCtxBase, gatewayAccessTok), "/resource.v1.ResourceService/UndeclaredMethod", &resourcev1.GetFileRequest{}, &out)
	require.Equal(t, codes.Unimplemented, status.Code(err))
	_, err = authInterceptor(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/resource.v1.ResourceService/UndeclaredMethod"}, func(context.Context, any) (any, error) {
		return nil, nil
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

type contractCaptureResourceServer struct {
	resourcev1.UnimplementedResourceServiceServer
	lastTenant    string
	lastHadClaims bool
	lastUserID    int64
}

func (s *contractCaptureResourceServer) capture(ctx context.Context) {
	s.lastTenant = tenant.FromTenant(ctx)
	claims := jwt.FromClaims(ctx)
	s.lastHadClaims = claims != nil
	if claims != nil {
		s.lastUserID = claims.UserID
	} else {
		s.lastUserID = 0
	}
}

func (s *contractCaptureResourceServer) GetFile(ctx context.Context, _ *resourcev1.GetFileRequest) (*resourcev1.GetFileResponse, error) {
	s.capture(ctx)
	return &resourcev1.GetFileResponse{}, nil
}

func (s *contractCaptureResourceServer) PutFile(ctx context.Context, _ *resourcev1.PutFileRequest) (*resourcev1.PutFileResponse, error) {
	s.capture(ctx)
	return &resourcev1.PutFileResponse{}, nil
}

func (s *contractCaptureResourceServer) RegisterCommerceAsset(ctx context.Context, _ *resourcev1.RegisterCommerceAssetRequest) (*resourcev1.RegisterCommerceAssetResponse, error) {
	s.capture(ctx)
	return &resourcev1.RegisterCommerceAssetResponse{}, nil
}

func (s *contractCaptureResourceServer) SignCommerceAsset(ctx context.Context, _ *resourcev1.SignCommerceAssetRequest) (*resourcev1.SignCommerceAssetResponse, error) {
	s.capture(ctx)
	return &resourcev1.SignCommerceAssetResponse{}, nil
}

func (s *contractCaptureResourceServer) ValidateCommerceCover(ctx context.Context, _ *resourcev1.RegisterCommerceAssetRequest) (*resourcev1.RegisterCommerceAssetResponse, error) {
	s.capture(ctx)
	return &resourcev1.RegisterCommerceAssetResponse{}, nil
}

func (s *contractCaptureResourceServer) PutCommerceCover(ctx context.Context, _ *resourcev1.PutCommerceCoverRequest) (*resourcev1.RegisterCommerceAssetResponse, error) {
	s.capture(ctx)
	return &resourcev1.RegisterCommerceAssetResponse{}, nil
}

func (s *contractCaptureResourceServer) GetCommerceCover(ctx context.Context, _ *resourcev1.RegisterCommerceAssetRequest) (*resourcev1.GetCommerceCoverResponse, error) {
	s.capture(ctx)
	return &resourcev1.GetCommerceCoverResponse{}, nil
}

func signRS256JWT(t *testing.T, key *rsa.PrivateKey, kid string, claims map[string]any) string {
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

func generateTestTLSBundle(t *testing.T, dnsOrIP string) (caPEM []byte, caKey *rsa.PrivateKey, certPEM []byte, keyPEM []byte, pool *x509.CertPool) {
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
