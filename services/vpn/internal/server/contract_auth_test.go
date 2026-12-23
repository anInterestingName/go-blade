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

	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/database"
	pkghealth "github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/jwt"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/marzban"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type contractAuthAccessStub struct {
	fn func(context.Context, *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error)
}

func (s contractAuthAccessStub) ResolveBusinessAccess(
	ctx context.Context,
	req *systemv1.ResolveBusinessAccessRequest,
	_ ...grpc.CallOption,
) (*systemv1.ResolveBusinessAccessResponse, error) {
	return s.fn(ctx, req)
}

func incomingContractCtx(tid, uid string) context.Context {
	pairs := make([]string, 0, 4)
	if tid != "" {
		pairs = append(pairs, pkgrpc.MetadataTenantID, tid)
	}
	if uid != "" {
		pairs = append(pairs, pkgrpc.MetadataUserID, uid)
	}
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs(pairs...))
}

// TestVPNAndFulfillmentContractLoad 验证 vpn.proto 与 fulfillment.proto 契约注册表可零错误加载并满足关键约束。
func TestVPNAndFulfillmentContractLoad(t *testing.T) {
	reg, err := contract.Load(
		v1.File_api_proto_vpn_v1_vpn_proto,
		fulfillmentv1.File_api_proto_fulfillment_v1_fulfillment_proto,
	)
	require.NoError(t, err)

	vpnSvc, ok := reg.Service(v1.VPNService_ServiceDesc.ServiceName)
	require.True(t, ok)
	require.Len(t, vpnSvc.Methods, len(v1.VPNService_ServiceDesc.Methods))
	require.Equal(t, "vpn", vpnSvc.LogicalService)
	require.True(t, vpnSvc.GatewayExposed)
	require.Equal(t, contract.BackendAuthRealtimeResolve, vpnSvc.BackendAuthMode)
	require.Equal(t, contract.JsonNamingCamelCase, vpnSvc.DefaultHTTPProfile.JsonNaming)
	require.True(t, vpnSvc.DefaultHTTPProfile.NoStore)
	require.True(t, vpnSvc.DefaultHTTPProfile.OmitAuditPayload)
	require.EqualValues(t, 4096, vpnSvc.DefaultHTTPProfile.MaxBodyBytes)
	require.Equal(t, contract.TenantModeRequired, vpnSvc.DefaultHTTPProfile.TenantMode)

	for _, fullMethod := range []string{
		v1.VPNService_PreviewAccount_FullMethodName,
		v1.VPNService_BindAccount_FullMethodName,
	} {
		m, found := reg.Method(fullMethod)
		require.True(t, found)
		require.Empty(t, m.Auth.TargetUserField, "PreviewAccount/BindAccount 禁止声明 cross-tenant target_user_field")
	}

	grantMethod, ok := reg.Method(v1.VPNService_GrantSubscription_FullMethodName)
	require.True(t, ok)
	require.False(t, grantMethod.HTTP.CustomHandler)
	require.Equal(t, contract.RequestModeJSONStrict, grantMethod.HTTP.RequestMode)
	require.Equal(t, contract.ResponseModeVOAdapter, grantMethod.HTTP.ResponseMode)
	require.Equal(t, contract.ErrorProfileVPNSubscription, grantMethod.HTTP.ErrorProfile)
	require.True(t, grantMethod.HTTP.BeforeInvokeHook)
	require.Equal(t, contract.IdempotentBypassReplay, grantMethod.HTTP.IdempotentMode)
	require.Equal(t, "owner_user_id", grantMethod.Auth.TargetUserField)
	require.False(t, grantMethod.RPC.Retryable)

	changeMethod, ok := reg.Method(v1.VPNService_SubmitAccountChange_FullMethodName)
	require.True(t, ok)
	require.False(t, changeMethod.HTTP.CustomHandler)
	require.Equal(t, contract.RequestModeJSONStrict, changeMethod.HTTP.RequestMode)
	require.Equal(t, contract.ResponseModeVOAdapter, changeMethod.HTTP.ResponseMode)
	require.Equal(t, contract.ErrorProfileVPNManaged, changeMethod.HTTP.ErrorProfile)
	require.True(t, changeMethod.HTTP.BeforeInvokeHook)
	require.Len(t, changeMethod.HTTP.AdditionalBindings, 4)
	require.Equal(t, contract.PermissionModeAny, changeMethod.Auth.PermissionMode)
	require.Equal(t, "owner_user_id", changeMethod.Auth.TargetUserField)

	revokeAcctMethod, ok := reg.Method(v1.VPNService_RevokeAccountSubscription_FullMethodName)
	require.True(t, ok)
	require.Equal(t, []string{v1.PermissionAccountState}, revokeAcctMethod.Auth.Permissions)

	deleteAcctMethod, ok := reg.Method(v1.VPNService_DeleteAccount_FullMethodName)
	require.True(t, ok)
	require.Equal(t, []string{v1.PermissionAccountDelete}, deleteAcctMethod.Auth.Permissions)

	revokeSelfLinkMethod, ok := reg.Method(v1.VPNService_RevokeMySubscriptionLink_FullMethodName)
	require.True(t, ok)
	require.Equal(t, contract.PermissionModeAll, revokeSelfLinkMethod.Auth.PermissionMode)
	require.Equal(t, []string{v1.PermissionSubscriptionView, v1.PermissionSubscriptionLink}, revokeSelfLinkMethod.Auth.Permissions)

	fulSvc, ok := reg.Service(fulfillmentv1.FulfillmentService_ServiceDesc.ServiceName)
	require.True(t, ok)
	require.Len(t, fulSvc.Methods, 8)
	require.Equal(t, "vpn", fulSvc.LogicalService)
	require.False(t, fulSvc.GatewayExposed)
	require.Equal(t, contract.BackendAuthGatewayDelegated, fulSvc.BackendAuthMode)
	require.Equal(t, contract.RpcIdentityMachine, fulSvc.DefaultRPCIdentity)
	for _, m := range fulSvc.Methods {
		require.Equal(t, contract.RpcIdentityMachine, m.RPC.Identity)
		require.Equal(t, []string{"commerce"}, m.RPC.Callers)
		require.False(t, m.HasHTTP)
	}
}

// TestVPNContractAuthInterceptor 验证 VPNService 实时鉴权、PermissionModeAny、PermissionAccountBind 与 Fail-Closed。
func TestVPNContractAuthInterceptor(t *testing.T) {
	t.Run("nil authorizer rejected", func(t *testing.T) {
		_, err := NewVPNContractAuthInterceptor(nil)
		require.Error(t, err)
	})

	t.Run("VPNService REALTIME_RESOLVE and DataScope", func(t *testing.T) {
		var seen []*systemv1.ResolveBusinessAccessRequest
		srv := New(contractAuthAccessStub{fn: func(_ context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
			seen = append(seen, req)
			switch req.GetPermission() {
			case v1.PermissionAccountView:
				return &systemv1.ResolveBusinessAccessResponse{
					Allowed: true, UserId: 7, DeptId: 12, DeptIds: []int64{12, 13}, IncludeSelf: true,
				}, nil
			case v1.PermissionSubscriptionGrant:
				return &systemv1.ResolveBusinessAccessResponse{
					Allowed: true, AllData: true, UserId: 7, DeptId: 12,
					TargetUserValid: req.GetTargetUserId() == 22, TargetDeptId: 88,
				}, nil
			default:
				return nil, status.Error(codes.PermissionDenied, "denied")
			}
		}}, nil, nil)

		interceptor, err := NewVPNContractAuthInterceptor(srv.ContractAuthorizer())
		require.NoError(t, err)

		var capturedCtx context.Context
		_, err = interceptor(
			incomingContractCtx("100001", "7"),
			&v1.ListAccountsRequest{},
			&grpc.UnaryServerInfo{FullMethod: v1.VPNService_ListAccounts_FullMethodName},
			func(ctx context.Context, _ any) (any, error) {
				capturedCtx = ctx
				return &v1.ListAccountsResponse{}, nil
			},
		)
		require.NoError(t, err)
		require.Len(t, seen, 1)
		require.Equal(t, v1.PermissionAccountView, seen[0].GetPermission())
		scope, ok := database.FromDataScope(capturedCtx)
		require.True(t, ok)
		require.Equal(t, database.DataScopeUnion, scope.Type)
		require.Equal(t, []int64{12, 13}, scope.DeptIDs)
		require.True(t, scope.IncludeSelf)
		claims := jwt.FromClaims(capturedCtx)
		require.NotNil(t, claims)
		require.EqualValues(t, 12, claims.DeptID)

		_, err = interceptor(
			incomingContractCtx("100001", "7"),
			&v1.GrantSubscriptionRequest{RequestId: "grant-test-00000001", OwnerUserId: 22, VersionId: 3, PanelId: 4},
			&grpc.UnaryServerInfo{FullMethod: v1.VPNService_GrantSubscription_FullMethodName},
			func(ctx context.Context, _ any) (any, error) {
				capturedCtx = ctx
				return &v1.SubscriptionView{}, nil
			},
		)
		require.NoError(t, err)
		require.Equal(t, snowflake.ID(88), pkgrpc.TargetDeptFromContext(capturedCtx))
		scope, ok = database.FromDataScope(capturedCtx)
		require.True(t, ok)
		require.Equal(t, database.DataScopeAll, scope.Type)

		_, err = interceptor(
			incomingContractCtx("100001", ""),
			&v1.ListAccountsRequest{},
			&grpc.UnaryServerInfo{FullMethod: v1.VPNService_ListAccounts_FullMethodName},
			func(context.Context, any) (any, error) { return &v1.ListAccountsResponse{}, nil },
		)
		require.Equal(t, codes.Unauthenticated, status.Code(err))
	})

	t.Run("SubmitAccountChange PermissionModeAny", func(t *testing.T) {
		grantPerm := ""
		srv := New(contractAuthAccessStub{fn: func(_ context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
			if req.GetPermission() == v1.PermissionAccountCreate && req.GetTargetUserId() == 0 {
				return nil, status.Error(codes.InvalidArgument, "target user required")
			}
			if (req.GetPermission() == v1.PermissionAccountState ||
				req.GetPermission() == v1.PermissionAccountQuota ||
				req.GetPermission() == v1.PermissionAccountExpiry) && req.GetTargetUserId() > 0 {
				return nil, status.Error(codes.InvalidArgument, "target user forbidden")
			}
			if req.GetPermission() != grantPerm {
				return nil, status.Error(codes.PermissionDenied, "denied")
			}
			return &systemv1.ResolveBusinessAccessResponse{
				Allowed: true, AllData: true, UserId: 7, DeptId: 10,
				TargetUserValid: req.GetTargetUserId() > 0, TargetDeptId: 66,
			}, nil
		}}, nil, nil)

		interceptor, err := NewVPNContractAuthInterceptor(srv.ContractAuthorizer())
		require.NoError(t, err)

		// quota 动作（owner_user_id == 0）应跳过 create 并命中 quota 权限
		grantPerm = v1.PermissionAccountQuota
		var quotaVal int64 = 1024
		_, err = interceptor(
			incomingContractCtx("100001", "7"),
			&v1.AccountChangeRequest{RequestId: "op-quota-00000001", Action: "quota", AccountId: 55, QuotaBytes: &quotaVal},
			&grpc.UnaryServerInfo{FullMethod: v1.VPNService_SubmitAccountChange_FullMethodName},
			func(context.Context, any) (any, error) { return &v1.AccountOperation{}, nil },
		)
		require.NoError(t, err)

		// create 动作（owner_user_id > 0）若仅有 quota 权限应被拒绝为 PermissionDenied（而非 InvalidArgument/Unavailable）
		_, err = interceptor(
			incomingContractCtx("100001", "7"),
			&v1.AccountChangeRequest{RequestId: "op-create-0000001", Action: "create", OwnerUserId: 22, QuotaBytes: &quotaVal},
			&grpc.UnaryServerInfo{FullMethod: v1.VPNService_SubmitAccountChange_FullMethodName},
			func(context.Context, any) (any, error) { return &v1.AccountOperation{}, nil },
		)
		require.Equal(t, codes.PermissionDenied, status.Code(err))

		// create 动作具备 create 权限时应通过并写入 TargetDeptFromContext
		grantPerm = v1.PermissionAccountCreate
		var capturedCtx context.Context
		_, err = interceptor(
			incomingContractCtx("100001", "7"),
			&v1.AccountChangeRequest{RequestId: "op-create-0000002", Action: "create", OwnerUserId: 22, QuotaBytes: &quotaVal},
			&grpc.UnaryServerInfo{FullMethod: v1.VPNService_SubmitAccountChange_FullMethodName},
			func(ctx context.Context, _ any) (any, error) {
				capturedCtx = ctx
				return &v1.AccountOperation{}, nil
			},
		)
		require.NoError(t, err)
		require.Equal(t, snowflake.ID(66), pkgrpc.TargetDeptFromContext(capturedCtx))
	})

	t.Run("PermissionAccountBind and PanelPlanBinding", func(t *testing.T) {
		var lastReq *systemv1.ResolveBusinessAccessRequest
		srv := New(contractAuthAccessStub{fn: func(ctx context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
			lastReq = req
			if tenant.FromTenant(ctx) != tenant.DefaultTenantID {
				return nil, status.Error(codes.PermissionDenied, "platform only")
			}
			switch req.GetPermission() {
			case v1.PermissionAccountBind:
				if !req.GetCheckPermissionOnly() && req.GetTargetTenantId() == "" {
					return nil, status.Error(codes.InvalidArgument, "missing check_permission_only")
				}
				return &systemv1.ResolveBusinessAccessResponse{Allowed: true, UserId: 1, DeptId: 5}, nil
			case v1.PermissionPanelPlanView:
				if req.GetTargetTenantId() == "" {
					return nil, status.Error(codes.InvalidArgument, "missing target_tenant_id")
				}
				return &systemv1.ResolveBusinessAccessResponse{Allowed: true, AllData: true, UserId: 1, DeptId: 5}, nil
			default:
				return nil, status.Error(codes.PermissionDenied, "denied")
			}
		}}, nil, nil)

		interceptor, err := NewVPNContractAuthInterceptor(srv.ContractAuthorizer())
		require.NoError(t, err)

		var bindCtx context.Context
		_, err = interceptor(
			incomingContractCtx(tenant.DefaultTenantID, "1"),
			&v1.BindAccountRequest{Username: "alice", TenantId: "100001", OwnerUserId: 88},
			&grpc.UnaryServerInfo{FullMethod: v1.VPNService_BindAccount_FullMethodName},
			func(ctx context.Context, _ any) (any, error) {
				bindCtx = ctx
				return &v1.AccountView{}, nil
			},
		)
		require.NoError(t, err)
		require.True(t, lastReq.GetCheckPermissionOnly())
		scope, ok := database.FromDataScope(bindCtx)
		require.True(t, ok)
		require.NotZero(t, scope.Type)

		var planBindCtx context.Context
		_, err = interceptor(
			incomingContractCtx(tenant.DefaultTenantID, "1"),
			&v1.PanelTenantPageRequest{PanelId: 10, TenantId: "100001"},
			&grpc.UnaryServerInfo{FullMethod: v1.VPNService_ListPanelPlanBindings_FullMethodName},
			func(ctx context.Context, _ any) (any, error) {
				planBindCtx = ctx
				return &v1.ListPanelPlanBindingsResponse{}, nil
			},
		)
		require.NoError(t, err)
		require.Equal(t, tenant.DefaultTenantID, lastReq.GetTargetTenantId())
		scope, ok = database.FromDataScope(planBindCtx)
		require.True(t, ok)
		require.Equal(t, database.DataScopeAll, scope.Type)
	})

	t.Run("FulfillmentService missing caller and unregistered fail-closed", func(t *testing.T) {
		srv := New(contractAuthAccessStub{fn: func(context.Context, *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
			return nil, status.Error(codes.Internal, "should not be called for GATEWAY_DELEGATED")
		}}, nil, nil)

		interceptor, err := NewVPNContractAuthInterceptor(srv.ContractAuthorizer())
		require.NoError(t, err)

		// 无机器调用方时调用 FulfillmentService 必须拒绝
		_, err = interceptor(
			incomingContractCtx("000000", ""),
			&fulfillmentv1.SubmitFulfillmentRequest{FulfillmentId: "f-1"},
			&grpc.UnaryServerInfo{FullMethod: fulfillmentv1.FulfillmentService_SubmitFulfillment_FullMethodName},
			func(context.Context, any) (any, error) { return &fulfillmentv1.FulfillmentResult{}, nil },
		)
		require.Equal(t, codes.PermissionDenied, status.Code(err))

		// 未注册方法必须 Fail-Closed 拒绝
		_, err = interceptor(
			incomingContractCtx("000000", "1"),
			&v1.GetPanelStatusRequest{},
			&grpc.UnaryServerInfo{FullMethod: "/unknown.v1.UnregisteredService/Ping"},
			func(context.Context, any) (any, error) { return nil, nil },
		)
		require.Equal(t, codes.PermissionDenied, status.Code(err))

		// 健康探针默认放行
		_, err = interceptor(
			context.Background(),
			nil,
			&grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"},
			func(context.Context, any) (any, error) { return "SERVING", nil },
		)
		require.NoError(t, err)
	})
}

// TestVPNContractAuth_MachineCallerEnforced 启用真实 TLS 与 OAuth2 机器认证，验证 VPNService 与 FulfillmentService 调用方隔离。
func TestVPNContractAuth_MachineCallerEnforced(t *testing.T) {
	caCertPEM, _, srvCertPEM, srvKeyPEM, _ := generateTestTLSBundle(t, "service-vpn")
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

	reg, err := contract.Load(
		v1.File_api_proto_vpn_v1_vpn_proto,
		fulfillmentv1.File_api_proto_fulfillment_v1_fulfillment_proto,
	)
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
	rpctest.ConfigureTestNacosSecurity(t, pkgconfig.ProfileProd, "vpn", true, sharedJSON, credJSON)

	srv := New(contractAuthAccessStub{fn: func(_ context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
		return &systemv1.ResolveBusinessAccessResponse{Allowed: true, AllData: true, UserId: 1001, DeptId: 10}, nil
	}}, nil, nil)
	authInterceptor, err := NewVPNContractAuthInterceptor(srv.ContractAuthorizer())
	require.NoError(t, err)

	capVPN := &contractCaptureVPNServer{}
	capFul := &contractCaptureFulfillmentServer{}
	grpcServer := pkgrpc.NewServer(grpc.ChainUnaryInterceptor(authInterceptor))
	v1.RegisterVPNServiceServer(grpcServer, capVPN)
	fulfillmentv1.RegisterFulfillmentServiceServer(grpcServer, capFul)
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
		ServerName: "service-vpn",
	})
	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(creds))
	require.NoError(t, err)
	defer conn.Close()

	vpnClient := v1.NewVPNServiceClient(conn)
	fulClient := fulfillmentv1.NewFulfillmentServiceClient(conn)

	signMachineToken := func(clientID string, scopes ...string) string {
		now := time.Now()
		return signRS256JWT(t, rsaKey, "test-k1", map[string]any{
			"iss":       issuer,
			"sub":       clientID,
			"aud":       []string{"service-vpn"},
			"iat":       now.Add(-10 * time.Second).Unix(),
			"exp":       now.Add(2 * time.Minute).Unix(),
			"client_id": clientID,
			"scp":       scopes,
		})
	}

	gatewayAccessTok := signMachineToken("client-gateway", jwt.RPCMachineScope, "blade.rpc.vpn.access", jwt.RPCTenantScope("000000"))
	commerceFulfillTok := signMachineToken("client-commerce", jwt.RPCMachineScope, "blade.rpc.vpn.fulfillment", jwt.RPCTenantScope("000000"))
	gatewayFulfillTok := signMachineToken("client-gateway", jwt.RPCMachineScope, "blade.rpc.vpn.fulfillment", jwt.RPCTenantScope("000000"))
	commerceAccessTok := signMachineToken("client-commerce", jwt.RPCMachineScope, "blade.rpc.vpn.access", jwt.RPCTenantScope("000000"))

	withBearer := func(ctx context.Context, tok string) context.Context {
		return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+tok)
	}
	userCtxBase := jwt.WithClaims(tenant.WithTenant(t.Context(), "000000"), &jwt.BladeClaims{
		TenantID: "000000", UserID: 1001, RoleID: "1", RoleName: "administrator", Account: "admin",
	})

	// 1. VPNService: 允许 gateway (USER)，拒绝 commerce
	_, err = vpnClient.GetPanelStatus(withBearer(userCtxBase, gatewayAccessTok), &v1.GetPanelStatusRequest{})
	require.NoError(t, err)
	require.Equal(t, int64(1001), capVPN.lastUserID)

	_, err = vpnClient.GetPanelStatus(withBearer(userCtxBase, commerceAccessTok), &v1.GetPanelStatusRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 2. FulfillmentService: 允许 commerce (MACHINE)，拒绝 gateway 与携带 USER 的调用
	_, err = fulClient.SubmitFulfillment(withBearer(tenant.WithTenant(t.Context(), "000000"), commerceFulfillTok), &fulfillmentv1.SubmitFulfillmentRequest{FulfillmentId: "f-1"})
	require.NoError(t, err)
	require.Equal(t, "000000", capFul.lastTenant)

	for _, badCtx := range []context.Context{
		withBearer(tenant.WithTenant(t.Context(), "000000"), gatewayFulfillTok),
		withBearer(tenant.WithTenant(t.Context(), "000000"), gatewayAccessTok),
		withBearer(userCtxBase, commerceFulfillTok),
	} {
		_, err = fulClient.SubmitFulfillment(badCtx, &fulfillmentv1.SubmitFulfillmentRequest{FulfillmentId: "f-1"})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	}

	// 3. 未声明方法 Fail-Closed
	_, err = authInterceptor(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/vpn.v1.VPNService/UndeclaredMethod"}, func(context.Context, any) (any, error) {
		return nil, nil
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

type contractCaptureVPNServer struct {
	v1.UnimplementedVPNServiceServer
	lastUserID int64
}

func (s *contractCaptureVPNServer) GetPanelStatus(ctx context.Context, _ *v1.GetPanelStatusRequest) (*v1.GetPanelStatusResponse, error) {
	if c := jwt.FromClaims(ctx); c != nil {
		s.lastUserID = c.UserID
	}
	return &v1.GetPanelStatusResponse{}, nil
}

type contractCaptureFulfillmentServer struct {
	fulfillmentv1.UnimplementedFulfillmentServiceServer
	lastTenant string
}

func (s *contractCaptureFulfillmentServer) SubmitFulfillment(ctx context.Context, _ *fulfillmentv1.SubmitFulfillmentRequest) (*fulfillmentv1.FulfillmentResult, error) {
	s.lastTenant = tenant.FromTenant(ctx)
	return &fulfillmentv1.FulfillmentResult{}, nil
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

type stubStatusPanel struct{}

func (stubStatusPanel) Version(context.Context) (string, error) { return "0.8.4", nil }
func (stubStatusPanel) Account(context.Context, string) (marzban.AccountSnapshot, error) {
	return marzban.AccountSnapshot{}, nil
}
func (stubStatusPanel) Accounts(context.Context, []string) (map[string]marzban.AccountSnapshot, error) {
	return nil, nil
}
func (stubStatusPanel) SearchUsernames(context.Context, string, int32) ([]string, *int32, error) {
	return nil, nil, nil
}
func (stubStatusPanel) AccountUsage(context.Context, string, string) (int64, error) {
	return 0, nil
}

// TestVPNContractAuth_SingleResolveBusinessAccessPerRequest 验证经过契约拦截器的 VPN 请求只触发 1 次 ResolveBusinessAccess RPC，并在分支/直连场景安全回退。
func TestVPNContractAuth_SingleResolveBusinessAccessPerRequest(t *testing.T) {
	var calls []*systemv1.ResolveBusinessAccessRequest
	srv := New(contractAuthAccessStub{fn: func(_ context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
		calls = append(calls, req)
		return &systemv1.ResolveBusinessAccessResponse{
			Allowed:         true,
			AllData:         true,
			UserId:          1,
			DeptId:          5,
			TargetUserValid: true,
			TargetDeptId:    6,
		}, nil
	}}, stubStatusPanel{}, nil)

	interceptor, err := NewVPNContractAuthInterceptor(srv.ContractAuthorizer())
	require.NoError(t, err)

	// 1. GetPanelStatus 经过拦截器后，authorizePanel 复用上下文快照，全链路仅 1 次 ResolveBusinessAccess。
	calls = nil
	resp, err := interceptor(
		incomingContractCtx(tenant.DefaultTenantID, "1"),
		&v1.GetPanelStatusRequest{},
		&grpc.UnaryServerInfo{FullMethod: v1.VPNService_GetPanelStatus_FullMethodName},
		func(ctx context.Context, req any) (any, error) {
			return srv.GetPanelStatus(ctx, req.(*v1.GetPanelStatusRequest))
		},
	)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Len(t, calls, 1, "单次 GetPanelStatus 请求仅应发起 1 次 ResolveBusinessAccess")
	require.Equal(t, v1.PermissionPanelView, calls[0].GetPermission())

	// 2. ListPanelPlanBindings 同租户命中 1 次缓存，跨租户参数则安全回退实时校验。
	calls = nil
	_, err = interceptor(
		incomingContractCtx(tenant.DefaultTenantID, "1"),
		&v1.PanelTenantPageRequest{PanelId: 10, TenantId: tenant.DefaultTenantID},
		&grpc.UnaryServerInfo{FullMethod: v1.VPNService_ListPanelPlanBindings_FullMethodName},
		func(ctx context.Context, _ any) (any, error) {
			_, _, authErr := srv.authorizePanel(ctx, v1.PermissionPanelPlanView, tenant.DefaultTenantID)
			require.NoError(t, authErr)
			_, _, crossErr := srv.authorizePanel(ctx, v1.PermissionPanelPlanView, "100001")
			require.NoError(t, crossErr)
			return &v1.ListPanelPlanBindingsResponse{}, nil
		},
	)
	require.NoError(t, err)
	require.Len(t, calls, 2)
	require.Equal(t, tenant.DefaultTenantID, calls[0].GetTargetTenantId())
	require.Equal(t, "100001", calls[1].GetTargetTenantId())

	// 3. ListClaimableAccounts（CheckPermissionOnly）与 GrantSubscription（TargetUserId）在拦截器内均复用快照仅 1 次 RPC。
	calls = nil
	_, err = interceptor(
		incomingContractCtx(tenant.DefaultTenantID, "1"),
		&v1.ListClaimableAccountsRequest{},
		&grpc.UnaryServerInfo{FullMethod: v1.VPNService_ListClaimableAccounts_FullMethodName},
		func(ctx context.Context, _ any) (any, error) {
			policy, ok := pkgrpc.ResolvedBusinessAccess(ctx, &systemv1.ResolveBusinessAccessRequest{
				Permission:          v1.PermissionAccountBind,
				CheckPermissionOnly: true,
			})
			require.True(t, ok)
			require.True(t, policy.GetAllowed())
			return &v1.ListClaimableAccountsResponse{}, nil
		},
	)
	require.NoError(t, err)
	require.Len(t, calls, 1)

	// 4. 未经过拦截器的直连单测调用安全回退到真实 ResolveBusinessAccess。
	calls = nil
	directCtx := jwt.WithClaims(incomingContractCtx(tenant.DefaultTenantID, "1"), &jwt.BladeClaims{
		TenantID: tenant.DefaultTenantID,
		UserID:   1,
	})
	directCtx = tenant.WithTenant(directCtx, tenant.DefaultTenantID)
	_, err = srv.GetPanelStatus(directCtx, &v1.GetPanelStatusRequest{})
	require.NoError(t, err)
	require.Len(t, calls, 1)

	// 5. 新增生命周期契约鉴权：RevokeAccountSubscription / DeleteAccount / RevokeMySubscriptionLink。
	t.Run("LifecycleContractAuth", func(t *testing.T) {
		var allowPerms map[string]bool
		lifecycleSrv := New(contractAuthAccessStub{fn: func(_ context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
			if !allowPerms[req.GetPermission()] {
				return nil, status.Error(codes.PermissionDenied, "denied")
			}
			return &systemv1.ResolveBusinessAccessResponse{Allowed: true, AllData: true, UserId: 1, DeptId: 2}, nil
		}}, nil, nil)
		lifecycleInterceptor, err := NewVPNContractAuthInterceptor(lifecycleSrv.ContractAuthorizer())
		require.NoError(t, err)

		allowPerms = map[string]bool{v1.PermissionAccountState: true}
		_, err = lifecycleInterceptor(
			incomingContractCtx("100001", "1"),
			&v1.RevokeAccountSubscriptionRequest{AccountId: 101},
			&grpc.UnaryServerInfo{FullMethod: v1.VPNService_RevokeAccountSubscription_FullMethodName},
			func(context.Context, any) (any, error) { return &v1.AccountView{}, nil },
		)
		require.NoError(t, err)

		_, err = lifecycleInterceptor(
			incomingContractCtx("100001", "1"),
			&v1.DeleteAccountRequest{AccountId: 101},
			&grpc.UnaryServerInfo{FullMethod: v1.VPNService_DeleteAccount_FullMethodName},
			func(context.Context, any) (any, error) { return &v1.DeleteAccountResponse{}, nil },
		)
		require.Equal(t, codes.PermissionDenied, status.Code(err))

		allowPerms = map[string]bool{v1.PermissionAccountDelete: true}
		_, err = lifecycleInterceptor(
			incomingContractCtx("100001", "1"),
			&v1.DeleteAccountRequest{AccountId: 101},
			&grpc.UnaryServerInfo{FullMethod: v1.VPNService_DeleteAccount_FullMethodName},
			func(context.Context, any) (any, error) { return &v1.DeleteAccountResponse{}, nil },
		)
		require.NoError(t, err)

		// RevokeMySubscriptionLink 要求 ALL：缺少 vpn:subscription:link 必须拒绝。
		allowPerms = map[string]bool{v1.PermissionSubscriptionView: true}
		_, err = lifecycleInterceptor(
			incomingContractCtx("100001", "1"),
			&v1.RevokeMySubscriptionLinkRequest{},
			&grpc.UnaryServerInfo{FullMethod: v1.VPNService_RevokeMySubscriptionLink_FullMethodName},
			func(context.Context, any) (any, error) { return &v1.SubscriptionLink{}, nil },
		)
		require.Equal(t, codes.PermissionDenied, status.Code(err))

		allowPerms = map[string]bool{v1.PermissionSubscriptionView: true, v1.PermissionSubscriptionLink: true}
		_, err = lifecycleInterceptor(
			incomingContractCtx("100001", "1"),
			&v1.RevokeMySubscriptionLinkRequest{},
			&grpc.UnaryServerInfo{FullMethod: v1.VPNService_RevokeMySubscriptionLink_FullMethodName},
			func(context.Context, any) (any, error) { return &v1.SubscriptionLink{}, nil },
		)
		require.NoError(t, err)
	})
}
