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
	"slices"
	"testing"
	"time"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/contract"
	pkghealth "github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/jwt"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestSystemAndSettingsContractLoadAndPolicyCompile(t *testing.T) {
	reg, err := contract.Load(
		systemv1.File_api_proto_system_v1_system_proto,
		settingsv1.File_api_proto_settings_v1_settings_proto,
		mailv1.File_api_proto_mail_v1_mail_proto,
	)
	require.NoError(t, err)

	sysSvc, ok := reg.Service(systemv1.SystemService_ServiceDesc.ServiceName)
	require.True(t, ok)
	require.Len(t, sysSvc.Methods, 75)
	require.Equal(t, "system", sysSvc.LogicalService)
	require.Equal(t, "blade.rpc.system.access", sysSvc.DefaultRPCScope)
	require.Equal(t, contract.RpcIdentityUser, sysSvc.DefaultRPCIdentity)
	require.True(t, sysSvc.GatewayExposed)
	require.Equal(t, contract.BackendAuthGatewayDelegated, sysSvc.BackendAuthMode)

	setSvc, ok := reg.Service(settingsv1.SettingsService_ServiceDesc.ServiceName)
	require.True(t, ok)
	require.Len(t, setSvc.Methods, 8)

	mailSvc, ok := reg.Service(mailv1.MailService_ServiceDesc.ServiceName)
	require.True(t, ok)
	require.Len(t, mailSvc.Methods, 17)
	require.Equal(t, "system", mailSvc.LogicalService)
	require.Equal(t, "blade.rpc.system.mail-admin", mailSvc.DefaultRPCScope)
	require.Equal(t, contract.RpcIdentityUser, mailSvc.DefaultRPCIdentity)
	require.Equal(t, contract.BackendAuthGatewayDelegated, mailSvc.BackendAuthMode)

	// 验证 ListVPNOptions 5 条绑定各自精确权限覆写
	expectedVPNPerms := map[string]string{
		"/blade-vpn/accounts/bind/tenants":        "vpn:account:bind",
		"/blade-vpn/accounts/bind/users":          "vpn:account:bind",
		"/blade-vpn/accounts/manage/create/users": "vpn:account:create",
		"/blade-vpn/panel/tenant-options":         "vpn:panel:plan-view",
		"/blade-vpn/subscriptions/grant/users":    "vpn:subscription:grant",
	}
	foundVPN := make(map[string]bool, len(expectedVPNPerms))
	for _, route := range reg.HTTPRoutes() {
		if route.Method.FullMethod != systemv1.SystemService_ListVPNOptions_FullMethodName {
			continue
		}
		expPerm, exists := expectedVPNPerms[route.Binding.Path]
		require.True(t, exists, "unexpected ListVPNOptions route %s", route.Binding.Path)
		foundVPN[route.Binding.Path] = true
		effAuth := route.EffectiveAuth()
		require.Equal(t, contract.AccessPermission, effAuth.Access)
		require.Equal(t, []string{expPerm}, effAuth.Permissions)
		require.Equal(t, contract.PermissionModeAny, effAuth.PermissionMode)
		require.True(t, effAuth.ExactPermission)
		require.True(t, route.Binding.CustomHandler)
		require.Equal(t, contract.JsonNamingCamelCase, route.Binding.JsonNaming)
		require.True(t, route.Binding.NoStore)
		require.True(t, route.Binding.OmitAuditPayload)
		require.EqualValues(t, 4096, route.Binding.MaxBodyBytes)
	}
	require.Len(t, foundVPN, 5)

	// 验证契约编译产出的 SystemService 与 SettingsService RPC 策略规则
	rules, err := reg.CompileRPCPolicies(nil)
	require.NoError(t, err)

	findExactRule := func(fullMethod string) (contract.PolicyRule, bool) {
		for _, r := range rules {
			if slices.Contains(r.Methods, fullMethod) {
				return r, true
			}
		}
		return contract.PolicyRule{}, false
	}

	getUserRule, ok := findExactRule(systemv1.SystemService_GetUser_FullMethodName)
	require.True(t, ok)
	require.Equal(t, "either", getUserRule.Identity)
	require.Equal(t, "blade.rpc.system.identity", getUserRule.Scope)
	require.Equal(t, []string{"ai", "auth", "commerce", "desk", "gateway", "vpn"}, getUserRule.Callers)

	getTenantRule, ok := findExactRule(systemv1.SystemService_GetTenant_FullMethodName)
	require.True(t, ok)
	require.Equal(t, "either", getTenantRule.Identity)
	require.Equal(t, "blade.rpc.system.access", getTenantRule.Scope)
	require.Equal(t, []string{"auth", "gateway"}, getTenantRule.Callers)

	reportRule, ok := findExactRule(systemv1.SystemService_GetDepartmentMonthlyReport_FullMethodName)
	require.True(t, ok)
	require.Equal(t, "user", reportRule.Identity)
	require.Equal(t, "blade.rpc.system.report", reportRule.Scope)
	require.Equal(t, []string{"desk"}, reportRule.Callers)

	bizAccessRule, ok := findExactRule(systemv1.SystemService_ResolveBusinessAccess_FullMethodName)
	require.True(t, ok)
	require.Equal(t, "user", bizAccessRule.Identity)
	require.Equal(t, "blade.rpc.system.business-access", bizAccessRule.Scope)
	require.Equal(t, []string{"commerce", "gateway", "vpn"}, bizAccessRule.Callers)

	refLabelsRule, ok := findExactRule(systemv1.SystemService_ResolveReferencedUserLabels_FullMethodName)
	require.True(t, ok)
	require.Equal(t, "user", refLabelsRule.Identity)
	require.Equal(t, "blade.rpc.system.reference-labels", refLabelsRule.Scope)
	require.Equal(t, []string{"commerce", "gateway", "vpn"}, refLabelsRule.Callers)

	commerceUsersRule, ok := findExactRule(systemv1.SystemService_ListCommerceUsers_FullMethodName)
	require.True(t, ok)
	require.Equal(t, "either", commerceUsersRule.Identity)
	require.Equal(t, "blade.rpc.system.commerce-roster", commerceUsersRule.Scope)
	require.Equal(t, []string{"commerce"}, commerceUsersRule.Callers)

	notifRecipientsRule, ok := findExactRule(systemv1.SystemService_ResolveNotificationRecipients_FullMethodName)
	require.True(t, ok)
	require.Equal(t, "machine", notifRecipientsRule.Identity)
	require.Equal(t, "blade.rpc.system.notification-recipients", notifRecipientsRule.Scope)
	require.Equal(t, []string{"commerce", "desk"}, notifRecipientsRule.Callers)

	sysWildcard, ok := findExactRule("/" + systemv1.SystemService_ServiceDesc.ServiceName + "/*")
	require.True(t, ok)
	require.Equal(t, "user", sysWildcard.Identity)
	require.Equal(t, "blade.rpc.system.access", sysWildcard.Scope)
	require.Equal(t, []string{"gateway"}, sysWildcard.Callers)

	runtimeSettingRule, ok := findExactRule(settingsv1.SettingsService_GetRuntimeSetting_FullMethodName)
	require.True(t, ok)
	require.Equal(t, "either", runtimeSettingRule.Identity)
	require.Equal(t, "blade.rpc.system.runtime-settings", runtimeSettingRule.Scope)
	require.Equal(t, []string{"auth", "commerce", "vpn"}, runtimeSettingRule.Callers)

	runtimeAuthSecRule, ok := findExactRule(settingsv1.SettingsService_GetRuntimeAuthSecurityPolicy_FullMethodName)
	require.True(t, ok)
	require.Equal(t, "either", runtimeAuthSecRule.Identity)
	require.Equal(t, "blade.rpc.system.runtime-settings", runtimeAuthSecRule.Scope)
	require.Equal(t, []string{"auth"}, runtimeAuthSecRule.Callers)

	publicSiteRule, ok := findExactRule(settingsv1.SettingsService_GetPublicSiteConfig_FullMethodName)
	require.True(t, ok)
	require.Equal(t, "either", publicSiteRule.Identity)
	require.Equal(t, "blade.rpc.system.manage-settings", publicSiteRule.Scope)
	require.Equal(t, []string{"gateway"}, publicSiteRule.Callers)

	managedSettingRule, ok := findExactRule(settingsv1.SettingsService_GetManagedSetting_FullMethodName)
	require.True(t, ok)
	require.True(t, slices.Contains(managedSettingRule.Methods, settingsv1.SettingsService_UpdateManagedSetting_FullMethodName))
	require.Equal(t, "user", managedSettingRule.Identity)
	require.Equal(t, "blade.rpc.system.manage-settings", managedSettingRule.Scope)
	require.Equal(t, []string{"commerce", "gateway"}, managedSettingRule.Callers)

	mailSendRule, ok := findExactRule(mailv1.MailService_SendMail_FullMethodName)
	require.True(t, ok)
	require.Equal(t, "machine", mailSendRule.Identity)
	require.Equal(t, "blade.rpc.system.mail-dispatch", mailSendRule.Scope)
	require.Equal(t, []string{"auth", "desk"}, mailSendRule.Callers)

	mailStatusRule, ok := findExactRule(mailv1.MailService_GetRuntimeStatus_FullMethodName)
	require.True(t, ok)
	require.Equal(t, "machine", mailStatusRule.Identity)
	require.Equal(t, "blade.rpc.system.mail-dispatch", mailStatusRule.Scope)
	require.Equal(t, []string{"auth"}, mailStatusRule.Callers)

	notifTargetsRule, ok := findExactRule(systemv1.SystemService_ResolveNotificationTargets_FullMethodName)
	require.True(t, ok)
	require.Equal(t, "machine", notifTargetsRule.Identity)
	require.Equal(t, "blade.rpc.system.notif-targets", notifTargetsRule.Scope)
	require.Equal(t, []string{"desk"}, notifTargetsRule.Callers)

	mailAdminWildcard, ok := findExactRule("/" + mailv1.MailService_ServiceDesc.ServiceName + "/*")
	require.True(t, ok)
	require.Equal(t, "user", mailAdminWildcard.Identity)
	require.Equal(t, "blade.rpc.system.mail-admin", mailAdminWildcard.Scope)
	require.Equal(t, []string{"gateway"}, mailAdminWildcard.Callers)
}

func TestNewSystemContractAuthInterceptor(t *testing.T) {
	ic, err := NewSystemContractAuthInterceptor()
	require.NoError(t, err)

	userMD := metadata.Pairs(
		pkgrpc.MetadataTenantID, "000000",
		pkgrpc.MetadataUserID, "1001",
		pkgrpc.MetadataDeptID, "2002",
		pkgrpc.MetadataRoleID, "3003,3004",
		pkgrpc.MetadataRoleName, "administrator",
		pkgrpc.MetadataAccount, "admin",
		pkgrpc.MetadataUserName, "系统管理员",
		pkgrpc.MetadataNickName, "管理员",
	)
	userCtx := metadata.NewIncomingContext(t.Context(), userMD)

	// 1. SystemService 与 SettingsService 在携带合法 GATEWAY_DELEGATED 用户上下文时放行并还原完整 Claims
	for _, fullMethod := range []string{
		systemv1.SystemService_GetUser_FullMethodName,
		systemv1.SystemService_GetTenant_FullMethodName,
		systemv1.SystemService_ListUsers_FullMethodName,
		systemv1.SystemService_SaveUser_FullMethodName,
		systemv1.SystemService_ListVPNOptions_FullMethodName,
		systemv1.SystemService_ResolveBusinessAccess_FullMethodName,
		systemv1.SystemService_GetDepartmentMonthlyReport_FullMethodName,
		systemv1.SystemService_ListCommerceUsers_FullMethodName,
		systemv1.SystemService_ResolveReferencedUserLabels_FullMethodName,
		settingsv1.SettingsService_GetRuntimeSetting_FullMethodName,
		settingsv1.SettingsService_GetManagedSetting_FullMethodName,
		settingsv1.SettingsService_UpdateManagedSetting_FullMethodName,
		mailv1.MailService_GetMailOverview_FullMethodName,
		mailv1.MailService_SaveMailChannel_FullMethodName,
		mailv1.MailService_SaveMailTemplate_FullMethodName,
		mailv1.MailService_ListMailDeliveryLogs_FullMethodName,
	} {
		called := false
		_, err := ic(userCtx, nil, &grpc.UnaryServerInfo{FullMethod: fullMethod}, func(ctx context.Context, req any) (any, error) {
			called = true
			require.Equal(t, "000000", tenant.FromTenant(ctx))
			claims := jwt.FromClaims(ctx)
			require.NotNil(t, claims)
			require.EqualValues(t, 1001, claims.UserID)
			require.EqualValues(t, 2002, claims.DeptID)
			require.Equal(t, "3003,3004", claims.RoleID)
			require.Equal(t, "administrator", claims.RoleName)
			require.Equal(t, "admin", claims.Account)
			require.Equal(t, "系统管理员", claims.UserName)
			require.Equal(t, "管理员", claims.NickName)
			return "ok", nil
		})
		require.NoError(t, err, fullMethod)
		require.True(t, called, fullMethod)
	}

	// 2. USER 方法缺少用户身份时返回 Unauthenticated
	noUserCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(pkgrpc.MetadataTenantID, "000000"))
	for _, fullMethod := range []string{
		systemv1.SystemService_ListUsers_FullMethodName,
		systemv1.SystemService_SaveUser_FullMethodName,
		systemv1.SystemService_ResolveBusinessAccess_FullMethodName,
		systemv1.SystemService_GetDepartmentMonthlyReport_FullMethodName,
		systemv1.SystemService_ResolveReferencedUserLabels_FullMethodName,
		settingsv1.SettingsService_GetManagedSetting_FullMethodName,
		settingsv1.SettingsService_UpdateManagedSetting_FullMethodName,
		mailv1.MailService_GetMailOverview_FullMethodName,
		mailv1.MailService_SaveMailChannel_FullMethodName,
		mailv1.MailService_SaveMailTemplate_FullMethodName,
		mailv1.MailService_ListMailDeliveryLogs_FullMethodName,
	} {
		_, err := ic(noUserCtx, nil, &grpc.UnaryServerInfo{FullMethod: fullMethod}, func(context.Context, any) (any, error) {
			t.Fatalf("%s should reject call without user identity", fullMethod)
			return nil, nil
		})
		require.Equal(t, codes.Unauthenticated, status.Code(err), fullMethod)
	}

	// 3. EITHER 方法无用户且无已认证机器调用方时拒绝 (PermissionDenied)
	for _, fullMethod := range []string{
		systemv1.SystemService_GetUser_FullMethodName,
		systemv1.SystemService_GetTenant_FullMethodName,
		systemv1.SystemService_ListCommerceUsers_FullMethodName,
		settingsv1.SettingsService_GetRuntimeSetting_FullMethodName,
	} {
		_, err := ic(noUserCtx, nil, &grpc.UnaryServerInfo{FullMethod: fullMethod}, func(context.Context, any) (any, error) {
			t.Fatalf("%s without user or authenticated machine caller should be denied", fullMethod)
			return nil, nil
		})
		require.Equal(t, codes.PermissionDenied, status.Code(err), fullMethod)
	}

	// 3.5. MACHINE 方法禁止用户委托且拒绝未认证调用方 (PermissionDenied)
	for _, fullMethod := range []string{
		systemv1.SystemService_ResolveNotificationRecipients_FullMethodName,
		mailv1.MailService_SendMail_FullMethodName,
		mailv1.MailService_GetRuntimeStatus_FullMethodName,
	} {
		for _, ctxCase := range []context.Context{userCtx, noUserCtx} {
			_, err := ic(ctxCase, nil, &grpc.UnaryServerInfo{FullMethod: fullMethod}, func(context.Context, any) (any, error) {
				t.Fatalf("%s should reject user or unauthenticated caller", fullMethod)
				return nil, nil
			})
			require.Equal(t, codes.PermissionDenied, status.Code(err), fullMethod)
		}
	}

	// 4. 未声明方法与未声明服务 Fail-Closed 拒绝 (PermissionDenied)
	for _, undeclared := range []string{
		"/system.v1.SystemService/Unknown",
		"/settings.v1.SettingsService/Unknown",
		"/mail.v1.MailService/Unknown",
		"/unknown.v1.UnregisteredService/Ping",
	} {
		_, err := ic(userCtx, nil, &grpc.UnaryServerInfo{FullMethod: undeclared}, func(context.Context, any) (any, error) {
			t.Fatalf("undeclared method %s should be denied", undeclared)
			return nil, nil
		})
		require.Equal(t, codes.PermissionDenied, status.Code(err), undeclared)
	}

	// 5. gRPC 健康探针默认放行
	healthCalled := false
	_, err = ic(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"}, func(context.Context, any) (any, error) {
		healthCalled = true
		return "SERVING", nil
	})
	require.NoError(t, err)
	require.True(t, healthCalled)
}

// TestSystemContractAuth_CallerAndIdentityEnforced 在隔离进程中启用真实 TLS 与 OAuth2 机器认证，
// 验证 SystemService 与 SettingsService 的 USER / EITHER / MACHINE 调用方边界与 Fail-Closed 行为。
func TestSystemContractAuth_CallerAndIdentityEnforced(t *testing.T) {
	caCertPEM, _, srvCertPEM, srvKeyPEM := generateSystemTestTLSBundle(t, "service-system")
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	jwksCaPEM, _, jwksSrvCertPEM, jwksSrvKeyPEM := generateSystemTestTLSBundle(t, "127.0.0.1")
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
		systemv1.File_api_proto_system_v1_system_proto,
		settingsv1.File_api_proto_settings_v1_settings_proto,
		mailv1.File_api_proto_mail_v1_mail_proto,
	)
	require.NoError(t, err)
	rules, err := reg.CompileRPCPolicies(nil)
	require.NoError(t, err)

	issuer := jwksSrv.URL + "/"
	sharedJSON, err := json.Marshal(map[string]any{
		"CA":       string(combinedCA),
		"Issuer":   issuer,
		"Policies": rules,
		"Clients": map[string]string{
			"gateway":  "client-gateway",
			"auth":     "client-auth",
			"commerce": "client-commerce",
			"vpn":      "client-vpn",
			"desk":     "client-desk",
			"ai":       "client-ai",
			"unknown":  "client-unknown",
		},
	})
	require.NoError(t, err)
	credJSON, err := json.Marshal(map[string]string{
		"Certificate": string(srvCertPEM),
		"PrivateKey":  string(srvKeyPEM),
	})
	require.NoError(t, err)
	rpctest.ConfigureTestNacosSecurity(t, pkgconfig.ProfileProd, "system", true, sharedJSON, credJSON)

	authInterceptor, err := NewSystemContractAuthInterceptor()
	require.NoError(t, err)

	capSys := &contractCaptureSystemServer{}
	capSet := &contractCaptureSettingsServer{}
	capMail := &contractCaptureMailServer{}
	grpcServer := pkgrpc.NewServer(grpc.ChainUnaryInterceptor(authInterceptor))
	systemv1.RegisterSystemServiceServer(grpcServer, capSys)
	settingsv1.RegisterSettingsServiceServer(grpcServer, capSet)
	mailv1.RegisterMailServiceServer(grpcServer, capMail)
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
		ServerName: "service-system",
	})
	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(creds))
	require.NoError(t, err)
	defer conn.Close()

	sysClient := systemv1.NewSystemServiceClient(conn)
	setClient := settingsv1.NewSettingsServiceClient(conn)
	mailClient := mailv1.NewMailServiceClient(conn)

	signMachineToken := func(clientID string, scopes ...string) string {
		now := time.Now()
		return signSystemRS256JWT(t, rsaKey, "test-k1", map[string]any{
			"iss":       issuer,
			"sub":       clientID,
			"aud":       []string{"service-system"},
			"iat":       now.Add(-10 * time.Second).Unix(),
			"exp":       now.Add(2 * time.Minute).Unix(),
			"client_id": clientID,
			"scp":       scopes,
		})
	}

	gatewayTok := signMachineToken("client-gateway", jwt.RPCMachineScope, "blade.rpc.system.access", "blade.rpc.system.identity", "blade.rpc.system.business-access", "blade.rpc.system.manage-settings", "blade.rpc.system.mail-admin", jwt.RPCTenantScope("000000"))
	authTok := signMachineToken("client-auth", jwt.RPCMachineScope, "blade.rpc.system.access", "blade.rpc.system.identity", "blade.rpc.system.mail-dispatch", jwt.RPCTenantScope("000000"))
	vpnTok := signMachineToken("client-vpn", jwt.RPCMachineScope, "blade.rpc.system.identity", "blade.rpc.system.business-access", "blade.rpc.system.runtime-settings", jwt.RPCTenantScope("000000"))
	commerceTok := signMachineToken("client-commerce", jwt.RPCMachineScope, "blade.rpc.system.identity", "blade.rpc.system.business-access", "blade.rpc.system.commerce-roster", "blade.rpc.system.manage-settings", "blade.rpc.system.notification-recipients", jwt.RPCTenantScope("000000"))
	deskTok := signMachineToken("client-desk", jwt.RPCMachineScope, "blade.rpc.system.identity", "blade.rpc.system.report", "blade.rpc.system.notification-recipients", jwt.RPCTenantScope("000000"))
	aiTok := signMachineToken("client-ai", jwt.RPCMachineScope, "blade.rpc.system.identity", jwt.RPCTenantScope("000000"))
	unknownTok := signMachineToken("client-unknown", jwt.RPCMachineScope, "blade.rpc.system.access", "blade.rpc.system.identity", jwt.RPCTenantScope("000000"))

	withBearer := func(ctx context.Context, tok string) context.Context {
		return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+tok)
	}
	tenantCtx := tenant.WithTenant(t.Context(), "000000")
	userCtx := jwt.WithClaims(tenantCtx, &jwt.BladeClaims{
		TenantID: "000000", UserID: 1001, DeptID: 42, RoleID: "1", RoleName: "administrator", Account: "admin",
	})

	// 1. GetUser (EITHER): 允许 vpn 纯机器调用、允许 gateway/ai/auth/commerce/desk 用户委托调用，拒绝 unknown
	capSys.lastClaims = nil
	_, err = sysClient.GetUser(withBearer(tenantCtx, vpnTok), &systemv1.GetUserRequest{UserId: 1001, IdentityOnly: true})
	require.NoError(t, err)
	require.Nil(t, capSys.lastClaims)

	for _, tok := range []string{gatewayTok, authTok, commerceTok, deskTok, aiTok} {
		capSys.lastClaims = nil
		_, err = sysClient.GetUser(withBearer(userCtx, tok), &systemv1.GetUserRequest{UserId: 1001})
		require.NoError(t, err)
		require.NotNil(t, capSys.lastClaims)
		require.EqualValues(t, 1001, capSys.lastClaims.UserID)
		require.EqualValues(t, 42, capSys.lastClaims.DeptID)
	}
	_, err = sysClient.GetUser(withBearer(userCtx, unknownTok), &systemv1.GetUserRequest{UserId: 1001})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 2. GetTenant (EITHER): 仅允许 auth 与 gateway，拒绝 vpn
	_, err = sysClient.GetTenant(withBearer(userCtx, authTok), &systemv1.GetTenantRequest{TenantId: "000000"})
	require.NoError(t, err)
	_, err = sysClient.GetTenant(withBearer(tenantCtx, gatewayTok), &systemv1.GetTenantRequest{TenantId: "000000"})
	require.NoError(t, err)
	_, err = sysClient.GetTenant(withBearer(userCtx, vpnTok), &systemv1.GetTenantRequest{TenantId: "000000"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 3. ResolveBusinessAccess (USER): 允许 commerce/vpn/gateway 用户态，拒绝 ai 与纯机器调用
	for _, tok := range []string{commerceTok, vpnTok, gatewayTok} {
		_, err = sysClient.ResolveBusinessAccess(withBearer(userCtx, tok), &systemv1.ResolveBusinessAccessRequest{Permission: "commerce:order:view"})
		require.NoError(t, err)
	}
	_, err = sysClient.ResolveBusinessAccess(withBearer(userCtx, aiTok), &systemv1.ResolveBusinessAccessRequest{Permission: "commerce:order:view"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = sysClient.ResolveBusinessAccess(withBearer(tenantCtx, commerceTok), &systemv1.ResolveBusinessAccessRequest{Permission: "commerce:order:view"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 4. ListCommerceUsers (EITHER): 仅允许 commerce（机器或用户态），拒绝 gateway 与 vpn
	_, err = sysClient.ListCommerceUsers(withBearer(tenantCtx, commerceTok), &systemv1.ListCommerceUsersRequest{})
	require.NoError(t, err)
	_, err = sysClient.ListCommerceUsers(withBearer(userCtx, commerceTok), &systemv1.ListCommerceUsersRequest{})
	require.NoError(t, err)
	_, err = sysClient.ListCommerceUsers(withBearer(userCtx, gatewayTok), &systemv1.ListCommerceUsersRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 5. GetDepartmentMonthlyReport (USER): 仅允许 desk 用户态，拒绝 commerce 与纯机器调用
	_, err = sysClient.GetDepartmentMonthlyReport(withBearer(userCtx, deskTok), &systemv1.DepartmentMonthlyReportRequest{Month: "2026-11"})
	require.NoError(t, err)
	_, err = sysClient.GetDepartmentMonthlyReport(withBearer(tenantCtx, deskTok), &systemv1.DepartmentMonthlyReportRequest{Month: "2026-11"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = sysClient.GetDepartmentMonthlyReport(withBearer(userCtx, commerceTok), &systemv1.DepartmentMonthlyReportRequest{Month: "2026-11"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 6. 普通网关通配方法 ListUsers (USER): 允许 gateway 用户态，拒绝 commerce
	_, err = sysClient.ListUsers(withBearer(userCtx, gatewayTok), &systemv1.ListUsersRequest{})
	require.NoError(t, err)
	_, err = sysClient.ListUsers(withBearer(userCtx, commerceTok), &systemv1.ListUsersRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 6.5. ResolveNotificationRecipients (MACHINE): 仅允许 commerce/desk 纯机器调用，拒绝用户态与非白名单服务
	for _, tok := range []string{commerceTok, deskTok} {
		_, err = sysClient.ResolveNotificationRecipients(withBearer(tenantCtx, tok), &systemv1.ResolveNotificationRecipientsRequest{
			TenantId:   "000000",
			Permission: "commerce:payment:refund",
		})
		require.NoError(t, err)
	}
	_, err = sysClient.ResolveNotificationRecipients(withBearer(userCtx, commerceTok), &systemv1.ResolveNotificationRecipientsRequest{
		TenantId:   "000000",
		Permission: "commerce:payment:refund",
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	for _, tok := range []string{gatewayTok, vpnTok, aiTok} {
		_, err = sysClient.ResolveNotificationRecipients(withBearer(tenantCtx, tok), &systemv1.ResolveNotificationRecipientsRequest{
			TenantId:   "000000",
			Permission: "commerce:payment:refund",
		})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	}

	// 7. SettingsService 一并受控：GetRuntimeSetting 允许 vpn 机器态，GetManagedSetting 仅允许 commerce/gateway 用户态
	_, err = setClient.GetRuntimeSetting(withBearer(tenantCtx, vpnTok), &settingsv1.GetRuntimeSettingRequest{Key: "vpn.test"})
	require.NoError(t, err)
	_, err = setClient.GetManagedSetting(withBearer(userCtx, commerceTok), &settingsv1.GetManagedSettingRequest{Key: "vpn.test"})
	require.NoError(t, err)
	_, err = setClient.GetManagedSetting(withBearer(userCtx, vpnTok), &settingsv1.GetManagedSettingRequest{Key: "vpn.test"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 8. MailService 一并受控：管理接口仅允许 gateway 用户态，SendMail/GetRuntimeStatus 仅允许 auth 纯机器态
	_, err = mailClient.GetMailOverview(withBearer(userCtx, gatewayTok), &mailv1.GetMailOverviewRequest{})
	require.NoError(t, err)
	_, err = mailClient.GetMailOverview(withBearer(tenantCtx, gatewayTok), &mailv1.GetMailOverviewRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = mailClient.GetMailOverview(withBearer(userCtx, authTok), &mailv1.GetMailOverviewRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	_, err = mailClient.GetRuntimeStatus(withBearer(tenantCtx, authTok), &mailv1.GetRuntimeStatusRequest{TenantId: "000000"})
	require.NoError(t, err)
	_, err = mailClient.SendMail(withBearer(tenantCtx, authTok), &mailv1.SendMailRequest{TenantId: "000000", SceneCode: "auth.login_code", To: "u@example.com"})
	require.NoError(t, err)
	// auth 携带用户态调用 MACHINE 接口被拒绝
	_, err = mailClient.SendMail(withBearer(userCtx, authTok), &mailv1.SendMailRequest{TenantId: "000000", SceneCode: "auth.login_code", To: "u@example.com"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	// gateway/commerce/vpn/unknown 调用 SendMail 与 GetRuntimeStatus 均被拒绝
	for _, tok := range []string{gatewayTok, commerceTok, vpnTok, unknownTok} {
		_, err = mailClient.SendMail(withBearer(tenantCtx, tok), &mailv1.SendMailRequest{TenantId: "000000", SceneCode: "auth.login_code", To: "u@example.com"})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
		_, err = mailClient.GetRuntimeStatus(withBearer(tenantCtx, tok), &mailv1.GetRuntimeStatusRequest{TenantId: "000000"})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	}
}

type contractCaptureSystemServer struct {
	systemv1.UnimplementedSystemServiceServer
	lastClaims *jwt.BladeClaims
}

func (s *contractCaptureSystemServer) capture(ctx context.Context) {
	if c := jwt.FromClaims(ctx); c != nil {
		cp := *c
		s.lastClaims = &cp
	}
}

func (s *contractCaptureSystemServer) GetUser(ctx context.Context, _ *systemv1.GetUserRequest) (*systemv1.GetUserResponse, error) {
	s.capture(ctx)
	return &systemv1.GetUserResponse{}, nil
}

func (s *contractCaptureSystemServer) GetTenant(ctx context.Context, _ *systemv1.GetTenantRequest) (*systemv1.GetTenantResponse, error) {
	s.capture(ctx)
	return &systemv1.GetTenantResponse{}, nil
}

func (s *contractCaptureSystemServer) ListUsers(ctx context.Context, _ *systemv1.ListUsersRequest) (*systemv1.ListUsersResponse, error) {
	s.capture(ctx)
	return &systemv1.ListUsersResponse{}, nil
}

func (s *contractCaptureSystemServer) ResolveBusinessAccess(ctx context.Context, _ *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
	s.capture(ctx)
	return &systemv1.ResolveBusinessAccessResponse{Allowed: true}, nil
}

func (s *contractCaptureSystemServer) ListCommerceUsers(ctx context.Context, _ *systemv1.ListCommerceUsersRequest) (*systemv1.ListCommerceUsersResponse, error) {
	s.capture(ctx)
	return &systemv1.ListCommerceUsersResponse{}, nil
}

func (s *contractCaptureSystemServer) GetDepartmentMonthlyReport(ctx context.Context, _ *systemv1.DepartmentMonthlyReportRequest) (*systemv1.DepartmentMonthlyReportResponse, error) {
	s.capture(ctx)
	return &systemv1.DepartmentMonthlyReportResponse{}, nil
}

func (s *contractCaptureSystemServer) ResolveNotificationRecipients(ctx context.Context, _ *systemv1.ResolveNotificationRecipientsRequest) (*systemv1.ResolveNotificationRecipientsResponse, error) {
	s.capture(ctx)
	return &systemv1.ResolveNotificationRecipientsResponse{}, nil
}

type contractCaptureSettingsServer struct {
	settingsv1.UnimplementedSettingsServiceServer
}

func (s *contractCaptureSettingsServer) GetRuntimeSetting(_ context.Context, _ *settingsv1.GetRuntimeSettingRequest) (*settingsv1.GetRuntimeSettingResponse, error) {
	return &settingsv1.GetRuntimeSettingResponse{}, nil
}

func (s *contractCaptureSettingsServer) GetManagedSetting(_ context.Context, _ *settingsv1.GetManagedSettingRequest) (*settingsv1.GetManagedSettingResponse, error) {
	return &settingsv1.GetManagedSettingResponse{}, nil
}

type contractCaptureMailServer struct {
	mailv1.UnimplementedMailServiceServer
}

func (s *contractCaptureMailServer) GetMailOverview(_ context.Context, _ *mailv1.GetMailOverviewRequest) (*mailv1.MailOverview, error) {
	return &mailv1.MailOverview{}, nil
}

func (s *contractCaptureMailServer) GetRuntimeStatus(_ context.Context, _ *mailv1.GetRuntimeStatusRequest) (*mailv1.GetRuntimeStatusResponse, error) {
	return &mailv1.GetRuntimeStatusResponse{}, nil
}

func (s *contractCaptureMailServer) SendMail(_ context.Context, _ *mailv1.SendMailRequest) (*mailv1.SendMailResponse, error) {
	return &mailv1.SendMailResponse{}, nil
}

func signSystemRS256JWT(t *testing.T, key *rsa.PrivateKey, kid string, claims map[string]any) string {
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

func generateSystemTestTLSBundle(t *testing.T, dnsOrIP string) (caPEM []byte, caKey *rsa.PrivateKey, certPEM []byte, keyPEM []byte) {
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
	return caPEM, caKey, certPEM, keyPEM
}

func TestSystemContractAuthPlatformOnlyMethods(t *testing.T) {
	ic, err := NewSystemContractAuthInterceptor()
	require.NoError(t, err)

	tenantUserCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(
		pkgrpc.MetadataTenantID, "100001",
		pkgrpc.MetadataUserID, "1001",
		pkgrpc.MetadataRoleID, "3003",
		pkgrpc.MetadataRoleName, "administrator",
	))
	platformUserCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(
		pkgrpc.MetadataTenantID, tenant.DefaultTenantID,
		pkgrpc.MetadataUserID, "1001",
		pkgrpc.MetadataRoleID, "3003",
		pkgrpc.MetadataRoleName, "administrator",
	))

	platformOnlyMethods := []string{
		systemv1.SystemService_ListTenants_FullMethodName,
		systemv1.SystemService_SaveTenant_FullMethodName,
		systemv1.SystemService_DeleteTenants_FullMethodName,
		systemv1.SystemService_SaveMenu_FullMethodName,
		systemv1.SystemService_DeleteMenus_FullMethodName,
		systemv1.SystemService_SaveDict_FullMethodName,
		systemv1.SystemService_DeleteDicts_FullMethodName,
		systemv1.SystemService_SaveRegion_FullMethodName,
		systemv1.SystemService_DeleteRegions_FullMethodName,
	}
	for _, m := range platformOnlyMethods {
		_, err := ic(tenantUserCtx, nil, &grpc.UnaryServerInfo{FullMethod: m}, func(ctx context.Context, req any) (any, error) {
			return "ok", nil
		})
		require.Equal(t, codes.PermissionDenied, status.Code(err), m)

		_, err = ic(platformUserCtx, nil, &grpc.UnaryServerInfo{FullMethod: m}, func(ctx context.Context, req any) (any, error) {
			return "ok", nil
		})
		require.NoError(t, err, m)
	}

	// 保持普通租户可读的字典、区划与本租户详情接口继续放行。
	for _, m := range []string{
		systemv1.SystemService_GetTenant_FullMethodName,
		systemv1.SystemService_ListDicts_FullMethodName,
		systemv1.SystemService_GetRegionTree_FullMethodName,
		systemv1.SystemService_ListRegions_FullMethodName,
	} {
		_, err := ic(tenantUserCtx, nil, &grpc.UnaryServerInfo{FullMethod: m}, func(ctx context.Context, req any) (any, error) {
			return "ok", nil
		})
		require.NoError(t, err, m)
	}
}

func TestSystemServer_GetTenantGatewayCrossTenantBoundary(t *testing.T) {
	realSys, db, _ := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.Tenant{}))
	ctx000 := tenant.WithTenant(t.Context(), tenant.DefaultTenantID)
	require.NoError(t, db.WithContext(ctx000).Create(&[]model.Tenant{
		{ID: 1, TenantID: tenant.DefaultTenantID, TenantName: "管理租户", Status: 1},
		{ID: 2, TenantID: "100001", TenantName: "业务租户", Status: 1},
	}).Error)
	require.NoError(t, db.WithContext(ctx000).Create(&model.Role{ID: 100, RoleName: "平台超管", RoleAlias: "administrator", DataScopeType: 1}).Error)
	require.NoError(t, db.WithContext(ctx000).Create(&model.User{ID: 101, Account: "padmin", RoleID: "100", Status: 1}).Error)

	caCertPEM, _, srvCertPEM, srvKeyPEM := generateSystemTestTLSBundle(t, "service-system")
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	jwksCaPEM, _, jwksSrvCertPEM, jwksSrvKeyPEM := generateSystemTestTLSBundle(t, "127.0.0.1")
	combinedCA := append(append([]byte{}, caCertPEM...), jwksCaPEM...)
	jwksPair, err := tls.X509KeyPair(jwksSrvCertPEM, jwksSrvKeyPEM)
	require.NoError(t, err)

	jwksSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(jwt.JSONWebKeySet{
			Keys: []jwt.JSONWebKey{{
				Kid: "gt-k1", Kty: "RSA", Use: "sig", Alg: "RS256",
				N: base64.RawURLEncoding.EncodeToString(rsaKey.N.Bytes()),
				E: base64.RawURLEncoding.EncodeToString(big.NewInt(int64(rsaKey.E)).Bytes()),
			}},
		})
	}))
	jwksSrv.TLS = &tls.Config{Certificates: []tls.Certificate{jwksPair}}
	jwksSrv.StartTLS()
	defer jwksSrv.Close()

	reg, err := contract.Load(
		systemv1.File_api_proto_system_v1_system_proto,
		settingsv1.File_api_proto_settings_v1_settings_proto,
		mailv1.File_api_proto_mail_v1_mail_proto,
	)
	require.NoError(t, err)
	rules, err := reg.CompileRPCPolicies(nil)
	require.NoError(t, err)

	issuer := jwksSrv.URL + "/"
	sharedJSON, err := json.Marshal(map[string]any{
		"CA":       string(combinedCA),
		"Issuer":   issuer,
		"Policies": rules,
		"Clients":  map[string]string{"gateway": "client-gateway"},
	})
	require.NoError(t, err)
	credJSON, err := json.Marshal(map[string]string{"Certificate": string(srvCertPEM), "PrivateKey": string(srvKeyPEM)})
	require.NoError(t, err)
	rpctest.ConfigureTestNacosSecurity(t, pkgconfig.ProfileProd, "system", true, sharedJSON, credJSON)

	ic, err := NewSystemContractAuthInterceptor()
	require.NoError(t, err)
	grpcServer := pkgrpc.NewServer(grpc.ChainUnaryInterceptor(ic))
	systemv1.RegisterSystemServiceServer(grpcServer, realSys)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()
	go func() { _ = grpcServer.Serve(lis) }()
	defer grpcServer.Stop()

	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(combinedCA))
	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: "service-system",
	})))
	require.NoError(t, err)
	defer conn.Close()
	client := systemv1.NewSystemServiceClient(conn)

	now := time.Now()
	gwTok := signSystemRS256JWT(t, rsaKey, "gt-k1", map[string]any{
		"iss": issuer, "sub": "client-gateway", "aud": []string{"service-system"},
		"iat": now.Add(-10 * time.Second).Unix(), "exp": now.Add(2 * time.Minute).Unix(),
		"client_id": "client-gateway", "scp": []string{jwt.RPCMachineScope, "blade.rpc.system.access", jwt.RPCTenantScope("000000"), jwt.RPCTenantScope("100001")},
	})
	callCtx := func(tid string, uid int64) context.Context {
		c := jwt.WithClaims(tenant.WithTenant(t.Context(), tid), &jwt.BladeClaims{TenantID: tid, UserID: uid, RoleName: "administrator"})
		return metadata.AppendToOutgoingContext(c, "authorization", "Bearer "+gwTok)
	}

	// 1. 100001 租户通过 gateway 跨租户读取 000000 必须被拒绝
	_, err = client.GetTenant(callCtx("100001", 1), &systemv1.GetTenantRequest{TenantId: tenant.DefaultTenantID})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 2. 100001 租户读取本租户正常放行
	ownResp, err := client.GetTenant(callCtx("100001", 1), &systemv1.GetTenantRequest{TenantId: "100001"})
	require.NoError(t, err)
	require.Equal(t, "100001", ownResp.GetTenant().GetTenantId())

	// 3. 000000 平台管理员通过 gateway 跨租户读取 100001 正常放行
	crossResp, err := client.GetTenant(callCtx(tenant.DefaultTenantID, 101), &systemv1.GetTenantRequest{TenantId: "100001"})
	require.NoError(t, err)
	require.Equal(t, "100001", crossResp.GetTenant().GetTenantId())
}
