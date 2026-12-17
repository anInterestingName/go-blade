// Package test 验证 VPN 冻结、双向订阅吊销、受控删除及商城 48246 错误透传的网关全链路 HTTP-gRPC 契约。
package test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	cv1 "github.com/go-blade/api/proto/commerce/v1"
	sv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/response"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type vpnGatewayMockSystem struct {
	sv1.UnimplementedSystemServiceServer
}

func (vpnGatewayMockSystem) GetUser(ctx context.Context, req *sv1.GetUserRequest) (*sv1.GetUserResponse, error) {
	perms := []string{
		vpnv1.PermissionAccountView,
		vpnv1.PermissionAccountState,
		vpnv1.PermissionAccountDelete,
		vpnv1.PermissionSubscriptionView,
		vpnv1.PermissionSubscriptionLink,
		cv1.PermissionShopRedeem,
	}
	return &sv1.GetUserResponse{
		User: &sv1.UserInfo{
			Id:       req.GetUserId(),
			TenantId: tenant.FromTenant(ctx),
			Status:   1,
			RoleId:   "10",
		},
		Roles:       []string{"operator"},
		Permissions: perms,
	}, nil
}

func (vpnGatewayMockSystem) GetUserRoutes(context.Context, *sv1.GetUserRoutesRequest) (*sv1.GetUserRoutesResponse, error) {
	return &sv1.GetUserRoutesResponse{
		Buttons: []string{
			vpnv1.PermissionAccountView,
			vpnv1.PermissionAccountState,
			vpnv1.PermissionAccountDelete,
			vpnv1.PermissionSubscriptionView,
			vpnv1.PermissionSubscriptionLink,
			cv1.PermissionShopRedeem,
		},
	}, nil
}

type vpnGatewayMockVPN struct {
	vpnv1.UnimplementedVPNServiceServer
	mu               sync.Mutex
	lastListStatus   string
	lastStateReason  string
	lastRevokeAccID  int64
	lastDeleteAccID  int64
	revokeErr        error
	deleteErr        error
	revokeMyLinkErr  error
	revokedLinkCount int
}

func (m *vpnGatewayMockVPN) ListAccounts(_ context.Context, req *vpnv1.ListAccountsRequest) (*vpnv1.ListAccountsResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastListStatus = req.GetStatus()
	return &vpnv1.ListAccountsResponse{
		Current: req.GetCurrent(),
		Size:    req.GetSize(),
		Total:   1,
		Records: []*vpnv1.AccountView{{
			Id:           9001,
			Username:     "vpn_frozen_01",
			OwnerUserId:  2001,
			PanelId:      3001,
			PanelKey:     "hk",
			RemoteState:  "available",
			Frozen:       true,
			FreezeReason: "人工风控冻结",
			Subscription: &vpnv1.SubscriptionView{
				Id:           9101,
				VersionId:    9201,
				QuotaBytes:   1024,
				State:        "disabled",
				FreezeReason: "人工风控冻结",
			},
		}},
	}, nil
}

func (m *vpnGatewayMockVPN) SubmitAccountChange(_ context.Context, req *vpnv1.AccountChangeRequest) (*vpnv1.AccountOperation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastStateReason = req.GetReason()
	return &vpnv1.AccountOperation{
		Id:        9301,
		AccountId: req.GetAccountId(),
		PanelKey:  "hk",
		Action:    req.GetAction(),
		State:     "completed",
		Reason:    req.GetReason(),
		XrayState: "verified",
		UpdatedAt: "2026-12-15T10:00:00Z",
	}, nil
}

func (m *vpnGatewayMockVPN) RevokeAccountSubscription(_ context.Context, req *vpnv1.RevokeAccountSubscriptionRequest) (*vpnv1.AccountView, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastRevokeAccID = req.GetAccountId()
	if m.revokeErr != nil {
		return nil, m.revokeErr
	}
	return &vpnv1.AccountView{
		Id:           req.GetAccountId(),
		Username:     "vpn_frozen_01",
		OwnerUserId:  2001,
		PanelId:      3001,
		PanelKey:     "hk",
		RemoteState:  "available",
		Frozen:       true,
		FreezeReason: "人工风控冻结",
	}, nil
}

func (m *vpnGatewayMockVPN) DeleteAccount(_ context.Context, req *vpnv1.DeleteAccountRequest) (*vpnv1.DeleteAccountResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastDeleteAccID = req.GetAccountId()
	if m.deleteErr != nil {
		return nil, m.deleteErr
	}
	return &vpnv1.DeleteAccountResponse{
		AccountId:    req.GetAccountId(),
		Deleted:      true,
		RemoteStatus: "identity_mismatch_skipped",
		GhostCleaned: true,
	}, nil
}

func (m *vpnGatewayMockVPN) RevokeMySubscriptionLink(context.Context, *vpnv1.RevokeMySubscriptionLinkRequest) (*vpnv1.SubscriptionLink, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.revokedLinkCount++
	if m.revokeMyLinkErr != nil {
		return nil, m.revokeMyLinkErr
	}
	return &vpnv1.SubscriptionLink{Url: "https://panel.example/sub/rotated-secret-token"}, nil
}

type vpnGatewayMockCommerce struct {
	cv1.UnimplementedCommerceServiceServer
}

func (vpnGatewayMockCommerce) Redeem(context.Context, *cv1.RedeemRequest) (*cv1.OrderDetail, error) {
	return nil, xerr.ToGrpcError(xerr.NewCode(xerr.CommerceVPNAccountFrozen))
}

type vpnGatewayMockCommercePayment struct {
	cv1.UnimplementedCommercePaymentServiceServer
}

func (vpnGatewayMockCommercePayment) CheckoutDirectPurchase(context.Context, *cv1.CheckoutDirectPurchaseRequest) (*cv1.DirectPurchaseCheckout, error) {
	return nil, xerr.ToGrpcError(xerr.NewCode(xerr.CommerceVPNAccountFrozen))
}

// TestGateway_VPNFreezeRevokeDeleteAndCommerce48246 验证真实 gRPC 编解码下新端点、状态筛选、reason 校验与 48246/48601-48603 透传。
func TestGateway_VPNFreezeRevokeDeleteAndCommerce48246(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := pkgrpc.NewServer()
	vpnMock := &vpnGatewayMockVPN{}
	sv1.RegisterSystemServiceServer(grpcServer, vpnGatewayMockSystem{})
	vpnv1.RegisterVPNServiceServer(grpcServer, vpnMock)
	cv1.RegisterCommerceServiceServer(grpcServer, vpnGatewayMockCommerce{})
	cv1.RegisterCommercePaymentServiceServer(grpcServer, vpnGatewayMockCommercePayment{})
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(func() {
		grpcServer.Stop()
		_ = lis.Close()
	})

	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	cfg := config.Config{
		CommerceTenantID: "000000",
		Auth: config.AuthConfig{
			AccessSecret: "gateway-vpn-freeze-e2e-secret-32",
		},
	}
	cfg.RestConf = rest.RestConf{Host: "127.0.0.1", Port: 0}
	cfg.RestConf.Middlewares.Log = false
	enabled := false
	cfg.MQ.Enabled = &enabled

	svcCtx := svc.NewServiceContext(cfg)
	t.Cleanup(svcCtx.Close)
	svcCtx.SystemClient = sv1.NewSystemServiceClient(conn)
	svcCtx.VPNClient = vpnv1.NewVPNServiceClient(conn)
	svcCtx.CommerceClient = cv1.NewCommerceServiceClient(conn)
	svcCtx.CommercePaymentClient = cv1.NewCommercePaymentServiceClient(conn)

	server := rest.MustNewServer(cfg.RestConf)
	t.Cleanup(server.Stop)
	handler.RegisterHandlers(server, svcCtx)

	tokens, err := svcCtx.JWTHandler.GenerateToken(jwt.TokenPayload{
		TenantID: "000000",
		UserID:   1001,
		RoleName: "administrator",
		Account:  "admin",
	})
	require.NoError(t, err)

	doReq := func(method, path, body string) (int, response.Response[json.RawMessage]) {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Blade-Auth", "bearer "+tokens.AccessToken)
		req.Header.Set("Blade-Tenant-Id", "000000")
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, req)
		var env response.Response[json.RawMessage]
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env), rec.Body.String())
		return rec.Code, env
	}

	// 1. /blade-vpn/accounts/list?status=frozen 透传 frozen / freezeReason / subscription.freezeReason
	code, env := doReq(http.MethodGet, "/blade-vpn/accounts/list?current=1&size=10&status=frozen", "")
	require.Equal(t, http.StatusOK, code)
	require.True(t, env.Success)
	require.Equal(t, "frozen", vpnMock.lastListStatus)
	require.Contains(t, string(env.Data), `"frozen":true`)
	require.Contains(t, string(env.Data), `"freezeReason":"人工风控冻结"`)

	// 2. /blade-vpn/accounts/manage/state reason 校验（<=200 裁剪后透传，201 拒绝）
	code, env = doReq(http.MethodPost, "/blade-vpn/accounts/manage/state",
		`{"requestId":"e2e-freeze-reason-001","accountId":"9001","enabled":false,"reason":"  违规测试  "}`)
	require.Equal(t, http.StatusOK, code)
	require.True(t, env.Success, env.Msg)
	require.Equal(t, "违规测试", vpnMock.lastStateReason)

	code, env = doReq(http.MethodPost, "/blade-vpn/accounts/manage/state",
		`{"requestId":"e2e-freeze-reason-002","accountId":"9001","enabled":false,"reason":"`+strings.Repeat("x", 201)+`"}`)
	require.Equal(t, http.StatusOK, code)
	require.False(t, env.Success)
	require.Equal(t, xerr.RequestParamError, env.Code)

	// 3. /blade-vpn/accounts/manage/revoke 正常返回 AccountView 与错误透传 48601
	code, env = doReq(http.MethodPost, "/blade-vpn/accounts/manage/revoke", `{"accountId":"9001"}`)
	require.Equal(t, http.StatusOK, code)
	require.True(t, env.Success)
	require.EqualValues(t, 9001, vpnMock.lastRevokeAccID)
	require.Contains(t, string(env.Data), `"frozen":true`)

	vpnMock.mu.Lock()
	vpnMock.revokeErr = xerr.ToGrpcError(xerr.NewCode(xerr.VPNAccountFrozen))
	vpnMock.mu.Unlock()
	code, env = doReq(http.MethodPost, "/blade-vpn/accounts/manage/revoke", `{"accountId":"9001"}`)
	require.Equal(t, http.StatusOK, code)
	require.False(t, env.Success)
	require.Equal(t, xerr.VPNAccountFrozen, env.Code)
	vpnMock.mu.Lock()
	vpnMock.revokeErr = nil
	vpnMock.mu.Unlock()

	// 4. /blade-vpn/accounts/manage/delete 正常返回 DeleteAccountResponse 与错误透传 48602
	code, env = doReq(http.MethodPost, "/blade-vpn/accounts/manage/delete", `{"accountId":"9001"}`)
	require.Equal(t, http.StatusOK, code)
	require.True(t, env.Success)
	require.EqualValues(t, 9001, vpnMock.lastDeleteAccID)
	require.Contains(t, string(env.Data), `"remoteStatus":"identity_mismatch_skipped"`)
	require.Contains(t, string(env.Data), `"ghostCleaned":true`)

	vpnMock.mu.Lock()
	vpnMock.deleteErr = xerr.ToGrpcError(xerr.NewCode(xerr.VPNAccountDeleteBlocked))
	vpnMock.mu.Unlock()
	code, env = doReq(http.MethodPost, "/blade-vpn/accounts/manage/delete", `{"accountId":"9001"}`)
	require.Equal(t, http.StatusOK, code)
	require.False(t, env.Success)
	require.Equal(t, xerr.VPNAccountDeleteBlocked, env.Code)
	vpnMock.mu.Lock()
	vpnMock.deleteErr = nil
	vpnMock.mu.Unlock()

	// 5. /blade-vpn/subscriptions/mine/revoke-link 正常返回与 48601/48603 透传
	code, env = doReq(http.MethodPost, "/blade-vpn/subscriptions/mine/revoke-link", `{}`)
	require.Equal(t, http.StatusOK, code)
	require.True(t, env.Success)
	require.Contains(t, string(env.Data), `"url":"https://panel.example/sub/rotated-secret-token"`)

	vpnMock.mu.Lock()
	vpnMock.revokeMyLinkErr = xerr.ToGrpcError(xerr.NewCode(xerr.VPNLinkRevokeRateLimited))
	vpnMock.mu.Unlock()
	code, env = doReq(http.MethodPost, "/blade-vpn/subscriptions/mine/revoke-link", `{}`)
	require.Equal(t, http.StatusOK, code)
	require.False(t, env.Success)
	require.Equal(t, xerr.VPNLinkRevokeRateLimited, env.Code)

	vpnMock.mu.Lock()
	vpnMock.revokeMyLinkErr = xerr.ToGrpcError(xerr.NewCode(xerr.VPNAccountFrozen))
	vpnMock.mu.Unlock()
	code, env = doReq(http.MethodPost, "/blade-vpn/subscriptions/mine/revoke-link", `{}`)
	require.Equal(t, http.StatusOK, code)
	require.False(t, env.Success)
	require.Equal(t, xerr.VPNAccountFrozen, env.Code)

	// 6. 商城积分兑换与直付下单透传 48246 (CommerceVPNAccountFrozen)
	code, env = doReq(http.MethodPost, "/blade-commerce/shop/redeem",
		`{"sku_id":"101","quantity":1,"sale_revision":"1","settlement_method":"POINTS","request_id":"redeem-frozen-check-01"}`)
	require.Equal(t, http.StatusOK, code)
	require.False(t, env.Success)
	require.Equal(t, xerr.CommerceVPNAccountFrozen, env.Code)

	code, env = doReq(http.MethodPost, "/blade-commerce/shop/direct-pay/checkout",
		`{"sku_id":"101","quantity":1,"sale_revision":"1","use_balance":false,"expected_balance_points":"0","expected_cash_amount_fen":"1500","method":"ALIPAY","terminal":"DESKTOP","request_id":"direct-frozen-check-01"}`)
	require.Equal(t, http.StatusOK, code)
	require.False(t, env.Success)
	require.Equal(t, xerr.CommerceVPNAccountFrozen, env.Code)
}
