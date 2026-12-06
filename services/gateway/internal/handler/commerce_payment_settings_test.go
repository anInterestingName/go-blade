// Package handler 验证支付配置网关的实时授权、严谨解码和凭据保密。
package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/ratelimit"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type paymentClientFixture struct {
	v1.CommercePaymentServiceClient
	saves              int
	checkoutCalls      int
	refundCalls        int
	notifyCalls        int
	manualResolveCalls int
	err                error
	checkout           *v1.CheckoutRechargeRequest
	refund             *v1.RefundRechargeRequest
	manualResolve      *v1.ResolveManualRefundRequest
	discrepancy        *v1.ResolveRechargeDiscrepancyRequest
	merchant           *v1.SavePaymentMerchantRequest
	deleted            *v1.DeletePaymentMerchantRequest
	binding            *v1.SavePaymentBindingRequest
	reorder            *v1.ReorderPaymentMethodsRequest
	pkg                *v1.SaveRechargePackageRequest
	customPolicy       *v1.SaveCustomRechargePolicyRequest
	testedID           string
	addresses          *v1.PaymentAddresses
	notification       *v1.PaymentNotificationRequest
	notifyTenant       string
}

// NotifyPayment 记录透传的原始通知，并模拟 Commerce 已确认收款。
func (f *paymentClientFixture) NotifyPayment(ctx context.Context, req *v1.PaymentNotificationRequest, _ ...grpc.CallOption) (*v1.PaymentNotificationReply, error) {
	f.notifyCalls++
	f.notification, f.notifyTenant = req, tenant.FromTenant(ctx)
	if req.Channel == "EPAY" || req.Channel == "EPAY_V2" {
		return &v1.PaymentNotificationReply{Status: http.StatusOK, Body: []byte("success")}, f.err
	}
	return &v1.PaymentNotificationReply{Status: http.StatusNoContent}, f.err
}

// TestEpayNotificationQuery 验证易支付 GET 通知经过公开入口，保留原始字段及编码。
func TestEpayNotificationQuery(t *testing.T) {
	server, svc, _, _ := commerceHTTP(t)
	client := &paymentClientFixture{}
	svc.CommercePaymentClient = client
	const query = "pid=12345&out_trade_no=100&name=%E6%B5%8B%E8%AF%95+demo&sign=fixture"
	path := commercePaymentPath + "/notify/EPAY/9007199254740999"
	req := httptest.NewRequest(http.MethodGet, path+"?"+query, nil)
	w := httptest.NewRecorder()
	server.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "success", w.Body.String())
	require.Equal(t, "shop", client.notifyTenant)
	require.Equal(t, "application/x-www-form-urlencoded", client.notification.ContentType)
	require.Equal(t, query, string(client.notification.Body))
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
}

// SavePaymentMerchant 捕获原子提交的商户资料，返回脱敏后的状态。
func (f *paymentClientFixture) SavePaymentMerchant(_ context.Context, req *v1.SavePaymentMerchantRequest, _ ...grpc.CallOption) (*v1.PaymentMerchant, error) {
	f.merchant = req
	return &v1.PaymentMerchant{
		Id: "1", Channel: req.Channel, GatewayUrl: req.GatewayUrl, NotifyUrl: req.NotifyUrl,
		AllowRefund: req.AllowRefund, AllowUserRefund: req.AllowUserRefund,
		CredentialConfigured: len(req.CredentialFields) != 0,
	}, f.err
}

// DeletePaymentMerchant 捕获收款商户删除请求。
func (f *paymentClientFixture) DeletePaymentMerchant(_ context.Context, req *v1.DeletePaymentMerchantRequest, _ ...grpc.CallOption) (*v1.DeletePaymentMerchantReply, error) {
	f.deleted = req
	if f.err != nil {
		return nil, f.err
	}
	return &v1.DeletePaymentMerchantReply{Id: req.GetId()}, nil
}

// SavePaymentSettings 捕获在线地址写入。
func (f *paymentClientFixture) SavePaymentSettings(_ context.Context, req *v1.SavePaymentSettingsRequest, _ ...grpc.CallOption) (*v1.PaymentSettings, error) {
	f.addresses = req.Addresses
	return &v1.PaymentSettings{Addresses: req.Addresses}, nil
}

// SavePaymentBinding 捕获支付方式路由与排序提交。
func (f *paymentClientFixture) SavePaymentBinding(_ context.Context, req *v1.SavePaymentBindingRequest, _ ...grpc.CallOption) (*v1.PaymentBinding, error) {
	f.binding = req
	return &v1.PaymentBinding{Method: req.Method, MerchantId: req.MerchantId, Enabled: req.Enabled, Revision: "1", Sort: req.Sort}, f.err
}

// SaveRechargePackage 捕获档位与角标提交。
func (f *paymentClientFixture) SaveRechargePackage(_ context.Context, req *v1.SaveRechargePackageRequest, _ ...grpc.CallOption) (*v1.RechargePackage, error) {
	f.pkg = req
	return &v1.RechargePackage{Id: "1", Name: req.Name, AmountFen: req.AmountFen, Points: req.Points, Sort: req.Sort, Enabled: req.Enabled, Revision: "1", Badge: req.Badge}, f.err
}

// SaveCustomRechargePolicy 捕获自定义金额充值规则提交。
func (f *paymentClientFixture) SaveCustomRechargePolicy(_ context.Context, req *v1.SaveCustomRechargePolicyRequest, _ ...grpc.CallOption) (*v1.CustomRechargePolicy, error) {
	f.customPolicy = req
	return &v1.CustomRechargePolicy{
		Enabled: req.Enabled, PointsPerYuan: req.PointsPerYuan, MinAmountFen: req.MinAmountFen, MaxAmountFen: req.MaxAmountFen,
		IntegerYuanOnly: req.IntegerYuanOnly, ApplyTierBonus: req.ApplyTierBonus, QuickAmountsFen: req.QuickAmountsFen, Revision: "1",
	}, f.err
}

// TestPaymentMerchant 捕获只读连通性诊断请求并返回结构化结果。
func (f *paymentClientFixture) TestPaymentMerchant(_ context.Context, req *v1.IDRequest, _ ...grpc.CallOption) (*v1.PaymentMerchantDiagnostic, error) {
	f.testedID = req.Id
	return &v1.PaymentMerchantDiagnostic{
		MerchantId: req.Id, Channel: "ALIPAY", Healthy: true, LatencyMs: 42,
		Checks: []*v1.DiagnosticCheck{
			{Code: "CREDENTIAL", Ok: true, Detail: "已配置加密凭据（v1）"},
			{Code: "GATEWAY", Ok: true, Detail: "网关 TLS 握手正常"},
			{Code: "WEBHOOK", Ok: true, Detail: "回调地址已就绪"},
			{Code: "PROTOCOL", Ok: true, Detail: "探针握手成功"},
		},
	}, f.err
}

// TestPaymentSettingsOneForm 验证敏感字段、地址版本和单次提交的权限边界。
func TestPaymentSettingsOneForm(t *testing.T) {
	server, svc, _, identity := commerceHTTP(t)
	client := &paymentClientFixture{}
	svc.CommercePaymentClient = client
	identity.action = v1.PermissionPaymentSettingsEdit
	const secret = "epay-one-form-secret"
	const merchant = `{"channel":"EPAY","gateway_url":"https://pay.example.test","merchant_ref":"12345","name":"易支付","revision":"0","enabled":true,"credential_fields":{"merchant_key":"` + secret + `"}}`
	w := commerceDo(server, http.MethodPost, commercePaymentPath+"/merchant/submit", merchant, "buyer", "")
	require.Contains(t, w.Body.String(), `"credential_configured":true`)
	require.NotContains(t, w.Body.String(), secret)
	require.Equal(t, secret, client.merchant.CredentialFields["merchant_key"])
	for _, entry := range svc.AuditRecorder.Entries() {
		require.NotContains(t, entry.RequestBody, secret)
	}
	const addresses = `{"addresses":{"notify_origin":"https://api.example.test","return_url":"","revision":"0"}}`
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/settings", addresses, "buyer", "")
	require.Contains(t, w.Body.String(), `"notify_origin":"https://api.example.test"`)
	require.Equal(t, "0", client.addresses.Revision)
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/settings", `{"enabled":true,`+addresses[1:], "buyer", "")
	require.Contains(t, w.Body.String(), `"success":false`)
}

// TestPaymentNoticeGateway 验证公开通知原样转发、非法路径拦截、协议应答与免审计放大保护。
func TestPaymentNoticeGateway(t *testing.T) {
	server, svc, _, _ := commerceHTTP(t)
	client := &paymentClientFixture{}
	svc.CommercePaymentClient = client
	path := commercePaymentPath + "/notify/WECHAT/9007199254740999"
	const raw = " {\n  \"encrypted\": \"raw-notice-fixture\"\n}\n"

	// 1. 合法公开通知原样转发，忽略伪造租户头。
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Wechatpay-Serial", "one")
	req.Header.Add("Wechatpay-Signature", "first")
	req.Header.Add("Wechatpay-Signature", "second")
	req.Header.Set(tenant.HeaderTenantID, "spoofed")
	w := httptest.NewRecorder()
	server.ServeHTTP(w, req)
	require.Equal(t, http.StatusNoContent, w.Code)
	require.Empty(t, w.Body.String())
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Equal(t, "shop", client.notifyTenant)
	require.Equal(t, raw, string(client.notification.Body))
	require.Equal(t, []string{"first", "second"}, client.notification.Headers[1].Values)

	// 2. 非法渠道或非正整数 merchant_id 不得跳过鉴权放行；非 EPAY 的 GET 返回 404 且不调用下游。
	callsBefore := client.notifyCalls
	for _, invalidPath := range []string{
		commercePaymentPath + "/notify/WECHAT/0",
		commercePaymentPath + "/notify/WECHAT/0123",
		commercePaymentPath + "/notify/WECHAT/abc",
		commercePaymentPath + "/notify/UNKNOWN/9007199254740999",
	} {
		invReq := httptest.NewRequest(http.MethodPost, invalidPath, strings.NewReader(raw))
		invW := httptest.NewRecorder()
		server.ServeHTTP(invW, invReq)
		require.Equal(t, http.StatusUnauthorized, invW.Code, "匿名非法路径 %s 应被鉴权拦截", invalidPath)
	}
	getWechat := httptest.NewRecorder()
	server.ServeHTTP(getWechat, httptest.NewRequest(http.MethodGet, path, nil))
	require.Equal(t, http.StatusNotFound, getWechat.Code)
	require.Equal(t, callsBefore, client.notifyCalls)

	// 3. 公开通知跳过审计与异常日志落库，即使微信失败返回 500 也不放大写入。
	client.err = xerr.ToGrpcError(xerr.NewCodeError(xerr.Forbidden, "private-provider-details"))
	w = commerceDo(server, http.MethodPost, path, raw, "", "")
	require.Equal(t, http.StatusInternalServerError, w.Code)
	require.Contains(t, w.Body.String(), `"code":"FAIL"`)
	require.NotContains(t, w.Body.String(), "private-provider-details")
	require.Empty(t, svc.AuditRecorder.Entries())
	require.Empty(t, svc.ErrorRecorder.Entries())

	// 带合法登录态访问非法 merchant_id 仍由通知处理器返回 400。
	authZero := commerceDo(server, http.MethodPost, commercePaymentPath+"/notify/WECHAT/0", raw, "buyer", "")
	require.Equal(t, http.StatusBadRequest, authZero.Code)
}

// TestPaymentNoticeRateLimitProtection 验证公开通知限流归并固定桶且防 XFF 与租户头伪造绕过。
func TestPaymentNoticeRateLimitProtection(t *testing.T) {
	client := &paymentClientFixture{}
	s := &svc.ServiceContext{
		CommerceClient:        &commerceMock{},
		CommercePaymentClient: client,
		SystemClient:          &commerceIdentity{},
		TokenValidator:        commerceValidator{},
		RateLimiter:           ratelimit.NewLimiter(ratelimit.Config{Rate: 2, Window: time.Minute}),
		AuditRecorder:         auditlog.NewMemoryRecorder(),
		ErrorRecorder:         errorlog.NewMemoryRecorder(),
	}
	s.Config.CommerceTenantID = "shop"
	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(server.Stop)
	RegisterHandlers(server, s)

	send := func(method, path, remoteAddr, xff, spoofTenant string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(`{}`))
		req.RemoteAddr = remoteAddr
		req.Header.Set("X-Forwarded-For", xff)
		req.Header.Set(tenant.HeaderTenantID, spoofTenant)
		w := httptest.NewRecorder()
		server.ServeHTTP(w, req)
		return w
	}
	// 同一客户端 IP 即使轮换伪造 XFF、租户头、渠道和 merchant_id，仍命中同一限流桶。
	require.Equal(t, http.StatusNoContent, send(http.MethodPost, commercePaymentPath+"/notify/WECHAT/9007199254740999", "203.0.113.10:40001", "1.1.1.1", "tenant-a").Code)
	require.Equal(t, http.StatusOK, send(http.MethodGet, commercePaymentPath+"/notify/EPAY/12345?pid=1&sign=s", "203.0.113.10:40002", "2.2.2.2", "tenant-b").Code)
	require.Equal(t, http.StatusTooManyRequests, send(http.MethodPost, commercePaymentPath+"/notify/WECHAT/9007199254741000", "203.0.113.10:40003", "3.3.3.3", "tenant-c").Code)
	require.Equal(t, http.StatusTooManyRequests, send(http.MethodPost, commercePaymentPath+"/notify/RANDOM/invalid", "203.0.113.10:40004", "4.4.4.4", "tenant-d").Code)
	// 不同来源 IP 享有独立配额。
	require.Equal(t, http.StatusNoContent, send(http.MethodPost, commercePaymentPath+"/notify/WECHAT/9007199254740999", "203.0.113.11:40005", "1.1.1.1", "tenant-a").Code)
}

// CheckoutRecharge 记录只允许买家控制的下单字段。
func (f *paymentClientFixture) CheckoutRecharge(_ context.Context, in *v1.CheckoutRechargeRequest, _ ...grpc.CallOption) (*v1.RechargeCheckout, error) {
	f.checkoutCalls++
	f.checkout = in
	return &v1.RechargeCheckout{Order: &v1.RechargeOrder{Id: "9007199254740993", PaymentState: "UNKNOWN"}}, f.err
}

// RefundRecharge 记录退款请求并返回退款单标识。
func (f *paymentClientFixture) RefundRecharge(_ context.Context, in *v1.RefundRechargeRequest, _ ...grpc.CallOption) (*v1.RechargeRefund, error) {
	f.refundCalls++
	f.refund = in
	return &v1.RechargeRefund{Id: "9007199254740998", RechargeId: in.RechargeId, State: "PENDING", RequestId: in.RequestId}, f.err
}

// ResolveManualRefund 记录运营人工核实结案请求并返回终态退款单。
func (f *paymentClientFixture) ResolveManualRefund(_ context.Context, in *v1.ResolveManualRefundRequest, _ ...grpc.CallOption) (*v1.RechargeRefund, error) {
	f.manualResolveCalls++
	f.manualResolve = in
	if f.err != nil {
		return nil, f.err
	}
	state := "SUCCEEDED"
	failureCode := ""
	refundedAt := "2026-12-05T12:00:00Z"
	if in.GetOutcome() == "CONFIRMED_FAILED" {
		state = "FAILED"
		failureCode = "MANUAL_CONFIRMED_FAILED"
		refundedAt = ""
	}
	return &v1.RechargeRefund{
		Id:                   in.GetId(),
		RechargeId:           "9007199254740993",
		State:                state,
		ChannelRefundNo:      in.GetChannelRefundNo(),
		FailureCode:          failureCode,
		RefundedAt:           refundedAt,
		Revision:             "3",
		ManualResolvedBy:     "1001",
		ManualResolvedAt:     "2026-12-05T12:00:00Z",
		ManualResolutionNote: in.GetNote(),
	}, nil
}

// ResolveRechargeDiscrepancy 记录差异处理请求并返回差异记录。
func (f *paymentClientFixture) ResolveRechargeDiscrepancy(_ context.Context, in *v1.ResolveRechargeDiscrepancyRequest, _ ...grpc.CallOption) (*v1.RechargeDiscrepancy, error) {
	f.discrepancy = in
	return &v1.RechargeDiscrepancy{Id: in.Id, State: "RESOLVED", Resolution: in.Resolution}, f.err
}

// ListMyRecharges 提供空分页以验证 HTTP 编码。
func (f *paymentClientFixture) ListMyRecharges(context.Context, *v1.RechargeListRequest, ...grpc.CallOption) (*v1.RechargeList, error) {
	return &v1.RechargeList{Total: "0", Current: 1, Size: 20}, f.err
}

// GetRecharge 返回带原商户且退款历史为空的运营详情。
func (f *paymentClientFixture) GetRecharge(_ context.Context, req *v1.IDRequest, _ ...grpc.CallOption) (*v1.AdminRechargeOrder, error) {
	return &v1.AdminRechargeOrder{Order: &v1.RechargeOrder{Id: req.Id}, MerchantId: "9007199254740994"}, f.err
}

// TestRechargeGateway 验证本人和运营的动作隔离、严格下单参数及响应脱敏。
func TestRechargeGateway(t *testing.T) {
	server, svc, _, identity := commerceHTTP(t)
	client := &paymentClientFixture{}
	svc.CommercePaymentClient = client
	identity.action = v1.PermissionMyRecharge
	path := commerceMyRechargePath + "/checkout"
	const body = `{"package_id":"12","package_revision":"1","method":"WECHAT","terminal":"DESKTOP","request_id":"checkout-fixture-0001"}`
	for _, field := range []string{"amount_fen", "points", "buyer_id", "tenant_id", "merchant_id"} {
		w := commerceDo(server, http.MethodPost, path, body[:len(body)-1]+`,"`+field+`":"777"}`, "buyer", "")
		require.Contains(t, w.Body.String(), `"success":false`)
	}
	w := commerceDo(server, http.MethodPost, path, body, "buyer", "another-request-1234")
	require.Contains(t, w.Body.String(), `"success":false`)
	require.Nil(t, client.checkout)
	w = commerceDo(server, http.MethodPost, path, body, "buyer", "checkout-fixture-0001")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Equal(t, "12", client.checkout.GetPackageId())
	require.Contains(t, w.Body.String(), `"id":"9007199254740993"`)
	require.Contains(t, w.Body.String(), `"payment_state":"UNKNOWN"`)
	require.NotContains(t, w.Body.String(), `"instruction"`)
	client.err = xerr.ToGrpcError(xerr.NewCodeError(xerr.CommerceSaleChanged, "upstream secret"))
	w = commerceDo(server, http.MethodPost, path, body, "buyer", "")
	require.Contains(t, w.Body.String(), `"code":48206`)
	require.NotContains(t, w.Body.String(), "upstream secret")
	client.err = nil

	w = commerceDo(server, http.MethodGet, commerceMyRechargePath+"/list", "", "buyer", "")
	require.Contains(t, w.Body.String(), `"records":[]`)
	require.Contains(t, w.Body.String(), `"total":"0"`)
	w = commerceDo(server, http.MethodGet, commerceMyRechargePath+"/list?buyer_id=777", "", "buyer", "")
	require.Contains(t, w.Body.String(), `"success":false`)
	admin := commercePaymentPath + "/recharge/detail?id=9007199254740993"
	require.Equal(t, http.StatusForbidden, commerceDo(server, http.MethodGet, admin, "", "buyer", "").Code)
	identity.action = v1.PermissionRechargeView
	w = commerceDo(server, http.MethodGet, admin, "", "buyer", "")
	require.Contains(t, w.Body.String(), `"merchant_id":"9007199254740994"`)
	require.Contains(t, w.Body.String(), `"refunds":[]`)
	require.Equal(t, http.StatusForbidden, commerceDo(server, http.MethodPost, path, body, "buyer", "").Code)
}

// ReplacePaymentCredential 验证请求透传并返回仅带公开字段的商户。
func (f *paymentClientFixture) ReplacePaymentCredential(_ context.Context, in *v1.ReplacePaymentCredentialRequest, _ ...grpc.CallOption) (*v1.PaymentMerchant, error) {
	f.saves++
	return &v1.PaymentMerchant{Id: in.Id, AppRef: "fixture", Revision: "2", CredentialConfigured: true}, f.err
}

// GetPaymentSettings 验证默认开关、统一支付平台策略和空列表的响应字段完整。
func (f *paymentClientFixture) GetPaymentSettings(context.Context, *v1.Empty, ...grpc.CallOption) (*v1.PaymentSettings, error) {
	return &v1.PaymentSettings{
		Revision: "0",
		PlatformPolicy: &v1.PaymentPlatformPolicy{
			BalancePayEnabled: true,
			BalancePaySort:    0,
			ComboPayEnabled:   true,
			DefaultMethod:     "AUTO",
			Revision:          "0",
		},
	}, nil
}

// ReorderPaymentMethods 捕获支付方式原子重排请求并返回排序后策略与绑定。
func (f *paymentClientFixture) ReorderPaymentMethods(_ context.Context, req *v1.ReorderPaymentMethodsRequest, _ ...grpc.CallOption) (*v1.ReorderPaymentMethodsReply, error) {
	f.reorder = req
	if f.err != nil {
		return nil, f.err
	}
	return &v1.ReorderPaymentMethodsReply{
		PlatformPolicy: &v1.PaymentPlatformPolicy{
			BalancePayEnabled: true,
			BalancePaySort:    1,
			ComboPayEnabled:   true,
			DefaultMethod:     "AUTO",
			Revision:          "2",
		},
		Bindings: []*v1.PaymentBinding{
			{Method: "WECHAT", MerchantId: "101", Enabled: true, Revision: "2", Sort: 0},
		},
	}, nil
}

// TestPaymentSettingsGateway 校验买家、通配、租户和严格敏感请求边界。
func TestPaymentSettingsGateway(t *testing.T) {
	server, svc, _, identity := commerceHTTP(t)
	client := &paymentClientFixture{}
	svc.CommercePaymentClient = client
	const credentialPath = commercePaymentPath + "/merchant/credential"
	const secret = "private-credential-gateway-fixture"
	const valid = `{"id":"9007199254740993","revision":"1","credential_fields":{"private_key":"` + secret + `"}}`
	identity.action = v1.PermissionPaymentSettingsEdit
	require.Equal(t, http.StatusUnauthorized, commerceDo(server, http.MethodPost, credentialPath, valid, "", "").Code)
	require.Equal(t, http.StatusForbidden, commerceDo(server, http.MethodPost, credentialPath, valid, "other", "").Code)
	for _, wrong := range []string{"*", "*:*:*", v1.PermissionMyRecharge, v1.PermissionPaymentSettingsView} {
		identity.action = wrong
		require.Equal(t, http.StatusForbidden, commerceDo(server, http.MethodPost, credentialPath, valid, "buyer", "").Code)
	}
	require.Zero(t, client.saves)

	identity.action = v1.PermissionPaymentSettingsEdit
	for _, bad := range []string{
		`{"id":9007199254740993,"revision":"1","credential_fields":{"private_key":"` + secret + `"}}`,
		`{"id":"1","revision":"1","credential_fields":{"private_key":"` + secret + `","private_key":"dup"}}`,
		`{"id":"1","revision":"1","tenant_id":"other","credential_fields":{"private_key":"` + secret + `"}}`,
	} {
		w := commerceDo(server, http.MethodPost, credentialPath, bad, "buyer", "")
		require.Contains(t, w.Body.String(), `"success":false`)
		require.NotContains(t, w.Body.String(), secret)
	}
	require.Zero(t, client.saves)
	w := commerceDo(server, http.MethodPost, credentialPath, valid, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Contains(t, w.Body.String(), `"credential_configured":true`)
	require.Contains(t, w.Body.String(), `"id":"9007199254740993"`)
	require.NotContains(t, w.Body.String(), secret)
	require.Equal(t, 1, client.saves)
	client.err = xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsConflict, secret))
	w = commerceDo(server, http.MethodPost, credentialPath, valid, "buyer", "")
	require.Contains(t, w.Body.String(), `"code":48302`)
	require.NotContains(t, w.Body.String(), secret)
	entries := svc.AuditRecorder.Entries()
	require.NotEmpty(t, entries)
	for _, entry := range entries {
		require.NotContains(t, entry.RequestBody, secret)
		require.NotContains(t, entry.RequestBody, "private_key")
	}
	identity.action = v1.PermissionPaymentSettingsView
	w = commerceDo(server, http.MethodGet, commercePaymentPath+"/settings", "", "buyer", "")
	require.Contains(t, w.Body.String(), `"enabled":false`)
	require.Contains(t, w.Body.String(), `"merchants":[]`)
	require.Contains(t, w.Body.String(), `"platform_policy":{"balance_pay_enabled":true,"balance_pay_sort":0,"combo_pay_enabled":true,"default_method":"AUTO","revision":"0"}`)

	// ReorderPaymentMethods：校验精确权限、严格 JSON 解码、响应透传与 48205 冲突映射。
	const reorderPath = commercePaymentPath + "/methods/order"
	const reorderBody = `{"items":[{"method":"WECHAT","sort":0,"revision":"1"},{"method":"BALANCE","sort":1,"revision":"1"}]}`
	require.Equal(t, http.StatusUnauthorized, commerceDo(server, http.MethodPost, reorderPath, reorderBody, "", "").Code)
	for _, wrong := range []string{"*", "*:*:*", v1.PermissionPaymentSettingsView} {
		identity.action = wrong
		require.Equal(t, http.StatusForbidden, commerceDo(server, http.MethodPost, reorderPath, reorderBody, "buyer", "").Code)
	}
	identity.action = v1.PermissionPaymentSettingsEdit
	for _, bad := range []string{
		`{"items":[{"sort":0,"revision":"1"}]}`,
		`{"items":[{"method":"WECHAT","sort":0,"revision":1}]}`,
		`{"items":[{"method":"WECHAT","sort":0,"revision":"1"}],"extra":"1"}`,
	} {
		client.reorder = nil
		w = commerceDo(server, http.MethodPost, reorderPath, bad, "buyer", "")
		require.Contains(t, w.Body.String(), `"success":false`)
		require.Nil(t, client.reorder)
	}
	client.err = nil
	w = commerceDo(server, http.MethodPost, reorderPath, reorderBody, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.NotNil(t, client.reorder)
	require.Len(t, client.reorder.GetItems(), 2)
	require.Contains(t, w.Body.String(), `"balance_pay_sort":1`)
	require.Contains(t, w.Body.String(), `"method":"WECHAT"`)

	client.err = xerr.ToGrpcError(xerr.NewCodeError(xerr.CommerceConflict, "internal lock conflict"))
	w = commerceDo(server, http.MethodPost, reorderPath, reorderBody, "buyer", "")
	require.Contains(t, w.Body.String(), `"code":48205`)
	require.NotContains(t, w.Body.String(), "internal lock conflict")
}

// TestRechargeIdempotentReplayPassthrough 验证充值下单与退款携带相同 Idempotency-Key 重复提交时透传到 Commerce 层重放，不被网关拦截为 409。
func TestRechargeIdempotentReplayPassthrough(t *testing.T) {
	server, svc, _, identity := commerceHTTP(t)
	client := &paymentClientFixture{}
	svc.CommercePaymentClient = client

	identity.action = v1.PermissionMyRecharge
	const checkoutKey = "checkout-replay-key-0001"
	const checkoutBody = `{"package_id":"12","package_revision":"1","method":"WECHAT","terminal":"DESKTOP","request_id":"` + checkoutKey + `"}`
	for i := 0; i < 2; i++ {
		w := commerceDo(server, http.MethodPost, commerceMyRechargePath+"/checkout", checkoutBody, "buyer", checkoutKey)
		require.Equal(t, http.StatusOK, w.Code)
		require.Contains(t, w.Body.String(), `"id":"9007199254740993"`)
	}
	require.Equal(t, 2, client.checkoutCalls)

	identity.action = v1.PermissionRechargeRefund
	const refundKey = "refund-replay-key-000001"
	const refundBody = `{"recharge_id":"9007199254740993","request_id":"` + refundKey + `","reason":"原路退款重放"}`
	for i := 0; i < 2; i++ {
		w := commerceDo(server, http.MethodPost, commercePaymentPath+"/recharge/refund", refundBody, "buyer", refundKey)
		require.Equal(t, http.StatusOK, w.Code)
		require.Contains(t, w.Body.String(), `"id":"9007199254740998"`)
	}
	require.Equal(t, 2, client.refundCalls)
}

// TestRechargeAuditMetadata 验证充值下单、退款与对账差异处理写入安全审计元数据且不泄露自由文本。
func TestRechargeAuditMetadata(t *testing.T) {
	server, svc, _, identity := commerceHTTP(t)
	client := &paymentClientFixture{}
	svc.CommercePaymentClient = client

	identity.action = v1.PermissionMyRecharge
	const checkoutReqID = "checkout-audit-req-0001"
	w := commerceDo(server, http.MethodPost, commerceMyRechargePath+"/checkout",
		`{"package_id":"12","package_revision":"1","method":"WECHAT","terminal":"DESKTOP","request_id":"`+checkoutReqID+`"}`, "buyer", checkoutReqID)
	require.Equal(t, http.StatusOK, w.Code)

	identity.action = v1.PermissionRechargeRefund
	const refundReqID = "refund-audit-req-000001"
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/recharge/refund",
		`{"recharge_id":"9007199254740993","request_id":"`+refundReqID+`","reason":"sensitive-refund-reason"}`, "buyer", refundReqID)
	require.Equal(t, http.StatusOK, w.Code)

	identity.action = v1.PermissionPaymentReconcileResolve
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/reconciliation/resolve",
		`{"id":"9007199254740997","resolution":"sensitive-resolution-note"}`, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)

	entries := svc.AuditRecorder.Entries()
	require.Len(t, entries, 3)

	require.Equal(t, commerceMyRechargePath+"/checkout", entries[0].Path)
	require.Contains(t, entries[0].RequestBody, `"object_id":"9007199254740993"`)
	require.Contains(t, entries[0].RequestBody, `"request_id":"`+checkoutReqID+`"`)
	require.NotContains(t, entries[0].RequestBody, "package_revision")

	require.Equal(t, commercePaymentPath+"/recharge/refund", entries[1].Path)
	require.Contains(t, entries[1].RequestBody, `"object_id":"9007199254740993/9007199254740998"`)
	require.Contains(t, entries[1].RequestBody, `"request_id":"`+refundReqID+`"`)
	require.NotContains(t, entries[1].RequestBody, "sensitive-refund-reason")

	require.Equal(t, commercePaymentPath+"/reconciliation/resolve", entries[2].Path)
	require.Contains(t, entries[2].RequestBody, `"object_id":"9007199254740997"`)
	require.NotContains(t, entries[2].RequestBody, "sensitive-resolution-note")
}

// TestPaymentSettingsStrictNestedAddresses 验证支付地址嵌套对象拒绝重复键、null 字段和未知字段。
func TestPaymentSettingsStrictNestedAddresses(t *testing.T) {
	server, svc, _, identity := commerceHTTP(t)
	client := &paymentClientFixture{}
	svc.CommercePaymentClient = client
	identity.action = v1.PermissionPaymentSettingsEdit

	for _, bad := range []string{
		`{"addresses":{"notify_origin":"https://a.example.test","notify_origin":"https://b.example.test","return_url":"","revision":"0"}}`,
		`{"addresses":{"notify_origin":null,"return_url":"","revision":"0"}}`,
		`{"addresses":{"notify_origin":"https://a.example.test","return_url":null,"revision":"0"}}`,
		`{"addresses":{"notify_origin":"https://a.example.test","return_url":"","revision":null}}`,
		`{"addresses":{"Notify_Origin":"https://a.example.test","return_url":"","revision":"0"}}`,
		`{"addresses":{"notify_origin":"https://a.example.test","return_url":"","revision":"0","extra":"1"}}`,
	} {
		w := commerceDo(server, http.MethodPost, commercePaymentPath+"/settings", bad, "buyer", "")
		require.Contains(t, w.Body.String(), `"success":false`, "非法嵌套 addresses 应被拒绝：%s", bad)
		require.Nil(t, client.addresses)
	}

	valid := `{"addresses":{"notify_origin":"https://api.example.test","return_url":"https://shop.example.test/return","revision":"0"}}`
	w := commerceDo(server, http.MethodPost, commercePaymentPath+"/settings", valid, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"success":true`)
	require.NotNil(t, client.addresses)
	require.Equal(t, "https://api.example.test", client.addresses.GetNotifyOrigin())
}

// TestCommercePaymentUXV2GatewayRoutes 验证自定义规则、商户诊断、排序角标透传、自定义下单及权限边界。
func TestCommercePaymentUXV2GatewayRoutes(t *testing.T) {
	server, svc, _, identity := commerceHTTP(t)
	client := &paymentClientFixture{}
	svc.CommercePaymentClient = client

	// 1. 仅查看权限禁止保存自定义规则或触发诊断。
	identity.action = v1.PermissionPaymentSettingsView
	const policyBody = `{"enabled":true,"points_per_yuan":"100","min_amount_fen":"500","max_amount_fen":"500000","integer_yuan_only":true,"apply_tier_bonus":true,"quick_amounts_fen":["2000","5000"],"revision":"0"}`
	require.Equal(t, http.StatusForbidden, commerceDo(server, http.MethodPost, commercePaymentPath+"/custom-policy/submit", policyBody, "buyer", "").Code)
	require.Equal(t, http.StatusForbidden, commerceDo(server, http.MethodPost, commercePaymentPath+"/merchant/test", `{"id":"101"}`, "buyer", "").Code)

	// 2. 编辑权限下严格校验未知字段、缺失布尔指针与正常透传。
	identity.action = v1.PermissionPaymentSettingsEdit
	w := commerceDo(server, http.MethodPost, commercePaymentPath+"/custom-policy/submit", `{"enabled":true,"points_per_yuan":"100","min_amount_fen":"500","max_amount_fen":"500000","integer_yuan_only":true,"apply_tier_bonus":true,"quick_amounts_fen":["2000"],"revision":"0","extra":"bad"}`, "buyer", "")
	require.Contains(t, w.Body.String(), `"success":false`)
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/custom-policy/submit", `{"enabled":true,"points_per_yuan":"100","min_amount_fen":"500","max_amount_fen":"500000","revision":"0"}`, "buyer", "")
	require.Contains(t, w.Body.String(), `"success":false`)
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/custom-policy/submit", policyBody, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"points_per_yuan":"100"`)
	require.Contains(t, w.Body.String(), `"quick_amounts_fen":["2000","5000"]`)
	require.NotNil(t, client.customPolicy)

	// 商户诊断：拒绝未知字段，正常返回整型 latency_ms 与四段检查。
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/merchant/test", `{"id":"9007199254740993","extra":"1"}`, "buyer", "")
	require.Contains(t, w.Body.String(), `"success":false`)
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/merchant/test", `{"id":"9007199254740993"}`, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "9007199254740993", client.testedID)
	require.Contains(t, w.Body.String(), `"healthy":true`)
	require.Contains(t, w.Body.String(), `"latency_ms":42`)
	require.Contains(t, w.Body.String(), `"code":"PROTOCOL"`)

	// 支付方式排序与档位角标透传（兼顾旧客户端省略 sort 缺省为 0）。
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/binding/submit", `{"method":"WECHAT","merchant_id":"101","enabled":true,"revision":"0","sort":2}`, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.EqualValues(t, 2, client.binding.GetSort())
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/binding/submit", `{"method":"ALIPAY","merchant_id":"101","enabled":true,"revision":"0"}`, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.EqualValues(t, 0, client.binding.GetSort())
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/binding/submit", `{"method":"ALIPAY","merchant_id":"101","enabled":true,"revision":"0","sort":-1}`, "buyer", "")
	require.Contains(t, w.Body.String(), `"success":false`)
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/package/submit", `{"name":"推荐档","amount_fen":"5000","points":"5500","sort":1,"enabled":true,"revision":"0","badge":"最划算"}`, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "最划算", client.pkg.GetBadge())

	// 3. 买家自定义金额下单与 48206 透传。
	identity.action = v1.PermissionMyRecharge
	const customCheckout = `{"pricing_mode":"CUSTOM","amount_fen":"15000","policy_revision":"1","expected_points":"18000","method":"WECHAT","terminal":"DESKTOP","request_id":"custom-gateway-req01"}`
	w = commerceDo(server, http.MethodPost, commerceMyRechargePath+"/checkout", customCheckout, "buyer", "custom-gateway-req01")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "CUSTOM", client.checkout.GetPricingMode())
	require.Equal(t, "15000", client.checkout.GetAmountFen())
	require.Equal(t, "1", client.checkout.GetPolicyRevision())
	require.Equal(t, "18000", client.checkout.GetExpectedPoints())

	// 混用 package_id 与 CUSTOM 模式在网关层即被拒绝。
	w = commerceDo(server, http.MethodPost, commerceMyRechargePath+"/checkout", `{"pricing_mode":"CUSTOM","package_id":"12","amount_fen":"15000","policy_revision":"1","expected_points":"18000","method":"WECHAT","terminal":"DESKTOP","request_id":"custom-gateway-req02"}`, "buyer", "")
	require.Contains(t, w.Body.String(), `"success":false`)

	client.err = xerr.ToGrpcError(xerr.NewCodeError(xerr.CommerceSaleChanged, "rate changed"))
	w = commerceDo(server, http.MethodPost, commerceMyRechargePath+"/checkout", customCheckout, "buyer", "")
	require.Contains(t, w.Body.String(), `"code":48206`)
	require.NotContains(t, w.Body.String(), "rate changed")
}

// TestPaymentOutboundPolicyDeniedReturns503AndRecordsError 验证出站 RPC 策略缺失时网关返回 503 并写入异常日志，不再伪装成 403 无操作权限。
func TestPaymentOutboundPolicyDeniedReturns503AndRecordsError(t *testing.T) {
	server, s, _, identity := commerceHTTP(t)
	client := &paymentClientFixture{err: status.Error(codes.Unimplemented, "出站内网 RPC 未获授权")}
	s.CommercePaymentClient = client
	identity.action = v1.PermissionPaymentSettingsEdit

	const policyBody = `{"enabled":true,"points_per_yuan":"100","min_amount_fen":"500","max_amount_fen":"500000","integer_yuan_only":true,"apply_tier_bonus":true,"quick_amounts_fen":["2000"],"revision":"0"}`
	w := commerceDo(server, http.MethodPost, commercePaymentPath+"/custom-policy/submit", policyBody, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"code":503`)
	require.NotContains(t, w.Body.String(), `"code":403`)
	require.NotContains(t, w.Body.String(), "无操作权限")
	require.NotContains(t, w.Body.String(), "出站内网 RPC")

	entries := s.ErrorRecorder.Entries()
	require.NotEmpty(t, entries)
	require.Equal(t, "rpc_outbound_policy_denied", entries[len(entries)-1].ErrorType)
}

// TestContractPublicPathsSurviveDynamicConfigReload 验证热更新白名单时仍保留契约声明的公开路径。
func TestContractPublicPathsSurviveDynamicConfigReload(t *testing.T) {
	server, s, _, _ := commerceHTTP(t)
	s.CommercePaymentClient = &paymentClientFixture{}
	require.NotNil(t, s.AuthMiddleware)
	require.Contains(t, s.AuthMiddleware.Whitelist(), commercePaymentPath+"/notify/*")

	s.ApplyDynamicConfig(config.Config{
		Auth: config.AuthConfig{
			Whitelist: []string{"/ping"},
		},
	})
	require.Contains(t, s.AuthMiddleware.Whitelist(), commercePaymentPath+"/notify/*")

	req := httptest.NewRequest(http.MethodPost, commercePaymentPath+"/notify/WECHAT/9007199254740999", strings.NewReader(`{"event":"ok"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	server.ServeHTTP(w, req)
	require.Equal(t, http.StatusNoContent, w.Code)
}

// TestRechargeIdempotencyKeyFallbackAndValidation 验证充值下单与退款支持仅携带 Idempotency-Key 回退至 request_id，并保留冲突与格式校验。
func TestRechargeIdempotencyKeyFallbackAndValidation(t *testing.T) {
	server, svc, _, identity := commerceHTTP(t)
	client := &paymentClientFixture{}
	svc.CommercePaymentClient = client

	// 1. CheckoutRecharge 省略请求体 request_id，仅携带合法 Idempotency-Key 头，应回退填充且写入审计元数据。
	identity.action = v1.PermissionMyRecharge
	const checkoutFallbackKey = "checkout-fallback-01"
	const checkoutBodyNoReqID = `{"package_id":"12","package_revision":"1","method":"WECHAT","terminal":"DESKTOP"}`
	w := commerceDo(server, http.MethodPost, commerceMyRechargePath+"/checkout", checkoutBodyNoReqID, "buyer", checkoutFallbackKey)
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"success":true`)
	require.Equal(t, 1, client.checkoutCalls)
	require.NotNil(t, client.checkout)
	require.Equal(t, checkoutFallbackKey, client.checkout.GetRequestId())

	// 2. RefundRecharge 省略请求体 request_id，仅携带合法 Idempotency-Key 头，应回退填充且写入审计元数据。
	identity.action = v1.PermissionRechargeRefund
	const refundFallbackKey = "refund-fallback-0001"
	const refundBodyNoReqID = `{"recharge_id":"9007199254740993","reason":"fallback test"}`
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/recharge/refund", refundBodyNoReqID, "buyer", refundFallbackKey)
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"success":true`)
	require.Equal(t, 1, client.refundCalls)
	require.NotNil(t, client.refund)
	require.Equal(t, refundFallbackKey, client.refund.GetRequestId())

	entries := svc.AuditRecorder.Entries()
	require.Len(t, entries, 2)
	require.Equal(t, commerceMyRechargePath+"/checkout", entries[0].Path)
	require.Contains(t, entries[0].RequestBody, `"object_id":"9007199254740993"`)
	require.Contains(t, entries[0].RequestBody, `"request_id":"`+checkoutFallbackKey+`"`)
	require.Equal(t, commercePaymentPath+"/recharge/refund", entries[1].Path)
	require.Contains(t, entries[1].RequestBody, `"object_id":"9007199254740993/9007199254740998"`)
	require.Contains(t, entries[1].RequestBody, `"request_id":"`+refundFallbackKey+`"`)

	// 3. 请求体 request_id 与 Idempotency-Key 均非空且不一致时，必须拒绝且不调用下游。
	identity.action = v1.PermissionMyRecharge
	w = commerceDo(server, http.MethodPost, commerceMyRechargePath+"/checkout",
		`{"package_id":"12","package_revision":"1","method":"WECHAT","terminal":"DESKTOP","request_id":"checkout-body-key-001"}`,
		"buyer", "checkout-header-key-1")
	require.Contains(t, w.Body.String(), `"success":false`)
	require.Equal(t, 1, client.checkoutCalls)

	identity.action = v1.PermissionRechargeRefund
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/recharge/refund",
		`{"recharge_id":"9007199254740993","request_id":"refund-body-key-0001","reason":"mismatch test"}`,
		"buyer", "refund-header-key-001")
	require.Contains(t, w.Body.String(), `"success":false`)
	require.Equal(t, 1, client.refundCalls)

	// 4. 空值、过短（<16）、过长（>128）及非法字符的 request_id / Idempotency-Key 均应被网关拒绝。
	tooLong := strings.Repeat("a", 129)
	for _, invalidKey := range []string{"", "short-key", tooLong, "bad!key-0000000001"} {
		identity.action = v1.PermissionMyRecharge
		w = commerceDo(server, http.MethodPost, commerceMyRechargePath+"/checkout", checkoutBodyNoReqID, "buyer", invalidKey)
		require.Contains(t, w.Body.String(), `"success":false`, "CheckoutRecharge 应拒绝非法 request_id/Idempotency-Key: %q", invalidKey)
		require.Equal(t, 1, client.checkoutCalls)

		identity.action = v1.PermissionRechargeRefund
		w = commerceDo(server, http.MethodPost, commercePaymentPath+"/recharge/refund", refundBodyNoReqID, "buyer", invalidKey)
		require.Contains(t, w.Body.String(), `"success":false`, "RefundRecharge 应拒绝非法 request_id/Idempotency-Key: %q", invalidKey)
		require.Equal(t, 1, client.refundCalls)
	}
}

// TestDeletePaymentMerchantGateway 验证删除收款商户接口的权限校验、严格 JSON 解码、成功返回与引用拒绝映射。
func TestDeletePaymentMerchantGateway(t *testing.T) {
	server, svc, _, identity := commerceHTTP(t)
	client := &paymentClientFixture{}
	svc.CommercePaymentClient = client

	// 1. 仅查看权限被拒绝。
	identity.action = v1.PermissionPaymentSettingsView
	w := commerceDo(server, http.MethodPost, commercePaymentPath+"/merchant/remove", `{"id":"1001","revision":"1"}`, "buyer", "")
	require.Equal(t, http.StatusForbidden, w.Code)
	require.Nil(t, client.deleted)

	// 2. 非法 JSON 与缺少必填字段被严格解码拒绝。
	identity.action = v1.PermissionPaymentSettingsEdit
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/merchant/remove", `{"id":"1001","revision":"1","extra":true}`, "buyer", "")
	require.Contains(t, w.Body.String(), `"success":false`)
	require.Nil(t, client.deleted)

	// 3. 合法请求成功透传并返回删除 ID。
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/merchant/remove", `{"id":"1001","revision":"2"}`, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"id":"1001"`)
	require.NotNil(t, client.deleted)
	require.Equal(t, "1001", client.deleted.GetId())
	require.Equal(t, "2", client.deleted.GetRevision())

	// 4. 存在业务引用时映射为 48216。
	client.err = xerr.ToGrpcError(xerr.NewCode(xerr.CommerceDeleteForbidden))
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/merchant/remove", `{"id":"1001","revision":"2"}`, "buyer", "")
	require.Contains(t, w.Body.String(), `"code":48216`)
}

// TestEpayV2NotificationGateway 验证 EPAY_V2 的 GET/POST 公开通知透传、错误兜底与非易支付渠道 GET 拦截。
func TestEpayV2NotificationGateway(t *testing.T) {
	server, svc, _, _ := commerceHTTP(t)
	client := &paymentClientFixture{}
	svc.CommercePaymentClient = client

	path := commercePaymentPath + "/notify/EPAY_V2/9007199254740999"
	const query = "pid=1001&out_trade_no=ORD20261205&trade_no=V2T001&money=10.00&trade_status=TRADE_SUCCESS&timestamp=1764900000&sign_type=RSA&sign=abc%2Bdef%3D"

	// 1. EPAY_V2 GET 通知公开透传，保留原始查询串并禁止缓存与审计放大。
	getW := httptest.NewRecorder()
	server.ServeHTTP(getW, httptest.NewRequest(http.MethodGet, path+"?"+query, nil))
	require.Equal(t, http.StatusOK, getW.Code)
	require.Equal(t, "success", getW.Body.String())
	require.Equal(t, "no-store", getW.Header().Get("Cache-Control"))
	require.Equal(t, "shop", client.notifyTenant)
	require.Equal(t, "EPAY_V2", client.notification.GetChannel())
	require.Equal(t, "9007199254740999", client.notification.GetMerchantId())
	require.Equal(t, "application/x-www-form-urlencoded", client.notification.GetContentType())
	require.Equal(t, query, string(client.notification.GetBody()))
	require.Empty(t, svc.AuditRecorder.Entries())
	require.Empty(t, svc.ErrorRecorder.Entries())

	// 2. EPAY_V2 POST 通知公开透传，原样保留请求体与 Content-Type。
	const postBody = "pid=1001&out_trade_no=ORD20261205&trade_status=TRADE_SUCCESS&timestamp=1764900000&sign_type=RSA&sign=xyz%3D"
	postReq := httptest.NewRequest(http.MethodPost, path, strings.NewReader(postBody))
	postReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	postW := httptest.NewRecorder()
	server.ServeHTTP(postW, postReq)
	require.Equal(t, http.StatusOK, postW.Code)
	require.Equal(t, "success", postW.Body.String())
	require.Equal(t, "no-store", postW.Header().Get("Cache-Control"))
	require.Equal(t, "EPAY_V2", client.notification.GetChannel())
	require.Equal(t, postBody, string(client.notification.GetBody()))
	require.Equal(t, 2, client.notifyCalls)

	// 3. EPAY_V2 空查询 GET 直接返回 failure 且不调用下游。
	emptyW := httptest.NewRecorder()
	server.ServeHTTP(emptyW, httptest.NewRequest(http.MethodGet, path, nil))
	require.Equal(t, http.StatusOK, emptyW.Code)
	require.Equal(t, "failure", emptyW.Body.String())
	require.Equal(t, 2, client.notifyCalls)

	// 4. 非 EPAY / EPAY_V2 渠道的 GET 通知返回 404 且绝不调用下游。
	for _, ch := range []string{"ALIPAY", "WECHAT", "ALLINPAY"} {
		w := httptest.NewRecorder()
		server.ServeHTTP(w, httptest.NewRequest(http.MethodGet, commercePaymentPath+"/notify/"+ch+"/9007199254740999?foo=bar", nil))
		require.Equal(t, http.StatusNotFound, w.Code, "渠道 %s 的 GET 通知必须返回 404", ch)
	}
	require.Equal(t, 2, client.notifyCalls)

	// 5. 非法渠道或非法 merchant_id 匿名访问仍被严格鉴权拦截。
	for _, bad := range []string{
		commercePaymentPath + "/notify/EPAY_V3/9007199254740999?pid=1",
		commercePaymentPath + "/notify/EPAY_V2/0?pid=1",
		commercePaymentPath + "/notify/EPAY_V2/0123?pid=1",
	} {
		w := httptest.NewRecorder()
		server.ServeHTTP(w, httptest.NewRequest(http.MethodGet, bad, nil))
		require.Equal(t, http.StatusUnauthorized, w.Code, "匿名非法路径 %s 不得绕过鉴权", bad)
	}
	require.Equal(t, 2, client.notifyCalls)

	// 6. 下游验签失败或错误时返回纯文本 failure，且不泄露错误详情、不放大审计/错误日志。
	client.err = xerr.ToGrpcError(xerr.NewCodeError(xerr.Forbidden, "rsa-private-detail"))
	errW := httptest.NewRecorder()
	server.ServeHTTP(errW, httptest.NewRequest(http.MethodGet, path+"?"+query, nil))
	require.Equal(t, http.StatusOK, errW.Code)
	require.Equal(t, "failure", errW.Body.String())
	require.NotContains(t, errW.Body.String(), "rsa-private-detail")
	require.Empty(t, svc.AuditRecorder.Entries())
	require.Empty(t, svc.ErrorRecorder.Entries())
}

// TestEpayV2MerchantSubmitAndRefundSwitchesGateway 验证 EPAY_V2 服务商保存、私钥保密与 EPAY/EPAY_V2 退款双开关透传。
func TestEpayV2MerchantSubmitAndRefundSwitchesGateway(t *testing.T) {
	server, svc, _, identity := commerceHTTP(t)
	client := &paymentClientFixture{}
	svc.CommercePaymentClient = client
	identity.action = v1.PermissionPaymentSettingsEdit

	const privSecret = "epay-v2-private-key-pem-fixture"
	const pubSecret = "epay-v2-public-key-pem-fixture"
	const submitPath = commercePaymentPath + "/merchant/submit"

	// 1. 非法 JSON_STRICT（缺少必填 enabled / 未知字段）在网关层拒绝，不调用下游。
	for _, bad := range []string{
		`{"channel":"EPAY_V2","gateway_url":"https://v2.example.test","merchant_ref":"1001","name":"易支付V2","revision":"0"}`,
		`{"channel":"EPAY_V2","gateway_url":"https://v2.example.test","merchant_ref":"1001","name":"易支付V2","enabled":true,"revision":"0","unknown":"x"}`,
	} {
		w := commerceDo(server, http.MethodPost, submitPath, bad, "buyer", "")
		require.Contains(t, w.Body.String(), `"success":false`)
		require.Nil(t, client.merchant)
	}

	// 2. 合法 EPAY_V2 商户含 RSA 公私钥与退款双开关保存：透传完整且绝不在响应或审计日志中泄露凭据。
	v2Body := `{"channel":"EPAY_V2","gateway_url":"https://v2.example.test","merchant_ref":"1001","name":"易支付V2","enabled":true,"revision":"0","allow_refund":true,"allow_user_refund":true,"credential_fields":{"private_key":"` + privSecret + `","public_key":"` + pubSecret + `"}}`
	w := commerceDo(server, http.MethodPost, submitPath, v2Body, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Contains(t, w.Body.String(), `"channel":"EPAY_V2"`)
	require.Contains(t, w.Body.String(), `"credential_configured":true`)
	require.Contains(t, w.Body.String(), `"allow_refund":true`)
	require.Contains(t, w.Body.String(), `"allow_user_refund":true`)
	require.NotContains(t, w.Body.String(), privSecret)
	require.NotContains(t, w.Body.String(), pubSecret)
	require.Equal(t, "EPAY_V2", client.merchant.GetChannel())
	require.Equal(t, privSecret, client.merchant.GetCredentialFields()["private_key"])
	require.Equal(t, pubSecret, client.merchant.GetCredentialFields()["public_key"])
	require.True(t, client.merchant.GetAllowRefund())
	require.True(t, client.merchant.GetAllowUserRefund())

	// 3. EPAY V1 商户开启退款双开关同样原样透传。
	v1Body := `{"channel":"EPAY","gateway_url":"https://v1.example.test","merchant_ref":"1002","name":"易支付V1","enabled":true,"revision":"1","allow_refund":true,"allow_user_refund":false}`
	w = commerceDo(server, http.MethodPost, submitPath, v1Body, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"channel":"EPAY"`)
	require.Contains(t, w.Body.String(), `"allow_refund":true`)
	require.Contains(t, w.Body.String(), `"allow_user_refund":false`)
	require.True(t, client.merchant.GetAllowRefund())
	require.False(t, client.merchant.GetAllowUserRefund())

	for _, entry := range svc.AuditRecorder.Entries() {
		require.NotContains(t, entry.RequestBody, privSecret)
		require.NotContains(t, entry.RequestBody, pubSecret)
		require.NotContains(t, entry.RequestBody, "private_key")
	}
}

// TestResolveManualRefundGateway 验证 POST /blade-commerce/payment/refund/manual-resolve 的精确权限、严格解码、审计脱敏与冲突映射。
func TestResolveManualRefundGateway(t *testing.T) {
	server, svc, _, identity := commerceHTTP(t)
	client := &paymentClientFixture{}
	svc.CommercePaymentClient = client

	const resolvePath = commercePaymentPath + "/refund/manual-resolve"
	const validSucceeded = `{"id":"9007199254741011","revision":"2","outcome":"CONFIRMED_SUCCEEDED","note":"易支付后台已核实退回原卡","channel_refund_no":"EPAY-MAN-001"}`

	// 1. 未认证、跨租户与非精确退款权限全部拒绝且不调用下游。
	require.Equal(t, http.StatusUnauthorized, commerceDo(server, http.MethodPost, resolvePath, validSucceeded, "", "").Code)
	identity.action = v1.PermissionRechargeRefund
	require.Equal(t, http.StatusForbidden, commerceDo(server, http.MethodPost, resolvePath, validSucceeded, "other", "").Code)
	for _, wrong := range []string{"*", "*:*:*", v1.PermissionRechargeView, v1.PermissionPaymentSettingsEdit, v1.PermissionMyRecharge} {
		identity.action = wrong
		require.Equal(t, http.StatusForbidden, commerceDo(server, http.MethodPost, resolvePath, validSucceeded, "staff", "").Code)
	}
	require.Zero(t, client.manualResolveCalls)

	// 2. JSON_STRICT 负向校验：缺少必填字段、数值 ID、未知字段或 camelCase 别名全部在网关层拦截。
	identity.action = v1.PermissionRechargeRefund
	for _, bad := range []string{
		`{"revision":"2","outcome":"CONFIRMED_SUCCEEDED","note":"缺id"}`,
		`{"id":"9007199254741011","outcome":"CONFIRMED_SUCCEEDED","note":"缺revision"}`,
		`{"id":"9007199254741011","revision":"2","note":"缺outcome"}`,
		`{"id":"9007199254741011","revision":"2","outcome":"CONFIRMED_SUCCEEDED"}`,
		`{"id":9007199254741011,"revision":"2","outcome":"CONFIRMED_SUCCEEDED","note":"数值ID"}`,
		`{"id":"9007199254741011","revision":"2","outcome":"CONFIRMED_SUCCEEDED","note":"未知字段","extra":"1"}`,
		`{"id":"9007199254741011","revision":"2","outcome":"CONFIRMED_SUCCEEDED","note":"驼峰","channelRefundNo":"X"}`,
	} {
		w := commerceDo(server, http.MethodPost, resolvePath, bad, "staff", "")
		require.Contains(t, w.Body.String(), `"success":false`, "非法载荷应被拒绝: %s", bad)
	}
	require.Zero(t, client.manualResolveCalls)

	// 3. CONFIRMED_SUCCEEDED 合法请求：正确透传、返回人工审计三字段且审计日志不记录自由文本 note。
	w := commerceDo(server, http.MethodPost, resolvePath, validSucceeded, "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Contains(t, w.Body.String(), `"state":"SUCCEEDED"`)
	require.Contains(t, w.Body.String(), `"channel_refund_no":"EPAY-MAN-001"`)
	require.Contains(t, w.Body.String(), `"manual_resolved_by":"1001"`)
	require.Contains(t, w.Body.String(), `"manual_resolved_at":"2026-12-05T12:00:00Z"`)
	require.Contains(t, w.Body.String(), `"manual_resolution_note":"易支付后台已核实退回原卡"`)
	require.Equal(t, 1, client.manualResolveCalls)
	require.Equal(t, "9007199254741011", client.manualResolve.GetId())
	require.Equal(t, "2", client.manualResolve.GetRevision())
	require.Equal(t, "CONFIRMED_SUCCEEDED", client.manualResolve.GetOutcome())
	require.Equal(t, "EPAY-MAN-001", client.manualResolve.GetChannelRefundNo())

	// 4. CONFIRMED_FAILED 可省略 channel_refund_no。
	const validFailed = `{"id":"9007199254741012","revision":"2","outcome":"CONFIRMED_FAILED","note":"易支付后台查无退款记录"}`
	w = commerceDo(server, http.MethodPost, resolvePath, validFailed, "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"state":"FAILED"`)
	require.Contains(t, w.Body.String(), `"failure_code":"MANUAL_CONFIRMED_FAILED"`)
	require.Equal(t, "", client.manualResolve.GetChannelRefundNo())

	entries := svc.AuditRecorder.Entries()
	require.GreaterOrEqual(t, len(entries), 2)
	lastTwo := entries[len(entries)-2:]
	require.Equal(t, resolvePath, lastTwo[0].Path)
	require.Contains(t, lastTwo[0].RequestBody, `"object_id":"9007199254741011"`)
	require.Equal(t, resolvePath, lastTwo[1].Path)
	require.Contains(t, lastTwo[1].RequestBody, `"object_id":"9007199254741012"`)
	for _, entry := range entries {
		require.NotContains(t, entry.RequestBody, "易支付后台已核实退回原卡")
		require.NotContains(t, entry.RequestBody, "易支付后台查无退款记录")
	}

	// 5. 并发版本冲突（CommerceRefundAlreadyHandled = 48232）正确映射且不泄露内部信息。
	client.err = xerr.ToGrpcError(xerr.NewCodeError(xerr.CommerceRefundAlreadyHandled, "internal-lock-detail"))
	w = commerceDo(server, http.MethodPost, resolvePath, validSucceeded, "staff", "")
	require.Contains(t, w.Body.String(), `"code":48232`)
	require.NotContains(t, w.Body.String(), "internal-lock-detail")
}
