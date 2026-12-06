// Package handler 验证商品在线直付网关路由、严格校验、误差映射、正交配置与扩展 DTO。
package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-blade/api/openapi"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"gopkg.in/yaml.v3"
)

const commerceDirectPayPath = "/blade-commerce/shop/direct-pay"
const commerceMyDirectPurchasePath = "/blade-commerce/me/direct-purchases"

type directPayPaymentFixture struct {
	v1.CommercePaymentServiceClient
	lastSettingsReq     *v1.SavePaymentSettingsRequest
	lastOptionsReq      *v1.RechargeOptionsRequest
	lastCheckoutReq     *v1.CheckoutDirectPurchaseRequest
	lastListReq         *v1.DirectPurchaseListRequest
	lastGetReq          *v1.IDRequest
	lastCancelReq       *v1.CancelMyDirectPurchaseRequest
	lastAdminListReq    *v1.AdminRechargeListRequest
	lastApplyRefundReq  *v1.ApplyMyRefundRequest
	lastCancelRefundReq *v1.CancelMyRefundRequest
	err                 error
}

func (f *directPayPaymentFixture) SavePaymentSettings(_ context.Context, req *v1.SavePaymentSettingsRequest, _ ...grpc.CallOption) (*v1.PaymentSettings, error) {
	f.lastSettingsReq = req
	if f.err != nil {
		return nil, f.err
	}
	policy := req.GetPlatformPolicy()
	if policy == nil {
		policy = &v1.PaymentPlatformPolicy{
			BalancePayEnabled: true,
			BalancePaySort:    0,
			ComboPayEnabled:   true,
			DefaultMethod:     "AUTO",
			Revision:          "0",
		}
	} else {
		policy = &v1.PaymentPlatformPolicy{
			BalancePayEnabled: policy.GetBalancePayEnabled(),
			BalancePaySort:    policy.GetBalancePaySort(),
			ComboPayEnabled:   policy.GetComboPayEnabled(),
			DefaultMethod:     policy.GetDefaultMethod(),
			Revision:          "2",
		}
	}
	return &v1.PaymentSettings{
		Enabled:                  req.GetEnabled(),
		Revision:                 "2",
		DirectPayEnabled:         req.GetDirectPayEnabled(),
		DirectPayRevision:        "3",
		DirectPayReadinessIssues: []string{},
		Addresses:                req.GetAddresses(),
		PlatformPolicy:           policy,
	}, nil
}

func (f *directPayPaymentFixture) GetDirectPayOptions(_ context.Context, req *v1.RechargeOptionsRequest, _ ...grpc.CallOption) (*v1.DirectPayOptions, error) {
	f.lastOptionsReq = req
	if f.err != nil {
		return nil, f.err
	}
	return &v1.DirectPayOptions{
		Enabled:           true,
		Methods:           []string{"ALIPAY", "WECHAT"},
		MinAmountFen:      "1",
		MaxAmountFen:      "100000000",
		PointsPerYuan:     "100",
		BalancePayEnabled: true,
		ComboPayEnabled:   true,
		DefaultMethod:     "BALANCE",
		OrderedMethods: []*v1.CheckoutPaymentMethod{
			{Method: "BALANCE", Sort: 0, Enabled: true},
			{Method: "ALIPAY", Sort: 1, Enabled: true},
			{Method: "WECHAT", Sort: 2, Enabled: true},
		},
	}, nil
}

func (f *directPayPaymentFixture) CheckoutDirectPurchase(_ context.Context, req *v1.CheckoutDirectPurchaseRequest, _ ...grpc.CallOption) (*v1.DirectPurchaseCheckout, error) {
	f.lastCheckoutReq = req
	if f.err != nil {
		return nil, f.err
	}
	return &v1.DirectPurchaseCheckout{
		Intent: &v1.DirectPurchase{
			Id:                    "9001",
			RechargeId:            "8001",
			ProductId:             "101",
			SkuId:                 req.GetSkuId(),
			ProductName:           "月卡",
			SkuName:               "30天",
			DeliveryType:          "CARD",
			Quantity:              req.GetQuantity(),
			TotalPoints:           "1000",
			UseBalance:            req.GetUseBalance(),
			ExpectedBalancePoints: req.GetExpectedBalancePoints(),
			CashPoints:            "600",
			CashAmountFen:         req.GetExpectedCashAmountFen(),
			CashMethod:            req.GetMethod(),
			IntentState:           "PENDING_PAYMENT",
			ExpiresAt:             "2026-12-06T12:15:00Z",
		},
		Instruction: &v1.PaymentInstruction{
			Kind:  "QR",
			Value: "weixin://wxpay/test",
		},
	}, nil
}

func (f *directPayPaymentFixture) ListMyDirectPurchases(_ context.Context, req *v1.DirectPurchaseListRequest, _ ...grpc.CallOption) (*v1.DirectPurchaseList, error) {
	f.lastListReq = req
	if f.err != nil {
		return nil, f.err
	}
	return &v1.DirectPurchaseList{
		Records: []*v1.DirectPurchase{{
			Id:          "9001",
			IntentState: "PENDING_PAYMENT",
			CashMethod:  "WECHAT",
		}},
		Total:   "1",
		Current: req.GetCurrent(),
		Size:    req.GetSize(),
	}, nil
}

func (f *directPayPaymentFixture) GetMyDirectPurchase(_ context.Context, req *v1.IDRequest, _ ...grpc.CallOption) (*v1.DirectPurchaseCheckout, error) {
	f.lastGetReq = req
	if f.err != nil {
		return nil, f.err
	}
	return &v1.DirectPurchaseCheckout{
		Intent: &v1.DirectPurchase{
			Id:          req.GetId(),
			IntentState: "COMPLETED",
			OrderId:     "7001",
		},
		Order: &v1.OrderDetail{
			Order: &v1.Order{
				Id:               "7001",
				OrderNo:          "CD202612060001",
				BuyerId:          "7",
				TotalPoints:      "1000",
				SettlementMethod: "MIXED",
				BalancePoints:    "400",
				CashPoints:       "600",
				CashAmountFen:    "600",
				CashMethod:       "WECHAT",
				DirectPurchaseId: req.GetId(),
				RechargeId:       "8001",
			},
		},
	}, nil
}

func (f *directPayPaymentFixture) CancelMyDirectPurchase(_ context.Context, req *v1.CancelMyDirectPurchaseRequest, _ ...grpc.CallOption) (*v1.DirectPurchase, error) {
	f.lastCancelReq = req
	if f.err != nil {
		return nil, f.err
	}
	return &v1.DirectPurchase{Id: req.GetId(), IntentState: "CANCELLED"}, nil
}

func (f *directPayPaymentFixture) ListRecharges(_ context.Context, req *v1.AdminRechargeListRequest, _ ...grpc.CallOption) (*v1.AdminRechargeList, error) {
	f.lastAdminListReq = req
	if f.err != nil {
		return nil, f.err
	}
	return &v1.AdminRechargeList{
		Records: []*v1.AdminRechargeOrder{{
			BuyerName:    "林晓明",
			BuyerAccount: "linxm",
			Order: &v1.RechargeOrder{
				Id:               "8001",
				OrderScene:       "DIRECT_PURCHASE",
				DirectOrderId:    "7001",
				DirectPurchaseId: "9001",
			},
		}},
		Total:   "1",
		Current: req.GetCurrent(),
		Size:    req.GetSize(),
	}, nil
}

func (f *directPayPaymentFixture) ApplyMyRefund(_ context.Context, req *v1.ApplyMyRefundRequest, _ ...grpc.CallOption) (*v1.UserRefundTicket, error) {
	f.lastApplyRefundReq = req
	if f.err != nil {
		return nil, f.err
	}
	return &v1.UserRefundTicket{Id: "6001", State: "PENDING"}, nil
}

func (f *directPayPaymentFixture) CancelMyRefund(_ context.Context, req *v1.CancelMyRefundRequest, _ ...grpc.CallOption) (*v1.UserRefundTicket, error) {
	f.lastCancelRefundReq = req
	if f.err != nil {
		return nil, f.err
	}
	return &v1.UserRefundTicket{Id: req.GetId(), State: "CANCELLED"}, nil
}

func TestDirectPayGatewayRoutesAuthValidationAndBeforeInvoke(t *testing.T) {
	server, svcCtx, _, identity := commerceHTTP(t)
	svcCtx.Config.TrustedProxyCIDRs = []string{"127.0.0.1/32"}
	client := &directPayPaymentFixture{}
	svcCtx.CommercePaymentClient = client

	const checkoutBody = `{"sku_id":"23","quantity":1,"sale_revision":"5","use_balance":true,"expected_balance_points":"400","expected_cash_amount_fen":"600","method":"WECHAT","terminal":"DESKTOP","request_id":"direct_pay_req_00001"}`

	// 1. 匿名 401 与无权限 403 拦截。
	for _, tc := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, commerceDirectPayPath + "/options?terminal=DESKTOP", ""},
		{http.MethodPost, commerceDirectPayPath + "/checkout", checkoutBody},
		{http.MethodGet, commerceMyDirectPurchasePath + "?current=1&size=10", ""},
		{http.MethodGet, commerceMyDirectPurchasePath + "/detail?id=9001", ""},
		{http.MethodPost, commerceMyDirectPurchasePath + "/cancel", `{"id":"9001"}`},
	} {
		w := commerceDo(server, tc.method, tc.path, tc.body, "", "")
		require.Equal(t, http.StatusUnauthorized, w.Code, tc.path)

		identity.action = v1.PermissionMyRecharge
		w = commerceDo(server, tc.method, tc.path, tc.body, "buyer", "")
		require.Equal(t, http.StatusForbidden, w.Code, tc.path)
	}

	// 2. 授予 commerce:shop:redeem 后 5 个直付端点全部放行且携带 no-store、omit_audit_payload 与 client_ip 注入。
	identity.action = v1.PermissionShopRedeem

	w := commerceDo(server, http.MethodGet, commerceDirectPayPath+"/options?terminal=DESKTOP", "", "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Equal(t, "DESKTOP", client.lastOptionsReq.GetTerminal())
	require.Contains(t, w.Body.String(), `"points_per_yuan":"100"`)
	require.Contains(t, w.Body.String(), `"balance_pay_enabled":true`)
	require.Contains(t, w.Body.String(), `"combo_pay_enabled":true`)
	require.Contains(t, w.Body.String(), `"default_method":"BALANCE"`)
	require.Contains(t, w.Body.String(), `"ordered_methods":[{"method":"BALANCE","sort":0,"enabled":true},{"method":"ALIPAY","sort":1,"enabled":true},{"method":"WECHAT","sort":2,"enabled":true}]`)

	req := httptest.NewRequest(http.MethodPost, commerceDirectPayPath+"/checkout", strings.NewReader(checkoutBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Blade-Auth", "buyer")
	req.RemoteAddr = "127.0.0.1:43210"
	req.Header.Set("X-Forwarded-For", "198.51.100.24, 127.0.0.1")
	w = httptest.NewRecorder()
	server.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.NotNil(t, client.lastCheckoutReq)
	require.Equal(t, "198.51.100.24", client.lastCheckoutReq.GetClientIp())
	require.Equal(t, "direct_pay_req_00001", client.lastCheckoutReq.GetRequestId())
	require.Contains(t, w.Body.String(), `"intent_state":"PENDING_PAYMENT"`)

	// Idempotency-Key 回填 request_id 并拒绝与 body 冲突或短键。
	const checkoutNoReqID = `{"sku_id":"23","quantity":1,"sale_revision":"5","use_balance":false,"expected_balance_points":"0","expected_cash_amount_fen":"1000","method":"ALIPAY","terminal":"MOBILE"}`
	w = commerceDo(server, http.MethodPost, commerceDirectPayPath+"/checkout", checkoutNoReqID, "buyer", "direct_pay_hdr_00002")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "direct_pay_hdr_00002", client.lastCheckoutReq.GetRequestId())

	w = commerceDo(server, http.MethodPost, commerceDirectPayPath+"/checkout", checkoutBody, "buyer", "different_header_00003")
	require.Equal(t, http.StatusBadRequest, w.Code)

	w = commerceDo(server, http.MethodPost, commerceDirectPayPath+"/checkout", checkoutNoReqID, "buyer", "short")
	require.Equal(t, http.StatusBadRequest, w.Code)

	w = commerceDo(server, http.MethodGet, commerceMyDirectPurchasePath+"?current=2&size=15&intent_state=PENDING_PAYMENT", "", "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, int32(2), client.lastListReq.GetCurrent())
	require.Equal(t, int32(15), client.lastListReq.GetSize())
	require.Equal(t, "PENDING_PAYMENT", client.lastListReq.GetIntentState())

	w = commerceDo(server, http.MethodGet, commerceMyDirectPurchasePath+"/detail?id=9001", "", "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "9001", client.lastGetReq.GetId())
	require.Contains(t, w.Body.String(), `"balance_points":"400"`)
	require.Contains(t, w.Body.String(), `"direct_purchase_id":"9001"`)

	w = commerceDo(server, http.MethodPost, commerceMyDirectPurchasePath+"/cancel", `{"id":"9001"}`, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "9001", client.lastCancelReq.GetId())
	require.Contains(t, w.Body.String(), `"intent_state":"CANCELLED"`)

	// 3. 验证 omit_audit_payload：直付下单/取消审计仅保留 object_id/request_id/result_code，不落原始请求正文。
	entries := svcCtx.AuditRecorder.Entries()
	require.NotEmpty(t, entries)
	var directPaySuccess int
	for _, entry := range entries {
		if entry.Path == commerceDirectPayPath+"/checkout" || entry.Path == commerceMyDirectPurchasePath+"/cancel" {
			require.NotContains(t, entry.RequestBody, `"expected_cash_amount_fen"`)
			require.NotContains(t, entry.RequestBody, `"client_ip"`)
			if strings.Contains(entry.RequestBody, `"result_code":200`) {
				directPaySuccess++
			}
		}
	}
	require.GreaterOrEqual(t, directPaySuccess, 2)

	// 4. 严格 JSON 与 Query 白名单校验（未知字段、server_injected 字段、未知查询参数均拒收 400 且不触发下游 RPC）。
	client.lastCheckoutReq = nil
	w = commerceDo(server, http.MethodPost, commerceDirectPayPath+"/checkout", `{"sku_id":"23","quantity":1,"sale_revision":"5","use_balance":false,"expected_cash_amount_fen":"1000","method":"ALIPAY","terminal":"DESKTOP","request_id":"direct_pay_req_00001","extra":"bad"}`, "buyer", "")
	require.Contains(t, w.Body.String(), `"code":400`)
	require.Contains(t, w.Body.String(), `"success":false`)
	require.Nil(t, client.lastCheckoutReq)

	w = commerceDo(server, http.MethodPost, commerceDirectPayPath+"/checkout", `{"sku_id":"23","quantity":1,"sale_revision":"5","use_balance":false,"expected_cash_amount_fen":"1000","method":"ALIPAY","terminal":"DESKTOP","request_id":"direct_pay_req_00001","client_ip":"1.2.3.4"}`, "buyer", "")
	require.Contains(t, w.Body.String(), `"code":400`)
	require.Contains(t, w.Body.String(), `"success":false`)
	require.Nil(t, client.lastCheckoutReq)

	client.lastCancelReq = nil
	w = commerceDo(server, http.MethodPost, commerceMyDirectPurchasePath+"/cancel", `{"id":"9001","unknown":1}`, "buyer", "")
	require.Contains(t, w.Body.String(), `"code":400`)
	require.Contains(t, w.Body.String(), `"success":false`)
	require.Nil(t, client.lastCancelReq)

	client.lastOptionsReq = nil
	w = commerceDo(server, http.MethodGet, commerceDirectPayPath+"/options?terminal=DESKTOP&unknown=1", "", "buyer", "")
	require.Contains(t, w.Body.String(), `"code":400`)
	require.Contains(t, w.Body.String(), `"success":false`)
	require.Nil(t, client.lastOptionsReq)
}

func TestDirectPayErrorPassthroughAndAnyPermissionRefund(t *testing.T) {
	server, svcCtx, mock, identity := commerceHTTP(t)
	client := &directPayPaymentFixture{}
	svcCtx.CommercePaymentClient = client
	identity.action = v1.PermissionShopRedeem

	// 1. ErrorProfile_PAYMENT 透传 48233-48238 且脱敏内部诊断信息。
	const checkoutBody = `{"sku_id":"23","quantity":1,"sale_revision":"5","use_balance":false,"expected_balance_points":"0","expected_cash_amount_fen":"1000","method":"WECHAT","terminal":"DESKTOP","request_id":"direct_pay_err_00001"}`
	for _, code := range []int{
		xerr.CommerceDirectPayUnavailable,
		xerr.CommerceBalanceSufficient,
		xerr.CommerceDirectPayAmountInvalid,
		xerr.CommerceDirectOrderRefundBlocked,
		xerr.CommerceBalancePayDisabled,
		xerr.CommerceComboPayDisabled,
	} {
		client.err = xerr.ToGrpcError(xerr.NewCodeError(code, "internal secret trace"))
		w := commerceDo(server, http.MethodPost, commerceDirectPayPath+"/checkout", checkoutBody, "buyer", "")
		require.Equal(t, http.StatusOK, w.Code)
		var out struct {
			Code int    `json:"code"`
			Msg  string `json:"msg"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
		require.Equal(t, code, out.Code)
		require.Equal(t, xerr.MapErrMsg(code), out.Msg)
		require.NotContains(t, w.Body.String(), "internal secret trace")
	}

	// 1b. ErrorProfile_COMMERCE (Redeem) 透传 48237 且脱敏内部诊断信息。
	mock.err = xerr.ToGrpcError(xerr.NewCodeError(xerr.CommerceBalancePayDisabled, "internal redeem secret"))
	redeemW := commerceDo(server, http.MethodPost, "/blade-commerce/shop/redeem", `{"sku_id":"23","quantity":1,"sale_revision":"5","request_id":"redeem_balance_disabled_01"}`, "buyer", "")
	require.Equal(t, http.StatusOK, redeemW.Code)
	var redeemOut struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
	}
	require.NoError(t, json.Unmarshal(redeemW.Body.Bytes(), &redeemOut))
	require.Equal(t, xerr.CommerceBalancePayDisabled, redeemOut.Code)
	require.Equal(t, xerr.MapErrMsg(xerr.CommerceBalancePayDisabled), redeemOut.Msg)
	require.NotContains(t, redeemW.Body.String(), "internal redeem secret")
	mock.err = nil

	// 2. ApplyMyRefund 与 CancelMyRefund 同时放行 commerce:shop:redeem 与 commerce:me:recharge，拒绝无关权限。
	client.err = nil
	for _, perm := range []string{v1.PermissionShopRedeem, v1.PermissionMyRecharge} {
		identity.action = perm
		w := commerceDo(server, http.MethodPost, commerceMyRechargePath+"/refund", `{"recharge_id":"8001","request_id":"refund_req_00000001","reason":"直付兜底转余额退款"}`, "buyer", "")
		require.Equal(t, http.StatusOK, w.Code)
		require.Contains(t, w.Body.String(), `"state":"PENDING"`)

		w = commerceDo(server, http.MethodPost, commerceMyRechargePath+"/refund/cancel", `{"id":"6001","revision":"1"}`, "buyer", "")
		require.Equal(t, http.StatusOK, w.Code)
		require.Contains(t, w.Body.String(), `"state":"CANCELLED"`)
	}

	identity.action = v1.PermissionCatalogView
	w := commerceDo(server, http.MethodPost, commerceMyRechargePath+"/refund", `{"recharge_id":"8001","request_id":"refund_req_00000002","reason":"forbidden"}`, "buyer", "")
	require.Equal(t, http.StatusForbidden, w.Code)
	w = commerceDo(server, http.MethodPost, commerceMyRechargePath+"/refund/cancel", `{"id":"6001","revision":"1"}`, "buyer", "")
	require.Equal(t, http.StatusForbidden, w.Code)
}

func TestDirectPayPaymentSettingsOrthogonalSaveAndExtendedDTOs(t *testing.T) {
	server, svcCtx, mock, identity := commerceHTTP(t)
	client := &directPayPaymentFixture{}
	svcCtx.CommercePaymentClient = client

	// 1. SavePaymentSettings 正交保存校验。
	identity.action = v1.PermissionPaymentSettingsEdit
	w := commerceDo(server, http.MethodPost, commercePaymentPath+"/settings", `{"scope":"DIRECT_PAY","direct_pay_enabled":true,"direct_pay_revision":"1"}`, "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "DIRECT_PAY", client.lastSettingsReq.GetScope())
	require.True(t, client.lastSettingsReq.GetDirectPayEnabled())
	require.Equal(t, "1", client.lastSettingsReq.GetDirectPayRevision())
	require.Contains(t, w.Body.String(), `"direct_pay_enabled":true`)
	require.Contains(t, w.Body.String(), `"direct_pay_revision":"3"`)

	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/settings", `{"scope":"RECHARGE","enabled":true,"revision":"4"}`, "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "RECHARGE", client.lastSettingsReq.GetScope())
	require.True(t, client.lastSettingsReq.GetEnabled())

	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/settings", `{"scope":"PLATFORM_POLICY","platform_policy":{"balance_pay_enabled":false,"balance_pay_sort":2,"combo_pay_enabled":false,"default_method":"WECHAT","revision":"1"}}`, "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "PLATFORM_POLICY", client.lastSettingsReq.GetScope())
	require.NotNil(t, client.lastSettingsReq.GetPlatformPolicy())
	require.False(t, client.lastSettingsReq.GetPlatformPolicy().GetBalancePayEnabled())
	require.EqualValues(t, 2, client.lastSettingsReq.GetPlatformPolicy().GetBalancePaySort())
	require.False(t, client.lastSettingsReq.GetPlatformPolicy().GetComboPayEnabled())
	require.Equal(t, "WECHAT", client.lastSettingsReq.GetPlatformPolicy().GetDefaultMethod())
	require.Equal(t, "1", client.lastSettingsReq.GetPlatformPolicy().GetRevision())
	require.Contains(t, w.Body.String(), `"platform_policy":{"balance_pay_enabled":false,"balance_pay_sort":2,"combo_pay_enabled":false,"default_method":"WECHAT","revision":"2"}`)

	for _, bad := range []string{
		`{"scope":"DIRECT_PAY","enabled":true,"direct_pay_enabled":true,"direct_pay_revision":"1"}`,
		`{"scope":"DIRECT_PAY","direct_pay_enabled":true,"direct_pay_revision":"1","platform_policy":{"balance_pay_enabled":true,"balance_pay_sort":0,"combo_pay_enabled":true,"default_method":"AUTO","revision":"0"}}`,
		`{"scope":"RECHARGE","enabled":true,"direct_pay_enabled":true}`,
		`{"scope":"PLATFORM_POLICY","enabled":true,"platform_policy":{"balance_pay_enabled":true,"balance_pay_sort":0,"combo_pay_enabled":true,"default_method":"AUTO","revision":"0"}}`,
		`{"scope":"PLATFORM_POLICY","platform_policy":{"balance_pay_enabled":true,"balance_pay_sort":-1,"combo_pay_enabled":true,"default_method":"AUTO","revision":"0"}}`,
		`{"scope":"PLATFORM_POLICY","platform_policy":{"balance_pay_sort":0,"combo_pay_enabled":true,"default_method":"AUTO","revision":"0"}}`,
		`{"scope":"PLATFORM_POLICY","platform_policy":{"balance_pay_enabled":true,"balance_pay_sort":0,"combo_pay_enabled":true,"default_method":"AUTO","revision":"0","extra":"1"}}`,
		`{"scope":"PLATFORM_POLICY","platform_policy":{"balance_pay_enabled":true,"balance_pay_sort":0,"combo_pay_enabled":true,"default_method":null,"revision":"0"}}`,
		`{"scope":"UNKNOWN","direct_pay_enabled":true}`,
		`{"enabled":true,"direct_pay_enabled":true}`,
	} {
		client.lastSettingsReq = nil
		w = commerceDo(server, http.MethodPost, commercePaymentPath+"/settings", bad, "staff", "")
		require.Contains(t, w.Body.String(), `"code":400`, bad)
		require.Contains(t, w.Body.String(), `"success":false`, bad)
		require.Nil(t, client.lastSettingsReq, bad)
	}

	// 2. 扩展 DTO 与查询参数白名单：ListMyOrders / ListMyEntries / AdminRechargeList。
	mock.myOrder = &v1.Order{
		Id:               "7001",
		OrderNo:          "CD202612060001",
		BuyerId:          "7",
		ProductId:        "2001",
		SkuId:            "3001",
		TotalPoints:      "1000",
		SettlementMethod: "MIXED",
		BalancePoints:    "400",
		CashPoints:       "600",
		CashAmountFen:    "600",
		CashMethod:       "WECHAT",
		DirectPurchaseId: "9001",
		RechargeId:       "8001",
	}
	mock.myEntry = &v1.Entry{
		Id:         "5001",
		AccountId:  "100",
		Delta:      "0",
		SourceType: "DIRECT_PAY",
		SourceId:   "8001",
		OrderId:    "7001",
	}

	identity.action = v1.PermissionMyOrders
	w = commerceDo(server, http.MethodGet, "/blade-commerce/me/orders?current=1&size=20&settlement_method=MIXED&fulfillment_status=IN_PROGRESS", "", "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	lastOrderReq, ok := mock.last.(*v1.OrderListRequest)
	require.True(t, ok)
	require.Equal(t, "MIXED", lastOrderReq.GetSettlementMethod())
	require.Equal(t, "IN_PROGRESS", lastOrderReq.GetFulfillmentStatus())
	require.Contains(t, w.Body.String(), `"product_id":"2001"`)
	require.Contains(t, w.Body.String(), `"sku_id":"3001"`)
	require.Contains(t, w.Body.String(), `"balance_points":"400"`)
	require.Contains(t, w.Body.String(), `"cash_amount_fen":"600"`)
	require.Contains(t, w.Body.String(), `"cash_method":"WECHAT"`)
	require.Contains(t, w.Body.String(), `"direct_purchase_id":"9001"`)
	require.Contains(t, w.Body.String(), `"recharge_id":"8001"`)

	w = commerceDo(server, http.MethodGet, "/blade-commerce/me/orders?current=1&size=20&bogus=1", "", "buyer", "")
	require.Contains(t, w.Body.String(), `"code":400`)
	require.Contains(t, w.Body.String(), `"success":false`)

	identity.action = v1.PermissionMyAssets
	w = commerceDo(server, http.MethodGet, "/blade-commerce/me/entries?current=1&size=20&include_direct_pass_through=true&direction=INCOME", "", "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	lastEntryReq, ok := mock.last.(*v1.EntryListRequest)
	require.True(t, ok)
	require.True(t, lastEntryReq.GetIncludeDirectPassThrough())
	require.Equal(t, "INCOME", lastEntryReq.GetDirection())
	require.Contains(t, w.Body.String(), `"order_id":"7001"`)

	w = commerceDo(server, http.MethodGet, "/blade-commerce/me/entries?current=1&size=20&include_direct_pass_through=invalid", "", "buyer", "")
	require.Contains(t, w.Body.String(), `"code":400`)
	require.Contains(t, w.Body.String(), `"success":false`)

	identity.action = v1.PermissionAssetView
	w = commerceDo(server, http.MethodGet, "/blade-commerce/asset/entry/list?current=1&size=20&direction=EXPENSE", "", "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	lastEntryReq, ok = mock.last.(*v1.EntryListRequest)
	require.True(t, ok)
	require.Equal(t, "EXPENSE", lastEntryReq.GetDirection())

	identity.action = v1.PermissionRechargeView
	w = commerceDo(server, http.MethodGet, commercePaymentPath+"/recharge/list?current=1&size=20&order_scene=DIRECT_PURCHASE&buyer_keyword=linxm", "", "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "DIRECT_PURCHASE", client.lastAdminListReq.GetOrderScene())
	require.Equal(t, "linxm", client.lastAdminListReq.GetBuyerKeyword())
	require.Contains(t, w.Body.String(), `"order_scene":"DIRECT_PURCHASE"`)
	require.Contains(t, w.Body.String(), `"direct_order_id":"7001"`)
	require.Contains(t, w.Body.String(), `"direct_purchase_id":"9001"`)
	require.Contains(t, w.Body.String(), `"buyer_name":"林晓明"`)
	require.Contains(t, w.Body.String(), `"buyer_account":"linxm"`)

	// 3. 验证 OpenAPI YAML 包含全部 5 个直付端点与扩展字段。
	var doc struct {
		Paths      map[string]map[string]any `yaml:"paths"`
		Components struct {
			Schemas map[string]struct {
				Properties map[string]any `yaml:"properties"`
			} `yaml:"schemas"`
		} `yaml:"components"`
	}
	require.NoError(t, yaml.Unmarshal(openapi.SpecYAML, &doc))
	require.Contains(t, doc.Paths["/blade-commerce/shop/direct-pay/options"], "get")
	require.Contains(t, doc.Paths["/blade-commerce/shop/direct-pay/checkout"], "post")
	require.Contains(t, doc.Paths["/blade-commerce/me/direct-purchases"], "get")
	require.Contains(t, doc.Paths["/blade-commerce/me/direct-purchases/detail"], "get")
	require.Contains(t, doc.Paths["/blade-commerce/me/direct-purchases/cancel"], "post")
	require.Contains(t, doc.Paths["/blade-commerce/payment/methods/order"], "post")
	require.Contains(t, doc.Components.Schemas["Order"].Properties, "balance_points")
	require.Contains(t, doc.Components.Schemas["Order"].Properties, "product_id")
	require.Contains(t, doc.Components.Schemas["Order"].Properties, "sku_id")
	require.Contains(t, doc.Components.Schemas["Entry"].Properties, "order_id")
	require.Contains(t, doc.Components.Schemas["RechargeOrder"].Properties, "order_scene")
	require.Contains(t, doc.Components.Schemas["AdminRechargeOrder"].Properties, "buyer_name")
	require.Contains(t, doc.Components.Schemas["AdminRechargeOrder"].Properties, "buyer_account")
	require.Contains(t, doc.Components.Schemas["PaymentSettings"].Properties, "direct_pay_enabled")
	require.Contains(t, doc.Components.Schemas["PaymentSettings"].Properties, "platform_policy")
	require.Contains(t, doc.Components.Schemas["DirectPayOptions"].Properties, "balance_pay_enabled")
	require.Contains(t, doc.Components.Schemas["DirectPayOptions"].Properties, "combo_pay_enabled")
	require.Contains(t, doc.Components.Schemas["DirectPayOptions"].Properties, "default_method")
	require.Contains(t, doc.Components.Schemas["DirectPayOptions"].Properties, "ordered_methods")
}
