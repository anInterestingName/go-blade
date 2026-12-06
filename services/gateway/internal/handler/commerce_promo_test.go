// Package handler 验证充值优惠码路由、受管开关、CSV 流式下载、试算限流组及下单取消边界。
package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	cv1 "github.com/go-blade/api/proto/commerce/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/ratelimit"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
)

type promoClientMock struct {
	cv1.CommercePromoServiceClient
	lastPreview *cv1.PreviewRechargePromoRequest
	lastExport  *cv1.ExportPromoBatchCodesRequest
	previewResp *cv1.RechargePromoPreview
	previewErr  error
	exportResp  *cv1.ExportPromoBatchCodesReply
	exportErr   error
}

func (m *promoClientMock) PreviewRechargePromo(_ context.Context, req *cv1.PreviewRechargePromoRequest, _ ...grpc.CallOption) (*cv1.RechargePromoPreview, error) {
	m.lastPreview = req
	if m.previewErr != nil {
		return nil, m.previewErr
	}
	if m.previewResp != nil {
		return m.previewResp, nil
	}
	return &cv1.RechargePromoPreview{
		DisplayCode:       "SAVE-2000",
		CampaignName:      "双十一立减",
		BenefitType:       "CASH_OFF",
		OriginalAmountFen: "10000",
		DiscountAmountFen: "2000",
		PayableAmountFen:  "8000",
		MinPayableFen:     "100",
		BasePoints:        "10000",
		TierBonusPoints:   "0",
		PromoBonusPoints:  "0",
		FinalPoints:       "10000",
	}, nil
}

func (m *promoClientMock) ExportPromoBatchCodes(_ context.Context, req *cv1.ExportPromoBatchCodesRequest, _ ...grpc.CallOption) (*cv1.ExportPromoBatchCodesReply, error) {
	m.lastExport = req
	if m.exportErr != nil {
		return nil, m.exportErr
	}
	return m.exportResp, nil
}

type promoPaymentClientMock struct {
	cv1.CommercePaymentServiceClient
	lastCheckout *cv1.CheckoutRechargeRequest
	lastCancel   *cv1.CancelMyRechargeRequest
}

func (m *promoPaymentClientMock) CheckoutRecharge(_ context.Context, req *cv1.CheckoutRechargeRequest, _ ...grpc.CallOption) (*cv1.RechargeCheckout, error) {
	m.lastCheckout = req
	return &cv1.RechargeCheckout{
		Order: &cv1.RechargeOrder{
			Id:                "9001",
			PricingMode:       req.GetPricingMode(),
			AmountFen:         "8000",
			OriginalAmountFen: "10000",
			DiscountAmountFen: "2000",
			Points:            "10000",
			PromoBonusPoints:  "0",
			PromoCode:         "SAVE-2000",
			PaymentState:      "PENDING",
			CreditState:       "UNPAID",
		},
	}, nil
}

func (m *promoPaymentClientMock) CancelMyRecharge(_ context.Context, req *cv1.CancelMyRechargeRequest, _ ...grpc.CallOption) (*cv1.RechargeOrder, error) {
	m.lastCancel = req
	return &cv1.RechargeOrder{
		Id:           req.GetRechargeId(),
		PaymentState: "CLOSED",
		CreditState:  "CANCELLED",
	}, nil
}

type promoSettingsMock struct {
	settingsv1.SettingsServiceClient
	enabled    bool
	version    int64
	updateErr  error
	lastMode   settings.ReadMode
	lastUpdate *settingsv1.UpdateManagedSettingRequest
}

func (m *promoSettingsMock) GetManagedSetting(_ context.Context, req *settingsv1.GetManagedSettingRequest, _ ...grpc.CallOption) (*settingsv1.GetManagedSettingResponse, error) {
	m.lastMode = req.GetReadMode()
	src := settingsv1.ValueSource_VALUE_SOURCE_DEFAULT
	if m.version > 0 {
		src = settingsv1.ValueSource_VALUE_SOURCE_EXPLICIT
	}
	return &settingsv1.GetManagedSettingResponse{
		Record: &settingsv1.SettingRecord{
			Key:       req.GetKey(),
			ValueType: settingsv1.ValueType_VALUE_TYPE_BOOL,
			Source:    src,
			Version:   m.version,
			Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: m.enabled},
		},
	}, nil
}

func (m *promoSettingsMock) UpdateManagedSetting(_ context.Context, req *settingsv1.UpdateManagedSettingRequest, _ ...grpc.CallOption) (*settingsv1.UpdateManagedSettingResponse, error) {
	m.lastUpdate = req
	if m.updateErr != nil {
		return nil, m.updateErr
	}
	if req.GetExpectedVersion() != m.version {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsConflict, xerr.MapErrMsg(xerr.SettingsConflict)))
	}
	m.enabled = req.GetBoolValue()
	m.version++
	return &settingsv1.UpdateManagedSettingResponse{
		Record: &settingsv1.SettingRecord{
			Key:       req.GetKey(),
			ValueType: settingsv1.ValueType_VALUE_TYPE_BOOL,
			Source:    settingsv1.ValueSource_VALUE_SOURCE_EXPLICIT,
			Version:   m.version,
			Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: m.enabled},
		},
	}, nil
}

// TestCommercePromoManagedSettingsRoutes 验证 /blade-commerce/promo/settings/{list,item} 的精确权限、单键边界、no-store 与 48302 冲突。
func TestCommercePromoManagedSettingsRoutes(t *testing.T) {
	server, s, _, identity := commerceHTTP(t)
	settingsMock := &promoSettingsMock{enabled: false, version: 0}
	s.SettingsClient = settingsMock

	// 1. 未登录返回 401 且带 Cache-Control: no-store。
	w := commerceDo(server, http.MethodGet, commercePromoSettingsPath+"/list", "", "", "")
	require.Equal(t, http.StatusUnauthorized, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))

	// 2. 仅有 commerce:settings:view/edit 或超管角色但无 commerce:promo:view/edit 必须返回 403。
	identity.role = "administrator"
	identity.action = cv1.PermissionSettingsView
	w = commerceDo(server, http.MethodGet, commercePromoSettingsPath+"/list", "", "staff", "")
	require.Equal(t, http.StatusForbidden, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))

	identity.action = cv1.PermissionSettingsEdit
	w = commerceDo(server, http.MethodPost, commercePromoSettingsPath+"/item",
		`{"key":"commerce.promo.recharge_enabled","enabled":true,"expectedVersion":0}`, "staff", "")
	require.Equal(t, http.StatusForbidden, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))

	// 3. 持有 commerce:promo:view 读取列表仅返回 commerce.promo.recharge_enabled。
	identity.role = "staff"
	identity.action = cv1.PermissionPromoView
	w = commerceDo(server, http.MethodGet, commercePromoSettingsPath+"/list?mode=authoritative", "", "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Equal(t, settings.ReadAuthoritative, settingsMock.lastMode)
	var listEnv struct {
		Code int `json:"code"`
		Data []struct {
			Key     string `json:"key"`
			Enabled bool   `json:"enabled"`
			Version int64  `json:"version"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &listEnv))
	require.Equal(t, 200, listEnv.Code)
	require.Len(t, listEnv.Data, 1)
	require.Equal(t, cv1.PromoRechargeEnabled.Key, listEnv.Data[0].Key)
	require.False(t, listEnv.Data[0].Enabled)

	// 4. 持有 commerce:promo:edit 拒绝未知键；提交合法键成功；陈旧版本号返回 48302。
	identity.action = cv1.PermissionPromoEdit
	w = commerceDo(server, http.MethodPost, commercePromoSettingsPath+"/item",
		`{"key":"commerce.fulfillment.vpn_sales_enabled","enabled":true,"expectedVersion":0}`, "staff", "")
	require.Contains(t, w.Body.String(), `"code":400`)

	w = commerceDo(server, http.MethodPost, commercePromoSettingsPath+"/item",
		`{"key":"commerce.promo.recharge_enabled","enabled":true,"expectedVersion":0}`, "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Contains(t, w.Body.String(), `"enabled":true`)
	require.Contains(t, w.Body.String(), `"version":1`)

	w = commerceDo(server, http.MethodPost, commercePromoSettingsPath+"/item",
		`{"key":"commerce.promo.recharge_enabled","enabled":false,"expectedVersion":0}`, "staff", "")
	require.Contains(t, w.Body.String(), `"code":48302`)
}

// TestCommercePromoExportPreviewAndCheckoutGatewayBoundaries 验证 CSV 下载流、试算 IP 注入与限流组、以及下单/取消严格 DTO。
func TestCommercePromoExportPreviewAndCheckoutGatewayBoundaries(t *testing.T) {
	promoMock := &promoClientMock{
		exportResp: &cv1.ExportPromoBatchCodesReply{
			Filename:    "../evil\"\r\npromo-batch-123.csv",
			ContentType: "text/csv; charset=utf-8",
			Content:     []byte("\xef\xbb\xbfdisplay_code,state\nSAVE-2000,ACTIVE\n"),
		},
	}
	payMock := &promoPaymentClientMock{}
	identity := &commerceIdentity{}
	auditRec := auditlog.NewMemoryRecorder()
	s := &svc.ServiceContext{
		CommercePromoClient:   promoMock,
		CommercePaymentClient: payMock,
		SystemClient:          identity,
		TokenValidator:        commerceValidator{},
		AuditRecorder:         auditRec,
		ErrorRecorder:         errorlog.NewMemoryRecorder(),
		RateLimiter:           ratelimit.NewDynamicLimiter(ratelimit.Config{Rate: 2, Window: time.Minute}),
		Config:                config.Config{CommerceTenantID: "shop"},
	}
	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(server.Stop)
	rt := registerHandlers(server, s)

	// 1. 批次 CSV 导出：无权限 403；URL 带 token 参数被白名单拦截；合法请求返回安全响应头且审计日志不含码正文。
	doWithIP := func(method, path, body, token, ip string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.RemoteAddr = ip + ":12345"
		r.Header.Set("Content-Type", "application/json")
		if token != "" {
			r.Header.Set("Blade-Auth", token)
		}
		w := httptest.NewRecorder()
		server.ServeHTTP(w, r)
		return w
	}

	identity.action = cv1.PermissionPromoView
	w := doWithIP(http.MethodGet, "/blade-commerce/promo/batch/export?batch_id=12345", "", "staff", "198.51.100.1")
	require.Equal(t, http.StatusForbidden, w.Code)

	identity.action = cv1.PermissionPromoCodeExport
	w = doWithIP(http.MethodGet, "/blade-commerce/promo/batch/export?batch_id=12345&token=leak", "", "staff", "198.51.100.2")
	require.Contains(t, w.Body.String(), `"code":400`)
	require.Nil(t, promoMock.lastExport)

	w = doWithIP(http.MethodGet, "/blade-commerce/promo/batch/export?batch_id=12345", "", "staff", "198.51.100.3")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "text/csv; charset=utf-8", w.Header().Get("Content-Type"))
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Equal(t, "nosniff", w.Header().Get("X-Content-Type-Options"))
	cd := w.Header().Get("Content-Disposition")
	require.True(t, strings.HasPrefix(cd, `attachment; filename="`), cd)
	require.NotContains(t, cd, "\r")
	require.NotContains(t, cd, "\n")
	require.NotContains(t, cd, "..")
	require.Equal(t, "12345", promoMock.lastExport.GetBatchId())
	require.Equal(t, "\xef\xbb\xbfdisplay_code,state\nSAVE-2000,ACTIVE\n", w.Body.String())

	// 2. PreviewRechargePromo：确认命中 promo-preview 限流组、服务端注入 ClientIp、拒绝客户端伪造 client_ip 及透传 48227。
	probeReq := httptest.NewRequest(http.MethodPost, "/blade-commerce/promo/preview", nil)
	require.Equal(t, "promo-preview", rt.RateLimitGroup(probeReq))

	identity.action = cv1.PermissionMyRecharge
	// 客户端伪造 server_injected 字段 client_ip 必须被严格 JSON 拦截（使用独立 RemoteAddr 避免消耗限流配额）。
	spoofReq := httptest.NewRequest(http.MethodPost, "/blade-commerce/promo/preview",
		strings.NewReader(`{"promo_code":"SAVE-2000","pricing_mode":"PACKAGE","package_id":"101","method":"WECHAT","client_ip":"1.2.3.4"}`))
	spoofReq.RemoteAddr = "198.51.100.10:12345"
	spoofReq.Header.Set("Content-Type", "application/json")
	spoofReq.Header.Set("Blade-Auth", "buyer")
	spoofRec := httptest.NewRecorder()
	server.ServeHTTP(spoofRec, spoofReq)
	require.Contains(t, spoofRec.Body.String(), `"code":400`)

	// 正常试算注入服务端 ClientIp，并受网关 promo-preview 限流保护（第 3 次触发 429）。
	for attempt := 1; attempt <= 3; attempt++ {
		req := httptest.NewRequest(http.MethodPost, "/blade-commerce/promo/preview",
			strings.NewReader(`{"promo_code":"SAVE-2000","pricing_mode":"PACKAGE","package_id":"101","method":"WECHAT"}`))
		req.RemoteAddr = "198.51.100.20:54321"
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Blade-Auth", "buyer")
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, req)
		if attempt <= 2 {
			require.Equal(t, http.StatusOK, rec.Code)
			require.Contains(t, rec.Body.String(), `"payable_amount_fen":"8000"`)
			require.Equal(t, "198.51.100.20", promoMock.lastPreview.GetClientIp())
		} else {
			require.Equal(t, http.StatusTooManyRequests, rec.Code)
		}
	}

	// 上游返回 48227（连续试错冷却）必须原码透传。
	promoMock.previewErr = xerr.ToGrpcError(xerr.NewCodeError(xerr.CommercePromoRateLimited, "cooldown"))
	coolReq := httptest.NewRequest(http.MethodPost, "/blade-commerce/promo/preview",
		strings.NewReader(`{"promo_code":"BAD-CODE","pricing_mode":"PACKAGE","package_id":"101","method":"WECHAT"}`))
	coolReq.RemoteAddr = "198.51.100.30:54321"
	coolReq.Header.Set("Content-Type", "application/json")
	coolReq.Header.Set("Blade-Auth", "buyer")
	coolRec := httptest.NewRecorder()
	server.ServeHTTP(coolRec, coolReq)
	require.Contains(t, coolRec.Body.String(), `"code":48227`)

	// 3. CheckoutRecharge 优惠码 DTO 边界 + CancelMyRecharge。
	// 带码缺 expected_amount_fen 或 expected_points 拦截 400。
	badPromoReq := httptest.NewRequest(http.MethodPost, commerceMyRechargePath+"/checkout",
		strings.NewReader(`{"pricing_mode":"PACKAGE","package_id":"101","package_revision":"1","method":"WECHAT","terminal":"DESKTOP","request_id":"promo-gw-bad-0001","promo_code":"SAVE-2000"}`))
	badPromoReq.RemoteAddr = "198.51.100.40:1000"
	badPromoReq.Header.Set("Content-Type", "application/json")
	badPromoReq.Header.Set("Blade-Auth", "buyer")
	badPromoRec := httptest.NewRecorder()
	server.ServeHTTP(badPromoRec, badPromoReq)
	require.Contains(t, badPromoRec.Body.String(), `"code":400`)

	// 无码但传 expected_amount_fen 拦截 400。
	badNoPromoReq := httptest.NewRequest(http.MethodPost, commerceMyRechargePath+"/checkout",
		strings.NewReader(`{"pricing_mode":"PACKAGE","package_id":"101","package_revision":"1","method":"WECHAT","terminal":"DESKTOP","request_id":"promo-gw-bad-0002","expected_amount_fen":"8000"}`))
	badNoPromoReq.RemoteAddr = "198.51.100.41:1000"
	badNoPromoReq.Header.Set("Content-Type", "application/json")
	badNoPromoReq.Header.Set("Blade-Auth", "buyer")
	badNoPromoRec := httptest.NewRecorder()
	server.ServeHTTP(badNoPromoRec, badNoPromoReq)
	require.Contains(t, badNoPromoRec.Body.String(), `"code":400`)

	// 合法带码 PACKAGE 下单透传 promo_code/expected_amount_fen/expected_points 并返回完整优惠字段。
	okPromoReq := httptest.NewRequest(http.MethodPost, commerceMyRechargePath+"/checkout",
		strings.NewReader(`{"pricing_mode":"PACKAGE","package_id":"101","package_revision":"1","method":"WECHAT","terminal":"DESKTOP","request_id":"promo-gw-ok-00001","promo_code":" SAVE-2000 ","expected_amount_fen":"8000","expected_points":"10000"}`))
	okPromoReq.RemoteAddr = "198.51.100.42:1000"
	okPromoReq.Header.Set("Content-Type", "application/json")
	okPromoReq.Header.Set("Blade-Auth", "buyer")
	okPromoRec := httptest.NewRecorder()
	server.ServeHTTP(okPromoRec, okPromoReq)
	require.Equal(t, http.StatusOK, okPromoRec.Code)
	require.Equal(t, "SAVE-2000", payMock.lastCheckout.GetPromoCode())
	require.Equal(t, "8000", payMock.lastCheckout.GetExpectedAmountFen())
	require.Equal(t, "10000", payMock.lastCheckout.GetExpectedPoints())
	require.Contains(t, okPromoRec.Body.String(), `"original_amount_fen":"10000"`)
	require.Contains(t, okPromoRec.Body.String(), `"discount_amount_fen":"2000"`)
	require.Contains(t, okPromoRec.Body.String(), `"promo_code":"SAVE-2000"`)

	// 买家主动取消路由 /blade-commerce/me/recharge/cancel 正常转发。
	cancelReq := httptest.NewRequest(http.MethodPost, commerceMyRechargePath+"/cancel", strings.NewReader(`{"recharge_id":"9001"}`))
	cancelReq.RemoteAddr = "198.51.100.43:1000"
	cancelReq.Header.Set("Content-Type", "application/json")
	cancelReq.Header.Set("Blade-Auth", "buyer")
	cancelRec := httptest.NewRecorder()
	server.ServeHTTP(cancelRec, cancelReq)
	require.Equal(t, http.StatusOK, cancelRec.Code)
	require.Equal(t, "9001", payMock.lastCancel.GetRechargeId())
	require.Contains(t, cancelRec.Body.String(), `"payment_state":"CLOSED"`)

	// 核对审计日志不包含导出的优惠码正文或预览/下单请求中的明文码。
	for _, rec := range auditRec.Entries() {
		require.NotContains(t, rec.RequestBody, "SAVE-2000")
		require.NotContains(t, rec.RequestBody, "display_code")
	}
	_ = jwt.FromClaims
}
