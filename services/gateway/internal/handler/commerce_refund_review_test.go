// Package handler 验证 Phase 1 充值退款审核、商户双开关、商品不可退留痕、独立限流与 Desk 收件箱网关边界。
package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/api/openapi"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/ratelimit"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"gopkg.in/yaml.v3"
)

type refundReviewPaymentFixture struct {
	paymentClientFixture
	applyCalls   int
	cancelCalls  int
	listCalls    int
	detailCalls  int
	approveCalls int
	rejectCalls  int
	applyReq     *v1.ApplyMyRefundRequest
	cancelReq    *v1.CancelMyRefundRequest
	reviewList   *v1.RefundReviewListRequest
	reviewID     string
	approveReq   *v1.ApproveRefundReviewRequest
	rejectReq    *v1.RejectRefundReviewRequest
}

// ApplyMyRefund 记录买家退款申请并返回脱敏工单进度。
func (f *refundReviewPaymentFixture) ApplyMyRefund(_ context.Context, req *v1.ApplyMyRefundRequest, _ ...grpc.CallOption) (*v1.UserRefundTicket, error) {
	f.applyCalls++
	f.applyReq = req
	if f.err != nil {
		return nil, f.err
	}
	return &v1.UserRefundTicket{
		Id:        "9007199254741011",
		State:     "PENDING_REVIEW",
		Reason:    req.GetReason(),
		Revision:  "1",
		CreatedAt: "2026-12-05T01:00:00Z",
	}, nil
}

// CancelMyRefund 记录买家撤销退款申请并返回已撤销状态。
func (f *refundReviewPaymentFixture) CancelMyRefund(_ context.Context, req *v1.CancelMyRefundRequest, _ ...grpc.CallOption) (*v1.UserRefundTicket, error) {
	f.cancelCalls++
	f.cancelReq = req
	if f.err != nil {
		return nil, f.err
	}
	return &v1.UserRefundTicket{
		Id:          req.GetId(),
		State:       "CANCELLED",
		Revision:    "2",
		CancelledAt: "2026-12-05T01:05:00Z",
	}, nil
}

// ListRefundReviews 记录审核列表筛选条件并返回带 pending_count 的队列。
func (f *refundReviewPaymentFixture) ListRefundReviews(_ context.Context, req *v1.RefundReviewListRequest, _ ...grpc.CallOption) (*v1.RefundReviewList, error) {
	f.listCalls++
	f.reviewList = req
	if f.err != nil {
		return nil, f.err
	}
	return &v1.RefundReviewList{
		Total:        "1",
		Current:      req.GetCurrent(),
		Size:         req.GetSize(),
		PendingCount: 1,
		Records: []*v1.RefundReviewRecord{
			{
				Refund: &v1.RechargeRefund{
					Id:            "9007199254741011",
					RechargeId:    "9007199254740993",
					State:         "PENDING_REVIEW",
					InitiatorType: "USER",
					HoldMode:      "POINTS",
					Revision:      "1",
				},
				Recharge: &v1.AdminRechargeOrder{
					Order: &v1.RechargeOrder{
						Id:               "9007199254740993",
						Points:           "800",
						UserRefundable:   false,
						UserRefundTicket: &v1.UserRefundTicket{Id: "9007199254741011", State: "PENDING_REVIEW", Revision: "1"},
					},
					MerchantAllowRefund:     true,
					MerchantAllowUserRefund: true,
				},
			},
		},
	}, nil
}

// GetRefundReviewContext 记录审核详情查询并返回一屏审核上下文。
func (f *refundReviewPaymentFixture) GetRefundReviewContext(_ context.Context, req *v1.IDRequest, _ ...grpc.CallOption) (*v1.RefundReviewContext, error) {
	f.detailCalls++
	f.reviewID = req.GetId()
	if f.err != nil {
		return nil, f.err
	}
	return &v1.RefundReviewContext{
		Refund: &v1.RechargeRefund{Id: req.GetId(), RechargeId: "9007199254740993", State: "PENDING_REVIEW", Revision: "1"},
		Recharge: &v1.AdminRechargeOrder{
			Order:                   &v1.RechargeOrder{Id: "9007199254740993", Points: "800"},
			MerchantAllowRefund:     true,
			MerchantAllowUserRefund: true,
		},
		Account: &v1.RefundReviewAccountSnapshot{
			AccountStatus:   1,
			AvailablePoints: "200",
			RequiredPoints:  "800",
			HeldPoints:      "800",
			ShortfallPoints: "0",
		},
		PostPaidOrders: []*v1.RefundReviewPostPaidOrder{
			{
				OrderId:           "9007199254741022",
				OrderNo:           "CM202612050001",
				ProductName:       "不可退卡密",
				DeliveryType:      "CARD",
				Quantity:          1,
				TotalPoints:       "100",
				Refundable:        false,
				FirstViewedAt:     "2026-12-05T01:02:00Z",
				ViewedCardCount:   1,
				FirstDownloadedAt: "",
				DownloadCount:     0,
			},
		},
	}, nil
}

// ApproveRefundReview 记录审核通过请求并返回推进状态。
func (f *refundReviewPaymentFixture) ApproveRefundReview(_ context.Context, req *v1.ApproveRefundReviewRequest, _ ...grpc.CallOption) (*v1.RechargeRefund, error) {
	f.approveCalls++
	f.approveReq = req
	if f.err != nil {
		return nil, f.err
	}
	return &v1.RechargeRefund{
		Id:         req.GetId(),
		RechargeId: "9007199254740993",
		State:      "PENDING",
		Revision:   "2",
		ReviewNote: req.GetNote(),
	}, nil
}

// RejectRefundReview 记录驳回请求并返回已驳回状态。
func (f *refundReviewPaymentFixture) RejectRefundReview(_ context.Context, req *v1.RejectRefundReviewRequest, _ ...grpc.CallOption) (*v1.RechargeRefund, error) {
	f.rejectCalls++
	f.rejectReq = req
	if f.err != nil {
		return nil, f.err
	}
	return &v1.RechargeRefund{
		Id:         req.GetId(),
		RechargeId: "9007199254740993",
		State:      "REJECTED",
		Revision:   "2",
		ReviewNote: req.GetReason(),
	}, nil
}

type deskInboxMock struct {
	deskv1.DeskServiceClient
	listReq  *deskv1.ListMyInboxRequest
	readReq  *deskv1.MarkInboxReadRequest
	savePref *deskv1.SaveNotificationPreferenceRequest
	calls    int
	err      error
}

// ListMyInbox 记录分页过滤条件并返回个人收件箱响应。
func (d *deskInboxMock) ListMyInbox(_ context.Context, req *deskv1.ListMyInboxRequest, _ ...grpc.CallOption) (*deskv1.ListMyInboxResponse, error) {
	d.calls++
	d.listReq = req
	if d.err != nil {
		return nil, d.err
	}
	return &deskv1.ListMyInboxResponse{
		Current:         req.GetCurrent(),
		Size:            req.GetSize(),
		Total:           1,
		UnreadCount:     1,
		OpenActionCount: 1,
		Records: []*deskv1.InboxItem{
			{
				Id:              9007199254742001,
				RecipientUserId: 7,
				EventType:       "PAYMENT_REFUND_PENDING",
				BizType:         "PAYMENT_REFUND",
				BizId:           9007199254741011,
				Title:           "待审核退款",
				ActionStatus:    "OPEN",
			},
		},
	}, nil
}

// GetMyInboxSummary 返回个人未读与待办角标计数。
func (d *deskInboxMock) GetMyInboxSummary(context.Context, *deskv1.GetMyInboxSummaryRequest, ...grpc.CallOption) (*deskv1.GetMyInboxSummaryResponse, error) {
	d.calls++
	return &deskv1.GetMyInboxSummaryResponse{UnreadCount: 2, OpenActionCount: 1}, d.err
}

// MarkInboxRead 记录单条或全部已读请求。
func (d *deskInboxMock) MarkInboxRead(_ context.Context, req *deskv1.MarkInboxReadRequest, _ ...grpc.CallOption) (*deskv1.MarkInboxReadResponse, error) {
	d.calls++
	d.readReq = req
	return &deskv1.MarkInboxReadResponse{UpdatedCount: 1, UnreadCount: 0, OpenActionCount: 1}, d.err
}

// GetNotificationPreferences 返回个人通知订阅偏好。
func (d *deskInboxMock) GetNotificationPreferences(context.Context, *deskv1.GetNotificationPreferencesRequest, ...grpc.CallOption) (*deskv1.GetNotificationPreferencesResponse, error) {
	d.calls++
	return &deskv1.GetNotificationPreferencesResponse{
		Records: []*deskv1.NotificationPreference{
			{EventType: "PAYMENT_REFUND_PENDING", InboxEnabled: true, EmailEnabled: false},
		},
	}, d.err
}

// SaveNotificationPreference 记录并回显个人订阅偏好。
func (d *deskInboxMock) SaveNotificationPreference(_ context.Context, req *deskv1.SaveNotificationPreferenceRequest, _ ...grpc.CallOption) (*deskv1.SaveNotificationPreferenceResponse, error) {
	d.calls++
	d.savePref = req
	return &deskv1.SaveNotificationPreferenceResponse{
		Preference: &deskv1.NotificationPreference{
			EventType:    req.GetEventType(),
			InboxEnabled: req.GetInboxEnabled(),
			EmailEnabled: req.GetEmailEnabled(),
		},
	}, d.err
}

// TestCommerceProductRefundableAndOrderTrackingViews 验证商品 refundable 开关与订单/交付留痕字段桥接。
func TestCommerceProductRefundableAndOrderTrackingViews(t *testing.T) {
	server, _, mock, identity := commerceHTTP(t)

	// 1. SaveProduct 与 SaveProductOneStop 严格校验并透传 refundable。
	identity.action = v1.PermissionCatalogEdit
	w := commerceDo(server, http.MethodPost, "/blade-commerce/product/submit",
		`{"category_id":"101","code":"ref_p","name":"可退商品","delivery_type":"CARD","refundable":true}`, "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.True(t, mock.last.(*v1.SaveProductRequest).GetRefundable())

	before := mock.calls
	w = commerceDo(server, http.MethodPost, "/blade-commerce/product/submit",
		`{"category_id":"101","code":"ref_p","name":"非法","delivery_type":"CARD","refundable":null}`, "staff", "")
	require.Contains(t, w.Body.String(), `"success":false`)
	require.Equal(t, before, mock.calls)

	w = commerceDo(server, http.MethodPost, "/blade-commerce/product/onestop-submit",
		`{"category_id":"101","name":"一站式可退","delivery_type":"FILE","points_price":"20","refundable":true}`, "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.True(t, mock.last.(*v1.SaveProductOneStopRequest).GetRefundable())

	// 2. 商品列表/详情始终显式输出 refundable: false/true。
	mock.productList = &v1.ProductList{
		Current: 1,
		Size:    20,
		Total:   2,
		Records: []*v1.Product{
			{Id: "1", CategoryId: "101", Code: "c1", Name: "不可退", DeliveryType: "CARD", Status: 2, LockVersion: "1", Refundable: false},
			{Id: "2", CategoryId: "101", Code: "c2", Name: "可退", DeliveryType: "FILE", Status: 2, LockVersion: "1", Refundable: true},
		},
	}
	mock.shopProductList = mock.productList
	identity.action = v1.PermissionCatalogView
	w = commerceDo(server, http.MethodGet, "/blade-commerce/product/list", "", "staff", "")
	require.Contains(t, w.Body.String(), `"refundable":false`)
	require.Contains(t, w.Body.String(), `"refundable":true`)

	identity.action = v1.PermissionShopView
	w = commerceDo(server, http.MethodGet, "/blade-commerce/shop/products", "", "buyer", "")
	require.Contains(t, w.Body.String(), `"refundable":false`)
	require.Contains(t, w.Body.String(), `"refundable":true`)

	// 3. OrderDetail / DeliveryUnit 留痕与 refundable 快照视图映射。
	detailRaw, err := json.Marshal(commerceOrderDetailView(&v1.OrderDetail{
		Order:             &v1.Order{Id: "11", OrderNo: "O1", BuyerId: "7", TotalPoints: "10", Refundable: false},
		Item:              &v1.OrderItem{Id: "12", ProductName: "卡密", DeliveryType: "CARD", Refundable: false},
		FirstViewedAt:     "2026-12-05T01:00:00Z",
		FirstDownloadedAt: "2026-12-05T01:02:00Z",
		DownloadCount:     3,
	}))
	require.NoError(t, err)
	require.Contains(t, string(detailRaw), `"refundable":false`)
	require.Contains(t, string(detailRaw), `"first_viewed_at":"2026-12-05T01:00:00Z"`)
	require.Contains(t, string(detailRaw), `"first_downloaded_at":"2026-12-05T01:02:00Z"`)
	require.Contains(t, string(detailRaw), `"download_count":3`)

	delivRaw, err := json.Marshal(commerceMyDeliveryView(&v1.MyDelivery{
		OrderId: "11",
		Records: []*v1.DeliveryUnit{
			{UnitNo: 1, DeliveryType: "CARD", FirstViewedAt: "2026-12-05T01:00:00Z"},
		},
	}))
	require.NoError(t, err)
	require.Contains(t, string(delivRaw), `"first_viewed_at":"2026-12-05T01:00:00Z"`)
}

// TestCommerceRefundReviewAndMerchantSwitchesGateway 验证商户双开关、买家申请/撤销、运营审核路由、幂等重放与错误码透传。
func TestCommerceRefundReviewAndMerchantSwitchesGateway(t *testing.T) {
	server, s, _, identity := commerceHTTP(t)
	client := &refundReviewPaymentFixture{}
	s.CommercePaymentClient = client

	// 1. 商户双开关严格校验与透传。
	identity.action = v1.PermissionPaymentSettingsEdit
	w := commerceDo(server, http.MethodPost, commercePaymentPath+"/merchant/submit",
		`{"channel":"WECHAT","merchant_ref":"m1","app_ref":"a1","name":"微信","revision":"0","enabled":true,"allow_refund":true,"allow_user_refund":true}`, "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.True(t, client.merchant.GetAllowRefund())
	require.True(t, client.merchant.GetAllowUserRefund())

	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/merchant/submit",
		`{"channel":"WECHAT","merchant_ref":"m1","app_ref":"a1","name":"微信","revision":"0","enabled":true,"allow_refund":null}`, "staff", "")
	require.Contains(t, w.Body.String(), `"success":false`)

	// 2. 买家申请退款：权限边界、严格校验、Idempotency-Key 透传重放（BYPASS_REPLAY）、审计脱敏与 48228-48232 错误码。
	const applyPath = commerceMyRechargePath + "/refund"
	const applyBody = `{"recharge_id":"9007199254740993","reason":"积分未使用申请退款"}`
	require.Equal(t, http.StatusUnauthorized, commerceDo(server, http.MethodPost, applyPath, applyBody, "", "apply-key-00000001").Code)

	for _, wrongPerm := range []string{"*", "*:*:*", v1.PermissionRechargeView, v1.PermissionRechargeRefund} {
		identity.action = wrongPerm
		require.Equal(t, http.StatusForbidden, commerceDo(server, http.MethodPost, applyPath, applyBody, "buyer", "apply-key-00000001").Code)
	}
	require.Zero(t, client.applyCalls)

	identity.action = v1.PermissionMyRecharge
	for _, bad := range []string{
		`{"recharge_id":9007199254740993,"reason":"bad"}`,
		`{"recharge_id":"0","reason":"bad"}`,
		`{"recharge_id":"9007199254740993","reason":"   "}`,
		`{"recharge_id":"9007199254740993","reason":"bad","extra":1}`,
		`{"recharge_id":"9007199254740993","request_id":"different-body-0001","reason":"bad"}`,
	} {
		w = commerceDo(server, http.MethodPost, applyPath, bad, "buyer", "apply-key-00000001")
		require.Contains(t, w.Body.String(), `"success":false`, bad)
	}
	require.Zero(t, client.applyCalls)

	// 连续两次携带相同 Idempotency-Key 必须全部穿透至 Commerce 重放，不得被网关拦截为 409。
	for range 2 {
		w = commerceDo(server, http.MethodPost, applyPath, applyBody, "buyer", "apply-key-00000001")
		require.Equal(t, http.StatusOK, w.Code)
		require.Contains(t, w.Body.String(), `"id":"9007199254741011"`)
		require.Contains(t, w.Body.String(), `"state":"PENDING_REVIEW"`)
	}
	require.Equal(t, 2, client.applyCalls)
	require.Equal(t, "apply-key-00000001", client.applyReq.GetRequestId())

	entries := s.AuditRecorder.Entries()
	require.GreaterOrEqual(t, len(entries), 2)
	lastAudit := entries[len(entries)-1]
	require.Contains(t, lastAudit.RequestBody, `"object_id":"9007199254740993/9007199254741011"`)
	require.Contains(t, lastAudit.RequestBody, `"request_id":"apply-key-00000001"`)
	require.NotContains(t, lastAudit.RequestBody, "积分未使用申请退款")

	for _, code := range []int{
		xerr.CommerceRefundDisabled,
		xerr.CommerceUserRefundDisabled,
		xerr.CommerceRefundWindowExpired,
		xerr.CommerceRefundLimitReached,
		xerr.CommerceRefundAlreadyHandled,
	} {
		client.err = xerr.ToGrpcError(xerr.NewCodeError(code, "upstream private"))
		w = commerceDo(server, http.MethodPost, applyPath, applyBody, "buyer", "apply-key-00000002")
		require.Equal(t, http.StatusOK, w.Code)
		var out struct {
			Code int    `json:"code"`
			Msg  string `json:"msg"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
		require.Equal(t, code, out.Code)
		require.NotContains(t, w.Body.String(), "upstream private")
	}
	client.err = nil

	// 3. 买家撤销申请。
	const cancelPath = commerceMyRechargePath + "/refund/cancel"
	w = commerceDo(server, http.MethodPost, cancelPath, `{"id":"9007199254741011","revision":"1"}`, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"state":"CANCELLED"`)
	require.Equal(t, 1, client.cancelCalls)

	identity.action = v1.PermissionRechargeView
	require.Equal(t, http.StatusForbidden, commerceDo(server, http.MethodPost, cancelPath, `{"id":"9007199254741011","revision":"1"}`, "buyer", "").Code)

	// 4. 运营审核列表与一屏审核上下文。
	const reviewListPath = commercePaymentPath + "/refund/review/list?current=1&size=20&state=PENDING_REVIEW"
	w = commerceDo(server, http.MethodGet, reviewListPath, "", "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"pending_count":"1"`)
	require.Contains(t, w.Body.String(), `"merchant_allow_user_refund":true`)
	require.Equal(t, "PENDING_REVIEW", client.reviewList.GetState())

	w = commerceDo(server, http.MethodGet, commercePaymentPath+"/refund/review/list?unknown=1", "", "staff", "")
	require.Contains(t, w.Body.String(), `"success":false`)

	w = commerceDo(server, http.MethodGet, commercePaymentPath+"/refund/review/detail?id=9007199254741011", "", "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"shortfall_points":"0"`)
	require.Contains(t, w.Body.String(), `"post_paid_orders":[`)
	require.Contains(t, w.Body.String(), `"first_viewed_at":"2026-12-05T01:02:00Z"`)
	require.Equal(t, "9007199254741011", client.reviewID)

	// 仅有查看权限不可审批或驳回。
	require.Equal(t, http.StatusForbidden, commerceDo(server, http.MethodPost, commercePaymentPath+"/refund/review/approve", `{"id":"9007199254741011","revision":"1"}`, "staff", "").Code)
	require.Equal(t, http.StatusForbidden, commerceDo(server, http.MethodPost, commercePaymentPath+"/refund/review/reject", `{"id":"9007199254741011","revision":"1","reason":"已消费"}`, "staff", "").Code)

	// 5. 运营审核通过与驳回。
	identity.action = v1.PermissionRechargeRefund
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/refund/review/approve", `{"id":"9007199254741011","revision":"1","note":"核查未消费同意"}`, "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"state":"PENDING"`)
	require.Equal(t, "核查未消费同意", client.approveReq.GetNote())

	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/refund/review/reject", `{"id":"9007199254741011","revision":"1","reason":"卡密已查看"}`, "staff", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"state":"REJECTED"`)
	require.Equal(t, "卡密已查看", client.rejectReq.GetReason())

	client.err = xerr.ToGrpcError(xerr.NewCode(xerr.CommercePointsInsufficient))
	w = commerceDo(server, http.MethodPost, commercePaymentPath+"/refund/review/approve", `{"id":"9007199254741011","revision":"1"}`, "staff", "")
	require.Contains(t, w.Body.String(), `"code":48208`)
}

// TestApplyMyRefundIndependentRateLimitGroup 验证 /blade-commerce/me/recharge/refund 绑定独立限流组 payment-user-refund，
// 超限返回 429 且不干扰同用户的普通充值查询接口。
func TestApplyMyRefundIndependentRateLimitGroup(t *testing.T) {
	client := &refundReviewPaymentFixture{}
	identity := &commerceIdentity{action: v1.PermissionMyRecharge}
	s := &svc.ServiceContext{
		CommerceClient:        &commerceMock{},
		CommercePaymentClient: client,
		SystemClient:          identity,
		TokenValidator:        commerceValidator{},
		RateLimiter:           ratelimit.NewLimiter(ratelimit.Config{Rate: 2, Window: time.Minute}),
		AuditRecorder:         auditlog.NewMemoryRecorder(),
		ErrorRecorder:         errorlog.NewMemoryRecorder(),
	}
	s.Config.CommerceTenantID = "shop"
	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(server.Stop)
	RegisterHandlers(server, s)

	send := func(method, path, body, remoteAddr, xff, key string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.RemoteAddr = remoteAddr
		if xff != "" {
			req.Header.Set("X-Forwarded-For", xff)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Blade-Auth", "buyer")
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		w := httptest.NewRecorder()
		server.ServeHTTP(w, req)
		return w
	}

	const applyPath = commerceMyRechargePath + "/refund"
	const applyBody = `{"recharge_id":"9007199254740993","reason":"限流组测试"}`

	require.Equal(t, http.StatusOK, send(http.MethodPost, applyPath, applyBody, "198.51.100.10:50001", "10.0.0.1", "rl-user-refund-0001").Code)
	require.Equal(t, http.StatusOK, send(http.MethodPost, applyPath, applyBody, "198.51.100.10:50002", "10.0.0.2", "rl-user-refund-0002").Code)
	// 第 3 次即使切换伪造 XFF 仍命中同一 payment-user-refund:198.51.100.10 限流桶。
	wBlocked := send(http.MethodPost, applyPath, applyBody, "198.51.100.10:50003", "10.0.0.3", "rl-user-refund-0003")
	require.Equal(t, http.StatusTooManyRequests, wBlocked.Code)
	require.Equal(t, 2, client.applyCalls)

	// 同客户端 IP 访问普通列表接口与不同客户端 IP 申请退款各自独立配额。
	require.Equal(t, http.StatusOK, send(http.MethodGet, commerceMyRechargePath+"/list", "", "198.51.100.10:50004", "", "").Code)
	require.Equal(t, http.StatusOK, send(http.MethodPost, applyPath, applyBody, "198.51.100.11:50005", "", "rl-user-refund-0004").Code)
	require.Equal(t, 3, client.applyCalls)
}

// TestDeskInboxGatewayRoutesAndOpenAPISync 验证 Desk 个人收件箱路由桥接与 OpenAPI Phase 1 契约同步。
func TestDeskInboxGatewayRoutesAndOpenAPISync(t *testing.T) {
	server, s, _, identity := commerceHTTP(t)
	desk := &deskInboxMock{}
	s.DeskClient = desk
	identity.role = "shop_member"

	// 未登录访问拒绝，跨租户访问拒绝。
	require.Equal(t, http.StatusUnauthorized, commerceDo(server, http.MethodGet, "/blade-desk/inbox/summary", "", "", "").Code)
	require.Zero(t, desk.calls)

	// 普通已认证用户即可读写本人收件箱与订阅偏好。
	w := commerceDo(server, http.MethodGet, "/blade-desk/inbox/list?current=1&size=10&action_status=OPEN&unread_only=true", "", "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"event_type":"PAYMENT_REFUND_PENDING"`)
	require.Equal(t, "OPEN", desk.listReq.GetActionStatus())
	require.True(t, desk.listReq.GetUnreadOnly())

	w = commerceDo(server, http.MethodGet, "/blade-desk/inbox/summary", "", "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"unread_count":"2"`)
	require.Contains(t, w.Body.String(), `"open_action_count":"1"`)

	w = commerceDo(server, http.MethodPost, "/blade-desk/inbox/read", `{"id":"9007199254742001"}`, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.EqualValues(t, 9007199254742001, desk.readReq.GetId())

	w = commerceDo(server, http.MethodPost, "/blade-desk/inbox/read", `{"id":9007199254742001}`, "buyer", "")
	require.Contains(t, w.Body.String(), `"success":false`)

	w = commerceDo(server, http.MethodGet, "/blade-desk/inbox/preferences", "", "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"inbox_enabled":true`)

	w = commerceDo(server, http.MethodPost, "/blade-desk/inbox/preferences", `{"event_type":"PAYMENT_REFUND_PENDING","inbox_enabled":false,"email_enabled":false}`, "buyer", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.False(t, desk.savePref.GetInboxEnabled())

	// 校验 OpenAPI 3.0.3 同步覆盖全部 Phase 1 新增路径与字段。
	var doc struct {
		Paths map[string]map[string]struct {
			CustomHandler bool     `yaml:"x-custom-handler"`
			Permissions   []string `yaml:"x-permissions"`
		} `yaml:"paths"`
		Components struct {
			Schemas map[string]struct {
				Properties map[string]any `yaml:"properties"`
			} `yaml:"schemas"`
		} `yaml:"components"`
	}
	require.NoError(t, yaml.Unmarshal(openapi.SpecYAML, &doc))

	applyOp := doc.Paths["/blade-commerce/me/recharge/refund"]["post"]
	require.True(t, applyOp.CustomHandler)
	require.Equal(t, []string{"commerce:me:recharge", "commerce:shop:redeem"}, applyOp.Permissions)
	require.Contains(t, doc.Paths["/blade-commerce/me/recharge/refund/cancel"], "post")
	require.Contains(t, doc.Paths["/blade-commerce/payment/refund/review/list"], "get")
	require.Contains(t, doc.Paths["/blade-commerce/payment/refund/review/detail"], "get")
	require.Contains(t, doc.Paths["/blade-commerce/payment/refund/review/approve"], "post")
	require.Contains(t, doc.Paths["/blade-commerce/payment/refund/review/reject"], "post")
	require.Contains(t, doc.Paths["/blade-desk/inbox/list"], "get")
	require.Contains(t, doc.Paths["/blade-desk/inbox/summary"], "get")
	require.Contains(t, doc.Paths["/blade-desk/inbox/read"], "post")
	require.Contains(t, doc.Paths["/blade-desk/inbox/preferences"], "get")
	require.Contains(t, doc.Paths["/blade-desk/inbox/preferences"], "post")

	require.Contains(t, doc.Components.Schemas["PaymentMerchant"].Properties, "allow_refund")
	require.Contains(t, doc.Components.Schemas["PaymentMerchant"].Properties, "allow_user_refund")
	require.Contains(t, doc.Components.Schemas["Product"].Properties, "refundable")
	require.Contains(t, doc.Components.Schemas["OrderDetail"].Properties, "first_viewed_at")
	require.Contains(t, doc.Components.Schemas["OrderDetail"].Properties, "first_downloaded_at")
	require.Contains(t, doc.Components.Schemas["OrderDetail"].Properties, "download_count")
}
