// Package handler 验证商城 HTTP 路由、严格 DTO、授权和敏感审计边界。
package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"mime/multipart"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-blade/api/openapi"
	cv1 "github.com/go-blade/api/proto/commerce/v1"
	sv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gopkg.in/yaml.v3"
)

type commerceIdentity struct {
	sv1.SystemServiceClient
	action string
	role   string
	err    error
}

// GetUser 返回实时身份，角色与权限来自独立测试主体。
func (s *commerceIdentity) GetUser(ctx context.Context, r *sv1.GetUserRequest, _ ...grpc.CallOption) (*sv1.GetUserResponse, error) {
	c := jwt.FromClaims(ctx)
	if s.err != nil {
		return nil, s.err
	}
	role := s.role
	if role == "" {
		role = "staff"
	}
	return &sv1.GetUserResponse{User: &sv1.UserInfo{Id: r.UserId, TenantId: c.TenantID, DeptId: 81, Status: 1}, Roles: []string{role}, Permissions: []string{s.action}}, nil
}

// GetUserRoutes 返回统一网关授权链读取的按钮权限。
func (s *commerceIdentity) GetUserRoutes(context.Context, *sv1.GetUserRoutesRequest, ...grpc.CallOption) (*sv1.GetUserRoutesResponse, error) {
	return &sv1.GetUserRoutesResponse{Buttons: []string{s.action}}, nil
}

type commerceValidator struct{}

// ValidateToken 为HTTP矩阵使用不同用户和租户，故意携带伪admin以验证实时覆盖。
func (commerceValidator) ValidateToken(ctx context.Context, token string) (*jwt.BladeClaims, error) {
	tid := "shop"
	if token == "other" {
		tid = "other"
	}
	return &jwt.BladeClaims{TenantID: tid, UserID: 7, DeptID: 999, RoleName: "admin"}, nil
}

type commerceRoute struct {
	RPC, Method, Path, Permission, Request string
	BypassReplay                           bool
}

func commerceContract(t *testing.T) []commerceRoute {
	t.Helper()
	reg, e := contract.Load(cv1.File_api_proto_commerce_v1_commerce_proto)
	require.NoError(t, e)
	methods := cv1.File_api_proto_commerce_v1_commerce_proto.Services().ByName("CommerceService").Methods()
	var routes []commerceRoute
	for _, r := range reg.HTTPRoutes() {
		if r.Method == nil || r.Method.ServiceFullName != "commerce.v1.CommerceService" {
			continue
		}
		var perm string
		if len(r.Method.Auth.Permissions) > 0 {
			perm = r.Method.Auth.Permissions[0]
		}
		routes = append(routes, commerceRoute{
			RPC:          r.Method.Name,
			Method:       r.HTTPMethod,
			Path:         r.Path,
			Permission:   perm,
			Request:      string(r.Method.Input.Name()),
			BypassReplay: r.Binding.IdempotentMode == contract.IdempotentBypassReplay,
		})
	}
	require.Len(t, routes, methods.Len())
	return routes
}
func commerceHTTP(t *testing.T) (*rest.Server, *svc.ServiceContext, *commerceMock, *commerceIdentity) {
	t.Helper()
	m := &commerceMock{}
	i := &commerceIdentity{}
	s := &svc.ServiceContext{CommerceClient: m, SystemClient: i, TokenValidator: commerceValidator{}, AuditRecorder: auditlog.NewMemoryRecorder(), ErrorRecorder: errorlog.NewMemoryRecorder()}
	s.Config.CommerceTenantID = "shop"
	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(server.Stop)
	RegisterHandlers(server, s)
	return server, s, m, i
}
func commerceDo(server *rest.Server, method, path, body, token, key string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	if token != "" {
		r.Header.Set("Blade-Auth", token)
	}
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	w := httptest.NewRecorder()
	server.ServeHTTP(w, r)
	return w
}

// TestCommerceRedeemPublicErrors 验证兑换业务码和网关注入的安全提示一起返回。
func TestCommerceRedeemPublicErrors(t *testing.T) {
	server, _, mock, identity := commerceHTTP(t)
	identity.action = cv1.PermissionShopRedeem
	for code, message := range map[int]string{
		xerr.CommercePointsInsufficient: "可用积分不足",
		xerr.CommerceAccountFrozen:      "积分账户已冻结",
		xerr.CommerceStockInsufficient:  "可用库存不足",
		xerr.CommerceUnavailable:        "商城暂不可用",
		xerr.CommerceVPNPlanConflict:    "已有套餐，可在已购周期全部结束后更换",
	} {
		mock.err = xerr.ToGrpcError(xerr.NewCodeError(code, "内部诊断信息"))
		w := commerceDo(server, "POST", "/blade-commerce/shop/redeem", `{"sku_id":"23","quantity":1,"sale_revision":"1","settlement_method":"POINTS","request_id":"redeem_request_0001"}`, "buyer", "")
		var result struct {
			Code int    `json:"code"`
			Msg  string `json:"msg"`
		}
		require.Equal(t, 200, w.Code)
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		require.Equal(t, code, result.Code)
		require.Equal(t, message, result.Msg)
	}
}

// TestCommerceAllRoutes 验证全部商城路由的统一角色授权和经营租户校验。
func TestCommerceAllRoutes(t *testing.T) {
	for _, route := range commerceContract(t) {
		t.Run(route.RPC, func(t *testing.T) {
			server, _, mock, identity := commerceHTTP(t)
			path := route.Path
			if route.Method == "GET" && route.Request == "IDRequest" {
				path += "?id=9007199254740993"
			}
			if route.Request == "FulfillmentVersionsRequest" {
				path += "?provider_code=example"
			}
			if route.Request == "ShopPurchasePreviewRequest" {
				path += "?sku_id=9007199254740993"
			}
			body := `{}`
			if route.BypassReplay {
				body = `{"request_id":"matrix_request_0001"}`
			}
			switch route.RPC {
			case "GetMyDownload":
				body = `{"id":"9007199254740993"}`
			case "SaveProductOneStop":
				body = `{"category_id":"1","name":"Sample","delivery_type":"CARD","points_price":"10"}`
			case "DuplicateProduct":
				body = `{"id":"9007199254740993"}`
			case "SaveShopStockDisplayPolicy":
				body = `{"stock_display_mode":"level","low_stock_threshold":5}`
			case "SaveShopShelfDisplayPolicy":
				body = `{"shelf_display_mode":"grouped"}`
			case "BatchSetProductStatus":
				body = `{"status":2,"items":[{"id":"9007199254740993","lock_version":"1"}]}`
			case "BatchMoveProductCategory":
				body = `{"category_id":"9007199254740993","items":[{"id":"9007199254740993","lock_version":"1"}]}`
			case "BatchDeleteProducts":
				body = `{"items":[{"id":"9007199254740993","lock_version":"1"}]}`
			case "LookupCardByContent":
				body = `{"card_content":"SAMPLE-CODE-001"}`
			case "BatchSetCardStatus":
				body = `{"ids":["9007199254740993"],"status":3}`
			case "BatchDeleteCards":
				body = `{"ids":["9007199254740993"]}`
			case "BatchOperateCardsByScope":
				body = `{"batch_id":"9007199254740993","action":"disable_available"}`
			case "TransferCards":
				body = `{"ids":["9007199254740993"],"target_sku_id":"9007199254740994"}`
			case "CancelMyVPNOrder":
				body = `{"order_id":"9007199254740993","request_id":"matrix_request_0001"}`
			}
			send := func(token string) *httptest.ResponseRecorder {
				if route.RPC == "UploadProductCover" {
					return commerceUploadRequest(t, server, token, coverHTTPFixture)
				}
				return commerceDo(server, route.Method, path, body, token, "")
			}
			assertSuccess := func(w *httptest.ResponseRecorder) {
				t.Helper()
				if route.RPC == "GetShopCover" {
					require.Equal(t, 200, w.Code)
					require.Equal(t, coverHTTPFixture, w.Body.Bytes())
					require.Equal(t, "image/png", w.Header().Get("Content-Type"))
					require.Equal(t, "nosniff", w.Header().Get("X-Content-Type-Options"))
				} else {
					require.Contains(t, w.Body.String(), `"success":true`)
				}
				require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
			}
			w := send("")
			require.Equal(t, 401, w.Code)
			require.Zero(t, mock.calls)
			w = send("buyer")
			require.NotEmpty(t, route.Permission)
			require.Equal(t, 403, w.Code)
			require.Zero(t, mock.calls)
			for _, action := range []string{route.Permission, "*", "*:*:*"} {
				identity.action = action
				before := mock.calls
				w = send("buyer")
				if cv1.IsSettingsPermission(route.Permission) && action != route.Permission {
					require.Equal(t, 403, w.Code)
					require.Equal(t, before, mock.calls)
				} else {
					assertSuccess(w)
					require.Equal(t, before+1, mock.calls)
				}
			}
			identity.action, identity.role = "", "administrator"
			w = send("buyer")
			if cv1.IsSettingsPermission(route.Permission) {
				require.Equal(t, 403, w.Code)
				identity.action = route.Permission
			} else {
				assertSuccess(w)
			}
			before := mock.calls
			w = send("other")
			require.Equal(t, 403, w.Code)
			require.Equal(t, before, mock.calls)
			identity.err = status.Error(codes.Unavailable, "raw SQL secret")
			w = send("buyer")
			require.Equal(t, 503, w.Code)
			require.NotContains(t, w.Body.String(), "raw SQL")
			require.Equal(t, before, mock.calls)
		})
	}
}

var coverHTTPFixture = []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}

func commerceUploadRequest(t *testing.T, server *rest.Server, token string, image []byte) *httptest.ResponseRecorder {
	t.Helper()
	var content bytes.Buffer
	writer := multipart.NewWriter(&content)
	file, err := writer.CreateFormFile("file", "cover.png")
	require.NoError(t, err)
	_, err = file.Write(image)
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	r := httptest.NewRequest("POST", "/blade-commerce/product/cover/upload", &content)
	r.Header.Set("Content-Type", writer.FormDataContentType())
	if token != "" {
		r.Header.Set("Blade-Auth", token)
	}
	w := httptest.NewRecorder()
	server.ServeHTTP(w, r)
	return w
}

// TestCommerceShopUXContracts 验证上货不记录卡密明文，封面限制在网关生效。
func TestCommerceShopUXContracts(t *testing.T) {
	server, s, mock, identity := commerceHTTP(t)
	identity.action = cv1.PermissionCatalogEdit
	w := commerceDo(server, "POST", "/blade-commerce/product/onestop-submit",
		`{"category_id":"9007199254740993","name":"商品","delivery_type":"CARD","points_price":"15","initial_cards":["secret-card-synthetic"],"highlights":["卖点"],"notice_mode":"override","exchange_notice":"新须知","publish":true}`, "staff", "")
	require.Contains(t, w.Body.String(), `"success":true`)
	request, ok := mock.last.(*cv1.SaveProductOneStopRequest)
	require.True(t, ok)
	require.Equal(t, "9007199254740993", request.GetCategoryId())
	require.Equal(t, []string{"卖点"}, request.GetHighlights())
	require.Equal(t, []string{"secret-card-synthetic"}, request.GetInitialCards())
	audit, err := json.Marshal(s.AuditRecorder.Entries())
	require.NoError(t, err)
	require.NotEmpty(t, s.AuditRecorder.Entries())
	require.NotContains(t, string(audit), "secret-card-synthetic")
	before := mock.calls
	w = commerceUploadRequest(t, server, "staff", make([]byte, 2*1024*1024+1))
	require.Contains(t, w.Body.String(), `"success":false`)
	require.Equal(t, before, mock.calls)
	w = commerceUploadRequest(t, server, "staff", coverHTTPFixture)
	require.Contains(t, w.Body.String(), `"attach_id":"9007199254740993"`)
}

// TestGetShopCoverMultiPermission 验证网关 GET /blade-commerce/shop/cover 支持货架、目录、订单与设置查看 6 项权限并拦截无关权限。
func TestGetShopCoverMultiPermission(t *testing.T) {
	server, _, mock, identity := commerceHTTP(t)
	for _, perm := range []string{
		cv1.PermissionShopView,
		cv1.PermissionCatalogView,
		cv1.PermissionCatalogEdit,
		cv1.PermissionOrderView,
		cv1.PermissionMyOrders,
		cv1.PermissionSettingsView,
	} {
		identity.action = perm
		w := commerceDo(server, "GET", "/blade-commerce/shop/cover?id=9007199254740993", "", "staff", "")
		require.Equal(t, 200, w.Code, perm)
		require.Equal(t, coverHTTPFixture, w.Body.Bytes(), perm)
		require.Equal(t, "image/png", w.Header().Get("Content-Type"))
	}
	before := mock.calls
	for _, denied := range []string{cv1.PermissionAssetView, cv1.PermissionInventoryView, cv1.PermissionSettingsEdit} {
		identity.action = denied
		w := commerceDo(server, "GET", "/blade-commerce/shop/cover?id=9007199254740993", "", "staff", "")
		require.Equal(t, 403, w.Code, denied)
		require.Equal(t, before, mock.calls, denied)
	}
}

// TestCommercePurchasePreviewBridge 验证 VPN 预览的确认标识、积分精度及严格的买家字段。
func TestCommercePurchasePreviewBridge(t *testing.T) {
	server, _, mock, identity := commerceHTTP(t)
	identity.action = cv1.PermissionShopRedeem
	path := "/blade-commerce/shop/preview?sku_id=9007199254740993"
	for _, invalid := range []string{
		path + "&buyer_id=4", path + "&sku_id=4", "/blade-commerce/shop/preview?sku_id=0", path + "&preview_only=invalid",
	} {
		w := commerceDo(server, "GET", invalid, "", "buyer", "")
		require.Contains(t, w.Body.String(), `"success":false`)
		require.Zero(t, mock.calls)
	}
	w := commerceDo(server, "GET", path+"&preview_only=true", "", "buyer", "")
	require.Equal(t, 200, w.Code)
	require.True(t, mock.last.(*cv1.ShopPurchasePreviewRequest).GetPreviewOnly())

	w = commerceDo(server, "GET", path, "", "buyer", "")
	require.Equal(t, 200, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Equal(t, "9007199254740993", mock.last.(*cv1.ShopPurchasePreviewRequest).GetSkuId())
	require.False(t, mock.last.(*cv1.ShopPurchasePreviewRequest).GetPreviewOnly())
	var payload struct {
		Data commercePurchasePreviewVO `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &payload))
	require.Equal(t, "9007199254740993", payload.Data.PointsPrice)
	require.Equal(t, "9007199254740995", payload.Data.VersionID)
	require.Equal(t, "月度套餐", payload.Data.VersionTitle)
	require.Equal(t, int64(1800000000), payload.Data.StartsAt)
	require.Equal(t, int64(1802592000), payload.Data.ExpiresAt)
	require.Equal(t, "10737418240", payload.Data.QuotaBytes)
	body := fmt.Sprintf(`{"sku_id":"9007199254740993","quantity":1,"sale_revision":"7","settlement_method":"POINTS","request_id":"vpn_confirm_000001","confirmation":%q}`, payload.Data.Confirmation)
	w = commerceDo(server, "POST", "/blade-commerce/shop/redeem", body, "buyer", "")
	require.Contains(t, w.Body.String(), `"success":true`)
	require.Equal(t, payload.Data.Confirmation, mock.last.(*cv1.RedeemRequest).GetConfirmation())
}

// TestCommerceUnknownRoutesUseNotFound 验证商城未注册的路径使用标准 404。
func TestCommerceUnknownRoutesUseNotFound(t *testing.T) {
	server, _, mock, _ := commerceHTTP(t)
	for _, path := range []string{"/blade-commerce", "/blade-commerce/unknown", "/blade-commerce-other"} {
		w := commerceDo(server, "GET", path, "", "", "")
		require.Equal(t, 404, w.Code)
	}
	require.Zero(t, mock.calls)
}

// TestCommerceStrictInputsAndReplay 验证身份注入、JSON数字积分、未知/重复/大小写字段、尾随正文和幂等头。
func TestCommerceStrictInputsAndReplay(t *testing.T) {
	server, s, m, i := commerceHTTP(t)
	i.action = "commerce:asset:adjust"
	for _, body := range []string{
		`{"request_id":"input_request_0001","buyer_id":"9"}`,
		`{"request_id":"input_request_0001","delta":9007199254740993}`,
		`{"request_id":"input_request_0001","delta":"1","delta":"2"}`,
		`{"request_id":"input_request_0001","DELTA":"1"}`,
		`{"request_id":"input_request_0001","delta":null}`,
		`{"request_id":"input_request_0001"} {}`,
		`null`, `[]`,
	} {
		w := commerceDo(server, "POST", "/blade-commerce/asset/adjust", body, "buyer", "")
		require.Contains(t, w.Body.String(), `"success":false`)
		require.Zero(t, m.calls)
	}
	for path, action := range map[string]string{
		"/blade-commerce/me/orders?buyer_id=9":            cv1.PermissionMyOrders,
		"/blade-commerce/me/entries?account_id=9":         cv1.PermissionMyAssets,
		"/blade-commerce/shop/products?status=2":          cv1.PermissionShopView,
		"/blade-commerce/inventory/batch/list?batch_id=9": "commerce:inventory:view",
		"/blade-commerce/shop/products?current=bad":       cv1.PermissionShopView,
		"/blade-commerce/me/orders?size=1&size=2":         cv1.PermissionMyOrders,
	} {
		i.action = action
		w := commerceDo(server, "GET", path, "", "buyer", "")
		require.Contains(t, w.Body.String(), `"success":false`)
		require.NotEqual(t, 403, w.Code)
		require.Zero(t, m.calls)
	}
	i.action = "commerce:asset:adjust"
	body := `{"owner_id":"9007199254740993","asset_type":"POINTS","delta":"9007199254740993","reason":"test"}`
	for range 2 {
		w := commerceDo(server, "POST", "/blade-commerce/asset/adjust", body, "buyer", "stable_header_0001")
		require.Contains(t, w.Body.String(), `"success":true`)
	}
	require.Equal(t, 2, m.calls)
	req := m.last.(*cv1.AdjustPointsRequest)
	require.Equal(t, "stable_header_0001", req.RequestId)
	require.Equal(t, "9007199254740993", req.OwnerId)
	w := commerceDo(server, "POST", "/blade-commerce/asset/adjust", `{"request_id":"different_request_0001"}`, "buyer", "stable_header_0001")
	require.Contains(t, w.Body.String(), `"success":false`)
	require.Equal(t, 2, m.calls)
	require.NotEmpty(t, s.AuditRecorder.Entries())
	audit := s.AuditRecorder.Entries()
	encoded, _ := json.Marshal(audit)
	require.Contains(t, string(encoded), "stable_header_0001")
	require.NotContains(t, string(encoded), "\"delta\"")
}

// TestCommerceAccountKeyword 验证用户搜索字段透传并且邮箱不进入商城审计。
func TestCommerceAccountKeyword(t *testing.T) {
	server, s, m, i := commerceHTTP(t)
	i.action = cv1.PermissionAssetView
	const keyword = "roster-search@example.test"
	path := "/blade-commerce/asset/account/list?keyword=" + keyword
	w := commerceDo(server, "GET", path, "", "buyer", "")
	require.Contains(t, w.Body.String(), `"success":true`)
	require.Equal(t, keyword, m.last.(*cv1.AccountListRequest).Keyword)
	encoded, err := json.Marshal(s.AuditRecorder.Entries())
	require.NoError(t, err)
	require.NotContains(t, string(encoded), keyword)
	w = commerceDo(server, "GET", path+"&keyword=other", "", "buyer", "")
	require.Contains(t, w.Body.String(), `"success":false`)
	require.Equal(t, 1, m.calls)
}

// TestCommerceSensitiveFailures 验证卡密数组、损坏CSV、错误消息和查询串不进入审计或客户端错误。
func TestCommerceSensitiveFailures(t *testing.T) {
	server, s, m, i := commerceHTTP(t)
	i.action = "commerce:inventory:import"
	secret := "synthetic-card-never-log"
	m.err = status.Error(codes.Internal, "SQL "+secret)
	w := commerceDo(server, "POST", "/blade-commerce/inventory/import?contents="+secret, fmt.Sprintf(`{"sku_id":"7","source_name":"sample","contents":[%q],"preview_digest":"hash","request_id":"sensitive_request_01"}`, secret), "buyer", "")
	require.NotContains(t, w.Body.String(), secret)
	require.Contains(t, w.Body.String(), `"success":false`)
	w = commerceDo(server, "POST", "/blade-commerce/inventory/preview", secret+",csv", "buyer", "")
	require.NotContains(t, w.Body.String(), secret)
	raw, _ := json.Marshal(s.AuditRecorder.Entries())
	require.NotContains(t, string(raw), secret)
	require.Contains(t, string(raw), "sensitive_request_01")
	m.err = nil
	i.action = cv1.PermissionMyAssets
	s.CommerceClient = (*commerceMock)(nil)
	w = commerceDo(server, "GET", "/blade-commerce/me/assets", "", "buyer", "")
	require.Equal(t, 503, w.Code)
}

// TestCommerceViewsAndButtons 验证字符串精度、空数组分页与显式按钮映射。
func TestCommerceViewsAndButtons(t *testing.T) {
	page := commerceAccountListView(&cv1.AccountList{Current: 1, Size: 20, Total: 21})
	require.EqualValues(t, 2, page.Pages)
	require.NotNil(t, page.Records)
	raw, e := json.Marshal(commerceAccountView(&cv1.Account{Id: "9007199254740993", OwnerId: "9007199254740995", Available: "9223372036854775807"}))
	require.NoError(t, e)
	require.Contains(t, string(raw), `"id":"9007199254740993"`)
	require.Contains(t, string(raw), `"available":"9223372036854775807"`)
	for action, button := range commerceButtonMap {
		require.Contains(t, commerceButtonAliases([]string{action}), button)
	}
	require.Equal(t, []string{"user:add"}, commerceButtonAliases([]string{"user:add"}))
}

// TestCommerceOrderListSummaryAndStatusFilter 验证订单列表商品摘要字段映射、履约状态与买家关键词透传及进阶视图字段。
func TestCommerceOrderListSummaryAndStatusFilter(t *testing.T) {
	server, s, mock, identity := commerceHTTP(t)
	identity.action = cv1.PermissionMyOrders
	w := commerceDo(server, "GET", "/blade-commerce/me/orders?current=1&size=10&fulfillment_status=PROCESSING", "", "buyer", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"success":true`)
	req, ok := mock.last.(*cv1.OrderListRequest)
	require.True(t, ok)
	require.Equal(t, "PROCESSING", req.FulfillmentStatus)

	// 本人订单入口严禁透传 buyer_keyword
	beforeCalls := mock.calls
	w = commerceDo(server, "GET", "/blade-commerce/me/orders?buyer_keyword=alice", "", "buyer", "")
	require.Contains(t, w.Body.String(), `"success":false`)
	require.Equal(t, beforeCalls, mock.calls)

	// 管理端订单列表透传 buyer_keyword，且关键词不进入审计日志
	identity.action = cv1.PermissionOrderView
	const keyword = "order-buyer@example.test"
	w = commerceDo(server, "GET", "/blade-commerce/order/list?current=1&size=20&buyer_keyword="+keyword, "", "buyer", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"success":true`)
	adminReq, ok := mock.last.(*cv1.OrderListRequest)
	require.True(t, ok)
	require.Equal(t, keyword, adminReq.BuyerKeyword)
	auditRaw, err := json.Marshal(s.AuditRecorder.Entries())
	require.NoError(t, err)
	require.NotContains(t, string(auditRaw), keyword)

	page := commerceOrderListView(&cv1.OrderList{
		Current: 1,
		Size:    10,
		Total:   1,
		StatusCounts: &cv1.OrderStatusCounts{
			All:             3,
			Delivered:       1,
			Processing:      1,
			DispatchPending: 0,
			Uncertain:       0,
			NotDelivered:    1,
		},
		Records: []*cv1.Order{
			{
				Id:                "9007199254740993",
				OrderNo:           "CM202611250001",
				BuyerId:           "8",
				TotalPoints:       "20",
				SettlementMethod:  "POINTS",
				Unit:              "POINT",
				Status:            1,
				CompletedTime:     "2026-11-25T00:00:00Z",
				SettlementStatus:  "REFUNDED",
				FulfillmentStatus: "NOT_DELIVERED",
				ProductName:       "测试套餐",
				SkuName:           "30 天 / 150 GiB",
				Quantity:          1,
				DeliveryType:      "SERVICE",
				BuyerAccount:      "linxm",
				BuyerName:         "林晓明",
				FailureCode:       "PANEL_QUOTA_EXCEEDED",
			},
		},
	})
	raw, err := json.Marshal(page)
	require.NoError(t, err)
	body := string(raw)
	require.Contains(t, body, `"product_name":"测试套餐"`)
	require.Contains(t, body, `"sku_name":"30 天 / 150 GiB"`)
	require.Contains(t, body, `"quantity":1`)
	require.Contains(t, body, `"delivery_type":"SERVICE"`)
	require.Contains(t, body, `"buyer_account":"linxm"`)
	require.Contains(t, body, `"buyer_name":"林晓明"`)
	require.Contains(t, body, `"failure_code":"PANEL_QUOTA_EXCEEDED"`)
	require.Contains(t, body, `"settlement_status":"REFUNDED"`)
	require.Contains(t, body, `"status_counts":{"all":3,"delivered":1,"processing":1,"dispatch_pending":0,"uncertain":0,"not_delivered":1}`)

	detailRaw, err := json.Marshal(commerceOrderDetailView(&cv1.OrderDetail{
		Order:     &cv1.Order{Id: "9007199254740993", OrderNo: "CM202611250001", BuyerId: "8", TotalPoints: "20", SettlementStatus: "REFUND_PENDING"},
		Item:      &cv1.OrderItem{Id: "9007199254740994", ProductName: "测试套餐", SkuName: "标准", PointsPrice: "20", Quantity: 1, DeliveryType: "SERVICE"},
		AccountId: "9007199254740999",
	}))
	require.NoError(t, err)
	require.Contains(t, string(detailRaw), `"account_id":"9007199254740999"`)
	require.Contains(t, string(detailRaw), `"settlement_status":"REFUND_PENDING"`)
}

// TestCommerceOrderBuyerOptions 验证选项权限、ID 精度、参数白名单与审计脱敏。
func TestCommerceOrderBuyerOptions(t *testing.T) {
	server, s, mock, identity := commerceHTTP(t)
	const url = "/blade-commerce/order/buyer-options"
	const keyword = "order-buyer@example.test"
	identity.action = cv1.PermissionAssetView
	w := commerceDo(server, "GET", url+"?keyword="+keyword, "", "buyer", "")
	require.Equal(t, 403, w.Code)
	require.Zero(t, mock.calls)

	identity.action = cv1.PermissionOrderView
	w = commerceDo(server, "GET", url+"?keyword="+keyword+"&tenant_id=other", "", "buyer", "")
	require.Contains(t, w.Body.String(), `"success":false`)
	require.Zero(t, mock.calls)

	w = commerceDo(server, "GET", url+"?keyword="+keyword, "", "buyer", "")
	require.Equal(t, 200, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Contains(t, w.Body.String(), `"value":"9007199254740993","label":"林晓明"`)
	require.Equal(t, keyword, mock.last.(*cv1.OrderBuyerOptionsRequest).Keyword)
	raw, err := json.Marshal(s.AuditRecorder.Entries())
	require.NoError(t, err)
	require.NotContains(t, string(raw), keyword)
}

// TestCommerceCatalogListEnhancements 验证商品列表子树筛选、交付类型透传以及类目/商品汇总字段映射。
func TestCommerceCatalogListEnhancements(t *testing.T) {
	server, _, mock, identity := commerceHTTP(t)
	identity.action = cv1.PermissionCatalogView

	w := commerceDo(server, "GET", "/blade-commerce/product/list?current=1&size=20&category_id=101&include_descendants=true&delivery_type=SERVICE", "", "buyer", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"success":true`)
	req, ok := mock.last.(*cv1.ProductListRequest)
	require.True(t, ok)
	require.Equal(t, "101", req.CategoryId)
	require.True(t, req.IncludeDescendants)
	require.Equal(t, "SERVICE", req.DeliveryType)

	w = commerceDo(server, "GET", "/blade-commerce/product/list?include_descendants=maybe", "", "buyer", "")
	require.Contains(t, w.Body.String(), `"success":false`)

	catRaw, err := json.Marshal(commerceCategoryView(&cv1.Category{Id: "101", Name: "套餐", Status: 1, LockVersion: "1", ProductCount: 4}))
	require.NoError(t, err)
	require.Contains(t, string(catRaw), `"product_count":4`)

	prodRaw, err := json.Marshal(commerceProductView(&cv1.Product{Id: "201", CategoryId: "101", Code: "demo", Name: "测试", DeliveryType: "SERVICE", Status: 1, LockVersion: "1", SkuCount: 2, MinPointsPrice: "20", MaxPointsPrice: "9007199254740995"}))
	require.NoError(t, err)
	require.Contains(t, string(prodRaw), `"sku_count":2`)
	require.Contains(t, string(prodRaw), `"min_points_price":"20"`)
	require.Contains(t, string(prodRaw), `"max_points_price":"9007199254740995"`)
}

// TestCommerceCardUsageEndpointsAndViews 验证卡密使用引导字段映射及自助使用状态标记接口。
func TestCommerceCardUsageEndpointsAndViews(t *testing.T) {
	server, _, mock, identity := commerceHTTP(t)
	identity.action = cv1.PermissionCatalogEdit

	saveBody := `{"category_id":"101","code":"card_demo","name":"引导卡密","delivery_type":"CARD","usage_button_text":"复制并激活","redeem_url":"https://example.com/redeem?code={code}","usage_guide":"第一步\n第二步"}`
	w := commerceDo(server, "POST", "/blade-commerce/product/submit", saveBody, "buyer", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"success":true`)
	saveReq, ok := mock.last.(*cv1.SaveProductRequest)
	require.True(t, ok)
	require.Equal(t, "复制并激活", saveReq.UsageButtonText)
	require.Equal(t, "https://example.com/redeem?code={code}", saveReq.RedeemUrl)
	require.Equal(t, "第一步\n第二步", saveReq.UsageGuide)

	identity.action = cv1.PermissionMyDelivery
	w = commerceDo(server, "POST", "/blade-commerce/me/deliveries/usage", `{"order_id":"9007199254740993","unit_no":2,"used":true}`, "buyer", "")
	require.Equal(t, 200, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Contains(t, w.Body.String(), `"success":true`)
	markReq, ok := mock.last.(*cv1.MarkDeliveryUsedRequest)
	require.True(t, ok)
	require.Equal(t, "9007199254740993", markReq.OrderId)
	require.Equal(t, int32(2), markReq.UnitNo)
	require.True(t, markReq.Used)

	// 拒绝多余未知字段
	w = commerceDo(server, "POST", "/blade-commerce/me/deliveries/usage", `{"order_id":"9007199254740993","unit_no":1,"used":true,"buyer_id":"9"}`, "buyer", "")
	require.Contains(t, w.Body.String(), `"success":false`)
}

// TestCommerceShopListSKUsAndDeliveryFilter 验证买家商城列表透传交付类型过滤并输出完整 skus 字段。
func TestCommerceShopListSKUsAndDeliveryFilter(t *testing.T) {
	server, _, mock, identity := commerceHTTP(t)
	identity.action = cv1.PermissionShopView

	w := commerceDo(server, "GET", "/blade-commerce/shop/products?current=1&size=20&delivery_type=CARD", "", "buyer", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"success":true`)
	req, ok := mock.last.(*cv1.ProductListRequest)
	require.True(t, ok)
	require.Equal(t, "CARD", req.DeliveryType)

	prodRaw, err := json.Marshal(commerceProductView(&cv1.Product{
		Id: "201", CategoryId: "101", Code: "card_pack", Name: "会员卡", DeliveryType: "CARD", Status: 2, LockVersion: "1",
		SkuCount: 1, MinPointsPrice: "100", MaxPointsPrice: "100",
		Skus: []*cv1.SKU{{Id: "301", ProductId: "201", Code: "m1", Name: "月卡", PointsPrice: "100", SaleRevision: "1", AvailableStock: "12"}},
	}))
	require.NoError(t, err)
	require.Contains(t, string(prodRaw), `"skus":[`)
	require.Contains(t, string(prodRaw), `"available_stock":"12"`)
}

// TestCommerceSafeErrorBounds 验证 48220~48245 商城业务错误码透传且越界错误码收敛至 48201。
func TestCommerceSafeErrorBounds(t *testing.T) {
	for _, code := range []int{
		xerr.CommerceMultipleSKUs,
		xerr.CommerceRechargeUnavailable,
		xerr.CommercePromoUnavailable,
		xerr.CommercePromoInvalid,
		xerr.CommercePromoIneligible,
		xerr.CommercePromoExhausted,
		xerr.CommercePromoReserveLimit,
		xerr.CommercePromoRateLimited,
		xerr.CommerceRefundDisabled,
		xerr.CommerceUserRefundDisabled,
		xerr.CommerceRefundWindowExpired,
		xerr.CommerceRefundLimitReached,
		xerr.CommerceRefundAlreadyHandled,
		xerr.CommerceDirectPayUnavailable,
		xerr.CommerceBalanceSufficient,
		xerr.CommerceDirectPayAmountInvalid,
		xerr.CommerceDirectOrderRefundBlocked,
		xerr.CommerceBalancePayDisabled,
		xerr.CommerceComboPayDisabled,
		xerr.CommerceUpgradeQuoteExpired,
		xerr.CommerceUpgradeCreditRefundBlocked,
		xerr.CommerceVPNPendingRenewalsRequired,
		xerr.CommerceVPNDowngradePending,
		xerr.CommerceVPNLIFORequired,
		xerr.CommerceVPNCancelDowngradeFirst,
		xerr.CommerceVPNCancelTooLate,
	} {
		err := commerceSafeError(xerr.ToGrpcError(xerr.NewCodeError(code, "internal details")))
		ce, ok := err.(*xerr.CodeError)
		require.True(t, ok)
		require.Equal(t, code, ce.GetCode())
		require.Equal(t, xerr.MapErrMsg(code), ce.GetMsg())
	}

	outOfRange := commerceSafeError(xerr.ToGrpcError(xerr.NewCodeError(xerr.CommerceVPNCancelTooLate+1, "internal details")))
	ce, ok := outOfRange.(*xerr.CodeError)
	require.True(t, ok)
	require.Equal(t, xerr.CommerceUnavailable, ce.GetCode())
}

// TestCommerceAdminListHealthAndShopIsolation 验证管理端列表健康度/状态计数/排序与买家端严格隔离。
func TestCommerceAdminListHealthAndShopIsolation(t *testing.T) {
	server, _, mock, identity := commerceHTTP(t)

	// 1. 管理端透传 alert_only 与 sort_by，拒绝非法 alert_only 布尔值。
	identity.action = cv1.PermissionCatalogView
	w := commerceDo(server, "GET", "/blade-commerce/product/list?current=1&size=20&alert_only=true&sort_by=stock_asc", "", "staff", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"success":true`)
	req, ok := mock.last.(*cv1.ProductListRequest)
	require.True(t, ok)
	require.True(t, req.GetAlertOnly())
	require.Equal(t, "stock_asc", req.GetSortBy())

	before := mock.calls
	w = commerceDo(server, "GET", "/blade-commerce/product/list?alert_only=maybe", "", "staff", "")
	require.Contains(t, w.Body.String(), `"success":false`)
	require.Equal(t, before, mock.calls)

	// 2. 管理端列表必须序列化 active_sku_count: 0 等零值健康度字段与 status_counts。
	mock.productList = &cv1.ProductList{
		Current: 1,
		Size:    20,
		Total:   2,
		StatusCounts: &cv1.ProductStatusCounts{
			All:         2,
			Published:   1,
			Draft:       1,
			Unpublished: 0,
			Alert:       1,
			TotalSkus:   3,
		},
		Records: []*cv1.Product{
			{
				Id:           "9007199254740993",
				CategoryId:   "101",
				Code:         "zero-active",
				Name:         "无启用规格服务",
				DeliveryType: "SERVICE",
				Status:       1,
				LockVersion:  "1",
				HealthLevel:  "ERROR",
				BoundSummary: "无启用规格",
			},
			{
				Id:                  "9007199254740994",
				CategoryId:          "101",
				Code:                "ok-card",
				Name:                "正常卡密",
				DeliveryType:        "CARD",
				Status:              2,
				LockVersion:         "2",
				ActiveSkuCount:      2,
				AvailableStockTotal: "18",
				ZeroStockSkuCount:   0,
				LowStockSkuCount:    1,
				UnboundSkuCount:     0,
				HealthLevel:         "WARNING",
				BoundSummary:        "可用 18 · 低库存 1",
			},
		},
	}
	w = commerceDo(server, "GET", "/blade-commerce/product/list?current=1&size=20", "", "staff", "")
	require.Equal(t, 200, w.Code)
	var adminResp struct {
		Success bool `json:"success"`
		Data    struct {
			Records      []map[string]any `json:"records"`
			StatusCounts map[string]any   `json:"status_counts"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &adminResp))
	require.True(t, adminResp.Success)
	require.Len(t, adminResp.Data.Records, 2)
	require.EqualValues(t, 2, adminResp.Data.StatusCounts["all"])
	require.EqualValues(t, 1, adminResp.Data.StatusCounts["alert"])
	require.EqualValues(t, 3, adminResp.Data.StatusCounts["total_skus"])

	first := adminResp.Data.Records[0]
	val, hasActive := first["active_sku_count"]
	require.True(t, hasActive, "管理端必须显式序列化 active_sku_count: 0")
	require.EqualValues(t, 0, val)
	_, hasZero := first["zero_stock_sku_count"]
	_, hasLow := first["low_stock_sku_count"]
	_, hasUnbound := first["unbound_sku_count"]
	require.True(t, hasZero)
	require.True(t, hasLow)
	require.True(t, hasUnbound)
	require.Equal(t, "ERROR", first["health_level"])
	require.Equal(t, "无启用规格", first["bound_summary"])

	second := adminResp.Data.Records[1]
	require.EqualValues(t, 2, second["active_sku_count"])
	require.Equal(t, "18", second["available_stock_total"])

	// 3. 商品详情返回 product_asset_name 且不注入管理端列表健康度聚合字段。
	mock.productDetail = &cv1.ProductDetail{
		Product: &cv1.Product{Id: "201", CategoryId: "101", Code: "file-p", Name: "资料商品", DeliveryType: "FILE", Status: 2, LockVersion: "1"},
		Skus:    []*cv1.SKU{{Id: "301", ProductId: "201", Code: "f1", Name: "PDF", PointsPrice: "10", SaleRevision: "1", ProductAssetId: "401", ProductAssetName: "手册.pdf"}},
	}
	w = commerceDo(server, "GET", "/blade-commerce/product/detail?id=201", "", "staff", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"product_asset_name":"手册.pdf"`)
	require.NotContains(t, w.Body.String(), `"active_sku_count"`)

	// 4. 买家端禁止传 alert_only 与未知查询参数，放行并透传 sort_by，响应严禁泄露 status_counts 与任何健康度字段。
	identity.action = cv1.PermissionShopView
	before = mock.calls
	for _, forbidden := range []string{
		"/blade-commerce/shop/products?alert_only=true",
		"/blade-commerce/shop/products?order=asc",
	} {
		w = commerceDo(server, "GET", forbidden, "", "buyer", "")
		require.Contains(t, w.Body.String(), `"success":false`)
		require.Equal(t, before, mock.calls)
	}

	mock.shopProductList = mock.productList
	w = commerceDo(server, "GET", "/blade-commerce/shop/products?current=1&size=20&sort_by=price_asc&only_redeemable=true", "", "buyer", "")
	require.Equal(t, 200, w.Code)
	shopReq, ok := mock.last.(*cv1.ProductListRequest)
	require.True(t, ok)
	require.Equal(t, "price_asc", shopReq.GetSortBy())
	require.True(t, shopReq.GetOnlyRedeemable())
	wBad := commerceDo(server, "GET", "/blade-commerce/shop/products?only_redeemable=maybe", "", "buyer", "")
	require.Contains(t, wBad.Body.String(), `"success":false`)
	var buyerResp struct {
		Success bool `json:"success"`
		Data    struct {
			Records      []map[string]any `json:"records"`
			StatusCounts map[string]any   `json:"status_counts"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &buyerResp))
	require.True(t, buyerResp.Success)
	require.Nil(t, buyerResp.Data.StatusCounts)
	require.Len(t, buyerResp.Data.Records, 2)
	for _, rec := range buyerResp.Data.Records {
		for _, adminOnly := range []string{
			"active_sku_count", "available_stock_total", "zero_stock_sku_count",
			"low_stock_sku_count", "unbound_sku_count", "health_level", "bound_summary",
		} {
			_, exists := rec[adminOnly]
			require.False(t, exists, "买家端不得输出管理端字段 %s", adminOnly)
		}
	}

	// 5. 买家端分类列表稳定序列化正整数与 0 值 product_count。
	mock.shopCategoryList = &cv1.CategoryList{
		Records: []*cv1.Category{
			{Id: "101", Name: "VPN", Sort: 1, Status: 1, LockVersion: "1", ProductCount: 3},
			{Id: "102", Name: "空分类", Sort: 2, Status: 1, LockVersion: "1", ProductCount: 0},
		},
	}
	w = commerceDo(server, "GET", "/blade-commerce/shop/categories", "", "buyer", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"product_count":3`)
	require.Contains(t, w.Body.String(), `"product_count":0`)
}

// TestCommerceOneStopMultiSKUStrictDTO 验证统一单/多规格一站式提交的严格 DTO、嵌套字段校验与卡密脱敏。
func TestCommerceOneStopMultiSKUStrictDTO(t *testing.T) {
	server, s, mock, identity := commerceHTTP(t)
	identity.action = cv1.PermissionCatalogEdit

	// 1. 单规格兼容模式：支持 sku_name，缺少或非正整数 points_price 被拒绝。
	before := mock.calls
	for _, badSingle := range []string{
		`{"category_id":"1","name":"单规格","delivery_type":"CARD"}`,
		`{"category_id":"1","name":"单规格","delivery_type":"CARD","points_price":"0"}`,
		`{"category_id":"1","name":"单规格","delivery_type":"CARD","points_price":"-5"}`,
		`{"category_id":"1","name":"单规格","delivery_type":"CARD","points_price":"10.5"}`,
	} {
		w := commerceDo(server, "POST", "/blade-commerce/product/onestop-submit", badSingle, "staff", "")
		require.Contains(t, w.Body.String(), `"success":false`)
		require.Equal(t, before, mock.calls)
	}

	w := commerceDo(server, "POST", "/blade-commerce/product/onestop-submit",
		`{"category_id":"1","name":"单规格","delivery_type":"CARD","points_price":"15","sku_name":"基础档"}`, "staff", "")
	require.Contains(t, w.Body.String(), `"success":true`)
	singleRPC, ok := mock.last.(*cv1.SaveProductOneStopRequest)
	require.True(t, ok)
	require.Equal(t, "基础档", singleRPC.GetSkuName())
	require.Equal(t, "15", singleRPC.GetPointsPrice())

	// 2. 多规格模式：允许省略顶层 points_price，透传 skus[] 与 removed_skus[]，initial_cards 不入审计日志。
	w = commerceDo(server, "POST", "/blade-commerce/product/onestop-submit", `{
		"id":"9007199254740993",
		"lock_version":"2",
		"category_id":"1",
		"name":"多规格卡密",
		"delivery_type":"CARD",
		"publish":true,
		"skus":[
			{"id":"9007199254740994","lock_version":"1","name":"月卡","points_price":"100","status":1,"sort":1},
			{"name":"季卡","points_price":"260","status":1,"sort":2,"initial_cards":["secret-multi-card-1"]}
		],
		"removed_skus":[{"id":"9007199254740995","lock_version":"3"}]
	}`, "staff", "")
	require.Contains(t, w.Body.String(), `"success":true`)
	multiRPC, ok := mock.last.(*cv1.SaveProductOneStopRequest)
	require.True(t, ok)
	require.Empty(t, multiRPC.GetPointsPrice())
	require.Len(t, multiRPC.GetSkus(), 2)
	require.Equal(t, "月卡", multiRPC.GetSkus()[0].GetName())
	require.Equal(t, []string{"secret-multi-card-1"}, multiRPC.GetSkus()[1].GetInitialCards())
	require.Len(t, multiRPC.GetRemovedSkus(), 1)
	require.Equal(t, "9007199254740995", multiRPC.GetRemovedSkus()[0].GetId())

	auditBytes, err := json.Marshal(s.AuditRecorder.Entries())
	require.NoError(t, err)
	require.NotContains(t, string(auditBytes), "secret-multi-card-1")

	// 3. 多规格模式拒绝混传顶层单规格字段、嵌套未知/别名/重复/null 字段、非法价格或超 100 规格。
	tooMany := make([]string, 0, 101)
	for i := 0; i < 101; i++ {
		tooMany = append(tooMany, fmt.Sprintf(`{"name":"S%d","points_price":"10"}`, i))
	}
	before = mock.calls
	invalidMultiBodies := []string{
		`{"category_id":"1","name":"混传价格","delivery_type":"CARD","points_price":"10","skus":[{"name":"A","points_price":"20"}]}`,
		`{"category_id":"1","name":"混传sku_name","delivery_type":"CARD","sku_name":"旧名","skus":[{"name":"A","points_price":"20"}]}`,
		`{"category_id":"1","name":"混传服务","delivery_type":"SERVICE","provider_code":"p","skus":[{"name":"A","points_price":"20"}]}`,
		`{"category_id":"1","name":"混传附件","delivery_type":"FILE","attach_id":"9","skus":[{"name":"A","points_price":"20"}]}`,
		`{"category_id":"1","name":"混传卡密","delivery_type":"CARD","initial_cards":["c1"],"skus":[{"name":"A","points_price":"20"}]}`,
		`{"id":"9","lock_version":"1","category_id":"1","name":"空skus仅删","delivery_type":"CARD","removed_skus":[{"id":"10","lock_version":"1"}]}`,
		`{"category_id":"1","name":"null元素","delivery_type":"CARD","skus":[null]}`,
		`{"category_id":"1","name":"嵌套未知字段","delivery_type":"CARD","skus":[{"name":"A","points_price":"10","extra":"x"}]}`,
		`{"category_id":"1","name":"嵌套大小写别名","delivery_type":"CARD","skus":[{"NAME":"A","points_price":"10"}]}`,
		`{"category_id":"1","name":"嵌套重复键","delivery_type":"CARD","skus":[{"name":"A","name":"B","points_price":"10"}]}`,
		`{"category_id":"1","name":"嵌套null字段","delivery_type":"CARD","skus":[{"name":"A","points_price":"10","initial_cards":null}]}`,
		`{"category_id":"1","name":"空规格名","delivery_type":"CARD","skus":[{"name":"   ","points_price":"10"}]}`,
		`{"category_id":"1","name":"零价","delivery_type":"CARD","skus":[{"name":"A","points_price":"0"}]}`,
		`{"category_id":"1","name":"负排序","delivery_type":"CARD","skus":[{"name":"A","points_price":"10","sort":-1}]}`,
		`{"id":"9","lock_version":"1","category_id":"1","name":"改SKU缺版本","delivery_type":"CARD","skus":[{"id":"10","name":"A","points_price":"10"}]}`,
		`{"category_id":"1","name":"新SKU带版本","delivery_type":"CARD","skus":[{"lock_version":"1","name":"A","points_price":"10"}]}`,
		`{"id":"9","lock_version":"1","category_id":"1","name":"删SKU缺版本","delivery_type":"CARD","skus":[{"name":"A","points_price":"10"}],"removed_skus":[{"id":"10","lock_version":""}]}`,
		`{"id":"9","lock_version":"1","category_id":"1","name":"删SKU含未知字段","delivery_type":"CARD","skus":[{"name":"A","points_price":"10"}],"removed_skus":[{"id":"10","lock_version":"1","extra":1}]}`,
		`{"id":"9","lock_version":"1","category_id":"1","name":"删SKU含null","delivery_type":"CARD","skus":[{"name":"A","points_price":"10"}],"removed_skus":[null]}`,
		fmt.Sprintf(`{"category_id":"1","name":"超限101","delivery_type":"CARD","skus":[%s]}`, strings.Join(tooMany, ",")),
	}
	for _, body := range invalidMultiBodies {
		w = commerceDo(server, "POST", "/blade-commerce/product/onestop-submit", body, "staff", "")
		require.Contains(t, w.Body.String(), `"success":false`, "body=%s", body)
		require.Equal(t, before, mock.calls, "body=%s", body)
	}
}

// TestCommerceBatchProductEndpoints 验证 3 条批量商品运营接口的权限、严格嵌套校验与结果视图映射。
func TestCommerceBatchProductEndpoints(t *testing.T) {
	server, s, mock, identity := commerceHTTP(t)

	// 1. 权限严格隔离。
	identity.action = cv1.PermissionCatalogEdit
	w := commerceDo(server, "POST", "/blade-commerce/product/batch-status", `{"status":2,"items":[{"id":"1","lock_version":"1"}]}`, "staff", "")
	require.Equal(t, 403, w.Code)
	w = commerceDo(server, "POST", "/blade-commerce/product/batch-remove", `{"items":[{"id":"1","lock_version":"1"}]}`, "staff", "")
	require.Equal(t, 403, w.Code)

	identity.action = cv1.PermissionCatalogPublish
	w = commerceDo(server, "POST", "/blade-commerce/product/batch-category", `{"category_id":"1","items":[{"id":"1","lock_version":"1"}]}`, "staff", "")
	require.Equal(t, 403, w.Code)
	require.Zero(t, mock.calls)

	// 2. 边界护栏与严格嵌套 JSON 校验（51 条、0 条、重复 ID、嵌套未知/别名/null/重复键、非法 status/category_id）。
	items51 := make([]string, 0, 51)
	for i := 1; i <= 51; i++ {
		items51 = append(items51, fmt.Sprintf(`{"id":"%d","lock_version":"1"}`, i))
	}
	for _, tc := range []struct {
		perm, path, body string
	}{
		{cv1.PermissionCatalogPublish, "/blade-commerce/product/batch-status", `{"status":1,"items":[{"id":"1","lock_version":"1"}]}`},
		{cv1.PermissionCatalogPublish, "/blade-commerce/product/batch-status", `{"status":2,"items":[]}`},
		{cv1.PermissionCatalogPublish, "/blade-commerce/product/batch-status", fmt.Sprintf(`{"status":2,"items":[%s]}`, strings.Join(items51, ","))},
		{cv1.PermissionCatalogPublish, "/blade-commerce/product/batch-status", `{"status":2,"items":[{"id":"1","lock_version":"1"},{"id":"1","lock_version":"2"}]}`},
		{cv1.PermissionCatalogPublish, "/blade-commerce/product/batch-status", `{"status":2,"items":[null]}`},
		{cv1.PermissionCatalogPublish, "/blade-commerce/product/batch-status", `{"status":2,"items":[{"id":"1","lock_version":"1","extra":1}]}`},
		{cv1.PermissionCatalogPublish, "/blade-commerce/product/batch-status", `{"status":2,"items":[{"ID":"1","lock_version":"1"}]}`},
		{cv1.PermissionCatalogPublish, "/blade-commerce/product/batch-status", `{"status":2,"items":[{"id":"1","id":"2","lock_version":"1"}]}`},
		{cv1.PermissionCatalogPublish, "/blade-commerce/product/batch-status", `{"status":2,"items":[{"id":"1","lock_version":"0"}]}`},
		{cv1.PermissionCatalogEdit, "/blade-commerce/product/batch-category", `{"category_id":"0","items":[{"id":"1","lock_version":"1"}]}`},
		{cv1.PermissionCatalogDelete, "/blade-commerce/product/batch-remove", `{"items":[{"id":"0","lock_version":"1"}]}`},
	} {
		identity.action = tc.perm
		w = commerceDo(server, "POST", tc.path, tc.body, "staff", "")
		require.Contains(t, w.Body.String(), `"success":false`, "path=%s body=%s", tc.path, tc.body)
		require.Zero(t, mock.calls)
	}

	// 3. 部分失败返回与空数组映射（不输出 null）+ 安全审计元数据。
	mock.batchResult = &cv1.BatchProductMutationResult{
		SucceededCount: 1,
		FailedCount:    1,
		SucceededIds:   []string{"9007199254740993"},
		Failures: []*cv1.BatchProductFailure{
			{Id: "9007199254740994", Code: xerr.CommerceConflict, Message: xerr.MapErrMsg(xerr.CommerceConflict)},
		},
	}
	identity.action = cv1.PermissionCatalogPublish
	w = commerceDo(server, "POST", "/blade-commerce/product/batch-status",
		`{"status":2,"items":[{"id":"9007199254740993","lock_version":"1"},{"id":"9007199254740994","lock_version":"2"}]}`, "staff", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"succeeded_count":1`)
	require.Contains(t, w.Body.String(), `"failed_count":1`)
	require.Contains(t, w.Body.String(), `"succeeded_ids":["9007199254740993"]`)
	require.Contains(t, w.Body.String(), `"id":"9007199254740994"`)

	mock.batchResult = &cv1.BatchProductMutationResult{}
	identity.action = cv1.PermissionCatalogDelete
	w = commerceDo(server, "POST", "/blade-commerce/product/batch-remove", `{"items":[{"id":"9007199254740993","lock_version":"1"}]}`, "staff", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"succeeded_ids":[]`)
	require.Contains(t, w.Body.String(), `"failures":[]`)
	require.NotEmpty(t, s.AuditRecorder.Entries())
}

// TestCommerceOpenAPISpecParity 验证 OpenAPI 3.0.3 中 Catalog UX v2 路由、参数与 Schema 契约完整对齐。
func TestCommerceOpenAPISpecParity(t *testing.T) {
	var doc struct {
		Paths map[string]map[string]struct {
			CustomHandler bool     `yaml:"x-custom-handler"`
			Permissions   []string `yaml:"x-permissions"`
			Parameters    []struct {
				Name string `yaml:"name"`
			} `yaml:"parameters"`
		} `yaml:"paths"`
		Components struct {
			Schemas map[string]struct {
				Required   []string       `yaml:"required"`
				Properties map[string]any `yaml:"properties"`
			} `yaml:"schemas"`
		} `yaml:"components"`
	}
	require.NoError(t, yaml.Unmarshal(openapi.SpecYAML, &doc))

	adminListParams := map[string]bool{}
	for _, p := range doc.Paths["/blade-commerce/product/list"]["get"].Parameters {
		adminListParams[p.Name] = true
	}
	require.True(t, adminListParams["alert_only"])
	require.True(t, adminListParams["sort_by"])

	shopListOp := doc.Paths["/blade-commerce/shop/products"]["get"]
	shopListParams := map[string]bool{}
	for _, p := range shopListOp.Parameters {
		shopListParams[p.Name] = true
	}
	require.False(t, shopListParams["alert_only"])
	require.True(t, shopListOp.CustomHandler)

	require.Equal(t, []string{"commerce:catalog:publish"}, doc.Paths["/blade-commerce/product/batch-status"]["post"].Permissions)
	require.Equal(t, []string{"commerce:catalog:edit"}, doc.Paths["/blade-commerce/product/batch-category"]["post"].Permissions)
	require.Equal(t, []string{"commerce:catalog:delete"}, doc.Paths["/blade-commerce/product/batch-remove"]["post"].Permissions)

	productSchema := doc.Components.Schemas["Product"]
	for _, field := range []string{
		"active_sku_count", "available_stock_total", "zero_stock_sku_count",
		"low_stock_sku_count", "unbound_sku_count", "health_level", "bound_summary",
	} {
		require.Contains(t, productSchema.Properties, field)
	}
	require.Contains(t, doc.Components.Schemas["ProductList"].Properties, "status_counts")
	require.Contains(t, doc.Components.Schemas, "ProductStatusCounts")
	require.Contains(t, doc.Components.Schemas["SKU"].Properties, "product_asset_name")
	require.Contains(t, doc.Components.Schemas["SKU"].Properties, "stock_status")
	require.Contains(t, doc.Components.Schemas["SKU"].Properties, "stock_display_mode")

	stockDisplayOp := doc.Paths["/blade-commerce/settings/stock-display"]["post"]
	require.Equal(t, []string{"commerce:settings:edit"}, stockDisplayOp.Permissions)
	require.False(t, stockDisplayOp.CustomHandler)
	require.Contains(t, doc.Components.Schemas["ShopPolicy"].Properties, "stock_display_mode")
	require.Contains(t, doc.Components.Schemas["ShopPolicy"].Properties, "low_stock_threshold")
	saveStockSchema := doc.Components.Schemas["SaveShopStockDisplayPolicyRequest"]
	require.Contains(t, saveStockSchema.Required, "stock_display_mode")
	require.Contains(t, saveStockSchema.Required, "low_stock_threshold")
	require.NotContains(t, saveStockSchema.Required, "lock_version")
	require.Contains(t, saveStockSchema.Properties, "stock_display_mode")
	require.Contains(t, saveStockSchema.Properties, "low_stock_threshold")
	require.Contains(t, saveStockSchema.Properties, "lock_version")

	oneStopSchema := doc.Components.Schemas["SaveProductOneStopRequest"]
	require.NotContains(t, oneStopSchema.Required, "points_price")
	require.Contains(t, oneStopSchema.Properties, "skus")
	require.Contains(t, oneStopSchema.Properties, "sku_name")
	require.Contains(t, oneStopSchema.Properties, "removed_skus")
	require.Contains(t, doc.Components.Schemas, "OneStopSKUInput")
	for _, schemaName := range []string{
		"BatchVersionedItem",
		"BatchSetProductStatusRequest",
		"BatchMoveProductCategoryRequest",
		"BatchDeleteProductsRequest",
		"BatchProductFailure",
		"BatchProductMutationResult",
	} {
		require.Contains(t, doc.Components.Schemas, schemaName)
	}
}

// TestCommerceStockDisplayPolicyAndBuyerMasking 验证库存展示设置接口严格 JSON/精确权限、买家策略白名单及 level 模式彻底省略 available_stock 键。
func TestCommerceStockDisplayPolicyAndBuyerMasking(t *testing.T) {
	server, _, mock, identity := commerceHTTP(t)

	// 1. 精确权限校验：缺少 commerce:settings:edit、通配符或超级管理员无精确权限均返回 403。
	for _, tc := range []struct {
		action string
		role   string
	}{
		{cv1.PermissionSettingsView, "staff"},
		{"*", "staff"},
		{"*:*:*", "staff"},
		{"", "administrator"},
	} {
		identity.action, identity.role = tc.action, tc.role
		w := commerceDo(server, "POST", "/blade-commerce/settings/stock-display", `{"stock_display_mode":"level","low_stock_threshold":8}`, "staff", "")
		require.Equal(t, 403, w.Code)
		require.Zero(t, mock.calls)
	}

	// 2. 严格 JSON 入参校验（缺必填字段、null、未知字段、别名、重复键、错误类型、非法 id_string lock_version、尾随内容）。
	identity.action, identity.role = cv1.PermissionSettingsEdit, "staff"
	for _, badBody := range []string{
		`{}`,
		`{"low_stock_threshold":5}`,
		`{"stock_display_mode":"level"}`,
		`{"stock_display_mode":null,"low_stock_threshold":5}`,
		`{"stock_display_mode":"level","low_stock_threshold":null}`,
		`{"stock_display_mode":"level","low_stock_threshold":5,"extra":true}`,
		`{"STOCK_DISPLAY_MODE":"level","low_stock_threshold":5}`,
		`{"stock_display_mode":"level","stock_display_mode":"exact","low_stock_threshold":5}`,
		`{"stock_display_mode":"level","low_stock_threshold":"5"}`,
		`{"stock_display_mode":"level","low_stock_threshold":5,"lock_version":1}`,
		`{"stock_display_mode":"level","low_stock_threshold":5,"lock_version":"abc"}`,
		`{"stock_display_mode":"level","low_stock_threshold":5,"lock_version":"01"}`,
		`{"stock_display_mode":"level","low_stock_threshold":5,"lock_version":"-1"}`,
		`{"stock_display_mode":"level","low_stock_threshold":5}{}`,
	} {
		w := commerceDo(server, "POST", "/blade-commerce/settings/stock-display", badBody, "staff", "")
		require.Contains(t, w.Body.String(), `"success":false`, "body=%s", badBody)
		require.Zero(t, mock.calls, "body=%s", badBody)
	}

	// 3. 合法保存与管理端策略查询响应字段完整性。
	mock.shopPolicy = &cv1.ShopPolicy{
		DefaultExchangeNotice:   "自定义须知",
		LockVersion:             "9007199254740995",
		EffectiveExchangeNotice: "自定义须知",
		StockDisplayMode:        "level",
		LowStockThreshold:       12,
	}
	w := commerceDo(server, "POST", "/blade-commerce/settings/stock-display", `{"stock_display_mode":"level","low_stock_threshold":12,"lock_version":"9007199254740993"}`, "staff", "")
	require.Equal(t, 200, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Contains(t, w.Body.String(), `"success":true`)
	saveReq, ok := mock.last.(*cv1.SaveShopStockDisplayPolicyRequest)
	require.True(t, ok)
	require.Equal(t, "level", saveReq.GetStockDisplayMode())
	require.EqualValues(t, 12, saveReq.GetLowStockThreshold())
	require.Equal(t, "9007199254740993", saveReq.GetLockVersion())

	var policyResp struct {
		Data map[string]any `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &policyResp))
	require.Equal(t, "自定义须知", policyResp.Data["default_exchange_notice"])
	require.Equal(t, "9007199254740995", policyResp.Data["lock_version"])
	require.Equal(t, "自定义须知", policyResp.Data["effective_exchange_notice"])
	require.Equal(t, "level", policyResp.Data["stock_display_mode"])
	require.Equal(t, float64(12), policyResp.Data["low_stock_threshold"])

	// 领域错误安全透传（48204 并发冲突与 400 参数错误）。
	mock.err = xerr.ToGrpcError(xerr.NewCodeError(xerr.CommerceConflict, "internal row lock"))
	w = commerceDo(server, "POST", "/blade-commerce/settings/stock-display", `{"stock_display_mode":"level","low_stock_threshold":12,"lock_version":"1"}`, "staff", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), fmt.Sprintf(`"code":%d`, xerr.CommerceConflict))
	require.NotContains(t, w.Body.String(), "internal row lock")
	mock.err = nil

	identity.action = cv1.PermissionSettingsView
	w = commerceDo(server, "GET", "/blade-commerce/settings/policy", "", "staff", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"stock_display_mode":"level"`)
	require.Contains(t, w.Body.String(), `"low_stock_threshold":12`)

	// 4. 买家策略接口白名单：即使上游 proto 携带 lock_version / default_exchange_notice，网关视图仍严格剔除。
	mock.buyerShopPolicy = &cv1.ShopPolicy{
		DefaultExchangeNotice:   "内部草稿须知",
		LockVersion:             "99",
		EffectiveExchangeNotice: "生效兑换须知",
		StockDisplayMode:        "level",
		LowStockThreshold:       12,
		ShelfDisplayMode:        "grouped",
	}
	identity.action = cv1.PermissionShopView
	w = commerceDo(server, "GET", "/blade-commerce/shop/policy", "", "buyer", "")
	require.Equal(t, 200, w.Code)
	var buyerPolicyResp struct {
		Data map[string]any `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &buyerPolicyResp))
	require.Len(t, buyerPolicyResp.Data, 4)
	require.Equal(t, "生效兑换须知", buyerPolicyResp.Data["effective_exchange_notice"])
	require.Equal(t, "level", buyerPolicyResp.Data["stock_display_mode"])
	require.Equal(t, float64(12), buyerPolicyResp.Data["low_stock_threshold"])
	require.Equal(t, "grouped", buyerPolicyResp.Data["shelf_display_mode"])
	_, hasLockVersion := buyerPolicyResp.Data["lock_version"]
	_, hasDraftNotice := buyerPolicyResp.Data["default_exchange_notice"]
	require.False(t, hasLockVersion)
	require.False(t, hasDraftNotice)

	// 5. level 模式下：买家商品列表与详情 JSON 彻底不包含 "available_stock" 键，且正确输出 stock_status 与 stock_display_mode。
	maskedSKU := &cv1.SKU{
		Id:               "301",
		ProductId:        "201",
		Code:             "card_m",
		Name:             "月卡",
		PointsPrice:      "100",
		SaleRevision:     "1",
		LockVersion:      "1",
		Status:           1,
		Sort:             1,
		AvailableStock:   "",
		StockStatus:      "LOW",
		StockDisplayMode: "level",
	}
	maskedProduct := &cv1.Product{
		Id: "201", CategoryId: "101", Code: "card_pack", Name: "脱敏卡密", DeliveryType: "CARD",
		Status: 2, LockVersion: "1", SkuCount: 1, MinPointsPrice: "100", MaxPointsPrice: "100",
		Skus: []*cv1.SKU{maskedSKU},
	}
	mock.shopProductList = &cv1.ProductList{Current: 1, Size: 20, Total: 1, Records: []*cv1.Product{maskedProduct}}
	mock.shopProductDetail = &cv1.ProductDetail{Product: maskedProduct, Skus: []*cv1.SKU{maskedSKU}}

	w = commerceDo(server, "GET", "/blade-commerce/shop/products?current=1&size=20", "", "buyer", "")
	require.Equal(t, 200, w.Code)
	require.NotContains(t, w.Body.String(), `"available_stock"`)
	require.Contains(t, w.Body.String(), `"stock_status":"LOW"`)
	require.Contains(t, w.Body.String(), `"stock_display_mode":"level"`)

	w = commerceDo(server, "GET", "/blade-commerce/shop/product?id=201", "", "buyer", "")
	require.Equal(t, 200, w.Code)
	require.NotContains(t, w.Body.String(), `"available_stock"`)
	require.Contains(t, w.Body.String(), `"stock_status":"LOW"`)
	require.Contains(t, w.Body.String(), `"stock_display_mode":"level"`)

	// 6. 管理端商品详情保留精确 available_stock（含 "0" 与正整数）且省略买家 stock_display_mode。
	mock.productDetail = &cv1.ProductDetail{
		Product: &cv1.Product{Id: "201", CategoryId: "101", Code: "card_pack", Name: "管理端卡密", DeliveryType: "CARD", Status: 2, LockVersion: "1"},
		Skus: []*cv1.SKU{
			{Id: "301", ProductId: "201", Code: "s0", Name: "售罄档", PointsPrice: "100", SaleRevision: "1", LockVersion: "1", Status: 1, AvailableStock: "0", StockStatus: "OUT_OF_STOCK"},
			{Id: "302", ProductId: "201", Code: "s12", Name: "充足档", PointsPrice: "200", SaleRevision: "1", LockVersion: "1", Status: 1, AvailableStock: "12", StockStatus: "SUFFICIENT"},
		},
	}
	identity.action = cv1.PermissionCatalogView
	w = commerceDo(server, "GET", "/blade-commerce/product/detail?id=201", "", "staff", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"available_stock":"0"`)
	require.Contains(t, w.Body.String(), `"available_stock":"12"`)
	require.Contains(t, w.Body.String(), `"stock_status":"OUT_OF_STOCK"`)
	require.Contains(t, w.Body.String(), `"stock_status":"SUFFICIENT"`)
	require.NotContains(t, w.Body.String(), `"stock_display_mode"`)
}

// TestCommerceCardDeliveryV2CatalogAndOrderViews 验证 CardFormat、SKU 一对一交付覆盖、product-level refundable 与订单格式快照。
func TestCommerceCardDeliveryV2CatalogAndOrderViews(t *testing.T) {
	server, _, mock, identity := commerceHTTP(t)
	identity.action = cv1.PermissionCatalogEdit

	formatJSON := `{"mode":"structured","delimiter":"----","fields":[{"label":"账号","required":true,"sensitive":false},{"label":"密码","required":true,"sensitive":true}]}`

	// 1. SaveProduct 透传 card_format，并拒绝嵌套 null / 未知字段。
	before := mock.calls
	for _, bad := range []string{
		`{"category_id":"101","code":"c1","name":"卡密","delivery_type":"CARD","card_format":null}`,
		`{"category_id":"101","code":"c1","name":"卡密","delivery_type":"CARD","card_format":{"mode":"structured","delimiter":"----","fields":null}}`,
		`{"category_id":"101","code":"c1","name":"卡密","delivery_type":"CARD","card_format":{"mode":"structured","delimiter":"----","fields":[{"label":"账号","required":true,"extra":1}]}}`,
	} {
		w := commerceDo(server, "POST", "/blade-commerce/product/submit", bad, "staff", "")
		require.Contains(t, w.Body.String(), `"success":false`, "bad=%s", bad)
		require.Equal(t, before, mock.calls)
	}

	w := commerceDo(server, "POST", "/blade-commerce/product/submit",
		fmt.Sprintf(`{"category_id":"101","code":"c1","name":"卡密","delivery_type":"CARD","refundable":true,"card_format":%s}`, formatJSON), "staff", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"success":true`)
	saveProdReq, ok := mock.last.(*cv1.SaveProductRequest)
	require.True(t, ok)
	require.True(t, saveProdReq.GetRefundable())
	require.NotNil(t, saveProdReq.GetCardFormat())
	require.Equal(t, "structured", saveProdReq.GetCardFormat().GetMode())
	require.Equal(t, "----", saveProdReq.GetCardFormat().GetDelimiter())
	require.Len(t, saveProdReq.GetCardFormat().GetFields(), 2)
	require.True(t, saveProdReq.GetCardFormat().GetFields()[1].GetSensitive())

	// 2. SaveSKU 透传 8 个交付/格式覆盖字段，且严禁出现 refundable 字段。
	before = mock.calls
	w = commerceDo(server, "POST", "/blade-commerce/product/sku/submit",
		`{"product_id":"201","code":"sku1","name":"月卡","points_price":"100","status":1,"refundable":true}`, "staff", "")
	require.Contains(t, w.Body.String(), `"success":false`)
	require.Equal(t, before, mock.calls)

	w = commerceDo(server, "POST", "/blade-commerce/product/sku/submit",
		fmt.Sprintf(`{"product_id":"201","code":"sku1","name":"月卡","points_price":"100","status":1,"usage_button_text":"去兑换","redeem_url":"https://redeem.example.com/{code}","usage_guide_mode":"custom","usage_guide":"规格说明","notice_mode":"prepend","exchange_notice":"前缀须知","card_format_mode":"custom","card_format":%s}`, formatJSON), "staff", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"success":true`)
	saveSKUReq, ok := mock.last.(*cv1.SaveSKURequest)
	require.True(t, ok)
	require.Equal(t, "去兑换", saveSKUReq.GetUsageButtonText())
	require.Equal(t, "https://redeem.example.com/{code}", saveSKUReq.GetRedeemUrl())
	require.Equal(t, "custom", saveSKUReq.GetUsageGuideMode())
	require.Equal(t, "规格说明", saveSKUReq.GetUsageGuide())
	require.Equal(t, "prepend", saveSKUReq.GetNoticeMode())
	require.Equal(t, "前缀须知", saveSKUReq.GetExchangeNotice())
	require.Equal(t, "custom", saveSKUReq.GetCardFormatMode())
	require.NotNil(t, saveSKUReq.GetCardFormat())
	require.Len(t, saveSKUReq.GetCardFormat().GetFields(), 2)

	// 3. SaveProductOneStop 透传商品级 card_format 与多规格一对一字段，且禁止 sku 内传 refundable 或嵌套非法字段。
	before = mock.calls
	for _, badOneStop := range []string{
		`{"category_id":"101","name":"卡密","delivery_type":"CARD","skus":[{"name":"月卡","points_price":"100","refundable":true}]}`,
		`{"category_id":"101","name":"卡密","delivery_type":"CARD","card_format":{"mode":"structured","delimiter":"----","fields":[null]},"skus":[{"name":"月卡","points_price":"100"}]}`,
		`{"category_id":"101","name":"卡密","delivery_type":"CARD","skus":[{"name":"月卡","points_price":"100","card_format":null}]}`,
	} {
		w = commerceDo(server, "POST", "/blade-commerce/product/onestop-submit", badOneStop, "staff", "")
		require.Contains(t, w.Body.String(), `"success":false`, "badOneStop=%s", badOneStop)
		require.Equal(t, before, mock.calls)
	}

	w = commerceDo(server, "POST", "/blade-commerce/product/onestop-submit",
		fmt.Sprintf(`{"category_id":"101","name":"多规格卡密","delivery_type":"CARD","refundable":true,"card_format":{"mode":"plain"},"skus":[{"name":"标准","points_price":"100","usage_button_text":"激活","redeem_url":"https://a.example/{code}","usage_guide_mode":"custom","usage_guide":"指引","notice_mode":"override","exchange_notice":"覆盖须知","card_format_mode":"custom","card_format":%s}]}`, formatJSON), "staff", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"success":true`)
	oneStopReq, ok := mock.last.(*cv1.SaveProductOneStopRequest)
	require.True(t, ok)
	require.True(t, oneStopReq.GetRefundable())
	require.NotNil(t, oneStopReq.GetCardFormat())
	require.Equal(t, "plain", oneStopReq.GetCardFormat().GetMode())
	require.Len(t, oneStopReq.GetSkus(), 1)
	require.Equal(t, "custom", oneStopReq.GetSkus()[0].GetCardFormatMode())
	require.Equal(t, "override", oneStopReq.GetSkus()[0].GetNoticeMode())
	require.Equal(t, "----", oneStopReq.GetSkus()[0].GetCardFormat().GetDelimiter())

	// 4. GetProduct / GetShopProduct / ListSKUs 输出 card_format 与 effective_* 视图且 SKU 无 refundable。
	protoFormat := &cv1.CardFormat{
		Mode:      "structured",
		Delimiter: "----",
		Fields: []*cv1.CardFormatField{
			{Label: "账号", Required: true, Sensitive: false},
			{Label: "密码", Required: true, Sensitive: true},
		},
	}
	skuVO := &cv1.SKU{
		Id:                       "301",
		ProductId:                "201",
		Code:                     "sku1",
		Name:                     "月卡",
		PointsPrice:              "100",
		SaleRevision:             "1",
		LockVersion:              "1",
		Status:                   1,
		UsageButtonText:          "去兑换",
		RedeemUrl:                "https://redeem.example.com/{code}",
		UsageGuideMode:           "custom",
		UsageGuide:               "规格说明",
		NoticeMode:               "prepend",
		ExchangeNotice:           "前缀须知",
		CardFormatMode:           "custom",
		CardFormat:               protoFormat,
		EffectiveUsageButtonText: "去兑换",
		EffectiveRedeemUrl:       "https://redeem.example.com/{code}",
		EffectiveUsageGuide:      "规格说明",
		EffectiveExchangeNotice:  "前缀须知\n默认须知",
		EffectiveCardFormat:      protoFormat,
	}
	mock.productDetail = &cv1.ProductDetail{
		Product: &cv1.Product{
			Id: "201", CategoryId: "101", Code: "c1", Name: "卡密", DeliveryType: "CARD", Status: 2, LockVersion: "1",
			Refundable: true, CardFormat: &cv1.CardFormat{Mode: "plain"},
		},
		Skus: []*cv1.SKU{skuVO},
	}
	identity.action = cv1.PermissionCatalogView
	w = commerceDo(server, "GET", "/blade-commerce/product/detail?id=201", "", "staff", "")
	require.Equal(t, 200, w.Code)
	var detailResp struct {
		Success bool `json:"success"`
		Data    struct {
			Product map[string]any   `json:"product"`
			Skus    []map[string]any `json:"skus"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &detailResp))
	require.True(t, detailResp.Success)
	require.Equal(t, true, detailResp.Data.Product["refundable"])
	require.NotNil(t, detailResp.Data.Product["card_format"])
	require.Len(t, detailResp.Data.Skus, 1)
	_, skuHasRefundable := detailResp.Data.Skus[0]["refundable"]
	require.False(t, skuHasRefundable, "SKU DTO 严禁包含 refundable 字段")
	require.Equal(t, "custom", detailResp.Data.Skus[0]["card_format_mode"])
	require.Equal(t, "https://redeem.example.com/{code}", detailResp.Data.Skus[0]["effective_redeem_url"])
	require.NotNil(t, detailResp.Data.Skus[0]["effective_card_format"])

	// 5. GetMyOrder 输出 OrderItem.card_format 快照。
	identity.action = cv1.PermissionMyOrders
	mock.orderDetail = &cv1.OrderDetail{
		Order: &cv1.Order{Id: "9007199254740993", OrderNo: "CM001", BuyerId: "7", TotalPoints: "100", Status: 1, DeliveryType: "CARD"},
		Item: &cv1.OrderItem{
			Id: "9007199254740994", ProductName: "卡密", SkuName: "月卡", SkuCode: "sku1",
			PointsPrice: "100", Quantity: 1, DeliveryType: "CARD", CardFormat: protoFormat,
		},
	}
	w = commerceDo(server, "GET", "/blade-commerce/me/order?id=9007199254740993", "", "buyer", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"card_format":{"mode":"structured","delimiter":"----"`)
}

// TestCommerceInventoryWorkbenchV2RoutesAndSecurity 验证库存工作台 v2 全部接口、参数白名单、脱敏计数、盲索引零明文日志与 OpenAPI 契约。
func TestCommerceInventoryWorkbenchV2RoutesAndSecurity(t *testing.T) {
	server, s, mock, identity := commerceHTTP(t)

	// 1. ListInventorySKUOptions 查询白名单与响应 KPI 零值序列化。
	identity.action = cv1.PermissionInventoryView
	before := mock.calls
	w := commerceDo(server, "GET", "/blade-commerce/inventory/sku-options?extra=1", "", "staff", "")
	require.Contains(t, w.Body.String(), `"success":false`)
	require.Equal(t, before, mock.calls)

	mock.skuOptions = &cv1.InventorySKUOptions{
		TotalAvailable: 0, TotalSold: 5, TotalDisabled: 2, AlertSkuCount: 1, TotalSkus: 1,
		LowStockThreshold: 5, ZeroStockSkus: 1, LowStockSkus: 0,
		Records: []*cv1.InventorySKUOption{
			{
				ProductId: "201", ProductCode: "p1", ProductName: "卡密商品", ProductStatus: 2,
				SkuId: "301", SkuCode: "s1", SkuName: "月卡", SkuStatus: 1, PointsPrice: "100",
				EffectiveRedeemUrl:       "https://redeem.example/{code}",
				EffectiveUsageButtonText: "立即激活",
				EffectiveCardFormat: &cv1.CardFormat{
					Mode:      "structured",
					Delimiter: "|",
					Fields:    []*cv1.CardFormatField{{Label: "卡号", Required: true}, {Label: "密码", Required: true, Sensitive: true}},
				},
				AvailableCount: 0, SoldCount: 5, DisabledCount: 2,
				StockStatus: "OUT_OF_STOCK", HasCustomDelivery: true, HasCustomFormat: false,
			},
		},
	}
	w = commerceDo(server, "GET", "/blade-commerce/inventory/sku-options?only_alert=true&product_id=201", "", "staff", "")
	require.Equal(t, 200, w.Code)
	optReq, ok := mock.last.(*cv1.InventorySKUOptionsRequest)
	require.True(t, ok)
	require.True(t, optReq.GetOnlyAlert())
	require.Equal(t, "201", optReq.GetProductId())
	require.Contains(t, w.Body.String(), `"zero_stock_skus":1`)
	require.Contains(t, w.Body.String(), `"low_stock_skus":0`)
	require.Contains(t, w.Body.String(), `"has_custom_delivery":true`)
	require.Contains(t, w.Body.String(), `"has_custom_format":false`)
	require.Contains(t, w.Body.String(), `"effective_card_format":{"mode":"structured","delimiter":"|"`)

	// 2. ListCards 新筛选项、关联字段与 status_counts 分布计数。
	mock.cardList = &cv1.CardList{
		Current: 1, Size: 20, Total: 1,
		StatusCounts: &cv1.CardStatusCounts{All: 3, Available: 1, Sold: 1, Disabled: 1},
		Records: []*cv1.CardSummary{
			{
				Id: "501", SkuId: "301", BatchId: "401", MaskedContent: "******", Status: 2, OrderItemId: "601",
				ProductId: "201", ProductName: "卡密商品", SkuName: "月卡", SkuCode: "s1",
				BatchSourceName: "批次A", OrderId: "701", OrderNo: "CM202612060001",
				CreateTime: "2026-12-06T00:00:00Z", SoldTime: "2026-12-06T01:00:00Z",
			},
		},
	}
	w = commerceDo(server, "GET", "/blade-commerce/inventory/card/list?current=1&size=20&product_id=201&order_no=CM202612060001&from_time=2026-12-06T00:00:00Z&to_time=2026-12-07T00:00:00Z", "", "staff", "")
	require.Equal(t, 200, w.Code)
	cardListReq, ok := mock.last.(*cv1.InventoryListRequest)
	require.True(t, ok)
	require.Equal(t, "201", cardListReq.GetProductId())
	require.Equal(t, "CM202612060001", cardListReq.GetOrderNo())
	require.Equal(t, "2026-12-06T00:00:00Z", cardListReq.GetFromTime())
	require.Equal(t, "2026-12-07T00:00:00Z", cardListReq.GetToTime())
	require.Contains(t, w.Body.String(), `"status_counts":{"all":3,"available":1,"sold":1,"disabled":1}`)
	require.Contains(t, w.Body.String(), `"batch_source_name":"批次A"`)
	require.Contains(t, w.Body.String(), `"order_no":"CM202612060001"`)

	// 3. ListCardBatches 支持 product_id 过滤并透出可用/已售/停用计数。
	mock.batchList = &cv1.BatchList{
		Current: 1, Size: 20, Total: 1,
		Records: []*cv1.BatchSummary{
			{
				Id: "401", SkuId: "301", SourceName: "批次A", CardCount: 10, CreateTime: "2026-12-06T00:00:00Z",
				ProductId: "201", ProductName: "卡密商品", SkuName: "月卡", SkuCode: "s1",
				AvailableCount: 7, SoldCount: 2, DisabledCount: 1,
			},
		},
	}
	w = commerceDo(server, "GET", "/blade-commerce/inventory/batch/list?current=1&size=20&product_id=201&sku_id=301", "", "staff", "")
	require.Equal(t, 200, w.Code)
	batchReq, ok := mock.last.(*cv1.InventoryListRequest)
	require.True(t, ok)
	require.Equal(t, "201", batchReq.GetProductId())
	require.Equal(t, "301", batchReq.GetSkuId())
	require.Contains(t, w.Body.String(), `"available_count":7`)
	require.Contains(t, w.Body.String(), `"sold_count":2`)
	require.Contains(t, w.Body.String(), `"disabled_count":1`)

	// 4. PreviewCards & ImportCards 透传 skip_duplicates 与 strict_format（含省略 nil 与显式 false）。
	identity.action = cv1.PermissionInventoryImport
	mock.cardPreview = &cv1.CardPreview{
		Valid: true, Count: 5, PreviewDigest: "digest-hex", Errors: []*cv1.ImportIssue{},
		AcceptedCount: 3, SkippedDuplicateCount: 1, SkippedExistsCount: 1, RelaxedFallbackCount: 2,
	}
	w = commerceDo(server, "POST", "/blade-commerce/inventory/preview",
		`{"sku_id":"301","contents":["AAA----111"],"source_name":"货源1","skip_duplicates":true,"strict_format":false}`, "staff", "")
	require.Equal(t, 200, w.Code)
	prevReq, ok := mock.last.(*cv1.PreviewCardsRequest)
	require.True(t, ok)
	require.True(t, prevReq.GetSkipDuplicates())
	require.NotNil(t, prevReq.StrictFormat)
	require.False(t, *prevReq.StrictFormat)
	require.Contains(t, w.Body.String(), `"accepted_count":3`)
	require.Contains(t, w.Body.String(), `"skipped_duplicate_count":1`)
	require.Contains(t, w.Body.String(), `"skipped_exists_count":1`)
	require.Contains(t, w.Body.String(), `"relaxed_fallback_count":2`)

	w = commerceDo(server, "POST", "/blade-commerce/inventory/import",
		`{"sku_id":"301","contents":["AAA----111"],"source_name":"货源1","preview_digest":"digest-hex","request_id":"import_v2_request_0001","skip_duplicates":true}`, "staff", "")
	require.Equal(t, 200, w.Code)
	impReq, ok := mock.last.(*cv1.ImportCardsRequest)
	require.True(t, ok)
	require.True(t, impReq.GetSkipDuplicates())
	require.Nil(t, impReq.StrictFormat)

	w = commerceDo(server, "POST", "/blade-commerce/inventory/import",
		`{"sku_id":"301","contents":["AAA----111"],"source_name":"货源1","preview_digest":"digest-hex","request_id":"import_v2_request_0002","skip_duplicates":true,"strict_format":false}`, "staff", "")
	require.Equal(t, 200, w.Code)
	impReq2, ok := mock.last.(*cv1.ImportCardsRequest)
	require.True(t, ok)
	require.NotNil(t, impReq2.StrictFormat)
	require.False(t, *impReq2.StrictFormat)

	// 5. LookupCardByContent: 仅 POST JSON、严禁 GET、卡密原文严禁进入响应/审计/异常日志。
	identity.action = cv1.PermissionInventoryView
	const secretCard = "SYNTHETIC-SECRET-CARD-99887766"
	w = commerceDo(server, "GET", "/blade-commerce/inventory/card/lookup?card_content="+secretCard, "", "staff", "")
	require.Equal(t, 405, w.Code)

	before = mock.calls
	for _, badLookup := range []string{
		`{}`,
		`{"card_content":null}`,
		fmt.Sprintf(`{"card_content":%q,"extra":1}`, secretCard),
		fmt.Sprintf(`{"card_content":%q,"sku_id":"bad"}`, secretCard),
	} {
		w = commerceDo(server, "POST", "/blade-commerce/inventory/card/lookup", badLookup, "staff", "")
		require.Contains(t, w.Body.String(), `"success":false`)
		require.NotContains(t, w.Body.String(), secretCard)
		require.Equal(t, before, mock.calls)
	}

	mock.lookupResult = &cv1.LookupCardResult{
		Records: []*cv1.CardSummary{
			{Id: "501", SkuId: "301", BatchId: "401", MaskedContent: "******", Status: 1, ProductId: "201", ProductName: "卡密商品"},
		},
	}
	w = commerceDo(server, "POST", "/blade-commerce/inventory/card/lookup?card_content="+secretCard,
		fmt.Sprintf(`{"card_content":%q,"product_id":"201","sku_id":"301"}`, secretCard), "staff", "")
	require.Equal(t, 200, w.Code)
	require.NotContains(t, w.Body.String(), secretCard)
	require.Contains(t, w.Body.String(), `"masked_content":"******"`)
	lookupReq, ok := mock.last.(*cv1.LookupCardByContentRequest)
	require.True(t, ok)
	require.Equal(t, secretCard, lookupReq.GetCardContent())
	require.Equal(t, "201", lookupReq.GetProductId())
	require.Equal(t, "301", lookupReq.GetSkuId())

	// 模拟下游内部错误与 503 不可用，验证错误响应、AuditRecorder 与 ErrorRecorder 均零明文泄露。
	mock.err = status.Error(codes.Internal, "DB fail for "+secretCard)
	w = commerceDo(server, "POST", "/blade-commerce/inventory/card/lookup?card_content="+secretCard,
		fmt.Sprintf(`{"card_content":%q,"sku_id":"301"}`, secretCard), "staff", "")
	require.Contains(t, w.Body.String(), `"success":false`)
	require.NotContains(t, w.Body.String(), secretCard)
	mock.err = nil

	s.CommerceClient = (*commerceMock)(nil)
	w = commerceDo(server, "POST", "/blade-commerce/inventory/card/lookup?card_content="+secretCard,
		fmt.Sprintf(`{"card_content":%q,"sku_id":"301"}`, secretCard), "staff", "")
	require.Equal(t, 503, w.Code)
	require.NotContains(t, w.Body.String(), secretCard)
	s.CommerceClient = mock

	auditBytes, err := json.Marshal(s.AuditRecorder.Entries())
	require.NoError(t, err)
	require.NotEmpty(t, s.AuditRecorder.Entries())
	require.NotContains(t, string(auditBytes), secretCard)
	errorBytes, err := json.Marshal(s.ErrorRecorder.Entries())
	require.NoError(t, err)
	require.NotEmpty(t, s.ErrorRecorder.Entries())
	require.NotContains(t, string(errorBytes), secretCard)

	// 6. 批量卡密操作与跨规格转移接口权限、入参校验与输出空数组保底。
	w = commerceDo(server, "POST", "/blade-commerce/inventory/card/batch-status", `{"ids":["501"],"status":3}`, "staff", "")
	require.Equal(t, 403, w.Code)

	identity.action = cv1.PermissionInventoryEdit
	mock.batchCardResult = &cv1.BatchCardOperationResult{
		SucceededCount:   1,
		SkippedCount:     1,
		SkippedSoldCount: 1,
		SucceededIds:     []string{"501"},
		SkippedIds:       []string{"502"},
		Failures:         []*cv1.BatchCardFailure{{Id: "502", Code: "SOLD_PROTECTED", Message: "已售卡密受履约不可变保护，已跳过"}},
	}
	w = commerceDo(server, "POST", "/blade-commerce/inventory/card/batch-status", `{"ids":["501","502"],"status":3}`, "staff", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"succeeded_count":1`)
	require.Contains(t, w.Body.String(), `"skipped_sold_count":1`)
	require.Contains(t, w.Body.String(), `"failures":[{"id":"502","code":"SOLD_PROTECTED"`)

	mock.batchCardResult = &cv1.BatchCardOperationResult{SucceededCount: 1, SucceededIds: []string{"501"}}
	w = commerceDo(server, "POST", "/blade-commerce/inventory/card/batch-delete", `{"ids":["501"]}`, "staff", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"skipped_ids":[]`)
	require.Contains(t, w.Body.String(), `"failures":[]`)

	w = commerceDo(server, "POST", "/blade-commerce/inventory/card/scope-action", `{"batch_id":"401","action":"disable_available"}`, "staff", "")
	require.Equal(t, 200, w.Code)
	scopeReq, ok := mock.last.(*cv1.BatchOperateCardsByScopeRequest)
	require.True(t, ok)
	require.Equal(t, "401", scopeReq.GetBatchId())
	require.Equal(t, "disable_available", scopeReq.GetAction())

	mock.batchCardResult = &cv1.BatchCardOperationResult{
		SucceededCount: 2, SucceededIds: []string{"501", "503"},
		TransferBatchId: "801", TargetSkuId: "302", SourceName: "调拨批次",
	}
	w = commerceDo(server, "POST", "/blade-commerce/inventory/card/transfer", `{"ids":["501","503"],"target_sku_id":"302","source_name":"调拨批次"}`, "staff", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"transfer_batch_id":"801"`)
	require.Contains(t, w.Body.String(), `"target_sku_id":"302"`)
	require.Contains(t, w.Body.String(), `"source_name":"调拨批次"`)

	// 7. OpenAPI 契约同步校验。
	var doc struct {
		Paths map[string]map[string]struct {
			Permissions []string `yaml:"x-permissions"`
		} `yaml:"paths"`
		Components struct {
			Schemas map[string]struct {
				Properties map[string]map[string]any `yaml:"properties"`
			} `yaml:"schemas"`
		} `yaml:"components"`
	}
	require.NoError(t, yaml.Unmarshal(openapi.SpecYAML, &doc))
	require.Equal(t, []string{"commerce:inventory:view"}, doc.Paths["/blade-commerce/inventory/sku-options"]["get"].Permissions)
	require.Equal(t, []string{"commerce:inventory:view"}, doc.Paths["/blade-commerce/inventory/card/lookup"]["post"].Permissions)
	require.Equal(t, []string{"commerce:inventory:edit"}, doc.Paths["/blade-commerce/inventory/card/batch-status"]["post"].Permissions)
	require.Equal(t, []string{"commerce:inventory:edit"}, doc.Paths["/blade-commerce/inventory/card/batch-delete"]["post"].Permissions)
	require.Equal(t, []string{"commerce:inventory:edit"}, doc.Paths["/blade-commerce/inventory/card/scope-action"]["post"].Permissions)
	require.Equal(t, []string{"commerce:inventory:edit"}, doc.Paths["/blade-commerce/inventory/card/transfer"]["post"].Permissions)

	require.Contains(t, doc.Components.Schemas, "CardFormat")
	require.Contains(t, doc.Components.Schemas["Product"].Properties, "card_format")
	require.Contains(t, doc.Components.Schemas["OrderItem"].Properties, "card_format")
	require.NotContains(t, doc.Components.Schemas["SKU"].Properties, "refundable")
	require.NotContains(t, doc.Components.Schemas["SaveSKURequest"].Properties, "refundable")
	require.NotContains(t, doc.Components.Schemas["OneStopSKUInput"].Properties, "refundable")
	require.Equal(t, true, doc.Components.Schemas["LookupCardByContentRequest"].Properties["card_content"]["writeOnly"])
}

// TestCommerceSKUCoverAndShelfDisplayBridge 验证 SKU 独立封面、货架展示策略路由/白名单、订单封面快照与 OpenAPI 契约对齐。
func TestCommerceSKUCoverAndShelfDisplayBridge(t *testing.T) {
	server, _, mock, identity := commerceHTTP(t)

	// 1. SaveShopShelfDisplayPolicy 精确权限校验（通配符与超管无精确权限必须拒绝）。
	for _, tc := range []struct {
		action string
		role   string
	}{
		{cv1.PermissionSettingsView, "staff"},
		{"*", "staff"},
		{"*:*:*", "staff"},
		{"", "administrator"},
	} {
		identity.action, identity.role = tc.action, tc.role
		w := commerceDo(server, "POST", "/blade-commerce/settings/shelf-display", `{"shelf_display_mode":"grouped"}`, "staff", "")
		require.Equal(t, 403, w.Code)
		require.Zero(t, mock.calls)
	}

	// 2. SaveShopShelfDisplayPolicy 严格 JSON 校验。
	identity.action, identity.role = cv1.PermissionSettingsEdit, "staff"
	for _, badBody := range []string{
		`{}`,
		`{"shelf_display_mode":null}`,
		`{"shelf_display_mode":"grouped","extra":true}`,
		`{"SHELF_DISPLAY_MODE":"grouped"}`,
		`{"shelf_display_mode":"flat","shelf_display_mode":"grouped"}`,
		`{"shelf_display_mode":"grouped","lock_version":1}`,
		`{"shelf_display_mode":"grouped","lock_version":"abc"}`,
		`{"shelf_display_mode":"grouped","lock_version":"01"}`,
		`{"shelf_display_mode":"grouped","lock_version":"-1"}`,
		`{"shelf_display_mode":"grouped"}{}`,
	} {
		w := commerceDo(server, "POST", "/blade-commerce/settings/shelf-display", badBody, "staff", "")
		require.Contains(t, w.Body.String(), `"success":false`, "body=%s", badBody)
		require.Zero(t, mock.calls, "body=%s", badBody)
	}

	// 3. SaveShopShelfDisplayPolicy 正常保存与响应 VO 透传 + 并发冲突脱敏。
	mock.shopPolicy = &cv1.ShopPolicy{
		DefaultExchangeNotice:   "自定义须知",
		LockVersion:             "9007199254740995",
		EffectiveExchangeNotice: "自定义须知",
		StockDisplayMode:        "exact",
		LowStockThreshold:       5,
		ShelfDisplayMode:        "grouped",
	}
	w := commerceDo(server, "POST", "/blade-commerce/settings/shelf-display", `{"shelf_display_mode":"grouped","lock_version":"9007199254740993"}`, "staff", "")
	require.Equal(t, 200, w.Code)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Contains(t, w.Body.String(), `"success":true`)
	shelfReq, ok := mock.last.(*cv1.SaveShopShelfDisplayPolicyRequest)
	require.True(t, ok)
	require.Equal(t, "grouped", shelfReq.GetShelfDisplayMode())
	require.Equal(t, "9007199254740993", shelfReq.GetLockVersion())

	var shelfResp struct {
		Data map[string]any `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &shelfResp))
	require.Equal(t, "grouped", shelfResp.Data["shelf_display_mode"])
	require.Equal(t, "9007199254740995", shelfResp.Data["lock_version"])
	require.Equal(t, "exact", shelfResp.Data["stock_display_mode"])

	mock.err = xerr.ToGrpcError(xerr.NewCodeError(xerr.CommerceConflict, "internal row lock"))
	w = commerceDo(server, "POST", "/blade-commerce/settings/shelf-display", `{"shelf_display_mode":"flat","lock_version":"1"}`, "staff", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), fmt.Sprintf(`"code":%d`, xerr.CommerceConflict))
	require.NotContains(t, w.Body.String(), "internal row lock")
	mock.err = nil

	identity.action = cv1.PermissionSettingsView
	w = commerceDo(server, "GET", "/blade-commerce/settings/policy", "", "staff", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"shelf_display_mode":"grouped"`)

	// 4. OneStop 与 SaveSKU 透传并严格校验 SKU cover_attach_id。
	identity.action = cv1.PermissionCatalogEdit
	before := mock.calls
	for _, badOneStop := range []string{
		`{"category_id":"101","name":"多规格","delivery_type":"CARD","skus":[{"name":"月卡","points_price":"100","cover_attach_id":"0"}]}`,
		`{"category_id":"101","name":"多规格","delivery_type":"CARD","skus":[{"name":"月卡","points_price":"100","cover_attach_id":"01"}]}`,
		`{"category_id":"101","name":"多规格","delivery_type":"CARD","skus":[{"name":"月卡","points_price":"100","cover_attach_id":"-1"}]}`,
		`{"category_id":"101","name":"多规格","delivery_type":"CARD","skus":[{"name":"月卡","points_price":"100","cover_attach_id":"bad"}]}`,
		`{"category_id":"101","name":"多规格","delivery_type":"CARD","skus":[{"name":"月卡","points_price":"100","cover_attach_id":123}]}`,
		`{"category_id":"101","name":"多规格","delivery_type":"CARD","skus":[{"name":"月卡","points_price":"100","cover_attach_id":null}]}`,
	} {
		w = commerceDo(server, "POST", "/blade-commerce/product/onestop-submit", badOneStop, "staff", "")
		require.Contains(t, w.Body.String(), `"success":false`, "body=%s", badOneStop)
		require.Equal(t, before, mock.calls, "body=%s", badOneStop)
	}

	w = commerceDo(server, "POST", "/blade-commerce/product/onestop-submit", `{
		"category_id":"101","name":"多规格封面","delivery_type":"CARD",
		"cover_attach_id":"9007199254740993",
		"skus":[
			{"name":"专属图规格","points_price":"100","cover_attach_id":"9007199254740995"},
			{"name":"沿用主图规格","points_price":"200","cover_attach_id":""}
		]
	}`, "staff", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"success":true`)
	oneStopReq, ok := mock.last.(*cv1.SaveProductOneStopRequest)
	require.True(t, ok)
	require.Len(t, oneStopReq.GetSkus(), 2)
	require.Equal(t, "9007199254740995", oneStopReq.GetSkus()[0].GetCoverAttachId())
	require.Equal(t, "", oneStopReq.GetSkus()[1].GetCoverAttachId())

	before = mock.calls
	for _, badSKU := range []string{
		`{"product_id":"201","code":"s1","name":"月卡","points_price":"100","status":1,"cover_attach_id":123}`,
		`{"product_id":"201","code":"s1","name":"月卡","points_price":"100","status":1,"cover_attach_id":"abc"}`,
		`{"product_id":"201","code":"s1","name":"月卡","points_price":"100","status":1,"cover_attach_id":"01"}`,
		`{"product_id":"201","code":"s1","name":"月卡","points_price":"100","status":1,"cover_attach_id":null}`,
	} {
		w = commerceDo(server, "POST", "/blade-commerce/product/sku/submit", badSKU, "staff", "")
		require.Contains(t, w.Body.String(), `"success":false`, "body=%s", badSKU)
		require.Equal(t, before, mock.calls, "body=%s", badSKU)
	}
	w = commerceDo(server, "POST", "/blade-commerce/product/sku/submit",
		`{"product_id":"201","code":"s1","name":"月卡","points_price":"100","status":1,"cover_attach_id":"9007199254740997"}`, "staff", "")
	require.Equal(t, 200, w.Code)
	saveSKUReq, ok := mock.last.(*cv1.SaveSKURequest)
	require.True(t, ok)
	require.Equal(t, "9007199254740997", saveSKUReq.GetCoverAttachId())

	// 5. SKU VO 透传 cover_attach_id / cover_url / effective_cover_url 且空值 omitempty。
	mock.productDetail = &cv1.ProductDetail{
		Product: &cv1.Product{
			Id: "201", CategoryId: "101", Code: "c1", Name: "商品", DeliveryType: "CARD", Status: 2, LockVersion: "1",
			CoverAttachId: "9007199254740993", CoverUrl: "/blade-commerce/shop/cover?id=9007199254740993",
		},
		Skus: []*cv1.SKU{
			{
				Id: "301", ProductId: "201", Code: "own", Name: "专属图", PointsPrice: "100", SaleRevision: "1", LockVersion: "1", Status: 1,
				CoverAttachId: "9007199254740995", CoverUrl: "/blade-commerce/shop/cover?id=9007199254740995",
				EffectiveCoverUrl: "/blade-commerce/shop/cover?id=9007199254740995",
			},
			{
				Id: "302", ProductId: "201", Code: "inherit", Name: "沿用主图", PointsPrice: "200", SaleRevision: "1", LockVersion: "1", Status: 1,
				EffectiveCoverUrl: "/blade-commerce/shop/cover?id=9007199254740993",
			},
			{
				Id: "303", ProductId: "201", Code: "none", Name: "无图", PointsPrice: "300", SaleRevision: "1", LockVersion: "1", Status: 1,
			},
		},
	}
	identity.action = cv1.PermissionCatalogView
	w = commerceDo(server, "GET", "/blade-commerce/product/detail?id=201", "", "staff", "")
	require.Equal(t, 200, w.Code)
	var prodDetailResp struct {
		Data struct {
			Skus []map[string]any `json:"skus"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &prodDetailResp))
	require.Len(t, prodDetailResp.Data.Skus, 3)
	require.Equal(t, "9007199254740995", prodDetailResp.Data.Skus[0]["cover_attach_id"])
	require.Equal(t, "/blade-commerce/shop/cover?id=9007199254740995", prodDetailResp.Data.Skus[0]["cover_url"])
	require.Equal(t, "/blade-commerce/shop/cover?id=9007199254740995", prodDetailResp.Data.Skus[0]["effective_cover_url"])

	_, hasOwnID := prodDetailResp.Data.Skus[1]["cover_attach_id"]
	_, hasOwnURL := prodDetailResp.Data.Skus[1]["cover_url"]
	require.False(t, hasOwnID, "继承主图的 SKU 不得输出 cover_attach_id")
	require.False(t, hasOwnURL, "继承主图的 SKU 不得输出 cover_url")
	require.Equal(t, "/blade-commerce/shop/cover?id=9007199254740993", prodDetailResp.Data.Skus[1]["effective_cover_url"])

	_, hasNoneEff := prodDetailResp.Data.Skus[2]["effective_cover_url"]
	require.False(t, hasNoneEff, "无图 SKU 不得输出 effective_cover_url")

	// 6. Order 与 OrderItem VO 透传 cover_url 快照，历史空图订单省略 cover_url。
	mock.orderList = &cv1.OrderList{
		Current: 1, Size: 10, Total: 2,
		Records: []*cv1.Order{
			{Id: "801", OrderNo: "CM001", BuyerId: "7", TotalPoints: "100", Status: 1, CoverUrl: "/blade-commerce/shop/cover?id=9007199254740995"},
			{Id: "802", OrderNo: "CM002", BuyerId: "7", TotalPoints: "100", Status: 1},
		},
	}
	identity.action = cv1.PermissionOrderView
	w = commerceDo(server, "GET", "/blade-commerce/order/list?current=1&size=10", "", "staff", "")
	require.Equal(t, 200, w.Code)
	var ordListResp struct {
		Data struct {
			Records []map[string]any `json:"records"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &ordListResp))
	require.Len(t, ordListResp.Data.Records, 2)
	require.Equal(t, "/blade-commerce/shop/cover?id=9007199254740995", ordListResp.Data.Records[0]["cover_url"])
	_, hasLegacyCover := ordListResp.Data.Records[1]["cover_url"]
	require.False(t, hasLegacyCover, "无图历史订单不得输出 cover_url")

	mock.orderDetail = &cv1.OrderDetail{
		Order: &cv1.Order{Id: "801", OrderNo: "CM001", BuyerId: "7", TotalPoints: "100", Status: 1, CoverUrl: "/blade-commerce/shop/cover?id=9007199254740995"},
		Item:  &cv1.OrderItem{Id: "811", ProductName: "商品", SkuName: "专属图", SkuCode: "own", PointsPrice: "100", Quantity: 1, DeliveryType: "CARD", CoverUrl: "/blade-commerce/shop/cover?id=9007199254740995"},
	}
	identity.action = cv1.PermissionMyOrders
	w = commerceDo(server, "GET", "/blade-commerce/me/order?id=801", "", "buyer", "")
	require.Equal(t, 200, w.Code)
	var ordDetailResp struct {
		Data struct {
			Order map[string]any `json:"order"`
			Item  map[string]any `json:"item"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &ordDetailResp))
	require.Equal(t, "/blade-commerce/shop/cover?id=9007199254740995", ordDetailResp.Data.Order["cover_url"])
	require.Equal(t, "/blade-commerce/shop/cover?id=9007199254740995", ordDetailResp.Data.Item["cover_url"])

	// 7. OpenAPI 3.0.3 契约同步校验。
	var doc struct {
		Paths map[string]map[string]struct {
			CustomHandler bool     `yaml:"x-custom-handler"`
			Permissions   []string `yaml:"x-permissions"`
		} `yaml:"paths"`
		Components struct {
			Schemas map[string]struct {
				Required   []string       `yaml:"required"`
				Properties map[string]any `yaml:"properties"`
			} `yaml:"schemas"`
		} `yaml:"components"`
	}
	require.NoError(t, yaml.Unmarshal(openapi.SpecYAML, &doc))

	shelfOp := doc.Paths["/blade-commerce/settings/shelf-display"]["post"]
	require.Equal(t, []string{"commerce:settings:edit"}, shelfOp.Permissions)
	require.False(t, shelfOp.CustomHandler)

	coverOp := doc.Paths["/blade-commerce/shop/cover"]["get"]
	require.Equal(t, []string{
		"commerce:shop:view",
		"commerce:catalog:view",
		"commerce:catalog:edit",
		"commerce:order:view",
		"commerce:me:orders",
		"commerce:settings:view",
	}, coverOp.Permissions)

	require.Contains(t, doc.Components.Schemas["ShopPolicy"].Properties, "shelf_display_mode")
	saveShelfSchema := doc.Components.Schemas["SaveShopShelfDisplayPolicyRequest"]
	require.Contains(t, saveShelfSchema.Required, "shelf_display_mode")
	require.NotContains(t, saveShelfSchema.Required, "lock_version")
	require.Contains(t, saveShelfSchema.Properties, "shelf_display_mode")
	require.Contains(t, saveShelfSchema.Properties, "lock_version")

	require.Contains(t, doc.Components.Schemas["OneStopSKUInput"].Properties, "cover_attach_id")
	require.Contains(t, doc.Components.Schemas["SaveSKURequest"].Properties, "cover_attach_id")
	require.Contains(t, doc.Components.Schemas["SKU"].Properties, "cover_attach_id")
	require.Contains(t, doc.Components.Schemas["SKU"].Properties, "cover_url")
	require.Contains(t, doc.Components.Schemas["SKU"].Properties, "effective_cover_url")
	require.Contains(t, doc.Components.Schemas["Order"].Properties, "cover_url")
	require.Contains(t, doc.Components.Schemas["OrderItem"].Properties, "cover_url")
}

// TestCancelMyVPNOrderRoute 验证取消本人 VPN 订单路由的权限、严格校验、幂等键注入与 VO 映射。
func TestCancelMyVPNOrderRoute(t *testing.T) {
	server, _, mock, identity := commerceHTTP(t)
	identity.action = cv1.PermissionMyOrders

	w := commerceDo(server, "POST", "/blade-commerce/me/orders/cancel-vpn", `{"order_id":"9007199254740993","request_id":"cancel-vpn-order-0001"}`, "buyer", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"cancel_status":"CANCELLED"`)
	require.Contains(t, w.Body.String(), `"refund_points":"100"`)
	req, ok := mock.last.(*cv1.CancelMyVPNOrderRequest)
	require.True(t, ok)
	require.Equal(t, "9007199254740993", req.GetOrderId())
	require.Equal(t, "cancel-vpn-order-0001", req.GetRequestId())

	// 仅授权 commerce:shop:redeem 亦可访问 (permission_mode: ANY)
	identity.action = cv1.PermissionShopRedeem
	w = commerceDo(server, "POST", "/blade-commerce/me/orders/cancel-vpn", `{"order_id":"9007199254740994"}`, "buyer", "")
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"success":true`)

	// 无权限拒绝
	identity.action = cv1.PermissionCatalogView
	w = commerceDo(server, "POST", "/blade-commerce/me/orders/cancel-vpn", `{"order_id":"9007199254740994"}`, "buyer", "")
	require.Equal(t, 403, w.Code)

	// 非法 order_id 拒绝
	identity.action = cv1.PermissionMyOrders
	w = commerceDo(server, "POST", "/blade-commerce/me/orders/cancel-vpn", `{"order_id":"0"}`, "buyer", "")
	require.Contains(t, w.Body.String(), `"code":400`)
}
