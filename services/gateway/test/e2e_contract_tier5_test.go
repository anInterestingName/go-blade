//go:build e2e_contract

// Package test 提供 Tier 5 对抗性白盒加固与补齐正反向端到端验证测试。
package test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	aiv1 "github.com/go-blade/api/proto/ai/v1"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	reportv1 "github.com/go-blade/api/proto/report/v1"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	pkgjwt "github.com/go-blade/pkg/jwt"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestE2EContractTier5 验证 Tier 5 白盒加固修复、全服务契约拦截器、动态公开白名单与缺失正向工作流。
func TestE2EContractTier5(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()

	// T5_01: 无静态 /blade-auth/oauth/{captcha,token,refresh-token} 白名单，验证 ContractRuntime.PublicPaths() 端到端自动同步。
	t.Run("T5_01_PublicPathsAutoSyncWithoutStaticWhitelist", func(t *testing.T) {
		s := e2eContractNewStack(t)

		require.Equal(t, []string{"/ping"}, s.svcCtx.Config.Auth.Whitelist)
		wl := s.svcCtx.AuthMiddleware.Whitelist()
		require.Contains(t, wl, "/blade-auth/oauth/captcha")
		require.Contains(t, wl, "/blade-auth/oauth/token")
		require.Contains(t, wl, "/blade-auth/oauth/refresh-token")

		wCap := s.doHTTP(t, http.MethodGet, "/blade-auth/oauth/captcha", "", "000000", "", "")
		require.Equal(t, http.StatusOK, wCap.Code)
		capEnv := s.decodeEnvelope(t, wCap)
		require.Equal(t, true, capEnv["success"])
		capKey := capEnv["data"].(map[string]any)["captcha_key"].(string)
		ans, err := s.mr.Get("blade:captcha:" + capKey)
		require.NoError(t, err)

		wTok := s.doHTTP(t, http.MethodPost, "/blade-auth/oauth/token", "", "000000", "application/json",
			e2eContractMustMarshalJSON(t, map[string]string{
				"tenantId":    "000000",
				"account":     "admin",
				"password":    "admin123",
				"captchaKey":  capKey,
				"captchaCode": ans,
			}))
		require.Equal(t, http.StatusOK, wTok.Code)
		tokEnv := s.decodeEnvelope(t, wTok)
		require.Equal(t, true, tokEnv["success"], wTok.Body.String())
		refreshTok := tokEnv["data"].(map[string]any)["refresh_token"].(string)
		require.NotEmpty(t, refreshTok)

		wRef := s.doHTTP(t, http.MethodPost, "/blade-auth/oauth/refresh-token", "", "000000", "application/json",
			e2eContractMustMarshalJSON(t, map[string]string{"refresh_token": refreshTok}))
		require.Equal(t, http.StatusOK, wRef.Code)
		refEnv := s.decodeEnvelope(t, wRef)
		require.Equal(t, true, refEnv["success"], wRef.Body.String())
		require.NotEmpty(t, refEnv["data"].(map[string]any)["access_token"])
	})

	// T5_02: OAuth2 Login (GET+POST), Consent, Logout 正向全链路与本地令牌黑名单吊销。
	t.Run("T5_02_AuthOAuthLoginConsentLogoutPositiveFlow", func(t *testing.T) {
		var mu sync.Mutex
		var acceptedSubject string
		var acceptedContext map[string]any
		var consentAccessClaims map[string]any
		var logoutChSeen string

		hydraSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/admin/oauth2/auth/requests/login":
				ch := r.URL.Query().Get("login_challenge")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"challenge":       ch,
					"skip":            false,
					"subject":         "",
					"client":          map[string]any{"client_id": "saber-web", "client_name": "Saber"},
					"requested_scope": []string{"openid", "profile"},
				})
			case r.Method == http.MethodPut && r.URL.Path == "/admin/oauth2/auth/requests/login/accept":
				ch := r.URL.Query().Get("login_challenge")
				var body struct {
					Subject string         `json:"subject"`
					Context map[string]any `json:"context"`
				}
				_ = json.NewDecoder(r.Body).Decode(&body)
				mu.Lock()
				acceptedSubject = body.Subject
				acceptedContext = body.Context
				mu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]any{
					"redirect_to": "https://issuer.example.test/oauth2/auth?login_verifier=" + ch,
				})
			case r.Method == http.MethodGet && r.URL.Path == "/admin/oauth2/auth/requests/consent":
				ch := r.URL.Query().Get("consent_challenge")
				mu.Lock()
				sub := acceptedSubject
				ctxMap := acceptedContext
				mu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]any{
					"challenge":                       ch,
					"skip":                            false,
					"subject":                         sub,
					"client":                          map[string]any{"client_id": "saber-web", "client_name": "Saber"},
					"requested_scope":                 []string{"openid", "profile"},
					"requested_access_token_audience": []string{"https://api.example.test"},
					"context":                         ctxMap,
				})
			case r.Method == http.MethodPut && r.URL.Path == "/admin/oauth2/auth/requests/consent/accept":
				ch := r.URL.Query().Get("consent_challenge")
				var body struct {
					Session struct {
						AccessToken map[string]any `json:"access_token"`
					} `json:"session"`
				}
				_ = json.NewDecoder(r.Body).Decode(&body)
				mu.Lock()
				consentAccessClaims = body.Session.AccessToken
				mu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]any{
					"redirect_to": "https://issuer.example.test/oauth2/auth?consent_verifier=" + ch,
				})
			case r.Method == http.MethodPut && r.URL.Path == "/admin/oauth2/auth/requests/logout/accept":
				ch := r.URL.Query().Get("logout_challenge")
				mu.Lock()
				logoutChSeen = ch
				mu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]any{
					"redirect_to": "https://issuer.example.test/oauth2/sessions/logout?logout_verifier=" + ch,
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer hydraSrv.Close()

		s := e2eContractNewStackWithHydra(t, hydraSrv.URL)

		// 1. GET /blade-auth/oauth/login
		wGetLogin := s.doHTTP(t, http.MethodGet, "/blade-auth/oauth/login?login_challenge=lc_t5", "", "000000", "", "")
		require.Equal(t, http.StatusOK, wGetLogin.Code)
		getLoginEnv := s.decodeEnvelope(t, wGetLogin)
		require.Equal(t, true, getLoginEnv["success"], wGetLogin.Body.String())
		getLoginData := getLoginEnv["data"].(map[string]any)
		require.Equal(t, "lc_t5", getLoginData["challenge"])
		require.Equal(t, "saber-web", getLoginData["client_id"])

		// 2. POST /blade-auth/oauth/login
		wCap := s.doHTTP(t, http.MethodGet, "/blade-auth/oauth/captcha", "", "000000", "", "")
		capKey := s.decodeEnvelope(t, wCap)["data"].(map[string]any)["captcha_key"].(string)
		ans, err := s.mr.Get("blade:captcha:" + capKey)
		require.NoError(t, err)

		wPostLogin := s.doHTTP(t, http.MethodPost, "/blade-auth/oauth/login", "", "000000", "application/json",
			e2eContractMustMarshalJSON(t, map[string]any{
				"login_challenge": "lc_t5",
				"tenant_id":       "000000",
				"account":         "admin",
				"password":        "admin123",
				"captcha_key":     capKey,
				"captcha_code":    ans,
			}))
		require.Equal(t, http.StatusOK, wPostLogin.Code)
		postLoginEnv := s.decodeEnvelope(t, wPostLogin)
		require.Equal(t, true, postLoginEnv["success"], wPostLogin.Body.String())
		require.Contains(t, postLoginEnv["data"].(map[string]any)["redirect_to"], "login_verifier=lc_t5")
		mu.Lock()
		require.Equal(t, "000000:1001", acceptedSubject)
		mu.Unlock()

		// 3. POST /blade-auth/oauth/consent
		wConsent := s.doHTTP(t, http.MethodPost, "/blade-auth/oauth/consent", "", "000000", "application/json",
			`{"consent_challenge":"cc_t5","grant_scope":["openid","profile"],"remember":false}`)
		require.Equal(t, http.StatusOK, wConsent.Code)
		consentEnv := s.decodeEnvelope(t, wConsent)
		require.Equal(t, true, consentEnv["success"], wConsent.Body.String())
		require.Contains(t, consentEnv["data"].(map[string]any)["redirect_to"], "consent_verifier=cc_t5")
		mu.Lock()
		require.Equal(t, "000000", consentAccessClaims["tenant_id"])
		require.Equal(t, "1001", consentAccessClaims["user_id"])
		mu.Unlock()

		// 4. POST /blade-auth/oauth/logout（同时吊销访问令牌并接受 Hydra 登出挑战）
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		wLogout := s.doHTTP(t, http.MethodPost, "/blade-auth/oauth/logout", adminTok, "000000", "application/json",
			`{"logout_challenge":"lo_t5"}`)
		require.Equal(t, http.StatusOK, wLogout.Code)
		logoutEnv := s.decodeEnvelope(t, wLogout)
		require.Equal(t, true, logoutEnv["success"], wLogout.Body.String())
		logoutData := logoutEnv["data"].(map[string]any)
		require.Equal(t, true, logoutData["revoked"])
		require.Contains(t, logoutData["redirect_to"], "logout_verifier=lo_t5")
		mu.Lock()
		require.Equal(t, "lo_t5", logoutChSeen)
		mu.Unlock()

		// 被吊销的访问令牌再访问受保护路由必须立即被拒。
		wAfterLogout := s.doHTTP(t, http.MethodGet, "/blade-system/user/info", adminTok, "000000", "", "")
		require.Equal(t, http.StatusUnauthorized, wAfterLogout.Code)
	})

	// T5_03: /blade-commerce/payment/recharge/refund 正向退款、订单状态更新与 EmitDefaultValues 序列化一致性。
	t.Run("T5_03_CommerceRechargeRefundAndEmitDefaultValues", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		buyerTok := s.mintToken(t, "000000", 1002, "11", "buyer", "buyer")

		wSave := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/settings", adminTok, "000000", "application/json", `{"enabled":true,"revision":"0"}`)
		require.Equal(t, true, s.decodeEnvelope(t, wSave)["success"])
		wMer := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/merchant/submit", adminTok, "000000", "application/json",
			`{"channel":"WECHAT","merchant_ref":"m_t5","name":"T5微信商户","enabled":true,"revision":"0","credential_fields":{"api_v3_key":"t5-secret"}}`)
		merID := s.decodeEnvelope(t, wMer)["data"].(map[string]any)["id"].(string)
		wBind := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/binding/submit", adminTok, "000000", "application/json",
			fmt.Sprintf(`{"method":"WECHAT","merchant_id":"%s","enabled":true,"revision":"0","sort":1}`, merID))
		require.Equal(t, true, s.decodeEnvelope(t, wBind)["success"])
		wPkg := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/package/submit", adminTok, "000000", "application/json",
			`{"name":"T5 50元档","amount_fen":"5000","points":"5000","sort":1,"enabled":true,"revision":"0"}`)
		pkgID := s.decodeEnvelope(t, wPkg)["data"].(map[string]any)["id"].(string)

		wCheckout := s.doHTTP(t, http.MethodPost, "/blade-commerce/me/recharge/checkout", buyerTok, "000000", "application/json",
			fmt.Sprintf(`{"package_id":"%s","package_revision":"1","method":"WECHAT","terminal":"DESKTOP","request_id":"t5_recharge_req_01"}`, pkgID),
			map[string]string{"Idempotency-Key": "t5_recharge_req_01"})
		require.Equal(t, http.StatusOK, wCheckout.Code)
		checkoutEnv := s.decodeEnvelope(t, wCheckout)
		require.Equal(t, true, checkoutEnv["success"], wCheckout.Body.String())
		orderMap := checkoutEnv["data"].(map[string]any)["order"].(map[string]any)
		orderID := orderMap["id"].(string)
		// 验证 BUG-T5-04 修复：CheckoutRecharge 使用 EmitDefaultValues 输出默认空字符串字段。
		_, hasRefundState := orderMap["refund_state"]
		require.True(t, hasRefundState, "CheckoutRecharge 响应应通过 EmitDefaultValues 包含默认字段 refund_state")

		wNotify := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/notify/WECHAT/"+merID, "", "000000", "application/json", `{"id":"evt-t5"}`)
		require.Equal(t, http.StatusNoContent, wNotify.Code)

		wRefund := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/recharge/refund", adminTok, "000000", "application/json",
			fmt.Sprintf(`{"recharge_id":"%s","request_id":"t5_refund_req_0001","reason":"T5 正向退款验收"}`, orderID),
			map[string]string{"Idempotency-Key": "t5_refund_req_0001"})
		require.Equal(t, http.StatusOK, wRefund.Code)
		refundEnv := s.decodeEnvelope(t, wRefund)
		require.Equal(t, true, refundEnv["success"], wRefund.Body.String())
		refundData := refundEnv["data"].(map[string]any)
		require.Equal(t, orderID, refundData["recharge_id"])
		require.Equal(t, "SUCCEEDED", refundData["state"])
		require.Equal(t, "5000", refundData["amount_fen"])
		require.Equal(t, "5000", refundData["held_points"])
		// 验证 BUG-T5-04 修复：RefundRecharge 输出 proto3 默认空字符串字段，与 GetRecharge (PROTO_JSON) 对齐。
		for _, defaultField := range []string{"failure_code", "channel_refund_no", "hold_entry_id", "release_entry_id", "refunded_at"} {
			v, exists := refundData[defaultField]
			require.True(t, exists, "RefundRecharge 应包含 EmitDefaultValues 默认字段 %s", defaultField)
			require.Equal(t, "", v)
		}

		wDetail := s.doHTTP(t, http.MethodGet, "/blade-commerce/payment/recharge/detail?id="+orderID, adminTok, "000000", "", "")
		require.Equal(t, http.StatusOK, wDetail.Code)
		detailEnv := s.decodeEnvelope(t, wDetail)
		require.Equal(t, true, detailEnv["success"], wDetail.Body.String())
		detailData := detailEnv["data"].(map[string]any)
		require.Equal(t, "SUCCEEDED", detailData["order"].(map[string]any)["refund_state"])
		require.Len(t, detailData["refunds"].([]any), 1)
	})

	// T5_04: /blade-commerce/payment/reconciliation/list 与 /resolve 正向流程。
	t.Run("T5_04_CommercePaymentReconciliationListAndResolve", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")

		wListOpen := s.doHTTP(t, http.MethodGet, "/blade-commerce/payment/reconciliation/list?current=1&size=20&state=OPEN", adminTok, "000000", "", "")
		require.Equal(t, http.StatusOK, wListOpen.Code)
		openEnv := s.decodeEnvelope(t, wListOpen)
		require.Equal(t, true, openEnv["success"], wListOpen.Body.String())
		openRecords := openEnv["data"].(map[string]any)["records"].([]any)
		require.Len(t, openRecords, 1)
		first := openRecords[0].(map[string]any)
		require.Equal(t, "9007199254745901", first["id"])
		require.Equal(t, "OPEN", first["state"])

		wResolve := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/reconciliation/resolve", adminTok, "000000", "application/json",
			`{"id":"9007199254745901","resolution":"已完成渠道核对并补单入账"}`)
		require.Equal(t, http.StatusOK, wResolve.Code)
		resolveEnv := s.decodeEnvelope(t, wResolve)
		require.Equal(t, true, resolveEnv["success"], wResolve.Body.String())
		resData := resolveEnv["data"].(map[string]any)
		require.Equal(t, "RESOLVED", resData["state"])
		require.Equal(t, "已完成渠道核对并补单入账", resData["resolution"])

		wAfterOpen := s.doHTTP(t, http.MethodGet, "/blade-commerce/payment/reconciliation/list?current=1&size=20&state=OPEN", adminTok, "000000", "", "")
		require.Equal(t, "0", s.decodeEnvelope(t, wAfterOpen)["data"].(map[string]any)["total"])

		wResolved := s.doHTTP(t, http.MethodGet, "/blade-commerce/payment/reconciliation/list?current=1&size=20&state=RESOLVED", adminTok, "000000", "", "")
		resRecords := s.decodeEnvelope(t, wResolved)["data"].(map[string]any)["records"].([]any)
		require.Len(t, resRecords, 1)
		require.Equal(t, "RESOLVED", resRecords[0].(map[string]any)["state"])
	})

	// T5_05: 保持 GET /blade-desk/notice/stream 真实 HTTP SSE 长连接，发布公告并直接从 HTTP 响应流读取 notice.published 事件。
	t.Run("T5_05_DeskLiveOpenHTTPSSEStreamReceivesNoticePublished", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")

		ts := httptest.NewServer(s.server)
		defer ts.Close()

		streamCtx, streamCancel := context.WithTimeout(ctx, 10*time.Second)
		defer streamCancel()

		req, err := http.NewRequestWithContext(streamCtx, http.MethodGet, ts.URL+"/blade-desk/notice/stream", nil)
		require.NoError(t, err)
		req.Header.Set("Blade-Auth", "bearer "+adminTok)
		req.Header.Set("Blade-Tenant-Id", "000000")

		resp, err := (&http.Client{}).Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Contains(t, resp.Header.Get("Content-Type"), "text/event-stream")

		linesCh := make(chan string, 64)
		scanErrCh := make(chan error, 1)
		go func() {
			scanner := bufio.NewScanner(resp.Body)
			for scanner.Scan() {
				linesCh <- scanner.Text()
			}
			scanErrCh <- scanner.Err()
			close(linesCh)
		}()

		waitForLine := func(substr string) string {
			deadline := time.After(3 * time.Second)
			var collected strings.Builder
			for {
				select {
				case line, ok := <-linesCh:
					if !ok {
						t.Fatalf("SSE HTTP 流提前关闭，未收到 %q; 已读取:\n%s", substr, collected.String())
					}
					collected.WriteString(line)
					collected.WriteByte('\n')
					if strings.Contains(line, substr) {
						return collected.String()
					}
				case <-deadline:
					t.Fatalf("等待 SSE 行 %q 超时; 已读取:\n%s", substr, collected.String())
				}
			}
		}

		// 1. 先等待建连事件帧
		waitForLine("event: connected")

		// 2. 在 HTTP 流保持打开的状态下发布公告
		wNotice := s.doHTTP(t, http.MethodPost, "/blade-desk/notice/submit", adminTok, "000000", "application/json",
			`{"title":"T5实时HTTP流公告","category":1,"release_time":"2026-12-04 10:00:00","content":"live stream payload","status":1}`)
		require.Equal(t, http.StatusOK, wNotice.Code)
		require.Equal(t, true, s.decodeEnvelope(t, wNotice)["success"], wNotice.Body.String())

		// 3. 直接从已打开的 HTTP SSE 响应流读取 notice.published 与公告标题
		waitForLine("event: notice.published")
		dataFrame := waitForLine("T5实时HTTP流公告")
		assert.Contains(t, dataFrame, "T5实时HTTP流公告")

		streamCancel()
	})

	// T5_06: 验证全服务挂载的 NewContractAuthInterceptor 在无有效委托上下文与未声明方法时全部 Fail-Closed。
	t.Run("T5_06_MultiServiceContractAuthInterceptorsEnforced", func(t *testing.T) {
		s := e2eContractNewStack(t)
		conn, err := grpc.NewClient(s.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()

		missingUserMD := metadata.NewOutgoingContext(ctx, metadata.Pairs(pkgrpc.MetadataTenantID, "000000"))
		unprivilegedBuyerMD := metadata.NewOutgoingContext(ctx, metadata.Pairs(pkgrpc.MetadataTenantID, "000000", pkgrpc.MetadataUserID, "1002"))

		// 1. USER 方法缺少 user_id -> Unauthenticated（覆盖 Auth / System / Desk / Report / Resource / AI / VPN）
		_, err = authv1.NewAuthServiceClient(conn).ListClients(missingUserMD, &authv1.ListClientsRequest{})
		require.Equal(t, codes.Unauthenticated, status.Code(err))
		_, err = systemv1.NewSystemServiceClient(conn).ListUsers(missingUserMD, &systemv1.ListUsersRequest{})
		require.Equal(t, codes.Unauthenticated, status.Code(err))
		_, err = deskv1.NewDeskServiceClient(conn).ListNotices(missingUserMD, &deskv1.ListNoticesRequest{})
		require.Equal(t, codes.Unauthenticated, status.Code(err))
		_, err = reportv1.NewReportServiceClient(conn).ListReports(missingUserMD, &reportv1.ListReportsRequest{})
		require.Equal(t, codes.Unauthenticated, status.Code(err))
		_, err = resourcev1.NewResourceServiceClient(conn).ListOssConfigs(missingUserMD, &resourcev1.ListOssConfigsRequest{})
		require.Equal(t, codes.Unauthenticated, status.Code(err))
		_, err = aiv1.NewAIServiceClient(conn).ListPrompts(missingUserMD, &aiv1.ListPromptsRequest{})
		require.Equal(t, codes.Unauthenticated, status.Code(err))
		_, err = vpnv1.NewVPNServiceClient(conn).ListMySubscriptions(missingUserMD, &vpnv1.ListMySubscriptionsRequest{})
		require.Equal(t, codes.Unauthenticated, status.Code(err))

		// 2. VPN REALTIME_RESOLVE 拦截未授权用户调用 GrantSubscription -> PermissionDenied
		_, err = vpnv1.NewVPNServiceClient(conn).GrantSubscription(unprivilegedBuyerMD, &vpnv1.GrantSubscriptionRequest{OwnerUserId: 1002, VersionId: 1})
		require.Equal(t, codes.PermissionDenied, status.Code(err))

		// 3. FulfillmentService 机器方法缺少机器令牌 -> Unauthenticated；未授权调用方机器令牌 -> PermissionDenied
		fulConn, err := grpc.NewClient(s.fulfillmentAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer func() { _ = fulConn.Close() }()
		_, err = fulfillmentv1.NewFulfillmentServiceClient(fulConn).SubmitFulfillment(missingUserMD, &fulfillmentv1.SubmitFulfillmentRequest{FulfillmentId: "f1"})
		require.Equal(t, codes.Unauthenticated, status.Code(err))
		unauthorizedCallerTok := s.machineIssuer.SignToken(t, "gateway", "service-vpn", pkgjwt.RPCMachineScope, "blade.rpc.vpn.fulfillment", pkgjwt.RPCTenantScope("000000"))
		unauthorizedCallerMD := rpctest.WithMachineBearerToken(missingUserMD, unauthorizedCallerTok)
		_, err = fulfillmentv1.NewFulfillmentServiceClient(fulConn).SubmitFulfillment(unauthorizedCallerMD, &fulfillmentv1.SubmitFulfillmentRequest{FulfillmentId: "f1"})
		require.Equal(t, codes.PermissionDenied, status.Code(err))

		// 4. 任意服务未声明方法在 gRPC 服务端 Fail-Closed 拒绝（Unimplemented 或 PermissionDenied）
		for _, undeclared := range []string{
			"/auth.v1.AuthService/UndeclaredT5",
			"/system.v1.SystemService/UndeclaredT5",
			"/desk.v1.DeskService/UndeclaredT5",
			"/resource.v1.ResourceService/UndeclaredT5",
			"/ai.v1.AIService/UndeclaredT5",
			"/vpn.v1.VPNService/UndeclaredT5",
		} {
			var out any
			invErr := conn.Invoke(unprivilegedBuyerMD, undeclared, &authv1.ListClientsRequest{}, &out)
			require.Contains(t, []codes.Code{codes.PermissionDenied, codes.Unimplemented}, status.Code(invErr), undeclared)
		}
	})
}
