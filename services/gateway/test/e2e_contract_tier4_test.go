//go:build e2e_contract

// Package test 提供契约驱动网关与统一 RPC 策略底座的 Tier 4 真实业务工作流端到端测试。
package test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestE2EContractTier4_RealWorldWorkflows 验证跨多微服务的真实工作流、Saber 前端回归及全仓 CI 门禁（>=6 用例）。
func TestE2EContractTier4_RealWorldWorkflows(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	repoRoot := e2eContractRepoRoot(t)

	loginUser := func(t *testing.T, s *e2eContractStack, tenantID, account, password string) string {
		t.Helper()
		wCap := s.doHTTP(t, http.MethodGet, "/blade-auth/oauth/captcha", "", tenantID, "", "")
		require.Equal(t, http.StatusOK, wCap.Code)
		capEnv := s.decodeEnvelope(t, wCap)
		capKey := capEnv["data"].(map[string]any)["captcha_key"].(string)
		ans, err := s.mr.Get("blade:captcha:" + capKey)
		require.NoError(t, err)
		wLog := s.doHTTP(t, http.MethodPost, "/blade-auth/oauth/token", "", tenantID, "application/json",
			e2eContractMustMarshalJSON(t, map[string]string{
				"tenant_id": tenantID, "account": account, "password": password,
				"captcha_key": capKey, "captcha_code": ans,
			}))
		logEnv := s.decodeEnvelope(t, wLog)
		require.Equal(t, true, logEnv["success"], "登录失败: %s", wLog.Body.String())
		return logEnv["data"].(map[string]any)["access_token"].(string)
	}

	// W01: Admin Commerce & Payment Settings Lifecycle -> Audit Log Masking
	t.Run("W01_AdminCommerceAndPaymentLifecycle", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := loginUser(t, s, "000000", "admin", "admin123")

		wInit := s.doHTTP(t, http.MethodGet, "/blade-commerce/payment/settings", adminTok, "000000", "", "")
		require.Equal(t, http.StatusOK, wInit.Code)
		require.Equal(t, "no-store", wInit.Header().Get("Cache-Control"))

		const secretKey = "w01-alipay-private-key-secret"
		wMerc := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/merchant/submit", adminTok, "000000", "application/json",
			`{"channel":"ALIPAY","merchant_ref":"w01-m","app_ref":"w01-app","name":"W01支付宝","enabled":true,"revision":"0","credential_fields":{"private_key":"`+secretKey+`"}}`)
		mercEnv := s.decodeEnvelope(t, wMerc)
		require.Equal(t, true, mercEnv["success"], wMerc.Body.String())
		require.NotContains(t, wMerc.Body.String(), secretKey)
		merchantID := mercEnv["data"].(map[string]any)["id"].(string)

		wDiag := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/merchant/test", adminTok, "000000", "application/json",
			fmt.Sprintf(`{"id":"%s"}`, merchantID))
		diagEnv := s.decodeEnvelope(t, wDiag)
		require.Equal(t, true, diagEnv["success"])
		require.Equal(t, true, diagEnv["data"].(map[string]any)["healthy"])

		wBind := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/binding/submit", adminTok, "000000", "application/json",
			fmt.Sprintf(`{"method":"ALIPAY","merchant_id":"%s","enabled":true,"revision":"0","sort":1}`, merchantID))
		require.Equal(t, true, s.decodeEnvelope(t, wBind)["success"])

		wPkg := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/package/submit", adminTok, "000000", "application/json",
			`{"name":"W01十元档","amount_fen":"1000","points":"1000","sort":1,"enabled":true,"revision":"0","badge":"推荐"}`)
		require.Equal(t, true, s.decodeEnvelope(t, wPkg)["success"])

		wPol := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/custom-policy/submit", adminTok, "000000", "application/json",
			`{"enabled":true,"points_per_yuan":"100","min_amount_fen":"500","max_amount_fen":"500000","integer_yuan_only":true,"apply_tier_bonus":true,"quick_amounts_fen":["2000","5000"],"revision":"0"}`)
		require.Equal(t, true, s.decodeEnvelope(t, wPol)["success"])

		wToggle := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/settings", adminTok, "000000", "application/json",
			`{"enabled":true,"revision":"0"}`)
		require.Equal(t, true, s.decodeEnvelope(t, wToggle)["success"])

		e2eContractWaitCondition(t, 3*time.Second, func() bool {
			wAudit := s.doHTTP(t, http.MethodGet, "/blade-system/log/api/list?path=/blade-commerce/payment/merchant/submit&current=1&size=10", adminTok, "000000", "", "")
			if wAudit.Code != http.StatusOK {
				return false
			}
			body := wAudit.Body.String()
			return strings.Contains(body, "/blade-commerce/payment/merchant/submit") && !strings.Contains(body, secretKey)
		}, "支付商户配置操作应异步写入审计日志且绝不泄露 write_only 凭据")
	})

	// W02: Buyer Recharge -> Machine Callback -> Redeem -> Fulfillment -> VPN Subscription
	t.Run("W02_BuyerRechargeCallbackRedeemFulfillmentVPN", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := loginUser(t, s, "000000", "admin", "admin123")
		buyerTok := loginUser(t, s, "000000", "buyer", "admin123")

		// 管理员准备支付商户/档位/开启充值与上架 VPN 权益商品。
		wMerc := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/merchant/submit", adminTok, "000000", "application/json",
			`{"channel":"ALIPAY","merchant_ref":"w02-m","app_ref":"w02-app","name":"W02支付宝","enabled":true,"revision":"0","credential_fields":{"private_key":"w02-secret"}}`)
		merchantID := s.decodeEnvelope(t, wMerc)["data"].(map[string]any)["id"].(string)
		s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/binding/submit", adminTok, "000000", "application/json",
			fmt.Sprintf(`{"method":"ALIPAY","merchant_id":"%s","enabled":true,"revision":"0","sort":1}`, merchantID))
		wPkg := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/package/submit", adminTok, "000000", "application/json",
			`{"name":"月卡积分档","amount_fen":"1000","points":"100","sort":1,"enabled":true,"revision":"0"}`)
		pkgID := s.decodeEnvelope(t, wPkg)["data"].(map[string]any)["id"].(string)
		s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/settings", adminTok, "000000", "application/json", `{"enabled":true,"revision":"0"}`)

		wCat := s.doHTTP(t, http.MethodPost, "/blade-commerce/category/submit", adminTok, "000000", "application/json", `{"name":"VPN权益","status":1}`)
		catID := s.decodeEnvelope(t, wCat)["data"].(map[string]any)["id"].(string)
		wProd := s.doHTTP(t, http.MethodPost, "/blade-commerce/product/submit", adminTok, "000000", "application/json",
			fmt.Sprintf(`{"category_id":"%s","code":"VPN_MONTH","name":"VPN月卡","delivery_type":"SERVICE"}`, catID))
		prodData := s.decodeEnvelope(t, wProd)["data"].(map[string]any)
		prodID, prodVer := prodData["id"].(string), prodData["lock_version"].(string)
		wSKU := s.doHTTP(t, http.MethodPost, "/blade-commerce/product/sku/submit", adminTok, "000000", "application/json",
			fmt.Sprintf(`{"product_id":"%s","code":"VPN_MONTH_SKU","name":"30天","points_price":"50","status":1,"provider_code":"vpn","entitlement_version_id":"vpn-month-v1"}`, prodID))
		skuID := s.decodeEnvelope(t, wSKU)["data"].(map[string]any)["id"].(string)
		s.doHTTP(t, http.MethodPost, "/blade-commerce/product/status", adminTok, "000000", "application/json",
			fmt.Sprintf(`{"id":"%s","status":2,"lock_version":"%s"}`, prodID, prodVer))

		// 买家查询充值选项 -> 下单（BeforeInvoke 注入 client_ip）-> 公开回调通知。
		wOpt := s.doHTTP(t, http.MethodGet, "/blade-commerce/me/recharge/options?terminal=DESKTOP", buyerTok, "000000", "", "")
		require.Equal(t, true, s.decodeEnvelope(t, wOpt)["success"])

		wChk := s.doHTTP(t, http.MethodPost, "/blade-commerce/me/recharge/checkout", buyerTok, "000000", "application/json",
			fmt.Sprintf(`{"pricing_mode":"PACKAGE","package_id":"%s","package_revision":"1","method":"ALIPAY","terminal":"DESKTOP","request_id":"w02-checkout-req-0001"}`, pkgID),
			map[string]string{"Idempotency-Key": "w02-checkout-req-0001"})
		require.Equal(t, true, s.decodeEnvelope(t, wChk)["success"], wChk.Body.String())

		wNotify := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/notify/ALIPAY/"+merchantID, "", "", "application/x-www-form-urlencoded", "trade_status=TRADE_SUCCESS")
		require.Equal(t, http.StatusOK, wNotify.Code)
		require.Equal(t, "success", wNotify.Body.String())

		// 充值到账积分并兑换商品 -> 查询 VPN 订阅与订阅链接（CAMEL_CASE）。
		wAdj := s.doHTTP(t, http.MethodPost, "/blade-commerce/asset/adjust", adminTok, "000000", "application/json",
			`{"owner_id":"1002","asset_type":"POINTS","delta":"100","reason":"w02 recharge settled","request_id":"w02-credit-000001"}`)
		require.Equal(t, true, s.decodeEnvelope(t, wAdj)["success"], wAdj.Body.String())

		wDetail := s.doHTTP(t, http.MethodGet, "/blade-commerce/shop/product?id="+prodID, buyerTok, "000000", "", "")
		saleRev := s.decodeEnvelope(t, wDetail)["data"].(map[string]any)["skus"].([]any)[0].(map[string]any)["sale_revision"].(string)

		wRedeem := s.doHTTP(t, http.MethodPost, "/blade-commerce/shop/redeem", buyerTok, "000000", "application/json",
			fmt.Sprintf(`{"sku_id":"%s","quantity":1,"sale_revision":"%s","settlement_method":"POINTS","request_id":"w02-redeem-000001"}`, skuID, saleRev),
			map[string]string{"Idempotency-Key": "w02-redeem-000001"})
		require.Equal(t, true, s.decodeEnvelope(t, wRedeem)["success"], wRedeem.Body.String())

		dispatched, dispErr := s.commerceDispatch(ctx)
		require.NoError(t, dispErr)
		require.True(t, dispatched, "商城应经机器认证成功派发履约任务至 FulfillmentService")
		require.EqualValues(t, 1, s.fulfillmentSrv.submitted.Load())

		wSub := s.doHTTP(t, http.MethodGet, "/blade-vpn/subscriptions/mine?current=1&size=10", buyerTok, "000000", "", "")
		require.Contains(t, wSub.Body.String(), `"durationDays":30`)
		wLink := s.doHTTP(t, http.MethodGet, "/blade-vpn/subscriptions/mine/link?id=9007199254746001", buyerTok, "000000", "", "")
		require.Contains(t, wLink.Body.String(), `"url":"https://sub.example.test/link/9007199254746001"`)
	})

	// W03: Admin System (Export/Import) + Resource + Desk (SSE) + Report + AI + Settings
	t.Run("W03_AdminSystemResourceDeskSSE_Report_AI_Settings", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := loginUser(t, s, "000000", "admin", "admin123")

		// 1. System 导入导出
		wImp := s.doHTTP(t, http.MethodPost, "/blade-system/user/import", adminTok, "000000", "text/csv",
			"登录账号,用户姓名,电子邮箱\nw03_user,W03成员,w03@example.test\n")
		require.Equal(t, true, s.decodeEnvelope(t, wImp)["success"])
		wExp := s.doHTTP(t, http.MethodGet, "/blade-system/user/export", adminTok, "000000", "", "")
		require.Equal(t, http.StatusOK, wExp.Code)
		require.Contains(t, wExp.Body.String(), "w03_user")

		// 2. Resource 上传与读取
		var upBuf bytes.Buffer
		mw := multipart.NewWriter(&upBuf)
		fw, err := mw.CreateFormFile("file", "w03.txt")
		require.NoError(t, err)
		_, err = fw.Write([]byte("w03-file-body"))
		require.NoError(t, err)
		require.NoError(t, mw.Close())
		wUp := s.doHTTP(t, http.MethodPost, "/blade-resource/oss/endpoint/put-file", adminTok, "000000", mw.FormDataContentType(), upBuf.String())
		objName := s.decodeEnvelope(t, wUp)["data"].(map[string]any)["name"].(string)
		wDL := s.doHTTP(t, http.MethodGet, "/blade-resource/attach/content?key="+url.QueryEscape(objName), adminTok, "000000", "", "")
		require.Equal(t, http.StatusOK, wDL.Code)
		require.Equal(t, "w03-file-body", wDL.Body.String())

		// 3. Desk SSE 实时推送
		sseClient, unreg := s.svcCtx.SSEHub.Register("000000", 1001)
		defer unreg()
		wNotice := s.doHTTP(t, http.MethodPost, "/blade-desk/notice/submit", adminTok, "000000", "application/json",
			`{"title":"W03实时公告","category":1,"release_time":"2026-12-03 15:00:00","content":"hello sse","status":1}`)
		require.Equal(t, true, s.decodeEnvelope(t, wNotice)["success"])
		select {
		case ev := <-sseClient.Events:
			assert.Equal(t, "notice.published", ev.Event)
			assert.Contains(t, string(ev.Format()), "W03实时公告")
		case <-time.After(2 * time.Second):
			t.Fatal("未收到 Desk 公告 SSE 实时推送")
		}

		// 4. Report 列表与预览
		wRep := s.doHTTP(t, http.MethodPost, "/blade-report/report/preview", adminTok, "000000", "application/json",
			`{"id":"9007199254747001","month":"2026-12"}`)
		require.Contains(t, wRep.Body.String(), "Report Preview")

		// 5. AI 提示词创建与发布
		wAIC := s.doHTTP(t, http.MethodPost, "/blade-ai/prompt/create", adminTok, "000000", "application/json",
			`{"promptCode":"w03_prompt","promptName":"W03模板","promptType":"TEXT","publishMode":1,"fixedInstruction":"Be clear","userTemplate":"Hello {{user}}","variables":[{"name":"user","displayName":"用户","type":"TEXT","required":true,"maxLength":100}]}`)
		aiEnv := s.decodeEnvelope(t, wAIC)
		require.Equal(t, true, aiEnv["success"], wAIC.Body.String())
		promptID := aiEnv["data"].(map[string]any)["id"].(string)
		lockVer := aiEnv["data"].(map[string]any)["lockVersion"].(string)
		wAIP := s.doHTTP(t, http.MethodPost, "/blade-ai/prompt/publish", adminTok, "000000", "application/json",
			fmt.Sprintf(`{"id":"%s","lockVersion":"%s","changeNote":"w03 publish"}`, promptID, lockVer))
		require.Equal(t, true, s.decodeEnvelope(t, wAIP)["success"], wAIP.Body.String())

		// 6. Settings 受管配置修改
		wSet := s.doHTTP(t, http.MethodPost, "/blade-vpn/settings/item", adminTok, "000000", "application/json",
			`{"key":"vpn.subscription.self_link_enabled","enabled":false,"expectedVersion":0}`)
		require.Equal(t, true, s.decodeEnvelope(t, wSet)["success"])
	})

	// W04: Browser Session (CSRF + Origin) + Dual-Case OIDC + Cross-Tenant Rejection
	t.Run("W04_BrowserSessionCSRF_DualCaseOIDC_And_TenantIsolation", func(t *testing.T) {
		s := e2eContractNewStack(t)

		wCfg := s.doHTTP(t, http.MethodGet, "/blade-auth/session/config", "", "000000", "", "")
		require.Equal(t, true, s.decodeEnvelope(t, wCfg)["data"].(map[string]any)["enabled"])

		wCSRF := s.doHTTP(t, http.MethodGet, "/blade-auth/session/csrf", "", "000000", "", "", map[string]string{"Origin": s.allowedOrigin})
		require.Equal(t, http.StatusOK, wCSRF.Code)
		csrfToken := s.decodeEnvelope(t, wCSRF)["data"].(map[string]any)["csrfToken"].(string)
		cookies := wCSRF.Result().Cookies()
		require.NotEmpty(t, cookies)
		cookieHdr := cookies[0].Name + "=" + cookies[0].Value

		wCap := s.doHTTP(t, http.MethodGet, "/blade-auth/oauth/captcha", "", "000000", "", "")
		capKey := s.decodeEnvelope(t, wCap)["data"].(map[string]any)["captcha_key"].(string)
		ans, err := s.mr.Get("blade:captcha:" + capKey)
		require.NoError(t, err)

		wSess := s.doHTTP(t, http.MethodPost, "/blade-auth/session/login", "", "000000", "application/json",
			e2eContractMustMarshalJSON(t, map[string]any{
				"tenantId": "000000", "account": "admin", "password": "admin123",
				"captchaKey": capKey, "captchaCode": ans, "rememberLogin": true,
			}),
			map[string]string{"Origin": s.allowedOrigin, "X-CSRF-Token": csrfToken, "Cookie": cookieHdr})
		sessEnv := s.decodeEnvelope(t, wSess)
		require.Equal(t, true, sessEnv["success"], wSess.Body.String())
		var sessionCookie string
		for _, c := range wSess.Result().Cookies() {
			if strings.Contains(c.Name, "blade-session") && !strings.HasSuffix(c.Name, "-csrf") {
				sessionCookie = c.Name + "=" + c.Value
			}
		}
		require.NotEmpty(t, sessionCookie)

		// 登录后会绑定新会话凭证到 CSRF 校验，需携带新会话 Cookie 刷新 CSRF 令牌。
		wCSRF2 := s.doHTTP(t, http.MethodGet, "/blade-auth/session/csrf", "", "000000", "", "", map[string]string{"Origin": s.allowedOrigin, "Cookie": sessionCookie})
		require.Equal(t, http.StatusOK, wCSRF2.Code)
		csrfToken2 := s.decodeEnvelope(t, wCSRF2)["data"].(map[string]any)["csrfToken"].(string)
		var csrfCookie2 string
		for _, c := range wCSRF2.Result().Cookies() {
			if strings.HasSuffix(c.Name, "-csrf") {
				csrfCookie2 = c.Name + "=" + c.Value
			}
		}
		require.NotEmpty(t, csrfCookie2)

		wRef := s.doHTTP(t, http.MethodPost, "/blade-auth/session/refresh", "", "000000", "application/json", `{}`,
			map[string]string{"Origin": s.allowedOrigin, "X-CSRF-Token": csrfToken2, "Cookie": csrfCookie2 + "; " + sessionCookie})
		require.Equal(t, true, s.decodeEnvelope(t, wRef)["success"], wRef.Body.String())

		wOut := s.doHTTP(t, http.MethodPost, "/blade-auth/session/logout", "", "000000", "application/json", `{}`,
			map[string]string{"Origin": s.allowedOrigin, "X-CSRF-Token": csrfToken2, "Cookie": csrfCookie2 + "; " + sessionCookie})
		require.Equal(t, true, s.decodeEnvelope(t, wOut)["success"])

		// 跨租户头伪造拦截
		tenantATok := s.mintToken(t, "100001", 2001, "20", "administrator", "tenant_a")
		wCross := s.doHTTP(t, http.MethodGet, "/blade-system/user/info", tenantATok, "000000", "", "")
		var errResp map[string]any
		require.NoError(t, json.Unmarshal(wCross.Body.Bytes(), &errResp))
		assert.Equal(t, false, errResp["success"])
		assert.Equal(t, float64(xerr.Forbidden), errResp["code"])
	})

	// W05: Saber Frontend Regression Suite & Production Build
	t.Run("W05_SaberFrontendRegressionAndProductionBuild", func(t *testing.T) {
		saberRoot := e2eContractSaberRoot(t)
		cmds := [][]string{
			{"node", "--test", "scripts/commerce-admin.test.mjs", "scripts/commerce-recharge.test.mjs", "scripts/vpn-subscription-presentation.test.mjs"},
			{"pnpm", "run", "test:session"},
			{"pnpm", "run", "test:oidc"},
			{"pnpm", "run", "test:i18n"},
			{"pnpm", "run", "type-check"},
			{"pnpm", "run", "build"},
		}
		for _, args := range cmds {
			out, err := e2eContractRunCmd(ctx, t, saberRoot, nil, args[0], args[1:]...)
			require.NoError(t, err, "Saber 命令 %v 失败:\n%s", args, out)
		}
	})

	// W06: Full CI Closure (check-proto, 3x -check gates, and full check.ps1)
	t.Run("W06_FullCIClosure_CheckPS1_And_ContractGates", func(t *testing.T) {
		outProto, err := e2eContractRunCmd(ctx, t, repoRoot, nil, e2eContractPowerShellExe(), "-NoProfile", "-File", "scripts/check-proto.ps1")
		require.NoError(t, err, "check-proto.ps1 失败: %s", outProto)

		for _, script := range []string{"./scripts/sync-rpc-policies.go", "./scripts/gen-gateway.go", "./scripts/gen-openapi.go"} {
			out, runErr := e2eContractRunCmd(ctx, t, repoRoot, nil, "go", "run", script, "-check")
			require.NoError(t, runErr, "%s -check 失败: %s", script, out)
		}

		if os.Getenv("BLADE_E2E_SKIP_CHECK_PS1") != "1" {
			outAll, err := e2eContractRunCmd(ctx, t, repoRoot, []string{"BLADE_E2E_SKIP_CHECK_PS1=1"}, e2eContractPowerShellExe(), "-NoProfile", "-File", "scripts/check.ps1")
			require.NoError(t, err, "全仓 scripts/check.ps1 门禁失败:\n%s", outAll)
			assert.Contains(t, outAll, "All checks passed successfully!")
		}
	})
}
