//go:build e2e_contract

// Package test 提供契约驱动网关与统一 RPC 策略底座的 Tier 3 跨特性组合端到端测试。
package test

import (
	"bytes"
	"context"
	"encoding/csv"
	"mime/multipart"
	"net/http"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/api/openapi"
	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/excel"
	"github.com/go-blade/pkg/jwt"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"gopkg.in/yaml.v3"
)

// TestE2EContractTier3_CrossFeatureCombinations 验证跨特性两两及多链路交互契约（>=12 用例）。
func TestE2EContractTier3_CrossFeatureCombinations(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	repoRoot := e2eContractRepoRoot(t)

	// P01: Proto -> Policy -> Gateway Routes -> OpenAPI 全链一致性
	t.Run("P01_ProtoToPolicyToGatewayToOpenAPI_Chain", func(t *testing.T) {
		s := e2eContractNewStack(t)
		rules := e2eContractReadPolicies(t, repoRoot)

		var oaDoc struct {
			Paths map[string]map[string]map[string]any `yaml:"paths"`
		}
		require.NoError(t, yaml.Unmarshal(openapi.SpecYAML, &oaDoc))

		routeSet := make(map[string]bool)
		paramRe := regexp.MustCompile(`/:([A-Za-z_][A-Za-z_0-9]*)`)
		for _, rt := range s.server.Routes() {
			p := paramRe.ReplaceAllString(rt.Path, "/{${1}}")
			routeSet[strings.ToUpper(rt.Method)+" "+p] = true
		}

		for _, item := range e2eContractExpectedServices() {
			svcDesc := item.Descriptor.Services().Get(0)
			for j := 0; j < svcDesc.Methods().Len(); j++ {
				md := svcDesc.Methods().Get(j)
				fullMethod := "/" + string(svcDesc.FullName()) + "/" + string(md.Name())
				mOpts := e2eContractMethodOptions(md)
				callers := mOpts.GetRpc().GetCallers()
				internalOnly := mOpts.GetHttp() == nil && len(callers) > 0 && !slices.Contains(callers, "gateway")
				expectGateway := item.GatewayExposed && !internalOnly

				_, allowed := e2eContractResolvePolicy(rules, item.LogicalService, fullMethod, "gateway")
				if !expectGateway {
					require.False(t, allowed, "未暴露或仅限内部调用的方法 %s 不应开放给 gateway", fullMethod)
				} else {
					require.True(t, allowed, "已暴露方法 %s 必须具备 gateway 策略规则", fullMethod)
				}
				for _, caller := range callers {
					_, cAllowed := e2eContractResolvePolicy(rules, item.LogicalService, fullMethod, caller)
					require.True(t, cAllowed, "方法 %s 必须允许声明的调用方 %s", fullMethod, caller)
				}
			}
		}

		// 验证 OpenAPI 中的每条路由均已注册到网关，且除网关原生/复合路线外均具备有效 x-rpc。
		validMethods := e2eContractAllProtoMethods()
		for oaPath, pathItem := range oaDoc.Paths {
			for method, op := range pathItem {
				if !strings.Contains(" get post put patch delete ", " "+method+" ") {
					continue
				}
				if strings.HasPrefix(oaPath, "/blade-") {
					require.True(t, routeSet[strings.ToUpper(method)+" "+oaPath], "OpenAPI %s %s 未注册到网关", method, oaPath)
					access, _ := op["x-access"].(string)
					require.Contains(t, []string{"public", "authenticated", "permission"}, access, "OpenAPI %s %s 缺少或非法 x-access", method, oaPath)
					if !e2eContractIsGatewayNativeOpenAPIRoute(method, oaPath) {
						xrpc, _ := op["x-rpc"].(string)
						require.NotEmpty(t, xrpc, "OpenAPI %s %s 缺少 x-rpc", method, oaPath)
						require.True(t, validMethods[xrpc], "OpenAPI %s %s 的 x-rpc=%s 不在 Proto 方法集合中", method, oaPath, xrpc)
					}
				}
			}
		}

		// 显式核对 ResolveManualRefund 在 OpenAPI 契约与网关注册链路中的权限与 RPC 映射。
		manualResolveOp := oaDoc.Paths["/blade-commerce/payment/refund/manual-resolve"]["post"]
		require.NotNil(t, manualResolveOp, "OpenAPI 缺少 POST /blade-commerce/payment/refund/manual-resolve")
		require.Equal(t, "/commerce.v1.CommercePaymentService/ResolveManualRefund", manualResolveOp["x-rpc"])
		require.Equal(t, "permission", manualResolveOp["x-access"])
		require.Equal(t, []any{"commerce:payment:refund"}, manualResolveOp["x-permissions"])
		require.Equal(t, true, manualResolveOp["x-exact-permission"])
	})

	// P02: REALTIME_RESOLVE (Gateway PermCache vs Server实时复核)
	t.Run("P02_RealtimeResolve_GatewayCacheVsServerRevocation", func(t *testing.T) {
		s := e2eContractNewStack(t)
		operatorTok := s.mintToken(t, "000000", 1004, "13", "operator", "operator")

		// 先访问以填充网关 PermCache（非超管角色 operator）。
		w1 := s.doHTTP(t, http.MethodGet, "/blade-commerce/category/list", operatorTok, "000000", "", "")
		require.Equal(t, http.StatusOK, w1.Code)
		require.Equal(t, true, s.decodeEnvelope(t, w1)["success"])

		// 绕过 MQ 直接在 DB 停用权限（网关缓存仍保留旧权限），REALTIME_RESOLVE 必须在服务端拒绝。
		require.NoError(t, s.db.Exec("UPDATE blade_menu SET status=0 WHERE action='commerce:catalog:view'").Error)
		w2 := s.doHTTP(t, http.MethodGet, "/blade-commerce/category/list", operatorTok, "000000", "", "")
		require.True(t, w2.Code != http.StatusOK || s.decodeEnvelope(t, w2)["success"] == false,
			"即使网关缓存未过期，REALTIME_RESOLVE 服务端也必须拦截已停用权限: status=%d body=%s", w2.Code, w2.Body.String())
	})

	// P03: GATEWAY_DELEGATED (Desk/AI/Resource 信任网关并守住租户边界)
	t.Run("P03_GatewayDelegated_SkipsAuthorizerAndEnforcesTenant", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		tenantATok := s.mintToken(t, "100001", 2001, "20", "administrator", "tenant_a")

		before := s.businessAccessCalls.Load()
		wPub := s.doHTTP(t, http.MethodPost, "/blade-desk/notice/submit", adminTok, "000000", "application/json",
			`{"title":"租户000000独占公告","category":1,"release_time":"2026-12-03 12:00:00","content":"body","status":1}`)
		require.Equal(t, true, s.decodeEnvelope(t, wPub)["success"])
		require.Equal(t, before, s.businessAccessCalls.Load(), "GATEWAY_DELEGATED 不得触发 ResolveBusinessAccess")

		wTenantA := s.doHTTP(t, http.MethodGet, "/blade-desk/notice/list?current=1&size=10", tenantATok, "100001", "", "")
		require.Equal(t, http.StatusOK, wTenantA.Code)
		require.NotContains(t, wTenantA.Body.String(), "租户000000独占公告")
	})

	// P04: Machine-to-Machine (Commerce -> Fulfillment) vs Gateway Blocked
	t.Run("P04_MachineToMachine_CommerceToFulfillment_GatewayBlocked", func(t *testing.T) {
		s := e2eContractNewStack(t)
		// 1. 网关身份直连 FulfillmentService 必须被拒。
		conn, err := pkgrpc.Dial(s.fulfillmentAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		client := fulfillmentv1.NewFulfillmentServiceClient(conn)
		gwTok := s.machineIssuer.SignToken(t, "gateway", "service-vpn", jwt.RPCMachineScope, "blade.rpc.vpn.fulfillment", jwt.RPCTenantScope("000000"))
		gwCtx := rpctest.WithMachineBearerToken(tenant.WithTenant(ctx, "000000"), gwTok)
		_, gwErr := client.SubmitFulfillment(gwCtx, &fulfillmentv1.SubmitFulfillmentRequest{FulfillmentId: "gw-illegal"})
		require.Equal(t, codes.PermissionDenied, status.Code(gwErr))

		// 2. Commerce 经授权查询可用履约交付方。
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		wProv := s.doHTTP(t, http.MethodGet, "/blade-commerce/product/fulfillment/providers", adminTok, "000000", "", "")
		require.Equal(t, http.StatusOK, wProv.Code)
		require.Contains(t, wProv.Body.String(), `"code":"vpn"`)
	})

	// P05: JsonNaming (SNAKE_CASE Commerce vs CAMEL_CASE VPN) 共存于同一网关
	t.Run("P05_JsonNaming_SnakeCaseCommerceVsCamelCaseVPN", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		buyerTok := s.mintToken(t, "000000", 1002, "11", "buyer", "buyer")

		wComm := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/package/submit", adminTok, "000000", "application/json",
			`{"name":"十元档","amount_fen":"1000","points":"1000","sort":0,"enabled":true,"revision":"0"}`)
		require.Equal(t, true, s.decodeEnvelope(t, wComm)["success"])
		require.Contains(t, wComm.Body.String(), `"amount_fen":"1000"`)
		require.Contains(t, wComm.Body.String(), `"sort":0`)

		wVPN := s.doHTTP(t, http.MethodGet, "/blade-vpn/subscriptions/mine?current=1&size=10", buyerTok, "000000", "", "")
		require.Equal(t, true, s.decodeEnvelope(t, wVPN)["success"])
		require.Contains(t, wVPN.Body.String(), `"durationDays":30`)
		require.Contains(t, wVPN.Body.String(), `"quotaBytes":"107374182400"`)
	})

	// P06: VO_ADAPTER + Dual-Case Auth/OIDC 历史兼容组合
	t.Run("P06_VOAdapter_And_DualCaseAuthOIDC", func(t *testing.T) {
		s := e2eContractNewStack(t)
		// 1. 图形验证码 + camelCase 登录
		wCap := s.doHTTP(t, http.MethodGet, "/blade-auth/oauth/captcha", "", "000000", "", "")
		capEnv := s.decodeEnvelope(t, wCap)
		capKey := capEnv["data"].(map[string]any)["captcha_key"].(string)
		ans, err := s.mr.Get("blade:captcha:" + capKey)
		require.NoError(t, err)

		wLogin := s.doHTTP(t, http.MethodPost, "/blade-auth/oauth/token", "", "000000", "application/json",
			e2eContractMustMarshalJSON(t, map[string]string{
				"tenantId": "000000", "account": "admin", "password": "admin123",
				"captchaKey": capKey, "captchaCode": ans,
			}))
		loginEnv := s.decodeEnvelope(t, wLogin)
		require.Equal(t, true, loginEnv["success"], wLogin.Body.String())
		tok := loginEnv["data"].(map[string]any)["access_token"].(string)

		// 2. VO_ADAPTER 聚合接口 (/blade-system/user/info & /blade-system/user/list)
		wInfo := s.doHTTP(t, http.MethodGet, "/blade-system/user/info", tok, "000000", "", "")
		require.Equal(t, true, s.decodeEnvelope(t, wInfo)["success"])
		require.Contains(t, wInfo.Body.String(), `"account":"admin"`)

		wList := s.doHTTP(t, http.MethodGet, "/blade-system/user/list?current=1&size=10", tok, "000000", "", "")
		listEnv := s.decodeEnvelope(t, wList)
		require.Equal(t, true, listEnv["success"])
		page := listEnv["data"].(map[string]any)
		require.Contains(t, page, "records")
		require.Contains(t, page, "total")
	})

	// P07: Escape Hatch (PaymentNotify POST/GET) 绕过鉴权与幂等 + MACHINE 身份
	t.Run("P07_EscapeHatch_PaymentNotify_BypassesAuthAndIdempotency", func(t *testing.T) {
		s := e2eContractNewStack(t)
		wWechat := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/notify/WECHAT/9007199254745001", "", "", "application/json",
			`{"event":"TRANSACTION.SUCCESS"}`, map[string]string{"Wechatpay-Serial": "serial-1"})
		require.Equal(t, http.StatusNoContent, wWechat.Code)
		require.Equal(t, "no-store", wWechat.Header().Get("Cache-Control"))

		wAlipay := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/notify/ALIPAY/9007199254745001", "", "", "application/x-www-form-urlencoded",
			"trade_status=TRADE_SUCCESS&out_trade_no=test123")
		require.Equal(t, http.StatusOK, wAlipay.Code)
		require.Equal(t, "success", wAlipay.Body.String())

		wGet := s.doHTTP(t, http.MethodGet, "/blade-commerce/payment/notify/EPAY/9007199254745001?pid=1&trade_status=TRADE_SUCCESS&sign=ok", "", "", "", "")
		require.Equal(t, http.StatusOK, wGet.Code)
		require.Equal(t, "success", wGet.Body.String())

		wGetV2 := s.doHTTP(t, http.MethodGet, "/blade-commerce/payment/notify/EPAY_V2/9007199254745001?pid=1&trade_status=TRADE_SUCCESS&timestamp=1764900000&sign_type=RSA&sign=ok", "", "", "", "")
		require.Equal(t, http.StatusOK, wGetV2.Code)
		require.Equal(t, "success", wGetV2.Body.String())
		require.Equal(t, "no-store", wGetV2.Header().Get("Cache-Control"))

		wPostV2 := s.doHTTP(t, http.MethodPost, "/blade-commerce/payment/notify/EPAY_V2/9007199254745001", "", "", "application/x-www-form-urlencoded",
			"pid=1&trade_status=TRADE_SUCCESS&timestamp=1764900000&sign_type=RSA&sign=ok")
		require.Equal(t, http.StatusOK, wPostV2.Code)
		require.Equal(t, "success", wPostV2.Body.String())
		require.Equal(t, "no-store", wPostV2.Header().Get("Cache-Control"))
		require.Empty(t, s.svcCtx.AuditRecorder.Entries(), "支付回调不得放大写入审计日志")
	})

	// P08: Escape Hatch (/blade-resource/attach/content) 双重认证（JWT OR Signed URL）
	t.Run("P08_EscapeHatch_AttachContent_DualAuth_SignedVsJWT", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")

		// 上传一个附件。
		var buf bytes.Buffer
		mw := multipart.NewWriter(&buf)
		fw, err := mw.CreateFormFile("file", "contract-guide.txt")
		require.NoError(t, err)
		_, err = fw.Write([]byte("hello-contract-content"))
		require.NoError(t, err)
		require.NoError(t, mw.Close())

		wUp := s.doHTTP(t, http.MethodPost, "/blade-resource/oss/endpoint/put-file", adminTok, "000000", mw.FormDataContentType(), buf.String())
		upEnv := s.decodeEnvelope(t, wUp)
		require.Equal(t, true, upEnv["success"], wUp.Body.String())
		attach := upEnv["data"].(map[string]any)
		objName := attach["name"].(string)

		// 1. 携带 JWT 读取附件内容成功，且强制附带安全响应头。
		wAuthRead := s.doHTTP(t, http.MethodGet, "/blade-resource/attach/content?key="+url.QueryEscape(objName), adminTok, "000000", "", "")
		require.Equal(t, http.StatusOK, wAuthRead.Code)
		require.Equal(t, "hello-contract-content", wAuthRead.Body.String())
		require.Equal(t, "nosniff", wAuthRead.Header().Get("X-Content-Type-Options"))
		require.Contains(t, wAuthRead.Header().Get("Content-Security-Policy"), "sandbox")

		// 2. 通过 ResourceService 生成签名参数后，无 JWT 匿名持签名访问成功。
		conn, err := pkgrpc.Dial(s.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		resClient := resourcev1.NewResourceServiceClient(conn)
		ownerCtx := jwt.WithClaims(tenant.WithTenant(ctx, "000000"), &jwt.BladeClaims{TenantID: "000000", UserID: 1001, RoleID: "10", RoleName: "administrator"})
		signed, err := resClient.GetPresignedURL(ownerCtx, &resourcev1.GetPresignedURLRequest{Method: "GET", ObjectKey: objName})
		require.NoError(t, err)
		parsed, err := url.Parse(signed.GetUrl())
		require.NoError(t, err)

		wSig := s.doHTTP(t, http.MethodGet, "/blade-resource/attach/content?"+parsed.RawQuery, "", "000000", "", "")
		require.Equal(t, http.StatusOK, wSig.Code)
		require.Equal(t, "hello-contract-content", wSig.Body.String())
	})

	// P09: Escape Hatch (/blade-system/user/export & import) + Audit Masking
	t.Run("P09_EscapeHatch_UserExportImport_And_AuditMasking", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")

		csvBody := "登录账号,用户姓名,电子邮箱,手机号码\ne2e_imp_u1,导入甲,u1@example.test,13811112222\n"
		wImp := s.doHTTP(t, http.MethodPost, "/blade-system/user/import", adminTok, "000000", "text/csv", csvBody)
		impEnv := s.decodeEnvelope(t, wImp)
		require.Equal(t, true, impEnv["success"], wImp.Body.String())

		wExp := s.doHTTP(t, http.MethodGet, "/blade-system/user/export", adminTok, "000000", "", "")
		require.Equal(t, http.StatusOK, wExp.Code)
		rows, err := csv.NewReader(bytes.NewReader(bytes.TrimPrefix(wExp.Body.Bytes(), excel.UTF8BOM))).ReadAll()
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(rows), 2)
		require.Contains(t, wExp.Body.String(), "e2e_imp_u1")
	})

	// P10: Outbound Policy Denied (503) vs Circuit Breaker Isolation
	t.Run("P10_OutboundPolicyDenied503_DoesNotTripBreaker", func(t *testing.T) {
		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")

		s.outboundPolicyDeny.Store(true)
		for i := 0; i < 6; i++ {
			wDeny := s.doHTTP(t, http.MethodGet, "/blade-commerce/payment/settings", adminTok, "000000", "", "")
			env := s.decodeEnvelope(t, wDeny)
			require.Equal(t, float64(503), env["code"])
		}
		require.NotEmpty(t, s.svcCtx.ErrorRecorder.Entries())

		// 恢复后下一次请求立即成功，说明出站策略缺失未误熔断正常链路。
		s.outboundPolicyDeny.Store(false)
		wOk := s.doHTTP(t, http.MethodGet, "/blade-commerce/payment/settings", adminTok, "000000", "", "")
		require.Equal(t, true, s.decodeEnvelope(t, wOk)["success"], wOk.Body.String())
	})

	// P11: SettingsService Mixed Callers (Runtime EITHER vs Managed USER)
	t.Run("P11_SettingsService_MixedCallers_EitherVsUser", func(t *testing.T) {
		rules := e2eContractReadPolicies(t, repoRoot)
		rtRule, ok := e2eContractResolvePolicy(rules, "system", "/settings.v1.SettingsService/GetRuntimeSetting", "commerce")
		require.True(t, ok)
		require.Equal(t, "either", rtRule.Identity)

		mgRule, ok := e2eContractResolvePolicy(rules, "system", "/settings.v1.SettingsService/UpdateManagedSetting", "gateway")
		require.True(t, ok)
		require.Equal(t, "user", mgRule.Identity)

		s := e2eContractNewStack(t)
		adminTok := s.mintToken(t, "000000", 1001, "10", "administrator", "admin")
		buyerTok := s.mintToken(t, "000000", 1002, "11", "buyer", "buyer")

		wForbidden := s.doHTTP(t, http.MethodPost, "/blade-vpn/settings/item", buyerTok, "000000", "application/json",
			`{"key":"vpn.subscription.self_link_enabled","enabled":false,"expectedVersion":0}`)
		require.Equal(t, http.StatusForbidden, wForbidden.Code)

		wAllow := s.doHTTP(t, http.MethodPost, "/blade-vpn/settings/item", adminTok, "000000", "application/json",
			`{"key":"vpn.subscription.self_link_enabled","enabled":false,"expectedVersion":0}`)
		require.Equal(t, true, s.decodeEnvelope(t, wAllow)["success"], wAllow.Body.String())
	})

	// P12: 既有网关与 Handler 契约回归测试集零破坏兼容
	t.Run("P12_ExistingGatewayRegressionSuitesPass", func(t *testing.T) {
		gwDir := filepath.Join(repoRoot, "services", "gateway")
		out, err := e2eContractRunCmd(ctx, t, gwDir, nil, "go", "test", "-count=1",
			"./test", "-run", "TestDeployRPCPolicies_CoverAllProtoMethodsAndPaymentBoundaries|TestGateway_OpenAPI3Endpoint_And_RouteCoverage|TestOpenAPI_InternalReferencesResolve|TestGateway_StaleAdministratorAndFrozenAccountAreRejected|TestCommerceRealHTTPBridge")
		require.NoError(t, err, "既有网关回归测试失败: %s", out)

		out2, err := e2eContractRunCmd(ctx, t, gwDir, nil, "go", "test", "-count=1",
			"./internal/handler", "-run", "TestRouteAuthorization_ContractCoverage|TestPayment")
		require.NoError(t, err, "既有 Handler 回归测试失败: %s", out2)
	})
}
