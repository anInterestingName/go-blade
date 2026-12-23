// Package handler 实现网关的路由挂载、全局中间件装配与按业务域拆分的模块化 API 处理器注册。
package handler

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/go-blade/api/openapi"
	aiv1 "github.com/go-blade/api/proto/ai/v1"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	mailv1 "github.com/go-blade/api/proto/mail/v1"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	reportv1 "github.com/go-blade/api/proto/report/v1"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/metrics"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/ratelimit"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/pkg/xerr"
	gwmiddleware "github.com/go-blade/services/gateway/internal/middleware"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	registerPaymentNotifyNormalizerOnce sync.Once
	registerAuditSensitiveKeysOnce      sync.Once
)

func ensureGatewayAuditSensitiveKeys() {
	registerAuditSensitiveKeysOnce.Do(func() {
		auditlog.RegisterSensitiveKeys(gatewaySensitiveKeys...)
	})
}

func ensurePaymentNotifyPathNormalizer() {
	registerPaymentNotifyNormalizerOnce.Do(func() {
		metrics.RegisterPathNormalizer(func(rawPath string) (string, bool) {
			const paymentNotifyPrefix = "/blade-commerce/payment/notify/"
			if strings.HasPrefix(rawPath, paymentNotifyPrefix) {
				rest := strings.TrimPrefix(rawPath, paymentNotifyPrefix)
				segs := strings.Split(rest, "/")
				if len(segs) >= 2 && segs[0] != "" && segs[1] != "" {
					return "/blade-commerce/payment/notify/:channel/:merchant_id", true
				}
				return "", false
			}
			const settingDocPrefix = "/blade-settings/doc/"
			if strings.HasPrefix(rawPath, settingDocPrefix) {
				rest := strings.TrimPrefix(rawPath, settingDocPrefix)
				if rest != "" && !strings.Contains(rest, "/") {
					return "/blade-settings/doc/:group", true
				}
			}
			return "", false
		})
	})
}

// RegisterHandlers 注册网关的统一路由。
func RegisterHandlers(server *rest.Server, svcCtx *svc.ServiceContext) {
	_ = registerHandlers(server, svcCtx)
}

func registerHandlers(server *rest.Server, svcCtx *svc.ServiceContext) *ContractRuntime {
	ensurePaymentNotifyPathNormalizer()
	ensureGatewayAuditSensitiveKeys()
	contractRuntime := NewContractRuntime(svcCtx)
	contractRuntime.RegisterPublicGuard(commercev1.CommercePaymentService_NotifyPayment_FullMethodName, isPaymentNoticeRequest)
	// 挂载全局 CORS、Trace、Metrics、可选 RateLimit、幂等防重放与统一鉴权拦截器
	corsMiddleware := pkgmiddleware.NewCorsMiddleware(svcCtx.Config.CORSAllowedOrigins)
	server.Use(pkgmiddleware.LocaleMiddleware)
	server.Use(corsMiddleware)
	server.Use(contractRuntime.GovernanceMiddleware())
	// 路由未匹配时，go-zero 直接进入兜底处理器，因此这里也协商请求语言。
	rest.WithNotFoundHandler(http.HandlerFunc(pkgmiddleware.LocaleMiddleware(corsMiddleware(func(w http.ResponseWriter, r *http.Request) {
		response.FailJsonWithStatus(r.Context(), w, http.StatusNotFound, xerr.NotFound, "")
	}))))(server)
	// OPTIONS 在 go-zero 路由未匹配方法时不会进入 Use 链，必须使用同一来源策略处理。
	rest.WithNotAllowedHandler(http.HandlerFunc(pkgmiddleware.LocaleMiddleware(corsMiddleware(func(w http.ResponseWriter, r *http.Request) {
		response.FailJsonWithStatus(r.Context(), w, http.StatusMethodNotAllowed, xerr.MethodNotAllowed, "")
	}))))(server)
	server.Use(trace.TraceMiddleware("service-gateway"))
	server.Use(metrics.MetricsMiddleware("service-gateway"))
	server.Use(httpAccessLogMiddleware(svcCtx, contractRuntime))
	if svcCtx.RateLimiter != nil {
		server.Use(ratelimit.RateLimitMiddleware(svcCtx.RateLimiter, gatewayRateLimitKey(svcCtx, contractRuntime)))
	}
	server.Use(func(next http.HandlerFunc) http.HandlerFunc {
		guarded := pkgmiddleware.IdempotentMiddleware(0)(next)
		return func(w http.ResponseWriter, r *http.Request) {
			if contractRuntime.SkipGatewayIdempotentMiddleware(r) {
				next(w, r)
				return
			}
			guarded(w, r)
		}
	})

	authMiddleware := svcCtx.AuthMiddleware
	tokenValidator := svcCtx.TokenValidator
	if tokenValidator == nil {
		tokenValidator = svcCtx.JWTHandler
	}
	if authMiddleware == nil {
		authMiddleware = gwmiddleware.NewGatewayAuthMiddleware(
			tokenValidator,
			gwmiddleware.BuildGatewayWhitelistWithDisabled(svcCtx.Config.Auth.Whitelist, svcCtx.Config.DisabledBuiltinEndpoints()...),
		)
		svcCtx.AuthMiddleware = authMiddleware
	}
	strictAuthMiddleware := gwmiddleware.NewGatewayAuthMiddleware(tokenValidator, nil)
	server.Use(func(next http.HandlerFunc) http.HandlerFunc {
		withBackfill := func(w http.ResponseWriter, r *http.Request) {
			backfillHTTPAccessIdentity(r.Context())
			next(w, r)
		}
		guarded := authMiddleware.Handle(withBackfill)
		strictGuarded := strictAuthMiddleware.Handle(withBackfill)
		return func(w http.ResponseWriter, r *http.Request) {
			switch contractRuntime.EvaluatePublicGuard(r) {
			case PublicGuardAllow:
				withBackfill(w, r)
			case PublicGuardDeny:
				strictGuarded(w, r)
			default:
				guarded(w, r)
			}
		}
	})
	server.Use(permissionLoadMiddleware(svcCtx, contractRuntime))
	server.Use(func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			backfillHTTPAccessIdentity(r.Context())
			next(w, r)
		}
	})
	auditRecorder := auditlog.Recorder(svcCtx.AuditRecorder)
	if svcCtx.AuditPipeline != nil {
		auditRecorder = svcCtx.AuditPipeline
	}
	auditOpts := []auditlog.AuditOption{
		auditlog.WithTrustedProxyCIDRs(svcCtx.Config.TrustedProxyCIDRs...),
		auditlog.WithSensitiveKeys(gatewaySensitiveKeys...),
	}
	server.Use(func(next http.HandlerFunc) http.HandlerFunc {
		guarded := auditlog.AuditMiddleware("service-gateway", auditRecorder, auditOpts...)(next)
		return func(w http.ResponseWriter, r *http.Request) {
			if contractRuntime.SkipAuditMiddleware(r) {
				next(w, r)
				return
			}
			guarded(w, r)
		}
	})

	errRecorder := errorlog.Recorder(svcCtx.ErrorRecorder)
	if svcCtx.ErrorPipeline != nil {
		errRecorder = svcCtx.ErrorPipeline
	}
	errOpts := []errorlog.ErrorLogOption{
		errorlog.WithTrustedProxyCIDRs(svcCtx.Config.TrustedProxyCIDRs...),
		errorlog.WithSensitiveKeys(gatewaySensitiveKeys...),
	}
	server.Use(func(next http.HandlerFunc) http.HandlerFunc {
		guarded := errorlog.ErrorLogMiddleware("service-gateway", errRecorder, errOpts...)(next)
		return func(w http.ResponseWriter, r *http.Request) {
			if contractRuntime.SkipErrorLogMiddleware(r) {
				next(w, r)
				return
			}
			guarded(w, r)
		}
	})
	if err := registerAuthServiceContractRoutes(server, contractRuntime, func() authv1.AuthServiceClient { return svcCtx.AuthClient }, AuthServiceHooks{
		AcceptConsentChallenge:  handleConsentDecision(svcCtx),
		AcceptLoginChallenge:    handleAcceptLoginChallenge(svcCtx),
		AcceptLogoutChallenge:   handleAcceptLogoutChallenge(svcCtx),
		CheckRegistration:       handleRegistrationCheck(svcCtx),
		ConfirmPasswordReset:    handleConfirmPasswordReset(svcCtx),
		GetBrowserSessionConfig: handleBrowserSessionConfig(svcCtx),
		GetClientToVO:           func(r *authv1.ClientInfo) any { return toClientVO(r) },
		GetLoginChallenge:       handleGetLoginChallenge(svcCtx),
		GetRegisterConfig:       handleGetRegisterConfig(svcCtx),
		ListClientsToVO:         func(r *authv1.ListClientsResponse) any { return toListClientsVO(r) },
		Login:                   handleLogin(svcCtx),
		LoginBrowserSession:     handleBrowserSessionLoginRoute(svcCtx),
		LogoutBrowserSession:    handleBrowserSessionLogoutRoute(svcCtx),
		MutateClientToVO:        func(r *authv1.ClientMutationResponse) any { return toClientMutationVO(r) },
		RecoverEmailToVO:        func(r *authv1.RecoverEmailResponse) any { return map[string]int64{"expiresAt": r.GetExpiresAt()} },
		RefreshBrowserSession:   handleBrowserSessionRefreshRoute(svcCtx),
		RefreshToken:            handleRefreshToken(svcCtx),
		Register:                handleRegister(svcCtx),
		SendEmailCode:           handleSendEmailCode(svcCtx),
		SendPasswordResetCode:   handleSendPasswordResetCode(svcCtx),
		SendRegistrationCode:    handleRegistrationCode(svcCtx),
		VerifyEmailCode:         handleVerifyEmailCode(svcCtx),
	}); err != nil {
		panic(err)
	}
	if err := registerReportServiceContractRoutes(server, contractRuntime, func() reportv1.ReportServiceClient { return svcCtx.ReportClient }, ReportServiceHooks{
		ListReportsToVO:       func(r *reportv1.ListReportsResponse) any { return toReportListVO(r) },
		OpenDesignSessionToVO: func(r *reportv1.DesignSessionResponse) any { return toReportDesign(r) },
		PreviewReportToVO:     func(r *reportv1.PreviewReportResponse) any { return toReportPreviewVO(r) },
		ReadDesignSessionToVO: func(r *reportv1.DesignSessionResponse) any { return toReportDesign(r) },
		RemoveReportToVO:      func(r *reportv1.ReportInfo) any { return toReportVO(r) },
		SaveReportToVO:        func(r *reportv1.ReportInfo) any { return toReportVO(r) },
	}); err != nil {
		panic(err)
	}
	if err := registerCommerceServiceContractRoutes(server, contractRuntime, func() commercev1.CommerceServiceClient { return svcCtx.CommerceClient }, CommerceServiceHooks{
		AdjustPoints:                 handleAdjustPoints(svcCtx),
		BatchDeleteCardsToVO:         func(r *commercev1.BatchCardOperationResult) any { return commerceBatchCardOperationResultView(r) },
		BatchDeleteProducts:          handleBatchDeleteProducts(svcCtx),
		BatchMoveProductCategory:     handleBatchMoveProductCategory(svcCtx),
		BatchOperateCardsByScopeToVO: func(r *commercev1.BatchCardOperationResult) any { return commerceBatchCardOperationResultView(r) },
		BatchSetCardStatusToVO:       func(r *commercev1.BatchCardOperationResult) any { return commerceBatchCardOperationResultView(r) },
		BatchSetProductStatus:        handleBatchSetProductStatus(svcCtx),
		BindFileToVO:                 func(r *commercev1.FileBinding) any { return commerceFileBindingView(r) },
		CancelMyVPNOrderBeforeInvoke: beforeInvokeCancelMyVPNOrder,
		CancelMyVPNOrderToVO:         func(r *commercev1.CancelMyVPNOrderResult) any { return commerceCancelMyVPNOrderResultView(r) },
		DeleteCategoryToVO:           func(r *commercev1.MutationResult) any { return commerceMutationResultView(r) },
		DeleteProductToVO:            func(r *commercev1.MutationResult) any { return commerceMutationResultView(r) },
		DeleteSKUToVO:                func(r *commercev1.MutationResult) any { return commerceMutationResultView(r) },
		DuplicateProductToVO:         func(r *commercev1.MutationResult) any { return commerceMutationResultView(r) },
		GetBuyerShopPolicyToVO:       commerceBuyerPolicyView,
		GetMyAssetToVO:               func(r *commercev1.Account) any { return commerceAccountView(r) },
		GetMyDeliveryToVO:            func(r *commercev1.MyDelivery) any { return commerceMyDeliveryView(r) },
		GetMyDownloadToVO:            func(r *commercev1.DownloadResult) any { return commerceDownloadResultView(r) },
		GetMyOrderToVO:               func(r *commercev1.OrderDetail) any { return commerceOrderDetailView(r) },
		GetOrderToVO:                 func(r *commercev1.OrderDetail) any { return commerceOrderDetailView(r) },
		GetProductToVO:               func(r *commercev1.ProductDetail) any { return commerceProductDetailView(r) },
		GetShopPolicyToVO:            commercePolicyView,
		GetShopProductToVO:           func(r *commercev1.ProductDetail) any { return commerceProductDetailView(r) },
		ImportCards:                  handleImportCards(svcCtx),
		ListAccountsToVO:             func(r *commercev1.AccountList) any { return commerceAccountListView(r) },
		ListCardBatches:              handleListCardBatches(svcCtx),
		ListCardsToVO:                func(r *commercev1.CardList) any { return commerceCardListView(r) },
		ListCategoriesToVO:           func(r *commercev1.CategoryList) any { return commerceCategoryListView(r) },
		ListEntriesToVO:              func(r *commercev1.EntryList) any { return commerceEntryListView(r) },
		ListFulfillmentProvidersToVO: commerceProvidersView,
		ListFulfillmentVersionsToVO: func(r *fulfillmentv1.ListEntitlementVersionsResponse) any {
			return commerceFulfillmentVersionsView(r)
		},
		ListInventorySKUOptionsToVO:    func(r *commercev1.InventorySKUOptions) any { return commerceInventorySKUOptionsView(r) },
		ListMyEntries:                  handleListMyEntries(svcCtx),
		ListMyOrders:                   handleListMyOrders(svcCtx),
		ListOrderBuyerOptionsToVO:      func(r *commercev1.OrderBuyerOptions) any { return commerceOrderBuyerOptionsView(r) },
		ListOrdersToVO:                 func(r *commercev1.OrderList) any { return commerceOrderListView(r) },
		ListProductsToVO:               func(r *commercev1.ProductList) any { return commerceProductListView(r) },
		ListSKUsToVO:                   func(r *commercev1.SKUList) any { return commerceSKUListView(r) },
		ListShopCategoriesToVO:         func(r *commercev1.CategoryList) any { return commerceCategoryListView(r) },
		ListShopProducts:               handleListShopProducts(svcCtx),
		LookupCardByContentToVO:        func(r *commercev1.LookupCardResult) any { return commerceLookupCardResultView(r) },
		MarkMyDeliveryUsedToVO:         func(r *commercev1.DeliveryUsageResult) any { return commerceDeliveryUsageResultView(r) },
		PreviewCardsToVO:               func(r *commercev1.CardPreview) any { return commerceCardPreviewView(r) },
		PreviewShopPurchase:            handlePreviewShopPurchase(svcCtx),
		ReconcileToVO:                  func(r *commercev1.ReconcileResult) any { return commerceReconcileResultView(r) },
		Redeem:                         handleRedeem(svcCtx),
		ReverseEntry:                   handleReverseEntry(svcCtx),
		SaveCategoryToVO:               func(r *commercev1.MutationResult) any { return commerceMutationResultView(r) },
		SaveProductToVO:                func(r *commercev1.MutationResult) any { return commerceMutationResultView(r) },
		SaveProductOneStop:             handleSaveProductOneStop(svcCtx),
		SaveSKUToVO:                    func(r *commercev1.MutationResult) any { return commerceMutationResultView(r) },
		SaveShopPolicyToVO:             commercePolicyView,
		SaveShopShelfDisplayPolicyToVO: commercePolicyView,
		SaveShopStockDisplayPolicyToVO: commercePolicyView,
		SetAccountStatusToVO:           func(r *commercev1.MutationResult) any { return commerceMutationResultView(r) },
		SetCardStatusToVO:              func(r *commercev1.MutationResult) any { return commerceMutationResultView(r) },
		SetProductStatusToVO:           func(r *commercev1.MutationResult) any { return commerceMutationResultView(r) },
		TransferCardsToVO:              func(r *commercev1.BatchCardOperationResult) any { return commerceBatchCardOperationResultView(r) },
	}); err != nil {
		panic(err)
	}
	if err := registerSettingsServiceContractRoutes(server, contractRuntime, func() settingsv1.SettingsServiceClient { return svcCtx.SettingsClient }, SettingsServiceHooks{
		GetManagedSetting:    handleGetManagedSetting(svcCtx),
		UpdateManagedSetting: handleUpdateManagedSetting(svcCtx),
	}); err != nil {
		panic(err)
	}
	if err := registerMailServiceContractRoutes(server, contractRuntime, func() mailv1.MailServiceClient { return svcCtx.MailClient }, MailServiceHooks{}); err != nil {
		panic(err)
	}
	if err := registerCommercePaymentServiceContractRoutes(server, contractRuntime, func() commercev1.CommercePaymentServiceClient { return svcCtx.CommercePaymentClient }, CommercePaymentServiceHooks{
		ApplyMyRefund:                      handleApplyMyRefund(svcCtx),
		CheckoutDirectPurchaseBeforeInvoke: beforeInvokeCheckoutDirectPurchase(svcCtx),
		CheckoutRecharge:                   handleCheckoutRecharge(svcCtx),
		NotifyPayment:                      handleCommercePaymentNotice(svcCtx),
		RefundRecharge:                     handleRefundRecharge(svcCtx),
		SavePaymentBinding:                 handleSavePaymentBinding(svcCtx),
		SavePaymentSettings:                handleSavePaymentSettings(svcCtx),
		TestPaymentMerchantToVO: func(r *commercev1.PaymentMerchantDiagnostic) any {
			return paymentDiagnosticView(r)
		},
	}); err != nil {
		panic(err)
	}
	if err := registerCommercePromoServiceContractRoutes(server, contractRuntime, func() commercev1.CommercePromoServiceClient { return svcCtx.CommercePromoClient }, CommercePromoServiceHooks{
		ExportPromoBatchCodes:            handleExportPromoBatchCodes(svcCtx),
		PreviewRechargePromoBeforeInvoke: beforeInvokePreviewRechargePromo(svcCtx),
	}); err != nil {
		panic(err)
	}
	if err := registerVPNServiceContractRoutes(server, contractRuntime, func() vpnv1.VPNServiceClient { return svcCtx.VPNClient }, VPNServiceHooks{
		BindAccountBeforeInvoke:               vpnBindAccountBeforeInvoke,
		BindAccountToVO:                       vpnAccountVOAny,
		CancelMyPendingDowngradeBeforeInvoke:  cancelMyPendingDowngradeBeforeInvoke,
		CancelMyPendingDowngradeToVO:          vpnSubscriptionVO,
		CreatePlan:                            handleCreatePlan(svcCtx),
		DeleteAccountBeforeInvoke:             deleteAccountBeforeInvoke,
		DeletePanelBeforeInvoke:               deletePanelBeforeInvoke,
		DeletePanelToVO:                       vpnPanelConfigVO,
		GetAccountBeforeInvoke:                vpnAccountIDBeforeInvoke,
		GetAccountToVO:                        vpnAccountVOAny,
		GetAccountUsageBeforeInvoke:           vpnAccountIDBeforeInvoke,
		GetAccountUsageToVO:                   vpnAccountUsageVO,
		GetMySubscriptionLinkBeforeInvoke:     getMySubscriptionLinkBeforeInvoke,
		GetPanelBeforeInvoke:                  panelIDBeforeInvoke,
		GetPanelToVO:                          vpnPanelConfigVO,
		GetPanelStatus:                        handleGetPanelStatus(svcCtx),
		GetPlanBeforeInvoke:                   getPlanBeforeInvoke,
		GetPlanToVO:                           vpnPlanVO,
		GrantSubscriptionBeforeInvoke:         grantSubscriptionBeforeInvoke,
		GrantSubscriptionToVO:                 vpnSubscriptionVO,
		ListAccountOperationsToVO:             vpnAccountOperationsVO,
		ListAccountsBeforeInvoke:              vpnAccountPageBeforeInvoke,
		ListAccountsToVO:                      vpnAccountsPageVO,
		ListClaimableAccountsBeforeInvoke:     vpnClaimableAccountsBeforeInvoke,
		ListClaimableAccountsToVO:             vpnClaimableAccountsVO,
		ListMySubscriptionsBeforeInvoke:       listMySubscriptionsBeforeInvoke,
		ListMySubscriptionsToVO:               vpnSubscriptionPageVO,
		ListPanelBindablePlansBeforeInvoke:    panelTenantPageBeforeInvoke,
		ListPanelBindablePlansToVO:            vpnPlansPageVO,
		ListPanelPlanBindingsBeforeInvoke:     panelTenantPageBeforeInvoke,
		ListPanelPlanBindingsToVO:             listPanelPlanBindingsVO,
		ListPanelsBeforeInvoke:                listPanelsBeforeInvoke,
		ListPanelsToVO:                        vpnPanelsPageVO,
		ListPlanVersionsBeforeInvoke:          listPlanVersionsBeforeInvoke,
		ListPlanVersionsToVO:                  vpnPlanVersionsPageVO,
		ListPlansBeforeInvoke:                 listPlansBeforeInvoke,
		ListPlansToVO:                         vpnPlansPageVO,
		ListProvisioningPanelsBeforeInvoke:    listProvisioningPanelsBeforeInvoke,
		ListProvisioningPanelsToVO:            listProvisioningPanelsVO,
		PreviewAccountBeforeInvoke:            vpnBindAccountBeforeInvoke,
		PreviewAccountToVO:                    vpnPreviewVO,
		ProbePanelBeforeInvoke:                panelIDBeforeInvoke,
		ProbePanelToVO:                        vpnPanelConfigVO,
		PublishPlanBeforeInvoke:               planRevisionBeforeInvoke,
		PublishPlanToVO:                       vpnPlanVO,
		ReconcileAccountOperationBeforeInvoke: reconcileAccountOperationBeforeInvoke,
		ReconcileAccountOperationToVO:         vpnOperationVO,
		ResetAccountUsageBeforeInvoke:         resetAccountUsageBeforeInvoke,
		ResetAccountUsageToVO:                 vpnAccountVOAny,
		RetirePlanBeforeInvoke:                planRevisionBeforeInvoke,
		RetirePlanToVO:                        vpnPlanVO,
		RevokeAccountSubscriptionBeforeInvoke: revokeAccountSubscriptionBeforeInvoke,
		RevokeAccountSubscriptionToVO:         vpnAccountVOAny,
		SavePanel:                             handleSavePanel(svcCtx),
		SavePlanDraft:                         handleSavePlanDraft(svcCtx),
		SetPanelPlanBindingBeforeInvoke:       setPanelPlanBindingBeforeInvoke,
		SetPanelPlanBindingToVO:               vpnPanelPlanBindingVO,
		SubmitAccountChangeBeforeInvoke:       submitAccountChangeBeforeInvoke,
		SubmitAccountChangeToVO:               vpnOperationVO,
	}); err != nil {
		panic(err)
	}

	// 1. 探活心跳、健康探针与按环境分级暴露的基础设施端点
	healthChecker := svcCtx.HealthChecker
	if healthChecker == nil {
		healthChecker = health.DefaultChecker()
	}
	server.AddRoutes(serviceboot.HealthProbeRoutes(healthChecker))
	if svcCtx.Config.ShouldExposeMetrics() {
		server.AddRoutes([]rest.Route{
			{
				Method:  http.MethodGet,
				Path:    "/metrics",
				Handler: metrics.MetricsHandler(),
			},
		})
	}
	if svcCtx.Config.ShouldExposeOpenAPI() {
		server.AddRoutes([]rest.Route{
			{
				Method:  http.MethodGet,
				Path:    "/openapi.yaml",
				Handler: openapi.Handler(),
			},
		})
	}
	if svcCtx.Config.ShouldExposePing() {
		server.AddRoutes([]rest.Route{
			{
				Method: http.MethodGet,
				Path:   "/ping",
				Handler: func(w http.ResponseWriter, r *http.Request) {
					response.ResultResponse(r.Context(), w, "pong", nil)
				},
			},
		})
	}

	// 2. 非 RPC 网关原生逃生舱路由（Auth CSRF/令牌校验 与 System Excel 用户导入导出）
	contractRuntime.RegisterNativePublicPath("/blade-auth/session/csrf")
	server.AddRoutes([]rest.Route{
		{
			Method:  http.MethodGet,
			Path:    "/blade-auth/session/csrf",
			Handler: handleBrowserSessionCSRF(svcCtx),
		},
		{
			Method:  http.MethodGet,
			Path:    "/blade-auth/oauth/validate-token",
			Handler: handleValidateToken(svcCtx),
		},
		{
			Method:  http.MethodGet,
			Path:    "/blade-system/user/export",
			Handler: requireWritePerm("user:export")(handleExportUsers(svcCtx)),
		},
		{
			Method:  http.MethodPost,
			Path:    "/blade-system/user/import",
			Handler: requireWritePerm("user:add")(handleImportUsers(svcCtx)),
		},
	})

	// 3. System 微服务代理路由 (/blade-system/** 及 /blade-vpn/* 选项)
	if err := registerSystemServiceContractRoutes(server, contractRuntime, func() systemv1.SystemServiceClient { return svcCtx.SystemClient }, SystemServiceHooks{
		ChangeTagCategoryStatus:    handleChangeTagCategoryStatus(svcCtx),
		ChangeTagStatus:            handleChangeTagStatus(svcCtx),
		CreateTag:                  handleCreateTag(svcCtx),
		CreateTagCategory:          handleCreateTagCategory(svcCtx),
		DeleteDeptsToVO:            func(r *systemv1.DeleteDeptsResponse) any { return map[string]int64{"affected": r.GetAffected()} },
		DeleteDictsToVO:            func(r *systemv1.DeleteDictsResponse) any { return map[string]int64{"affected": r.GetAffected()} },
		DeleteMenusToVO:            func(r *systemv1.DeleteMenusResponse) any { return map[string]int64{"affected": r.GetAffected()} },
		DeleteParamsToVO:           func(r *systemv1.DeleteParamsResponse) any { return map[string]int64{"affected": r.GetAffected()} },
		DeletePostsToVO:            func(r *systemv1.DeletePostsResponse) any { return map[string]int64{"affected": r.GetAffected()} },
		DeleteRegions:              handleDeleteRegions(svcCtx),
		DeleteRolesToVO:            func(r *systemv1.DeleteRolesResponse) any { return map[string]int64{"affected": r.GetAffected()} },
		DeleteTenantsToVO:          func(r *systemv1.DeleteTenantsResponse) any { return map[string]int64{"affected": r.GetAffected()} },
		DeleteTopMenusToVO:         func(r *systemv1.DeleteTopMenusResponse) any { return map[string]int64{"affected": r.GetAffected()} },
		DeleteUsersToVO:            func(r *systemv1.DeleteUsersResponse) any { return map[string]int64{"affected": r.GetAffected()} },
		GetAuditLogToVO:            func(r *systemv1.GetAuditLogResponse) any { return toAuditLogDetailVO(r) },
		GetDeptTreeBeforeInvoke:    getDeptTreeBeforeInvoke,
		GetDeptTreeToVO:            func(r *systemv1.GetDeptTreeResponse) any { return convertDeptTree(r.GetTree()) },
		GetErrorLogToVO:            func(r *systemv1.GetErrorLogResponse) any { return toErrorLogDetailVO(r) },
		GetMenuTreeToVO:            func(r *systemv1.GetMenuTreeResponse) any { return toMenuTreeVO(r) },
		GetRegionTreeBeforeInvoke:  getRegionTreeBeforeInvoke,
		GetRegionTreeToVO:          func(r *systemv1.GetRegionTreeResponse) any { return toRegionVOList(r.GetTree()) },
		GetRoleMenuIdsBeforeInvoke: getRoleMenuIdsBeforeInvoke,
		GetRoleMenuIdsToVO:         func(r *systemv1.GetRoleMenuIdsResponse) any { return toRoleMenuKeysVO(r) },
		GetTagCategoryDetailToVO: func(r *systemv1.GetTagCategoryDetailResponse) any {
			return toTagCategoryVO(r.GetCategory())
		},
		GetTagDetailToVO:      func(r *systemv1.GetTagDetailResponse) any { return toTagVO(r.GetTag()) },
		GetTagOptionsToVO:     func(r *systemv1.GetTagOptionsResponse) any { return toTagOptionsVO(r) },
		GetTagTreeToVO:        func(r *systemv1.GetTagTreeResponse) any { return toTagTreeVO(r) },
		GetTenantBeforeInvoke: getTenantBeforeInvoke,
		GetTenantToVO:         func(r *systemv1.GetTenantResponse) any { return toGetTenantVO(r) },
		GetTopMenuDetailToVO: func(r *systemv1.GetTopMenuDetailResponse) any {
			return toTopMenuDetailVO(r)
		},
		GetTopMenuGrantTreeToVO: func(r *systemv1.GetTopMenuGrantTreeResponse) any {
			return toTopMenuGrantTreeVO(r)
		},
		GetTopMenuMenuIds: handleGetTopMenuKeys(svcCtx),
		GetUserBeforeInvoke: func(ctx context.Context, _ *http.Request, req *systemv1.GetUserRequest) error {
			claims := pkgmiddleware.FromClaims(ctx)
			if claims == nil || claims.UserID <= 0 {
				return xerr.NewCodeError(xerr.Unauthorized, "未通过身份认证")
			}
			req.UserId = claims.UserID
			return nil
		},
		GetUserToVO: func(r *systemv1.GetUserResponse) any { return toGetUserVO(r) },
		GetUserDetailBeforeInvoke: func(_ context.Context, _ *http.Request, req *systemv1.GetUserDetailRequest) error {
			req.IncludeTranslations = true
			return nil
		},
		GetUserDetailToVO:         func(r *systemv1.GetUserDetailResponse) any { return toManagedUserVO(r.GetUser()) },
		GetUserRoutesBeforeInvoke: getUserRoutesBeforeInvoke,
		GetUserRoutesToVO:         func(r *systemv1.GetUserRoutesResponse) any { return toUserRoutesVO(r) },
		GetUserTopMenusBeforeInvoke: func(ctx context.Context, _ *http.Request, req *systemv1.GetUserTopMenusRequest) error {
			claims := pkgmiddleware.FromClaims(ctx)
			if claims == nil || claims.UserID <= 0 {
				return xerr.NewCodeError(xerr.Unauthorized, "未通过身份认证")
			}
			req.UserId = claims.UserID
			req.RoleIds = claims.RoleID
			return nil
		},
		GetUserTopMenusToVO:       func(r *systemv1.GetUserTopMenusResponse) any { return toUserTopMenusVO(r) },
		GetUsualLogToVO:           func(r *systemv1.GetUsualLogResponse) any { return toUsualLogDetailVO(r) },
		GrantRoleDataScope:        handleGrantRoleDataScope(svcCtx),
		GrantRoleMenus:            handleGrantRoleMenus(svcCtx),
		GrantTopMenus:             handleGrantTopMenus(svcCtx),
		ListAuditLogsBeforeInvoke: listAuditLogsBeforeInvoke,
		ListAuditLogsToVO:         func(r *systemv1.ListAuditLogsResponse) any { return toListAuditLogsVO(r) },
		ListDictsBeforeInvoke:     listDictsBeforeInvoke,
		ListDictsToVO:             func(r *systemv1.ListDictsResponse) any { return toListDictsVO(r) },
		ListErrorLogsBeforeInvoke: listErrorLogsBeforeInvoke,
		ListErrorLogsToVO:         func(r *systemv1.ListErrorLogsResponse) any { return toListErrorLogsVO(r) },
		ListParamsBeforeInvoke:    listParamsBeforeInvoke,
		ListParamsToVO:            func(r *systemv1.ListParamsResponse) any { return toListParamsVO(r) },
		ListPostsBeforeInvoke:     listPostsBeforeInvoke,
		ListPostsToVO:             func(r *systemv1.ListPostsResponse) any { return toListPostsVO(r) },
		ListRegionsBeforeInvoke:   listRegionsBeforeInvoke,
		ListRegionsToVO:           func(r *systemv1.ListRegionsResponse) any { return toRegionVOList(r.GetRecords()) },
		ListRolesBeforeInvoke:     listRolesBeforeInvoke,
		ListRolesToVO:             func(r *systemv1.ListRolesResponse) any { return toListRolesVO(r) },
		ListTagCategories:         handleListTagCategories(svcCtx),
		ListTags:                  handleListTags(svcCtx),
		ListTenantsBeforeInvoke:   listTenantsBeforeInvoke,
		ListTenantsToVO:           func(r *systemv1.ListTenantsResponse) any { return toListTenantsVO(r) },
		ListTopMenusToVO:          func(r *systemv1.ListTopMenusResponse) any { return toTopMenusPageVO(r) },
		ListUsersBeforeInvoke:     listUsersBeforeInvoke,
		ListUsersToVO:             func(r *systemv1.ListUsersResponse) any { return toListUsersVO(r) },
		ListUsualLogsBeforeInvoke: listUsualLogsBeforeInvoke,
		ListUsualLogsToVO:         func(r *systemv1.ListUsualLogsResponse) any { return toListUsualLogsVO(r) },
		ListVPNOptions:            handleListVPNOptions(svcCtx),
		RemoveTagToVO:             func(r *systemv1.RemoveTagResultResponse) any { return r.GetSuccess() },
		RemoveTagCategoryToVO:     func(r *systemv1.RemoveTagResultResponse) any { return r.GetSuccess() },
		ReportUsualLogs:           handleReportUsualLogs(svcCtx),
		ResetPassword:             handleResetPassword(svcCtx),
		ResolveUnlockUsers:        handleUnlockUsers(svcCtx),
		SaveTopMenu:               handleSaveTopMenu(svcCtx),
		SaveUser:                  handleSaveUser(svcCtx),
		UpdatePassword:            handleUpdatePassword(svcCtx),
		UpdateTag:                 handleUpdateTag(svcCtx),
		UpdateTagCategory:         handleUpdateTagCategory(svcCtx),
		UpdateUserInfo:            handleUpdateUserInfo(svcCtx),
	}); err != nil {
		panic(err)
	}

	// 4. Desk 协同工作台微服务代理路由 (/blade-desk/**)
	if err := registerDeskServiceContractRoutes(server, contractRuntime, func() deskv1.DeskServiceClient { return svcCtx.DeskClient }, DeskServiceHooks{
		DeleteNoticesToVO: func(r *deskv1.DeleteNoticesResponse) any {
			return map[string]int64{"affected": r.GetAffected()}
		},
		GetNoticeToVO:   func(r *deskv1.GetNoticeResponse) any { return toNoticeInfoVO(r.GetNotice()) },
		ListNotices:     handleNoticeSSEStream(svcCtx),
		ListNoticesToVO: func(r *deskv1.ListNoticesResponse) any { return toListNoticesVO(r) },
		SaveNoticeToVO:  func(r *deskv1.SaveNoticeResponse) any { return map[string]any{"id": snowflake.ID(r.GetId())} },
	}); err != nil {
		panic(err)
	}

	// 4b. NotificationService 统一通知触达中台代理路由 (/blade-notif/**)
	if err := registerNotificationServiceContractRoutes(server, contractRuntime, func() notificationv1.NotificationServiceClient { return svcCtx.NotificationClient }, NotificationServiceHooks{}); err != nil {
		panic(err)
	}

	// 5. Resource 资源与附件管理微服务代理路由 (/blade-resource/**)
	if err := registerResourceServiceContractRoutes(server, contractRuntime, func() resourcev1.ResourceServiceClient { return svcCtx.ResourceClient }, ResourceServiceHooks{
		BindAttachmentStorageToVO:  func(r *resourcev1.BindAttachmentStorageResponse) any { return toBindAttachmentStorageVO(r) },
		CompleteDirectUploadToVO:   func(r *resourcev1.CompleteDirectUploadResponse) any { return toAttachInfoVO(r.GetAttach()) },
		DeleteAttachesToVO:         func(r *resourcev1.DeleteAttachesResponse) any { return toAttachDeleteVO(r) },
		DeleteOssConfigsToVO:       func(r *resourcev1.DeleteOssConfigsResponse) any { return r.GetAffected() },
		EnableOssConfig:            handleEnableOssConfig(svcCtx),
		GetAttachDetailToVO:        func(r *resourcev1.GetAttachDetailResponse) any { return toAttachInfoVO(r.GetAttach()) },
		GetPresignedURL:            handleGetPresignedURL(svcCtx),
		ListAttachesBeforeInvoke:   listAttachesBeforeInvoke,
		ListAttachesToVO:           func(r *resourcev1.ListAttachesResponse) any { return toListAttachesVO(r) },
		ListOssConfigsBeforeInvoke: listOssConfigsBeforeInvoke,
		ListOssConfigsToVO:         func(r *resourcev1.ListOssConfigsResponse) any { return toListOssConfigsVO(r) },
		UpdateAttachToVO:           func(r *resourcev1.UpdateAttachResponse) any { return toAttachInfoVO(r.GetAttach()) },
		UpdateAttachStatusToVO:     func(r *resourcev1.UpdateAttachStatusResponse) any { return toAttachInfoVO(r.GetAttach()) },
	}); err != nil {
		panic(err)
	}

	// 6. AI 提示词管理与渲染微服务代理路由 (/blade-ai/**)
	if err := registerAIServiceContractRoutes(server, contractRuntime, func() aiv1.AIServiceClient { return svcCtx.AIClient }, AIServiceHooks{
		CopyPromptToVO:             func(r *aiv1.PromptMutationResponse) any { return toPromptMutationVO(r) },
		CreatePrompt:               handleCreatePrompt(svcCtx),
		DisablePromptToVO:          func(r *aiv1.PromptMutationResponse) any { return toPromptMutationVO(r) },
		GetPromptDetailToVO:        func(r *aiv1.GetPromptDetailResponse) any { return toPromptDetailVO(r) },
		GetPromptVersionDetailToVO: func(r *aiv1.GetPromptVersionDetailResponse) any { return toPromptVersionVO(r.GetVersion()) },
		ListPromptVersionsToVO:     func(r *aiv1.ListPromptVersionsResponse) any { return toPromptVersionsPageVO(r) },
		ListPromptsBeforeInvoke:    listPromptsBeforeInvoke,
		ListPromptsToVO:            func(r *aiv1.ListPromptsResponse) any { return toListPromptsVO(r) },
		PreviewPrompt:              handlePreviewPrompt(svcCtx),
		PublishPromptToVO:          func(r *aiv1.PromptMutationResponse) any { return toPromptMutationVO(r) },
		RemovePromptToVO:           func(r *aiv1.RemovePromptResponse) any { return r.GetSuccess() },
		RollbackPromptToVO:         func(r *aiv1.PromptMutationResponse) any { return toPromptMutationVO(r) },
		UpdatePrompt:               handleUpdatePrompt(svcCtx),
	}); err != nil {
		panic(err)
	}
	if disabled := svcCtx.Config.DisabledBuiltinEndpoints(); len(disabled) > 0 && authMiddleware != nil {
		whitelist := append([]string(nil), svcCtx.Config.Auth.Whitelist...)
		if svcCtx.ContractPublicPaths != nil {
			whitelist = append(whitelist, svcCtx.ContractPublicPaths()...)
		}
		authMiddleware.UpdateWhitelist(gwmiddleware.BuildGatewayWhitelistWithDisabled(whitelist, disabled...))
	}
	return contractRuntime
}

// isSuperAdmin 判断逗号分隔的角色字符串中是否包含超级管理员角色（administrator 或 admin）。
func isSuperAdmin(roleNames string) bool {
	return jwt.IsSuperAdminRole(roleNames)
}

// permissionLoadMiddleware 实时或基于 L2 缓存校验用户状态和有效角色，再加载可缓存的按钮权限。
func permissionLoadMiddleware(svcCtx *svc.ServiceContext, contractRuntime *ContractRuntime) func(http.HandlerFunc) http.HandlerFunc {
	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			ctx := r.Context()
			claims := pkgmiddleware.FromClaims(ctx)
			if claims == nil {
				next(w, r)
				return
			}
			// 契约声明精确权限路由读取实时精确权限。
			requireExactPerms := contractRuntime.IsExactPermission(r)
			nextCtx, httpStatus, codeErr := resolveIdentityAndPermissions(ctx, svcCtx, claims, requireExactPerms)
			if codeErr != nil {
				response.FailJsonWithStatus(ctx, w, httpStatus, codeErr.GetCode(), codeErr.GetMsg())
				return
			}
			next(w, r.WithContext(nextCtx))
		}
	}
}

func resolveIdentityAndPermissions(
	ctx context.Context,
	svcCtx *svc.ServiceContext,
	claims *jwt.BladeClaims,
	exact bool,
) (context.Context, int, *xerr.CodeError) {
	if svcCtx == nil || isClientNil(svcCtx.SystemClient) {
		return ctx, http.StatusServiceUnavailable, xerr.NewCodeError(xerr.ServiceUnavailable, "权限服务暂不可用")
	}

	if exact {
		identity, err := svcCtx.SystemClient.GetUser(ctx, &systemv1.GetUserRequest{
			UserId:       claims.UserID,
			IdentityOnly: false,
		})
		if err != nil {
			code := status.Code(err)
			if code == codes.NotFound || code == codes.PermissionDenied || code == codes.Unauthenticated {
				return ctx, http.StatusForbidden, xerr.NewCodeError(xerr.Forbidden, "账号不可用或权限已变更")
			}
			return ctx, http.StatusServiceUnavailable, xerr.NewCodeError(xerr.ServiceUnavailable, "权限服务暂不可用")
		}
		user := identity.GetUser()
		if user == nil || user.Id != claims.UserID || user.TenantId != claims.TenantID || user.Status != 1 {
			return ctx, http.StatusForbidden, xerr.NewCodeError(xerr.Forbidden, "用户身份已失效")
		}
		current := *claims
		current.RoleID = user.RoleId
		current.RoleName = strings.Join(identity.Roles, ",")
		current.DeptID = user.DeptId
		current.Account = user.Account
		current.UserName = user.Name
		ctx = jwt.WithClaims(ctx, &current)
		ctx = pkgmiddleware.WithPermissions(ctx, identity.GetPermissions())
		ctx = context.WithValue(ctx, exactPermsLoadedKey{}, true)
		ctx = context.WithValue(ctx, identityPermsLoadedKey{}, true)
		return ctx, 0, nil
	}

	loadIdentity := func(loadCtx context.Context) (svc.UserIdentitySnapshot, error) {
		identity, rpcErr := svcCtx.SystemClient.GetUser(loadCtx, &systemv1.GetUserRequest{
			UserId:       claims.UserID,
			IdentityOnly: true,
		})
		if rpcErr != nil {
			if status.Code(rpcErr) == codes.NotFound {
				return svc.UserIdentitySnapshot{}, cache.ErrNotFound
			}
			return svc.UserIdentitySnapshot{}, rpcErr
		}
		user := identity.GetUser()
		if user == nil {
			return svc.UserIdentitySnapshot{}, nil
		}
		return svc.UserIdentitySnapshot{
			ID:       user.Id,
			TenantID: user.TenantId,
			Account:  user.Account,
			Name:     user.Name,
			RoleID:   user.RoleId,
			RoleName: strings.Join(identity.Roles, ","),
			DeptID:   user.DeptId,
			Status:   user.Status,
		}, nil
	}

	tenantScope := strings.TrimSpace(claims.TenantID)
	var snap svc.UserIdentitySnapshot
	var idErr error
	if svcCtx.UserIdentityCache != nil && tenantScope != "" && claims.UserID > 0 {
		snap, idErr = svcCtx.UserIdentityCache.GetOrLoadInScopeWithGeneration(
			ctx,
			tenantScope,
			strconv.FormatInt(claims.UserID, 10),
			svcCtx.UserIdentityCache.DefaultTTL,
			loadIdentity,
		)
	} else {
		snap, idErr = loadIdentity(ctx)
	}
	if idErr != nil {
		code := status.Code(idErr)
		if errors.Is(idErr, cache.ErrNotFound) || code == codes.NotFound || code == codes.PermissionDenied || code == codes.Unauthenticated {
			return ctx, http.StatusForbidden, xerr.NewCodeError(xerr.Forbidden, "账号不可用或权限已变更")
		}
		return ctx, http.StatusServiceUnavailable, xerr.NewCodeError(xerr.ServiceUnavailable, "权限服务暂不可用")
	}
	if snap.ID != claims.UserID || snap.TenantID != claims.TenantID || snap.Status != 1 {
		return ctx, http.StatusForbidden, xerr.NewCodeError(xerr.Forbidden, "用户身份已失效")
	}

	current := *claims
	current.RoleID = snap.RoleID
	current.RoleName = snap.RoleName
	current.DeptID = snap.DeptID
	current.Account = snap.Account
	current.UserName = snap.Name
	ctx = jwt.WithClaims(ctx, &current)

	if !isSuperAdmin(current.RoleName) {
		permKey := fmt.Sprintf("%d:%s", current.UserID, current.RoleID)
		loader := func(loadCtx context.Context) ([]string, error) {
			rpcResp, rpcErr := svcCtx.SystemClient.GetUserRoutes(loadCtx, &systemv1.GetUserRoutesRequest{
				UserId:  current.UserID,
				RoleIds: current.RoleID,
			})
			if rpcErr != nil {
				return nil, rpcErr
			}
			if rpcResp == nil || rpcResp.GetButtons() == nil {
				return []string{}, nil
			}
			return rpcResp.GetButtons(), nil
		}
		var perms []string
		var loadErr error
		if svcCtx.PermCache != nil && strings.TrimSpace(current.TenantID) != "" {
			if svcCtx.PermCache.Service != "" && svcCtx.PermCache.Domain != "" {
				perms, loadErr = svcCtx.PermCache.GetOrLoadInScope(
					ctx,
					strings.TrimSpace(current.TenantID),
					permKey,
					svcCtx.PermCache.DefaultTTL,
					loader,
				)
			} else {
				legacyKey := fmt.Sprintf("%s:%s", current.TenantID, permKey)
				perms, loadErr = svcCtx.PermCache.GetOrLoad(ctx, legacyKey, svcCtx.PermCache.DefaultTTL, loader)
			}
		} else {
			perms, loadErr = loader(ctx)
		}
		if loadErr != nil {
			return ctx, http.StatusServiceUnavailable, xerr.NewCodeError(xerr.ServiceUnavailable, "权限服务暂不可用")
		}
		ctx = pkgmiddleware.WithPermissions(ctx, perms)
	}
	ctx = context.WithValue(ctx, identityPermsLoadedKey{}, true)
	return ctx, 0, nil
}

// gatewayRateLimitKey 构造防伪造的网关限流键提取器：
// 仅在直连对端属于 TrustedProxyCIDRs 时采信 X-Forwarded-For；
// 公开支付通知路径统一归并到固定前缀，防止通过随机渠道、商户号或伪造租户头绕过限流。
func gatewayRateLimitKey(svcCtx *svc.ServiceContext, contractRuntime *ContractRuntime) func(r *http.Request) string {
	return func(r *http.Request) string {
		var clientIP string
		if contractRuntime != nil {
			clientIP = contractRuntime.clientIP(r)
		} else {
			var trustedProxies []string
			if svcCtx != nil {
				trustedProxies = svcCtx.Config.TrustedProxyCIDRs
			}
			clientIP = emailClientIP(r, trustedProxies)
		}
		if clientIP == "" {
			clientIP = "unknown"
		}
		if group := contractRuntime.RateLimitGroup(r); group != "" {
			return group + ":" + clientIP
		}
		tenantID := tenant.DefaultTenantID
		if claims := jwt.FromClaims(r.Context()); claims != nil && strings.TrimSpace(claims.TenantID) != "" {
			tenantID = strings.TrimSpace(claims.TenantID)
		} else if explicit, ok := tenant.ExplicitFromTenant(r.Context()); ok {
			tenantID = explicit
		}
		return tenantID + ":" + metrics.NormalizePath(r.URL.Path) + ":" + clientIP
	}
}

// requireWritePerm 为管理写接口绑定细粒度 RBAC 权限码校验。
// 超级管理员（administrator/admin）直接豁免，非超管角色通过 pkgmiddleware.RequirePermissions 校验权限码。
func requireWritePerm(requiredPerms ...string) func(http.HandlerFunc) http.HandlerFunc {
	return pkgmiddleware.RequirePermissions(requiredPerms...)
}
