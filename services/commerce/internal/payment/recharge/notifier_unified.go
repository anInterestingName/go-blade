package recharge

import (
	"context"
	"strconv"
	"strings"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	notifEventRefundPending  = "commerce.refund.pending"
	notifEventRefundResult   = "commerce.refund.result"
	notifEventDirectFallback = "commerce.direct_purchase.fallback"
	notifSourceService       = "commerce"
	notifPriorityP1          = "P1"
)

// NotificationDispatcher 封装统一通知中台 DispatchEvent 机器契约。
type NotificationDispatcher interface {
	DispatchEvent(ctx context.Context, in *notificationv1.DispatchEventRequest, opts ...grpc.CallOption) (*notificationv1.DispatchEventResponse, error)
}

// UnifiedRefundNotifier 通过统一通知中台 NotificationService.DispatchEvent 投递退款相关通知，
// 协同待办归档（ResolveInboxByBiz）保持低延迟直调；当上游暂未支持 DispatchEvent（Unimplemented）时平滑回退旧路径。
type UnifiedRefundNotifier struct {
	Tenant     string
	Dispatcher NotificationDispatcher
	Desk       DeskInboxClient
	Fallback   RefundNotifier
	Timeout    time.Duration
}

// NewUnifiedRefundNotifier 构造统一通知中台退款通知器；必需依赖缺失时安全回退至 legacy 或返回 nil。
func NewUnifiedRefundNotifier(tenantID string, dispatcher NotificationDispatcher, desk DeskInboxClient, fallback RefundNotifier) RefundNotifier {
	cleanTenant := strings.TrimSpace(tenantID)
	if cleanTenant == "" {
		return nil
	}
	if dispatcher == nil {
		return fallback
	}
	return UnifiedRefundNotifier{
		Tenant:     cleanTenant,
		Dispatcher: dispatcher,
		Desk:       desk,
		Fallback:   fallback,
		Timeout:    notifyRPCTimeout,
	}
}

// UsesUnifiedNotification 标识该通知器已接入统一通知中台 DispatchEvent 路径。
func (n UnifiedRefundNotifier) UsesUnifiedNotification() bool {
	return n.Dispatcher != nil
}

func (n UnifiedRefundNotifier) timeout() time.Duration {
	if n.Timeout > 0 {
		return n.Timeout
	}
	return notifyRPCTimeout
}

// checkedRefundNotifier 提供带真实投递结果返回值的待办通知能力，供 24h 补偿扫描仅在成功时写入去重缓存。
type checkedRefundNotifier interface {
	notifyRefundPendingChecked(ctx context.Context, refundID snowflake.ID, order *v1.AdminRechargeOrder, refund *v1.RechargeRefund) bool
	notifyManualConfirmRequiredChecked(ctx context.Context, refundID snowflake.ID, order *v1.AdminRechargeOrder, refund *v1.RechargeRefund) bool
}

// NotifyRefundPending 向具备退款审批权限的运营投递 commerce.refund.pending 统一事件。
func (n UnifiedRefundNotifier) NotifyRefundPending(ctx context.Context, refundID snowflake.ID, order *v1.AdminRechargeOrder, refund *v1.RechargeRefund) {
	_ = n.notifyRefundPendingChecked(ctx, refundID, order, refund)
}

func (n UnifiedRefundNotifier) notifyRefundPendingChecked(ctx context.Context, refundID snowflake.ID, order *v1.AdminRechargeOrder, refund *v1.RechargeRefund) bool {
	if n.Tenant == "" || n.Dispatcher == nil || refundID <= 0 {
		return false
	}
	var amountFen, points int64
	if ord := order.GetOrder(); ord != nil {
		amountFen, _ = strconv.ParseInt(ord.GetAmountFen(), 10, 64)
		points, _ = strconv.ParseInt(ord.GetPoints(), 10, 64)
	}
	callCtx, cancel := machineNotifyContext(ctx, n.Tenant, n.timeout())
	defer cancel()

	_, err := n.Dispatcher.DispatchEvent(callCtx, &notificationv1.DispatchEventRequest{
		TenantId:       n.Tenant,
		IdempotencyKey: "refund_pending:" + refundID.String(),
		EventCode:      notifEventRefundPending,
		SourceService:  notifSourceService,
		BizType:        inboxBizTypeRefund,
		BizId:          refundID.Int64(),
		Priority:       notifPriorityP1,
		Audience: &notificationv1.NotificationAudience{
			Permission: v1.PermissionRechargeRefund,
		},
		Vars: map[string]string{
			"refund_id":      refundID.String(),
			"amount_yuan":    formatFenYuan(amountFen),
			"points_yuan":    formatFenYuan(points),
			"manual_confirm": "false",
		},
		ActionUrl:    "/commerce/orders?tab=refund-review&refund_id=" + refundID.String(),
		ActionStatus: inboxActionStatusOpen,
	})
	if err != nil {
		if status.Code(err) == codes.Unimplemented && n.Fallback != nil {
			if fb, ok := n.Fallback.(checkedRefundNotifier); ok {
				return fb.notifyRefundPendingChecked(ctx, refundID, order, refund)
			}
			n.Fallback.NotifyRefundPending(ctx, refundID, order, refund)
			return false
		}
		rechargeNotifierLogger.Error(callCtx, "统一通知中台投递退款待审核事件失败",
			logger.Event("commerce.refund.notify.dispatch_pending_failed"),
			logger.String("refund_id", refundID.String()),
			logger.String("reason", errorCategory(err)),
		)
		return false
	}
	return true
}

// NotifyRefundResolved 低延迟归档运营待办，并在审批通过/驳回时经 DispatchEvent 投递 commerce.refund.result。
func (n UnifiedRefundNotifier) NotifyRefundResolved(
	ctx context.Context,
	refundID, rechargeID, buyerID snowflake.ID,
	amountFen, points int64,
	handleResult string,
	handledBy int64,
	handledByName, reviewNote string,
) {
	if n.Tenant == "" || refundID <= 0 {
		return
	}
	callCtx, cancel := machineNotifyContext(ctx, n.Tenant, n.timeout())
	defer cancel()

	if n.Desk != nil {
		if _, err := n.Desk.ResolveInboxByBiz(callCtx, &deskv1.ResolveInboxByBizRequest{
			TenantId:      n.Tenant,
			BizType:       inboxBizTypeRefund,
			BizId:         refundID.Int64(),
			HandledBy:     handledBy,
			HandledByName: handledByName,
			HandleResult:  handleResult,
		}); err != nil {
			rechargeNotifierLogger.Error(callCtx, "归档充值退款待办通知失败",
				logger.Event("commerce.refund.notify.resolve_inbox_failed"),
				logger.String("refund_id", refundID.String()),
				logger.String("handle_result", handleResult),
				logger.String("reason", errorCategory(err)),
			)
		}
	}

	if (handleResult != "APPROVED" && handleResult != "REJECTED") || buyerID <= 0 || n.Dispatcher == nil {
		return
	}
	actionURL := "/commerce/my-assets"
	if rechargeID > 0 {
		actionURL += "?recharge_id=" + rechargeID.String()
	}
	vars := map[string]string{
		"refund_id":   refundID.String(),
		"amount_yuan": formatFenYuan(amountFen),
		"points_yuan": formatFenYuan(points),
		"result":      handleResult,
	}
	if rechargeID > 0 {
		vars["recharge_id"] = rechargeID.String()
	}
	if note := strings.TrimSpace(reviewNote); note != "" {
		vars["review_note"] = note
	}
	_, err := n.Dispatcher.DispatchEvent(callCtx, &notificationv1.DispatchEventRequest{
		TenantId:       n.Tenant,
		IdempotencyKey: "refund_result:" + refundID.String() + ":" + handleResult,
		EventCode:      notifEventRefundResult,
		SourceService:  notifSourceService,
		BizType:        inboxBizTypeRefund,
		BizId:          refundID.Int64(),
		Priority:       notifPriorityP1,
		Audience: &notificationv1.NotificationAudience{
			UserIds: []int64{buyerID.Int64()},
		},
		Vars:         vars,
		ActionUrl:    actionURL,
		ActionStatus: inboxActionStatusInfo,
	})
	if err != nil {
		if status.Code(err) == codes.Unimplemented && n.Fallback != nil {
			n.Fallback.NotifyRefundResolved(ctx, refundID, rechargeID, buyerID, amountFen, points, handleResult, handledBy, handledByName, reviewNote)
			return
		}
		rechargeNotifierLogger.Error(callCtx, "统一通知中台投递退款结果事件失败",
			logger.Event("commerce.refund.notify.dispatch_result_failed"),
			logger.String("refund_id", refundID.String()),
			logger.String("handle_result", handleResult),
			logger.String("reason", errorCategory(err)),
		)
	}
}

// NotifyManualConfirmRequired 向运营投递需人工核实的 commerce.refund.pending 统一事件（manual_confirm=true）。
func (n UnifiedRefundNotifier) NotifyManualConfirmRequired(ctx context.Context, refundID snowflake.ID, order *v1.AdminRechargeOrder, refund *v1.RechargeRefund) {
	_ = n.notifyManualConfirmRequiredChecked(ctx, refundID, order, refund)
}

func (n UnifiedRefundNotifier) notifyManualConfirmRequiredChecked(ctx context.Context, refundID snowflake.ID, order *v1.AdminRechargeOrder, refund *v1.RechargeRefund) bool {
	if n.Tenant == "" || n.Dispatcher == nil || refundID <= 0 {
		return false
	}
	var amountFen, points int64
	if ord := order.GetOrder(); ord != nil {
		amountFen, _ = strconv.ParseInt(ord.GetAmountFen(), 10, 64)
		points, _ = strconv.ParseInt(ord.GetPoints(), 10, 64)
	}
	callCtx, cancel := machineNotifyContext(ctx, n.Tenant, n.timeout())
	defer cancel()

	_, err := n.Dispatcher.DispatchEvent(callCtx, &notificationv1.DispatchEventRequest{
		TenantId:       n.Tenant,
		IdempotencyKey: "refund_manual_pending:" + refundID.String(),
		EventCode:      notifEventRefundPending,
		SourceService:  notifSourceService,
		BizType:        inboxBizTypeRefundManual,
		BizId:          refundID.Int64(),
		Priority:       notifPriorityP1,
		Audience: &notificationv1.NotificationAudience{
			Permission: v1.PermissionRechargeRefund,
		},
		Vars: map[string]string{
			"refund_id":      refundID.String(),
			"amount_yuan":    formatFenYuan(amountFen),
			"points_yuan":    formatFenYuan(points),
			"manual_confirm": "true",
		},
		ActionUrl:    "/commerce/orders?tab=refund-review&refund_id=" + refundID.String(),
		ActionStatus: inboxActionStatusOpen,
	})
	if err != nil {
		if status.Code(err) == codes.Unimplemented && n.Fallback != nil {
			if fb, ok := n.Fallback.(checkedRefundNotifier); ok {
				return fb.notifyManualConfirmRequiredChecked(ctx, refundID, order, refund)
			}
			n.Fallback.NotifyManualConfirmRequired(ctx, refundID, order, refund)
			return false
		}
		rechargeNotifierLogger.Error(callCtx, "统一通知中台投递待人工核实退款事件失败",
			logger.Event("commerce.refund.notify.dispatch_manual_pending_failed"),
			logger.String("refund_id", refundID.String()),
			logger.String("reason", errorCategory(err)),
		)
		return false
	}
	return true
}

// NotifyManualRefundResolved 低延迟归档人工核实待办，并经 DispatchEvent 投递最终退款结果。
func (n UnifiedRefundNotifier) NotifyManualRefundResolved(
	ctx context.Context,
	refundID, rechargeID, buyerID snowflake.ID,
	amountFen, points int64,
	outcome string,
	handledBy int64,
	handledByName string,
) {
	if n.Tenant == "" || refundID <= 0 {
		return
	}
	callCtx, cancel := machineNotifyContext(ctx, n.Tenant, n.timeout())
	defer cancel()

	if n.Desk != nil {
		if _, err := n.Desk.ResolveInboxByBiz(callCtx, &deskv1.ResolveInboxByBizRequest{
			TenantId:      n.Tenant,
			BizType:       inboxBizTypeRefundManual,
			BizId:         refundID.Int64(),
			HandledBy:     handledBy,
			HandledByName: handledByName,
			HandleResult:  outcome,
		}); err != nil {
			rechargeNotifierLogger.Error(callCtx, "归档充值退款人工核实待办通知失败",
				logger.Event("commerce.refund.notify.manual_resolve_inbox_failed"),
				logger.String("refund_id", refundID.String()),
				logger.String("outcome", outcome),
				logger.String("reason", errorCategory(err)),
			)
		}
	}

	if (outcome != "CONFIRMED_SUCCEEDED" && outcome != "CONFIRMED_FAILED") || buyerID <= 0 || n.Dispatcher == nil {
		return
	}
	actionURL := "/commerce/my-assets"
	if rechargeID > 0 {
		actionURL += "?recharge_id=" + rechargeID.String()
	}
	vars := map[string]string{
		"refund_id":   refundID.String(),
		"amount_yuan": formatFenYuan(amountFen),
		"points_yuan": formatFenYuan(points),
		"result":      outcome,
	}
	if rechargeID > 0 {
		vars["recharge_id"] = rechargeID.String()
	}
	_, err := n.Dispatcher.DispatchEvent(callCtx, &notificationv1.DispatchEventRequest{
		TenantId:       n.Tenant,
		IdempotencyKey: "refund_manual_result:" + refundID.String() + ":" + outcome,
		EventCode:      notifEventRefundResult,
		SourceService:  notifSourceService,
		BizType:        inboxBizTypeRefundManual,
		BizId:          refundID.Int64(),
		Priority:       notifPriorityP1,
		Audience: &notificationv1.NotificationAudience{
			UserIds: []int64{buyerID.Int64()},
		},
		Vars:         vars,
		ActionUrl:    actionURL,
		ActionStatus: inboxActionStatusInfo,
	})
	if err != nil {
		if status.Code(err) == codes.Unimplemented && n.Fallback != nil {
			n.Fallback.NotifyManualRefundResolved(ctx, refundID, rechargeID, buyerID, amountFen, points, outcome, handledBy, handledByName)
			return
		}
		rechargeNotifierLogger.Error(callCtx, "统一通知中台投递人工核实退款结果事件失败",
			logger.Event("commerce.refund.notify.dispatch_manual_result_failed"),
			logger.String("refund_id", refundID.String()),
			logger.String("outcome", outcome),
			logger.String("reason", errorCategory(err)),
		)
	}
}

// UnifiedDirectPurchaseNotifier 通过统一通知中台 DispatchEvent 向买家投递直购兜底转余额通知。
type UnifiedDirectPurchaseNotifier struct {
	Tenant     string
	Dispatcher NotificationDispatcher
	Fallback   DirectPurchaseNotifier
	Timeout    time.Duration
}

// NewUnifiedDirectPurchaseNotifier 构造直购兜底统一通知器；Dispatcher 缺失时安全回退 legacy 或返回 nil。
func NewUnifiedDirectPurchaseNotifier(tenantID string, dispatcher NotificationDispatcher, fallback DirectPurchaseNotifier) DirectPurchaseNotifier {
	cleanTenant := strings.TrimSpace(tenantID)
	if cleanTenant == "" {
		return nil
	}
	if dispatcher == nil {
		return fallback
	}
	return UnifiedDirectPurchaseNotifier{
		Tenant:     cleanTenant,
		Dispatcher: dispatcher,
		Fallback:   fallback,
		Timeout:    notifyRPCTimeout,
	}
}

func (n UnifiedDirectPurchaseNotifier) timeout() time.Duration {
	if n.Timeout > 0 {
		return n.Timeout
	}
	return notifyRPCTimeout
}

// NotifyDirectPurchaseFallback 投递 commerce.direct_purchase.fallback 强触达事件。
func (n UnifiedDirectPurchaseNotifier) NotifyDirectPurchaseFallback(ctx context.Context, outcome DirectFulfillOutcome) {
	if n.Tenant == "" || n.Dispatcher == nil || outcome.DirectID <= 0 || outcome.BuyerID <= 0 {
		return
	}
	product := strings.TrimSpace(outcome.ProductName)
	if product == "" {
		product = "商品购买"
	}
	callCtx, cancel := machineNotifyContext(ctx, n.Tenant, n.timeout())
	defer cancel()

	_, err := n.Dispatcher.DispatchEvent(callCtx, &notificationv1.DispatchEventRequest{
		TenantId:       n.Tenant,
		IdempotencyKey: "direct_fallback:" + outcome.DirectID.String(),
		EventCode:      notifEventDirectFallback,
		SourceService:  notifSourceService,
		BizType:        inboxBizTypeDirectFallback,
		BizId:          outcome.DirectID.Int64(),
		Priority:       notifPriorityP1,
		Audience: &notificationv1.NotificationAudience{
			UserIds: []int64{outcome.BuyerID.Int64()},
		},
		Vars: map[string]string{
			"direct_id":    outcome.DirectID.String(),
			"product_name": product,
			"amount_yuan":  formatFenYuan(outcome.CashAmountFen),
			"reason_text":  directFallbackReasonText(outcome.FallbackReason),
		},
		ActionUrl:    "/commerce/my-orders?view=direct&id=" + outcome.DirectID.String(),
		ActionStatus: inboxActionStatusInfo,
	})
	if err != nil {
		if status.Code(err) == codes.Unimplemented && n.Fallback != nil {
			n.Fallback.NotifyDirectPurchaseFallback(ctx, outcome)
			return
		}
		rechargeNotifierLogger.Error(callCtx, "统一通知中台投递直购兜底转余额事件失败",
			logger.Event("commerce.direct_fulfill.notify.dispatch_fallback_failed"),
			logger.String("direct_purchase_id", outcome.DirectID.String()),
			logger.String("fallback_reason", outcome.FallbackReason),
			logger.String("reason", errorCategory(err)),
		)
	}
}

// UsesUnifiedNotification 返回当前支付服务装配的通知器是否走统一通知中台 DispatchEvent 路径。
func (s Service) UsesUnifiedNotification() bool {
	if s.RefundNotifier == nil {
		return false
	}
	if u, ok := s.RefundNotifier.(interface{ UsesUnifiedNotification() bool }); ok {
		return u.UsesUnifiedNotification()
	}
	return false
}
