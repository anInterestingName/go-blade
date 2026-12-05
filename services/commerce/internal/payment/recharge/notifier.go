// Package recharge 实现退款审核待办/结果跨服务通知与 24 小时低频幂等补偿扫描。
package recharge

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const (
	inboxEventRefundPending = "PAYMENT_REFUND_PENDING"
	inboxEventRefundResult  = "PAYMENT_REFUND_RESULT"
	inboxBizTypeRefund      = "PAYMENT_REFUND"
	inboxActionStatusOpen   = "OPEN"
	inboxActionStatusInfo   = "INFO"

	notifyRPCTimeout               = 3 * time.Second
	refundNotifyCompensateWindow   = 24 * time.Hour
	refundNotifyCompensateInterval = 2 * time.Minute
	refundNotifyCompensateBatch    = 100
)

// NotificationRecipientResolver 解析租户内具备指定精确权限的活跃通知接收人。
type NotificationRecipientResolver interface {
	ResolveNotificationRecipients(ctx context.Context, in *systemv1.ResolveNotificationRecipientsRequest, opts ...grpc.CallOption) (*systemv1.ResolveNotificationRecipientsResponse, error)
}

// DeskInboxClient 封装工作台定向通知投递与单据批量消红点机器契约。
type DeskInboxClient interface {
	SendTargetedNotification(ctx context.Context, in *deskv1.SendTargetedNotificationRequest, opts ...grpc.CallOption) (*deskv1.SendTargetedNotificationResponse, error)
	ResolveInboxByBiz(ctx context.Context, in *deskv1.ResolveInboxByBizRequest, opts ...grpc.CallOption) (*deskv1.ResolveInboxByBizResponse, error)
}

// DeskRefundNotifier 通过 System 与 Desk 机器 RPC 实现退款待办投递、全员消红点与买家结果通知。
type DeskRefundNotifier struct {
	Tenant     string
	Recipients NotificationRecipientResolver
	Desk       DeskInboxClient
	Timeout    time.Duration
}

// NewDeskRefundNotifier 构造跨服务退款通知器；任一必需客户端缺失时返回 nil，避免干扰单机或最小启动模式。
func NewDeskRefundNotifier(tenantID string, recipients NotificationRecipientResolver, desk DeskInboxClient) RefundNotifier {
	cleanTenant := strings.TrimSpace(tenantID)
	if cleanTenant == "" || recipients == nil || desk == nil {
		return nil
	}
	return DeskRefundNotifier{
		Tenant:     cleanTenant,
		Recipients: recipients,
		Desk:       desk,
		Timeout:    notifyRPCTimeout,
	}
}

// NotifyRefundPending 查询具备退款审核权限的租户运营并投递脱敏待办通知；失败仅记录告警，绝不阻塞主事务。
func (n DeskRefundNotifier) NotifyRefundPending(ctx context.Context, refundID snowflake.ID, order *v1.AdminRechargeOrder, _ *v1.RechargeRefund) {
	if n.Tenant == "" || n.Recipients == nil || n.Desk == nil || refundID <= 0 {
		return
	}
	callCtx, cancel := machineNotifyContext(ctx, n.Tenant, n.timeout())
	defer cancel()

	resolved, err := n.Recipients.ResolveNotificationRecipients(callCtx, &systemv1.ResolveNotificationRecipientsRequest{
		TenantId:   n.Tenant,
		Permission: v1.PermissionRechargeRefund,
	})
	if err != nil {
		logx.WithContext(callCtx).Errorw("解析充值退款审核通知接收人失败",
			logx.Field("refund_id", refundID.String()),
			logx.Field("reason", errorCategory(err)))
		return
	}
	recipientIDs := resolved.GetUserIds()
	if len(recipientIDs) == 0 {
		return
	}

	var amountFen, points int64
	if ord := order.GetOrder(); ord != nil {
		amountFen, _ = strconv.ParseInt(ord.GetAmountFen(), 10, 64)
		points, _ = strconv.ParseInt(ord.GetPoints(), 10, 64)
	}
	_, err = n.Desk.SendTargetedNotification(callCtx, &deskv1.SendTargetedNotificationRequest{
		TenantId:         n.Tenant,
		RecipientUserIds: recipientIDs,
		EventType:        inboxEventRefundPending,
		BizType:          inboxBizTypeRefund,
		BizId:            refundID.Int64(),
		Title:            "有新的充值退款申请待审核",
		Summary:          buildPendingRefundSummary(amountFen, points),
		ActionUrl:        "/commerce/orders?tab=refund-review&refund_id=" + refundID.String(),
		ActionStatus:     inboxActionStatusOpen,
	})
	if err != nil {
		logx.WithContext(callCtx).Errorw("投递充值退款待审核通知失败",
			logx.Field("refund_id", refundID.String()),
			logx.Field("recipient_count", len(recipientIDs)),
			logx.Field("reason", errorCategory(err)))
	}
}

// NotifyRefundResolved 在买家撤销或运营审批闭环后先全员消红点，并在审批通过/驳回时向买家投递结果通知。
func (n DeskRefundNotifier) NotifyRefundResolved(
	ctx context.Context,
	refundID, rechargeID, buyerID snowflake.ID,
	amountFen, points int64,
	handleResult string,
	handledBy int64,
	handledByName, reviewNote string,
) {
	if n.Tenant == "" || n.Desk == nil || refundID <= 0 {
		return
	}
	callCtx, cancel := machineNotifyContext(ctx, n.Tenant, n.timeout())
	defer cancel()

	if _, err := n.Desk.ResolveInboxByBiz(callCtx, &deskv1.ResolveInboxByBizRequest{
		TenantId:      n.Tenant,
		BizType:       inboxBizTypeRefund,
		BizId:         refundID.Int64(),
		HandledBy:     handledBy,
		HandledByName: handledByName,
		HandleResult:  handleResult,
	}); err != nil {
		logx.WithContext(callCtx).Errorw("归档充值退款待办通知失败",
			logx.Field("refund_id", refundID.String()),
			logx.Field("handle_result", handleResult),
			logx.Field("reason", errorCategory(err)))
	}

	if (handleResult != "APPROVED" && handleResult != "REJECTED") || buyerID <= 0 {
		return
	}
	title, summary := buildBuyerRefundResultMessage(handleResult, amountFen, points, reviewNote)
	actionURL := "/commerce/my-assets"
	if rechargeID > 0 {
		actionURL += "?recharge_id=" + rechargeID.String()
	}
	if _, err := n.Desk.SendTargetedNotification(callCtx, &deskv1.SendTargetedNotificationRequest{
		TenantId:         n.Tenant,
		RecipientUserIds: []int64{buyerID.Int64()},
		EventType:        inboxEventRefundResult,
		BizType:          inboxBizTypeRefund,
		BizId:            refundID.Int64(),
		Title:            title,
		Summary:          summary,
		ActionUrl:        actionURL,
		ActionStatus:     inboxActionStatusInfo,
	}); err != nil {
		logx.WithContext(callCtx).Errorw("投递买家充值退款结果通知失败",
			logx.Field("refund_id", refundID.String()),
			logx.Field("handle_result", handleResult),
			logx.Field("reason", errorCategory(err)))
	}
}

func (n DeskRefundNotifier) timeout() time.Duration {
	if n.Timeout > 0 {
		return n.Timeout
	}
	return notifyRPCTimeout
}

// machineNotifyContext 剥离请求取消与用户身份上下文，确保出站机器 RPC 不携带任何用户 Claims 或用户 Metadata。
func machineNotifyContext(ctx context.Context, tenantID string, timeout time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	base := context.WithoutCancel(ctx)
	base = jwt.WithClaims(base, nil)
	base = metadata.NewOutgoingContext(base, nil)
	if tenantID != "" {
		base = tenant.WithTenant(base, tenantID)
	}
	return context.WithTimeout(base, timeout)
}

func formatFenYuan(amountFen int64) string {
	sign := ""
	if amountFen < 0 {
		sign = "-"
		amountFen = -amountFen
	}
	return fmt.Sprintf("%s%d.%02d", sign, amountFen/100, amountFen%100)
}

func buildPendingRefundSummary(amountFen, points int64) string {
	if amountFen > 0 || points > 0 {
		return fmt.Sprintf("买家已提交充值退款申请（充值 ¥%s，对应 %d 积分），请及时核对处理。", formatFenYuan(amountFen), points)
	}
	return "买家已提交充值退款申请，请及时核对处理。"
}

func buildBuyerRefundResultMessage(handleResult string, amountFen, points int64, reviewNote string) (string, string) {
	amountText := ""
	if amountFen > 0 || points > 0 {
		amountText = fmt.Sprintf("（充值 ¥%s，对应 %d 积分）", formatFenYuan(amountFen), points)
	}
	if handleResult == "APPROVED" {
		return "充值退款申请已审核通过", fmt.Sprintf("您的充值退款申请%s已审核通过，正在原路退回。", amountText)
	}
	note := strings.TrimSpace(reviewNote)
	if note == "" {
		return "充值退款申请未通过审核", fmt.Sprintf("您的充值退款申请%s未通过审核。", amountText)
	}
	return "充值退款申请未通过审核", fmt.Sprintf("您的充值退款申请%s未通过审核，说明：%s", amountText, note)
}

func (s Service) runRefundNotifyCompensateLoop(ctx context.Context) {
	ticker := time.NewTicker(refundNotifyCompensateInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		callCtx, session := s.systemSession(ctx)
		if err := s.compensatePendingRefundNotifications(callCtx, session); err != nil && ctx.Err() == nil {
			logx.WithContext(callCtx).Errorw("充值退款待审核通知补偿扫描失败", logx.Field("reason", errorCategory(err)))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// CompensatePendingRefundNotifications 扫描创建时间在 24 小时内且仍处于 PENDING_REVIEW 的用户退款申请并幂等补发通知。
func (s Service) CompensatePendingRefundNotifications(ctx context.Context) error {
	if s.RefundNotifier == nil || s.Configuration.DB == nil || s.Configuration.Tenant == "" {
		return nil
	}
	callCtx, session := s.systemSession(ctx)
	return s.compensatePendingRefundNotifications(callCtx, session)
}

func (s Service) compensatePendingRefundNotifications(ctx context.Context, session *domain.Session) error {
	if s.RefundNotifier == nil || session == nil || session.DB == nil {
		return nil
	}
	cutoff := domain.Now().Add(-refundNotifyCompensateWindow)
	for offset := 0; ; offset += refundNotifyCompensateBatch {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var rows []reviewJoinedRow
		if err := reviewJoinedBaseQuery(session).
			Where("f.state = 'PENDING_REVIEW' AND f.initiator_type = 'USER' AND f.create_time >= ?", cutoff).
			Select(reviewSelectColumns()).
			Order("f.create_time ASC, f.id ASC").
			Offset(offset).
			Limit(refundNotifyCompensateBatch).
			Find(&rows).Error; err != nil {
			return err
		}
		for _, pair := range rows {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			ord := pair.toOrderRow()
			ref := pair.toRefundRow()
			view := ref.view(ord)
			s.RefundNotifier.NotifyRefundPending(ctx, ref.ID, ord.adminView([]*v1.RechargeRefund{view}), view)
		}
		if len(rows) < refundNotifyCompensateBatch {
			return nil
		}
	}
}
