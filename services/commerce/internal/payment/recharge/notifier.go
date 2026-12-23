// Package recharge 实现退款审核待办/结果跨服务通知与 24 小时低频幂等补偿扫描。
package recharge

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
	"weak"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/riverqueue/river"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"gorm.io/gorm"
)

var rechargeNotifierLogger = logger.Component("commerce.payment.notifier")

const (
	inboxEventRefundPending          = "PAYMENT_REFUND_PENDING"
	inboxEventRefundResult           = "PAYMENT_REFUND_RESULT"
	inboxEventDirectPurchaseFallback = "DIRECT_PURCHASE_FALLBACK"
	inboxBizTypeRefund               = "PAYMENT_REFUND"
	inboxBizTypeRefundManual         = "PAYMENT_REFUND_MANUAL"
	inboxBizTypeDirectFallback       = "DIRECT_PURCHASE_FALLBACK"
	inboxActionStatusOpen            = "OPEN"
	inboxActionStatusInfo            = "INFO"

	notifyRPCTimeout                  = 3 * time.Second
	refundNotifyCompensateWindow      = 24 * time.Hour
	refundNotifyCompensateDedupWindow = time.Hour
	refundNotifyCompensateBatch       = 100

	// RefundNotifyCompensateRiverKind 是退款待审核通知 24 小时补偿在 River（river_commerce）中的唯一作业 Kind。
	RefundNotifyCompensateRiverKind = "commerce_refund_notify_compensate"
	// RefundNotifyCompensateTaskName 是退款待审核通知补偿在非 PostgreSQL 回退调度器中的任务名。
	RefundNotifyCompensateTaskName = "commerce-refund-notify-compensate"
	// DefaultRefundNotifyCompensateInterval 是退款待审核通知补偿的默认执行周期（2 分钟）。
	DefaultRefundNotifyCompensateInterval = 2 * time.Minute
	// RefundNotifyCompensateTimeout 是单轮退款待审核通知补偿的默认执行超时预算。
	RefundNotifyCompensateTimeout = 90 * time.Second
)

// RefundNotifyCompensateArgs 定义退款待审核通知 24 小时补偿周期作业的 River 参数载荷。
type RefundNotifyCompensateArgs struct{}

// Kind 返回退款待审核通知补偿作业在 River 中的唯一 Kind 标识。
func (RefundNotifyCompensateArgs) Kind() string {
	return RefundNotifyCompensateRiverKind
}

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
func (n DeskRefundNotifier) NotifyRefundPending(ctx context.Context, refundID snowflake.ID, order *v1.AdminRechargeOrder, refund *v1.RechargeRefund) {
	if n.Tenant == "" || n.Recipients == nil || n.Desk == nil || refundID <= 0 {
		return
	}
	recipientIDs, ok := n.resolvePendingRecipients(ctx)
	if !ok || len(recipientIDs) == 0 {
		return
	}
	_ = n.notifyRefundPendingTo(ctx, recipientIDs, refundID, order, refund)
}

func (n DeskRefundNotifier) resolvePendingRecipients(ctx context.Context) ([]int64, bool) {
	if n.Tenant == "" || n.Recipients == nil {
		return nil, false
	}
	callCtx, cancel := machineNotifyContext(ctx, n.Tenant, n.timeout())
	defer cancel()

	resolved, err := n.Recipients.ResolveNotificationRecipients(callCtx, &systemv1.ResolveNotificationRecipientsRequest{
		TenantId:   n.Tenant,
		Permission: v1.PermissionRechargeRefund,
	})
	if err != nil {
		rechargeNotifierLogger.Error(callCtx, "解析充值退款审核通知接收人失败",
			logger.Event("commerce.refund.notify.resolve_recipients_failed"),
			logger.String("reason", errorCategory(err)),
		)
		return nil, false
	}
	return resolved.GetUserIds(), true
}

func (n DeskRefundNotifier) notifyRefundPendingTo(ctx context.Context, recipientIDs []int64, refundID snowflake.ID, order *v1.AdminRechargeOrder, _ *v1.RechargeRefund) bool {
	if n.Tenant == "" || n.Desk == nil || refundID <= 0 || len(recipientIDs) == 0 {
		return false
	}
	callCtx, cancel := machineNotifyContext(ctx, n.Tenant, n.timeout())
	defer cancel()

	var amountFen, points int64
	if ord := order.GetOrder(); ord != nil {
		amountFen, _ = strconv.ParseInt(ord.GetAmountFen(), 10, 64)
		points, _ = strconv.ParseInt(ord.GetPoints(), 10, 64)
	}
	_, err := n.Desk.SendTargetedNotification(callCtx, &deskv1.SendTargetedNotificationRequest{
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
		rechargeNotifierLogger.Error(callCtx, "投递充值退款待审核通知失败",
			logger.Event("commerce.refund.notify.pending_failed"),
			logger.String("refund_id", refundID.String()),
			logger.Int("recipient_count", len(recipientIDs)),
			logger.String("reason", errorCategory(err)),
		)
		return false
	}
	return true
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
		rechargeNotifierLogger.Error(callCtx, "归档充值退款待办通知失败",
			logger.Event("commerce.refund.notify.resolve_inbox_failed"),
			logger.String("refund_id", refundID.String()),
			logger.String("handle_result", handleResult),
			logger.String("reason", errorCategory(err)),
		)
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
		rechargeNotifierLogger.Error(callCtx, "投递买家充值退款结果通知失败",
			logger.Event("commerce.refund.notify.buyer_result_failed"),
			logger.String("refund_id", refundID.String()),
			logger.String("handle_result", handleResult),
			logger.String("reason", errorCategory(err)),
		)
	}
}

// NotifyManualConfirmRequired 在易支付 V1 退款结果未确认进入 MANUAL_CONFIRM 后，
// 查询具备退款审批权限的租户运营并投递脱敏待人工核实待办（biz_type = PAYMENT_REFUND_MANUAL）。
func (n DeskRefundNotifier) NotifyManualConfirmRequired(ctx context.Context, refundID snowflake.ID, order *v1.AdminRechargeOrder, refund *v1.RechargeRefund) {
	if n.Tenant == "" || n.Recipients == nil || n.Desk == nil || refundID <= 0 {
		return
	}
	recipientIDs, ok := n.resolvePendingRecipients(ctx)
	if !ok || len(recipientIDs) == 0 {
		return
	}
	_ = n.notifyManualConfirmTo(ctx, recipientIDs, refundID, order, refund)
}

func (n DeskRefundNotifier) notifyManualConfirmTo(ctx context.Context, recipientIDs []int64, refundID snowflake.ID, order *v1.AdminRechargeOrder, _ *v1.RechargeRefund) bool {
	if n.Tenant == "" || n.Desk == nil || refundID <= 0 || len(recipientIDs) == 0 {
		return false
	}
	callCtx, cancel := machineNotifyContext(ctx, n.Tenant, n.timeout())
	defer cancel()

	var amountFen, points int64
	if ord := order.GetOrder(); ord != nil {
		amountFen, _ = strconv.ParseInt(ord.GetAmountFen(), 10, 64)
		points, _ = strconv.ParseInt(ord.GetPoints(), 10, 64)
	}
	_, err := n.Desk.SendTargetedNotification(callCtx, &deskv1.SendTargetedNotificationRequest{
		TenantId:         n.Tenant,
		RecipientUserIds: recipientIDs,
		EventType:        inboxEventRefundPending,
		BizType:          inboxBizTypeRefundManual,
		BizId:            refundID.Int64(),
		Title:            "有易支付退款单需人工核实",
		Summary:          buildManualConfirmSummary(amountFen, points),
		ActionUrl:        "/commerce/orders?tab=refund-review&refund_id=" + refundID.String(),
		ActionStatus:     inboxActionStatusOpen,
	})
	if err != nil {
		rechargeNotifierLogger.Error(callCtx, "投递充值退款待人工核实通知失败",
			logger.Event("commerce.refund.notify.manual_pending_failed"),
			logger.String("refund_id", refundID.String()),
			logger.Int("recipient_count", len(recipientIDs)),
			logger.String("reason", errorCategory(err)),
		)
		return false
	}
	return true
}

// NotifyManualRefundResolved 在运营完成人工核实结案后，先消除全员 PAYMENT_REFUND_MANUAL 待办红点，
// 再向买家发送独立 biz_type（PAYMENT_REFUND_MANUAL）的最终退款结果通知，避免覆盖初审通过通知。
func (n DeskRefundNotifier) NotifyManualRefundResolved(
	ctx context.Context,
	refundID, rechargeID, buyerID snowflake.ID,
	amountFen, points int64,
	outcome string,
	handledBy int64,
	handledByName string,
) {
	if n.Tenant == "" || n.Desk == nil || refundID <= 0 {
		return
	}
	callCtx, cancel := machineNotifyContext(ctx, n.Tenant, n.timeout())
	defer cancel()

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

	if (outcome != "CONFIRMED_SUCCEEDED" && outcome != "CONFIRMED_FAILED") || buyerID <= 0 {
		return
	}
	title, summary := buildBuyerManualRefundResultMessage(outcome, amountFen, points)
	actionURL := "/commerce/my-assets"
	if rechargeID > 0 {
		actionURL += "?recharge_id=" + rechargeID.String()
	}
	if _, err := n.Desk.SendTargetedNotification(callCtx, &deskv1.SendTargetedNotificationRequest{
		TenantId:         n.Tenant,
		RecipientUserIds: []int64{buyerID.Int64()},
		EventType:        inboxEventRefundResult,
		BizType:          inboxBizTypeRefundManual,
		BizId:            refundID.Int64(),
		Title:            title,
		Summary:          summary,
		ActionUrl:        actionURL,
		ActionStatus:     inboxActionStatusInfo,
	}); err != nil {
		rechargeNotifierLogger.Error(callCtx, "投递买家充值退款人工结案结果通知失败",
			logger.Event("commerce.refund.notify.manual_buyer_result_failed"),
			logger.String("refund_id", refundID.String()),
			logger.String("outcome", outcome),
			logger.String("reason", errorCategory(err)),
		)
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
		return fmt.Sprintf("买家已提交充值退款申请（实付 ¥%s，对应余额 ¥%s），请及时核对处理。", formatFenYuan(amountFen), formatFenYuan(points))
	}
	return "买家已提交充值退款申请，请及时核对处理。"
}

func buildBuyerRefundResultMessage(handleResult string, amountFen, points int64, reviewNote string) (string, string) {
	amountText := ""
	if amountFen > 0 || points > 0 {
		amountText = fmt.Sprintf("（实付 ¥%s，对应余额 ¥%s）", formatFenYuan(amountFen), formatFenYuan(points))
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

func buildManualConfirmSummary(amountFen, points int64) string {
	if amountFen > 0 || points > 0 {
		return fmt.Sprintf("易支付退款（实付 ¥%s，对应余额 ¥%s）单次提交后渠道未返回确定结果，请登录易支付商户后台核实实际退款状态并完成人工结案。", formatFenYuan(amountFen), formatFenYuan(points))
	}
	return "易支付退款单次提交后渠道未返回确定结果，请登录易支付商户后台核实实际退款状态并完成人工结案。"
}

func buildBuyerManualRefundResultMessage(outcome string, amountFen, points int64) (string, string) {
	amountText := ""
	if amountFen > 0 || points > 0 {
		amountText = fmt.Sprintf("（实付 ¥%s，对应余额 ¥%s）", formatFenYuan(amountFen), formatFenYuan(points))
	}
	if outcome == "CONFIRMED_SUCCEEDED" {
		return "充值退款已确认到账", fmt.Sprintf("您的充值退款%s已确认原路退回，请留意收款账户变动。", amountText)
	}
	return "充值退款未成功，余额已退回账户", fmt.Sprintf("您的充值退款%s未成功，原冻结余额已退回或恢复到账，如有疑问请联系客服。", amountText)
}

// RefundNotifyCompensateReady 返回当前支付服务是否满足退款待审核通知补偿的运行前提。
func (s Service) RefundNotifyCompensateReady() bool {
	return s.RefundNotifier != nil && s.Configuration.DB != nil && s.Configuration.Tenant != ""
}

// RegisterRefundNotifyCompensateWorker 将退款待审核通知 24 小时补偿扫描注册为 RiverRuntime 周期 Worker。
// 支持 RunOnStart=true、UniqueOpts 防重与任务超时控制；运行前提未就绪时返回 (false, nil)。
func (s Service) RegisterRefundNotifyCompensateWorker(rt *job.RiverRuntime, interval time.Duration) (bool, error) {
	if rt == nil || !s.RefundNotifyCompensateReady() {
		return false, nil
	}
	if interval <= 0 {
		interval = DefaultRefundNotifyCompensateInterval
	}
	timeout := RefundNotifyCompensateTimeout
	if interval < timeout && interval >= 5*time.Second {
		timeout = interval
	}
	uniquePeriod := interval
	if uniquePeriod < time.Second {
		uniquePeriod = time.Second
	}
	if err := job.AddRiverTask[RefundNotifyCompensateArgs](rt, s.CompensatePendingRefundNotifications, timeout); err != nil {
		return false, err
	}
	if err := rt.AddPeriodicInterval(interval, func() (river.JobArgs, *river.InsertOpts) {
		return RefundNotifyCompensateArgs{}, &river.InsertOpts{
			MaxAttempts: 3,
			UniqueOpts: river.UniqueOpts{
				ByPeriod: uniquePeriod,
				ByQueue:  true,
			},
		}
	}, &job.PeriodicJobOptions{
		ID:         RefundNotifyCompensateRiverKind,
		RunOnStart: true,
	}); err != nil {
		return false, err
	}
	return true, nil
}

type compensateDedupStateKey struct {
	db     weak.Pointer[gorm.DB]
	tenant string
}

type compensateDedupKey struct {
	state    string
	refundID snowflake.ID
}

type compensateDedupEntry struct {
	rowTime    time.Time
	notifiedAt time.Time
}

type compensateDedupCache struct {
	mu      sync.Mutex
	entries map[compensateDedupKey]compensateDedupEntry
}

var (
	compensateDedupMu       sync.Mutex
	compensateDedupRegistry = make(map[compensateDedupStateKey]*compensateDedupCache)
)

func getCompensateDedupCache(db *gorm.DB, tenantID string) *compensateDedupCache {
	key := compensateDedupStateKey{db: weak.Make(db), tenant: tenantID}
	compensateDedupMu.Lock()
	defer compensateDedupMu.Unlock()
	for k := range compensateDedupRegistry {
		if k.db.Value() == nil {
			delete(compensateDedupRegistry, k)
		}
	}
	c, ok := compensateDedupRegistry[key]
	if !ok {
		c = &compensateDedupCache{entries: make(map[compensateDedupKey]compensateDedupEntry)}
		compensateDedupRegistry[key] = c
	}
	return c
}

func (c *compensateDedupCache) prune(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, e := range c.entries {
		if now.Sub(e.notifiedAt) >= refundNotifyCompensateDedupWindow {
			delete(c.entries, k)
		}
	}
}

func (c *compensateDedupCache) shouldSkip(state string, refundID snowflake.ID, rowTime, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[compensateDedupKey{state: state, refundID: refundID}]
	if !ok {
		return false
	}
	return e.rowTime.Equal(rowTime) && now.Sub(e.notifiedAt) < refundNotifyCompensateDedupWindow
}

func (c *compensateDedupCache) mark(state string, refundID snowflake.ID, rowTime, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[compensateDedupKey{state: state, refundID: refundID}] = compensateDedupEntry{
		rowTime:    rowTime,
		notifiedAt: now,
	}
}

type batchRecipientRefundNotifier interface {
	resolvePendingRecipients(ctx context.Context) ([]int64, bool)
	notifyRefundPendingTo(ctx context.Context, recipientIDs []int64, refundID snowflake.ID, order *v1.AdminRechargeOrder, refund *v1.RechargeRefund) bool
	notifyManualConfirmTo(ctx context.Context, recipientIDs []int64, refundID snowflake.ID, order *v1.AdminRechargeOrder, refund *v1.RechargeRefund) bool
}

// CompensatePendingRefundNotifications 扫描创建时间在 24 小时内且仍处于 PENDING_REVIEW 的用户退款申请并幂等补发通知。
func (s Service) CompensatePendingRefundNotifications(ctx context.Context) error {
	if !s.RefundNotifyCompensateReady() {
		return nil
	}
	callCtx, session := s.systemSession(ctx)
	return s.compensatePendingRefundNotifications(callCtx, session)
}

func (s Service) compensatePendingRefundNotifications(ctx context.Context, session *domain.Session) error {
	if s.RefundNotifier == nil || session == nil || session.DB == nil {
		return nil
	}
	now := domain.Now()
	cutoff := now.Add(-refundNotifyCompensateWindow)
	cacheDB := s.Configuration.DB
	if cacheDB == nil {
		cacheDB = session.DB
	}
	cache := getCompensateDedupCache(cacheDB, session.Tenant)
	cache.prune(now)

	batchNotifier, hasBatchNotifier := s.RefundNotifier.(batchRecipientRefundNotifier)
	var (
		recipientsResolved bool
		recipientsOK       bool
		cachedRecipients   []int64
	)
	ensureRecipients := func() ([]int64, bool) {
		if !hasBatchNotifier {
			return nil, false
		}
		if !recipientsResolved {
			recipientsResolved = true
			cachedRecipients, recipientsOK = batchNotifier.resolvePendingRecipients(ctx)
		}
		return cachedRecipients, recipientsOK
	}

	// 1. Keyset 游标扫描 24h 内 PENDING_REVIEW + USER 申请。
	var (
		hasPendingCursor bool
		lastCreateTime   time.Time
		lastPendingID    snowflake.ID
	)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		q := reviewJoinedBaseQuery(session).
			Where("f.state = 'PENDING_REVIEW' AND f.initiator_type = 'USER' AND f.create_time >= ?", cutoff)
		if hasPendingCursor {
			q = q.Where("(f.create_time > ? OR (f.create_time = ? AND f.id > ?))", lastCreateTime, lastCreateTime, lastPendingID)
		}
		var rows []reviewJoinedRow
		if err := q.Select(reviewSelectColumns()).
			Order("f.create_time ASC, f.id ASC").
			Limit(refundNotifyCompensateBatch).
			Find(&rows).Error; err != nil {
			return err
		}
		for _, pair := range rows {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			lastCreateTime = pair.RefundCreateTime
			lastPendingID = pair.RefundID
			hasPendingCursor = true

			if cache.shouldSkip("PENDING_REVIEW", pair.RefundID, pair.RefundCreateTime, now) {
				continue
			}
			ord := pair.toOrderRow()
			ref := pair.toRefundRow()
			view := ref.view(ord)
			if hasBatchNotifier {
				recipients, ok := ensureRecipients()
				if !ok || len(recipients) == 0 {
					continue
				}
				if batchNotifier.notifyRefundPendingTo(ctx, recipients, ref.ID, ord.adminView([]*v1.RechargeRefund{view}), view) {
					cache.mark("PENDING_REVIEW", pair.RefundID, pair.RefundCreateTime, now)
				}
			} else if checked, ok := s.RefundNotifier.(checkedRefundNotifier); ok {
				if checked.notifyRefundPendingChecked(ctx, ref.ID, ord.adminView([]*v1.RechargeRefund{view}), view) {
					cache.mark("PENDING_REVIEW", pair.RefundID, pair.RefundCreateTime, now)
				}
			} else {
				s.RefundNotifier.NotifyRefundPending(ctx, ref.ID, ord.adminView([]*v1.RechargeRefund{view}), view)
				cache.mark("PENDING_REVIEW", pair.RefundID, pair.RefundCreateTime, now)
			}
		}
		if len(rows) < refundNotifyCompensateBatch {
			break
		}
	}

	// 2. Keyset 游标扫描 24h 内 MANUAL_CONFIRM 工单。
	var (
		hasManualCursor bool
		lastUpdateTime  time.Time
		lastManualID    snowflake.ID
	)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		q := reviewJoinedBaseQuery(session).
			Where("f.state = 'MANUAL_CONFIRM' AND f.update_time >= ?", cutoff)
		if hasManualCursor {
			q = q.Where("(f.update_time > ? OR (f.update_time = ? AND f.id > ?))", lastUpdateTime, lastUpdateTime, lastManualID)
		}
		var rows []reviewJoinedRow
		if err := q.Select(reviewSelectColumns()).
			Order("f.update_time ASC, f.id ASC").
			Limit(refundNotifyCompensateBatch).
			Find(&rows).Error; err != nil {
			return err
		}
		for _, pair := range rows {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			lastUpdateTime = pair.RefundUpdateTime
			lastManualID = pair.RefundID
			hasManualCursor = true

			if cache.shouldSkip("MANUAL_CONFIRM", pair.RefundID, pair.RefundUpdateTime, now) {
				continue
			}
			ord := pair.toOrderRow()
			ref := pair.toRefundRow()
			view := ref.view(ord)
			if hasBatchNotifier {
				recipients, ok := ensureRecipients()
				if !ok || len(recipients) == 0 {
					continue
				}
				if batchNotifier.notifyManualConfirmTo(ctx, recipients, ref.ID, ord.adminView([]*v1.RechargeRefund{view}), view) {
					cache.mark("MANUAL_CONFIRM", pair.RefundID, pair.RefundUpdateTime, now)
				}
			} else if checked, ok := s.RefundNotifier.(checkedRefundNotifier); ok {
				if checked.notifyManualConfirmRequiredChecked(ctx, ref.ID, ord.adminView([]*v1.RechargeRefund{view}), view) {
					cache.mark("MANUAL_CONFIRM", pair.RefundID, pair.RefundUpdateTime, now)
				}
			} else {
				s.RefundNotifier.NotifyManualConfirmRequired(ctx, ref.ID, ord.adminView([]*v1.RechargeRefund{view}), view)
				cache.mark("MANUAL_CONFIRM", pair.RefundID, pair.RefundUpdateTime, now)
			}
		}
		if len(rows) < refundNotifyCompensateBatch {
			return nil
		}
	}
}

// DeskDirectPurchaseNotifier 通过 Desk 机器 RPC 向未成交转余额买家推送站内通知与 SSE 事件。
type DeskDirectPurchaseNotifier struct {
	Tenant  string
	Desk    DeskInboxClient
	Timeout time.Duration
}

// NewDeskDirectPurchaseNotifier 构造未成交转余额买家定向通知器；Desk 客户端缺失时返回 nil。
func NewDeskDirectPurchaseNotifier(tenantID string, desk DeskInboxClient) DirectPurchaseNotifier {
	cleanTenant := strings.TrimSpace(tenantID)
	if cleanTenant == "" || desk == nil {
		return nil
	}
	return DeskDirectPurchaseNotifier{
		Tenant:  cleanTenant,
		Desk:    desk,
		Timeout: notifyRPCTimeout,
	}
}

func (n DeskDirectPurchaseNotifier) timeout() time.Duration {
	if n.Timeout > 0 {
		return n.Timeout
	}
	return notifyRPCTimeout
}

// NotifyDirectPurchaseFallback 在 FALLBACK_CREDITED 事务提交后向买家本人推送定向通知；失败仅打点告警。
func (n DeskDirectPurchaseNotifier) NotifyDirectPurchaseFallback(ctx context.Context, outcome DirectFulfillOutcome) {
	if n.Tenant == "" || n.Desk == nil || outcome.DirectID <= 0 || outcome.BuyerID <= 0 {
		return
	}
	callCtx, cancel := machineNotifyContext(ctx, n.Tenant, n.timeout())
	defer cancel()

	_, err := n.Desk.SendTargetedNotification(callCtx, &deskv1.SendTargetedNotificationRequest{
		TenantId:         n.Tenant,
		RecipientUserIds: []int64{outcome.BuyerID.Int64()},
		EventType:        inboxEventDirectPurchaseFallback,
		BizType:          inboxBizTypeDirectFallback,
		BizId:            outcome.DirectID.Int64(),
		Title:            fmt.Sprintf("下单未成交，实付 ¥%s 已转入您的余额", formatFenYuan(outcome.CashAmountFen)),
		Summary:          buildDirectFallbackSummary(outcome),
		ActionUrl:        "/commerce/my-orders?view=direct&id=" + outcome.DirectID.String(),
		ActionStatus:     inboxActionStatusInfo,
	})
	if err != nil {
		rechargeNotifierLogger.Error(callCtx, "投递未成交已转余额通知失败",
			logger.Event("commerce.direct_fulfill.notify.fallback_failed"),
			logger.String("direct_purchase_id", outcome.DirectID.String()),
			logger.String("fallback_reason", outcome.FallbackReason),
			logger.String("reason", errorCategory(err)),
		)
	}
}

func buildDirectFallbackSummary(outcome DirectFulfillOutcome) string {
	product := strings.TrimSpace(outcome.ProductName)
	if product == "" {
		product = "商品购买"
	}
	return fmt.Sprintf("商品「%s」下单未成交，实付 ¥%s 已转入您的余额（%s），可前往重新购买或申请原路退款。",
		product, formatFenYuan(outcome.CashAmountFen), directFallbackReasonText(outcome.FallbackReason))
}

func directFallbackReasonText(reason string) string {
	switch reason {
	case "OUT_OF_STOCK":
		return "商品库存不足"
	case "SALE_CHANGED":
		return "商品价格或规格已变更"
	case "NOT_SALEABLE":
		return "商品已下架或停售"
	case "INSUFFICIENT_BALANCE":
		return "账户余额不足"
	case "VPN_CONFLICT":
		return "服务订阅条件冲突或暂不可售"
	case "FILE_UNAVAILABLE":
		return "电子资料暂不可用"
	default:
		return "未满足当前自动成交条件"
	}
}
