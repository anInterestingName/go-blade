// Package recharge 为买家与运营查询充值和支付快照。
package recharge

import (
	"context"
	"regexp"
	"strconv"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"gorm.io/gorm"
)

var merchantOrderPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}$`)

type orderRow struct {
	ID, BuyerID, AccountID, PaymentID, MerchantID   snowflake.ID
	CreditEntryID, PromoUsageID                     *snowflake.ID
	DirectPurchaseID, DirectOrderID                 *snowflake.ID
	AmountFen, OriginalAmountFen, DiscountAmountFen int64
	Points, BonusPoints, PromoBonusPoints           int64
	CredentialVersion                               int64
	TenantID, PricingMode, PackageName, Currency    string
	OrderScene, PromoCodeSnapshot                   string
	Method, Terminal, Channel, MerchantOrderNo      string
	PaymentState, CreditState, CreditFailureCode    string
	RefundState                                     string
	ChannelTradeNo, CheckoutKind, CheckoutValue     string
	MerchantAllowRefund, MerchantAllowUserRefund    bool
	CreatedAt, ExpiresAt                            time.Time
	PaidAt, NextCreditAt                            *time.Time
	RequestHash                                     []byte
}

func orderQuery(s *domain.Session) *gorm.DB {
	return buildOrderQuery(s, false)
}

func rechargeViewQuery(s *domain.Session) *gorm.DB {
	return buildOrderQuery(s, true)
}

func buildOrderQuery(s *domain.Session, includeDirect bool) *gorm.DB {
	// 使用充值存档记录的买家及部门。支付表无删除标志，按同租户外键关联。
	q := s.DB.Table("blade_commerce_recharge_order AS r").
		Joins("JOIN blade_commerce_payment_order AS p ON p.tenant_id = r.tenant_id AND p.recharge_id = r.id").
		Joins("LEFT JOIN blade_commerce_payment_merchant AS m ON m.tenant_id = p.tenant_id AND m.id = p.merchant_id AND m.is_deleted = 0").
		Where("r.tenant_id = ? AND r.is_deleted = 0", s.Tenant)
	sceneSelect := ""
	if includeDirect {
		q = q.Joins("LEFT JOIN blade_commerce_direct_purchase AS dp ON dp.tenant_id = r.tenant_id AND dp.recharge_id = r.id AND dp.is_deleted = 0")
		sceneSelect = "r.order_scene, dp.id AS direct_purchase_id, dp.order_id AS direct_order_id, "
	}
	return q.Select(`r.id, r.tenant_id, r.buyer_id, r.account_id, r.pricing_mode, r.package_name, r.amount_fen,
			r.original_amount_fen, r.discount_amount_fen, r.currency, r.points, r.bonus_points, r.promo_bonus_points,
			r.promo_usage_id, r.promo_code_snapshot, ` + sceneSelect + `
			r.credit_state, r.credit_failure_code, r.credit_entry_id, r.request_hash, r.create_time AS created_at,
			p.id AS payment_id, p.merchant_id, p.channel, p.credential_version, p.method, p.terminal,
			p.merchant_order_no, p.channel_trade_no, p.state AS payment_state, p.expires_at, p.paid_at, p.checkout_kind, p.checkout_value,
			COALESCE(m.allow_refund, false) AS merchant_allow_refund,
			COALESCE(m.allow_user_refund, false) AS merchant_allow_user_refund,
			(SELECT f.state FROM blade_commerce_payment_refund AS f WHERE f.tenant_id = p.tenant_id AND f.payment_id = p.id
			 ORDER BY (f.state NOT IN ('FAILED','REJECTED','CANCELLED')) DESC, f.create_time DESC, f.id DESC LIMIT 1) AS refund_state`)
}

// GetMine 返回同租户本人订单，并在支付动作有效期内附带收银台信息。
func (s Service) GetMine(ctx context.Context, rawID string) (*v1.RechargeCheckout, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	id, err := domain.ID(rawID)
	if err != nil {
		return nil, err
	}
	var row orderRow
	if err := rechargeViewQuery(session).Where("r.id = ? AND r.buyer_id = ?", id, session.Actor.UserID).Take(&row).Error; err != nil {
		return nil, err
	}
	now := domain.Now()
	out := row.checkout(now)
	if err := populateUserRefundViews(session, []orderRow{row}, []*v1.RechargeOrder{out.Order}, now); err != nil {
		return nil, err
	}
	return out, nil
}

// ListMine 返回不含收银台数据的本人充值分页。
func (s Service) ListMine(ctx context.Context, req *v1.RechargeListRequest) (*v1.RechargeList, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	current, size, err := domain.Page(req.GetCurrent(), req.GetSize())
	if err != nil {
		return nil, err
	}
	rows, total, err := orderPage(
		rechargeViewQuery(session).Where("r.buyer_id = ? AND r.order_scene = ?", session.Actor.UserID, model.OrderSceneRecharge),
		current, size,
	)
	if err != nil {
		return nil, err
	}
	out := &v1.RechargeList{Records: make([]*v1.RechargeOrder, 0, len(rows)), Total: strconv.FormatInt(total, 10), Current: current, Size: size}
	for _, row := range rows {
		out.Records = append(out.Records, row.view())
	}
	if err := populateUserRefundViews(session, rows, out.Records, domain.Now()); err != nil {
		return nil, err
	}
	return out, nil
}

// GetAdmin 在当前运营权限数据范围内查询原商户与充值快照。
func (s Service) GetAdmin(ctx context.Context, rawID string) (*v1.AdminRechargeOrder, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	id, err := domain.ID(rawID)
	if err != nil {
		return nil, err
	}
	var row orderRow
	if err := adminViewQuery(ctx, session).Where("r.id = ?", id).Take(&row).Error; err != nil {
		return nil, err
	}
	records, err := adminRefunds(session, []orderRow{row})
	if err != nil {
		return nil, err
	}
	return row.adminView(records[row.PaymentID]), nil
}

// ListAdmin 根据订单创建时的买家及部门应用运营数据范围。
func (s Service) ListAdmin(ctx context.Context, req *v1.AdminRechargeListRequest) (*v1.AdminRechargeList, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	current, size, err := domain.Page(req.GetCurrent(), req.GetSize())
	if err != nil {
		return nil, err
	}
	buyer, err := domain.OptionalID(req.GetBuyerId())
	if err != nil {
		return nil, err
	}
	query := adminViewQuery(ctx, session)
	if buyer != nil {
		query = query.Where("r.buyer_id = ?", *buyer)
	}
	if scene := req.GetOrderScene(); scene != "" {
		switch scene {
		case model.OrderSceneRecharge, model.OrderSceneDirectPurchase:
			query = query.Where("r.order_scene = ?", scene)
		default:
			return nil, domain.Invalid()
		}
	}
	if state := req.GetPaymentState(); state != "" {
		switch state {
		case "CREATED", "UNKNOWN", "PENDING", "PAID", "CLOSED":
			query = query.Where("p.state = ?", state)
		default:
			return nil, domain.Invalid()
		}
	}
	if number := req.GetMerchantOrderNo(); number != "" {
		if !merchantOrderPattern.MatchString(number) {
			return nil, domain.Invalid()
		}
		query = query.Where("p.merchant_order_no = ?", number)
	}
	rows, total, err := orderPage(query, current, size)
	if err != nil {
		return nil, err
	}
	out := &v1.AdminRechargeList{Records: make([]*v1.AdminRechargeOrder, 0, len(rows)), Total: strconv.FormatInt(total, 10), Current: current, Size: size}
	records, err := adminRefunds(session, rows)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		out.Records = append(out.Records, row.adminView(records[row.PaymentID]))
	}
	return out, nil
}

func adminQuery(ctx context.Context, session *domain.Session) *gorm.DB {
	return domain.Scope(ctx, orderQuery(session), "r.buyer_dept_id", "r.buyer_id")
}

func adminViewQuery(ctx context.Context, session *domain.Session) *gorm.DB {
	return domain.Scope(ctx, rechargeViewQuery(session), "r.buyer_dept_id", "r.buyer_id")
}

func orderPage(query *gorm.DB, current, size int32) ([]orderRow, int64, error) {
	var total int64
	if err := query.Session(&gorm.Session{}).Count(&total).Error; err != nil {
		return nil, 0, err
	}
	var rows []orderRow
	err := query.Order("r.create_time DESC, r.id DESC").Offset(int((current - 1) * size)).Limit(int(size)).Find(&rows).Error
	return rows, total, err
}

func (r orderRow) view() *v1.RechargeOrder {
	pricingMode := r.PricingMode
	if pricingMode == "" {
		pricingMode = PricingModePackage
	}
	origAmount := r.OriginalAmountFen
	if origAmount <= 0 {
		origAmount = r.AmountFen
	}
	orderScene := r.OrderScene
	if orderScene == "" {
		orderScene = model.OrderSceneRecharge
	}
	out := &v1.RechargeOrder{Id: r.ID.String(), PackageName: r.PackageName, Currency: r.Currency,
		AmountFen: strconv.FormatInt(r.AmountFen, 10), Points: strconv.FormatInt(r.Points, 10),
		Method: r.Method, PaymentState: r.PaymentState, CreditState: r.CreditState, RefundState: r.RefundState,
		CreatedAt: r.CreatedAt.UTC().Format(time.RFC3339Nano), ExpiresAt: r.ExpiresAt.UTC().Format(time.RFC3339Nano),
		PricingMode: pricingMode, BonusPoints: strconv.FormatInt(r.BonusPoints, 10),
		OriginalAmountFen: strconv.FormatInt(origAmount, 10),
		DiscountAmountFen: strconv.FormatInt(r.DiscountAmountFen, 10),
		PromoBonusPoints:  strconv.FormatInt(r.PromoBonusPoints, 10),
		PromoCode:         r.PromoCodeSnapshot,
		OrderScene:        orderScene}
	if r.DirectPurchaseID != nil && *r.DirectPurchaseID > 0 {
		out.DirectPurchaseId = r.DirectPurchaseID.String()
	}
	if r.DirectOrderID != nil && *r.DirectOrderID > 0 {
		out.DirectOrderId = r.DirectOrderID.String()
	}
	if r.CreditEntryID != nil {
		out.CreditEntryId = r.CreditEntryID.String()
	}
	if r.PaidAt != nil {
		out.PaidAt = r.PaidAt.UTC().Format(time.RFC3339Nano)
	}
	return out
}

func (r orderRow) checkout(now time.Time) *v1.RechargeCheckout {
	out := &v1.RechargeCheckout{Order: r.view()}
	if r.PaymentState == "PENDING" && r.ExpiresAt.After(now) && r.CheckoutKind != "" && r.CheckoutValue != "" {
		out.Instruction = &v1.PaymentInstruction{Kind: r.CheckoutKind, Value: r.CheckoutValue}
	}
	return out
}

func refundBlockReason(allowRefund bool) string {
	if !allowRefund {
		return "MERCHANT_DISABLED"
	}
	return ""
}

func (r orderRow) adminView(refunds []*v1.RechargeRefund) *v1.AdminRechargeOrder {
	return &v1.AdminRechargeOrder{
		Order:                   r.view(),
		BuyerId:                 r.BuyerID.String(),
		MerchantId:              r.MerchantID.String(),
		Channel:                 r.Channel,
		MerchantOrderNo:         r.MerchantOrderNo,
		ChannelTradeNo:          r.ChannelTradeNo,
		CreditFailureCode:       r.CreditFailureCode,
		Refunds:                 refunds,
		MerchantAllowRefund:     r.MerchantAllowRefund,
		MerchantAllowUserRefund: r.MerchantAllowUserRefund,
		RefundBlockReason:       refundBlockReason(r.MerchantAllowRefund),
	}
}

func populateUserRefundViews(session *domain.Session, rows []orderRow, views []*v1.RechargeOrder, now time.Time) error {
	if len(rows) == 0 {
		return nil
	}
	paymentIDs := make([]snowflake.ID, 0, len(rows))
	accountIDs := make([]snowflake.ID, 0, len(rows))
	seenAccount := make(map[snowflake.ID]bool, len(rows))
	for _, row := range rows {
		paymentIDs = append(paymentIDs, row.PaymentID)
		if row.AccountID > 0 && !seenAccount[row.AccountID] {
			seenAccount[row.AccountID] = true
			accountIDs = append(accountIDs, row.AccountID)
		}
	}
	var refunds []refundRow
	if err := session.Table("payment_refund").
		Where("payment_id IN ?", paymentIDs).
		Order("create_time DESC, id DESC").
		Find(&refunds).Error; err != nil {
		return err
	}
	byPayment := make(map[snowflake.ID][]refundRow, len(rows))
	for _, refund := range refunds {
		byPayment[refund.PaymentID] = append(byPayment[refund.PaymentID], refund)
	}
	accountStatus := make(map[snowflake.ID]int16, len(accountIDs))
	if len(accountIDs) > 0 {
		var accounts []struct {
			ID     snowflake.ID `gorm:"column:id"`
			Status int16        `gorm:"column:status"`
		}
		if err := session.Live("asset_account").
			Select("id, status").
			Where("id IN ?", accountIDs).
			Find(&accounts).Error; err != nil {
			return err
		}
		for _, a := range accounts {
			accountStatus[a.ID] = a.Status
		}
	}
	for i, row := range rows {
		if i >= len(views) || views[i] == nil {
			continue
		}
		if views[i].RefundState == "MANUAL_CONFIRM" {
			views[i].RefundState = "PENDING"
		}
		list := byPayment[row.PaymentID]
		if len(list) > 0 {
			views[i].UserRefundTicket = list[0].userTicket()
		}
		status, ok := accountStatus[row.AccountID]
		if !ok {
			status = model.AccountActive
		}
		refundable, reason := evaluateUserRefundEligibility(row, list, status, now)
		views[i].UserRefundable = refundable
		views[i].UserRefundDisabledReason = reason
	}
	return nil
}

func evaluateUserRefundEligibility(row orderRow, refunds []refundRow, accountStatus int16, now time.Time) (bool, string) {
	if row.PaymentState != "PAID" {
		return false, "NOT_PAID"
	}
	var rejectedCount, cancelledCount int
	for _, f := range refunds {
		switch f.State {
		case "FAILED":
		case "REJECTED":
			rejectedCount++
		case "CANCELLED":
			cancelledCount++
		default:
			return false, "ACTIVE_REFUND_EXISTS"
		}
	}
	if !row.MerchantAllowRefund || !row.MerchantAllowUserRefund {
		return false, "CHANNEL_UNSUPPORTED"
	}
	if rejectedCount >= maxUserRefundRejectedCount || cancelledCount >= maxUserRefundCancelledCount {
		return false, "REFUND_LIMIT_REACHED"
	}
	if row.PaidAt == nil || now.Sub(*row.PaidAt) > userRefundWindow {
		return false, "REFUND_WINDOW_EXPIRED"
	}
	if accountStatus != model.AccountActive {
		return false, "ACCOUNT_FROZEN"
	}
	switch row.CreditState {
	case "CREDITED":
		return true, ""
	case "PENDING":
		if now.Sub(*row.PaidAt) >= pendingCreditGracePeriod || row.CreditFailureCode != "" {
			return true, ""
		}
		return false, "CREDIT_PENDING_WAIT"
	default:
		return false, "CREDIT_STATE_INVALID"
	}
}

func adminRefunds(session *domain.Session, orders []orderRow) (map[snowflake.ID][]*v1.RechargeRefund, error) {
	result := make(map[snowflake.ID][]*v1.RechargeRefund, len(orders))
	if len(orders) == 0 {
		return result, nil
	}
	ids := make([]snowflake.ID, 0, len(orders))
	byID := make(map[snowflake.ID]orderRow, len(orders))
	for _, order := range orders {
		ids = append(ids, order.PaymentID)
		byID[order.PaymentID] = order
		result[order.PaymentID] = []*v1.RechargeRefund{}
	}
	var refunds []refundRow
	err := session.Table("payment_refund").Where("payment_id IN ?", ids).Order("create_time DESC, id DESC").Find(&refunds).Error
	for _, refund := range refunds {
		result[refund.PaymentID] = append(result[refund.PaymentID], refund.view(byID[refund.PaymentID]))
	}
	return result, err
}
