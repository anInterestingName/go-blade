package recharge

import (
	"context"
	"errors"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"gorm.io/gorm"
)

type directPurchaseJoinedRow struct {
	ID                         snowflake.ID  `gorm:"column:id"`
	RechargeID                 snowflake.ID  `gorm:"column:recharge_id"`
	BuyerID                    snowflake.ID  `gorm:"column:buyer_id"`
	BuyerDeptID                snowflake.ID  `gorm:"column:buyer_dept_id"`
	ProductID                  snowflake.ID  `gorm:"column:product_id"`
	SKUID                      snowflake.ID  `gorm:"column:sku_id"`
	SaleRevision               int64         `gorm:"column:sale_revision"`
	DeliveryType               string        `gorm:"column:delivery_type"`
	ProductName                string        `gorm:"column:product_name"`
	SKUName                    string        `gorm:"column:sku_name"`
	Quantity                   int32         `gorm:"column:quantity"`
	UnitPoints                 int64         `gorm:"column:unit_points"`
	TotalPoints                int64         `gorm:"column:total_points"`
	UseBalance                 bool          `gorm:"column:use_balance"`
	ExpectedBalancePoints      int64         `gorm:"column:expected_balance_points"`
	CashPoints                 int64         `gorm:"column:cash_points"`
	CashAmountFen              int64         `gorm:"column:cash_amount_fen"`
	CashMethod                 string        `gorm:"column:cash_method"`
	OriginalPoints             int64         `gorm:"column:original_points"`
	CreditPoints               int64         `gorm:"column:credit_points"`
	CreditSourceOrderID        *snowflake.ID `gorm:"column:credit_source_order_id"`
	CreditSourceSubscriptionID *snowflake.ID `gorm:"column:credit_source_subscription_id"`
	CreditDetailJSON           string        `gorm:"column:credit_detail_json"`
	QuoteExpiresAt             *time.Time    `gorm:"column:quote_expires_at"`
	VPNChangeAction            string        `gorm:"column:vpn_change_action"`
	IntentState                string        `gorm:"column:intent_state"`
	OrderID                    *snowflake.ID `gorm:"column:order_id"`
	FallbackReason             string        `gorm:"column:fallback_reason"`
	CreateTime                 time.Time     `gorm:"column:create_time"`
	UpdateTime                 time.Time     `gorm:"column:update_time"`
	AccountID                  snowflake.ID  `gorm:"column:account_id"`
	CreditState                string        `gorm:"column:credit_state"`
	CreditFailureCode          string        `gorm:"column:credit_failure_code"`
	PaymentID                  snowflake.ID  `gorm:"column:payment_id"`
	PaymentState               string        `gorm:"column:payment_state"`
	ExpiresAt                  time.Time     `gorm:"column:expires_at"`
	PaidAt                     *time.Time    `gorm:"column:paid_at"`
	CheckoutKind               *string       `gorm:"column:checkout_kind"`
	CheckoutValue              *string       `gorm:"column:checkout_value"`
	MerchantAllowRefund        bool          `gorm:"column:merchant_allow_refund"`
	MerchantAllowUserRefund    bool          `gorm:"column:merchant_allow_user_refund"`
}

func validDirectIntentState(state string) bool {
	switch state {
	case model.DirectPurchaseStateUnpaid,
		model.DirectPurchaseStateClosed,
		model.DirectPurchaseStatePaidPendingFulfill,
		model.DirectPurchaseStateCompleted,
		model.DirectPurchaseStateFallbackCredited:
		return true
	default:
		return false
	}
}

func directPurchaseJoinedQuery(s *domain.Session) *gorm.DB {
	return s.DB.Table("blade_commerce_direct_purchase AS dp").
		Joins("JOIN blade_commerce_recharge_order AS r ON r.tenant_id = dp.tenant_id AND r.id = dp.recharge_id AND r.is_deleted = 0").
		Joins("JOIN blade_commerce_payment_order AS p ON p.tenant_id = dp.tenant_id AND p.recharge_id = dp.recharge_id").
		Joins("LEFT JOIN blade_commerce_payment_merchant AS m ON m.tenant_id = p.tenant_id AND m.id = p.merchant_id AND m.is_deleted = 0").
		Where("dp.tenant_id = ? AND dp.is_deleted = 0 AND dp.buyer_id = ?", s.Tenant, s.Actor.UserID).
		Select(`dp.id, dp.recharge_id, dp.buyer_id, dp.buyer_dept_id, dp.product_id, dp.sku_id,
			dp.sale_revision, dp.delivery_type, dp.product_name, dp.sku_name, dp.quantity,
			dp.unit_points, dp.total_points, dp.use_balance, dp.expected_balance_points,
			dp.cash_points, dp.cash_amount_fen, dp.cash_method,
			dp.original_points, dp.credit_points, dp.credit_source_order_id,
			dp.credit_source_subscription_id, dp.credit_detail_json, dp.quote_expires_at,
			dp.vpn_change_action, dp.intent_state,
			dp.order_id, dp.fallback_reason, dp.create_time, dp.update_time,
			r.account_id, r.credit_state, r.credit_failure_code,
			p.id AS payment_id, p.state AS payment_state, p.expires_at, p.paid_at,
			p.checkout_kind, p.checkout_value,
			COALESCE(m.allow_refund, false) AS merchant_allow_refund,
			COALESCE(m.allow_user_refund, false) AS merchant_allow_user_refund`)
}

// ListMyDirectPurchases 分页查询当前买家的商品直付意图记录，并为兜底转余额记录计算可退性与退款工单摘要。
func (s Service) ListMyDirectPurchases(ctx context.Context, req *v1.DirectPurchaseListRequest) (*v1.DirectPurchaseList, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	current, size, err := domain.Page(req.GetCurrent(), req.GetSize())
	if err != nil {
		return nil, err
	}
	intentState := req.GetIntentState()
	if intentState != "" && !validDirectIntentState(intentState) {
		return nil, domain.Invalid()
	}

	q := directPurchaseJoinedQuery(session)
	if intentState != "" {
		q = q.Where("dp.intent_state = ?", intentState)
	}
	var total int64
	if err := q.Session(&gorm.Session{}).Count(&total).Error; err != nil {
		return nil, err
	}
	var rows []directPurchaseJoinedRow
	if err := q.Order("dp.create_time DESC, dp.id DESC").
		Offset(int((current - 1) * size)).
		Limit(int(size)).
		Find(&rows).Error; err != nil {
		return nil, err
	}

	views := make([]*v1.DirectPurchase, len(rows))
	for i, row := range rows {
		views[i] = directPurchaseVO(row.toModel(), row.ExpiresAt)
	}
	if err := attachDirectPurchaseRefundState(session, rows, views, domain.Now()); err != nil {
		return nil, err
	}
	return &v1.DirectPurchaseList{
		Records: views,
		Total:   strconvFormatInt(total),
		Current: current,
		Size:    size,
	}, nil
}

// GetMyDirectPurchase 查询当前买家的单条直付意图详情，未过期 UNPAID 附带收银指令。
func (s Service) GetMyDirectPurchase(ctx context.Context, rawID string) (*v1.DirectPurchaseCheckout, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	id, err := domain.ID(rawID)
	if err != nil {
		return nil, err
	}
	var row directPurchaseJoinedRow
	if err := directPurchaseJoinedQuery(session).Where("dp.id = ?", id).Take(&row).Error; err != nil {
		return nil, err
	}
	now := domain.Now()
	view := directPurchaseVO(row.toModel(), row.ExpiresAt)
	views := []*v1.DirectPurchase{view}
	if err := attachDirectPurchaseRefundState(session, []directPurchaseJoinedRow{row}, views, now); err != nil {
		return nil, err
	}
	out := &v1.DirectPurchaseCheckout{Intent: view}
	if row.IntentState == model.DirectPurchaseStateUnpaid &&
		row.PaymentState == "PENDING" &&
		row.ExpiresAt.After(now) &&
		row.CheckoutKind != nil &&
		row.CheckoutValue != nil {
		out.Instruction = &v1.PaymentInstruction{
			Kind:  *row.CheckoutKind,
			Value: *row.CheckoutValue,
		}
	}
	return out, nil
}

func (r directPurchaseJoinedRow) toModel() model.DirectPurchase {
	return model.DirectPurchase{
		ID:                         r.ID,
		RechargeID:                 r.RechargeID,
		BuyerID:                    r.BuyerID,
		BuyerDeptID:                r.BuyerDeptID,
		ProductID:                  r.ProductID,
		SKUID:                      r.SKUID,
		SaleRevision:               r.SaleRevision,
		DeliveryType:               r.DeliveryType,
		ProductName:                r.ProductName,
		SKUName:                    r.SKUName,
		Quantity:                   r.Quantity,
		UnitPoints:                 r.UnitPoints,
		TotalPoints:                r.TotalPoints,
		UseBalance:                 r.UseBalance,
		ExpectedBalancePoints:      r.ExpectedBalancePoints,
		CashPoints:                 r.CashPoints,
		CashAmountFen:              r.CashAmountFen,
		CashMethod:                 r.CashMethod,
		OriginalPoints:             r.OriginalPoints,
		CreditPoints:               r.CreditPoints,
		CreditSourceOrderID:        r.CreditSourceOrderID,
		CreditSourceSubscriptionID: r.CreditSourceSubscriptionID,
		CreditDetailJSON:           r.CreditDetailJSON,
		QuoteExpiresAt:             r.QuoteExpiresAt,
		VPNChangeAction:            r.VPNChangeAction,
		IntentState:                r.IntentState,
		OrderID:                    r.OrderID,
		FallbackReason:             r.FallbackReason,
		CreateTime:                 r.CreateTime,
		UpdateTime:                 r.UpdateTime,
	}
}

func attachDirectPurchaseRefundState(
	session *domain.Session,
	rows []directPurchaseJoinedRow,
	views []*v1.DirectPurchase,
	now time.Time,
) error {
	var paymentIDs []snowflake.ID
	var accountIDs []snowflake.ID
	seenAccount := make(map[snowflake.ID]bool, len(rows))
	for _, row := range rows {
		if row.IntentState != model.DirectPurchaseStateFallbackCredited {
			continue
		}
		paymentIDs = append(paymentIDs, row.PaymentID)
		if row.AccountID > 0 && !seenAccount[row.AccountID] {
			seenAccount[row.AccountID] = true
			accountIDs = append(accountIDs, row.AccountID)
		}
	}
	if len(paymentIDs) == 0 {
		return nil
	}

	var refunds []refundRow
	if err := session.Table("payment_refund").
		Where("payment_id IN ?", paymentIDs).
		Order("create_time DESC, id DESC").
		Find(&refunds).Error; err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	byPayment := make(map[snowflake.ID][]refundRow, len(paymentIDs))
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
		if row.IntentState != model.DirectPurchaseStateFallbackCredited {
			continue
		}
		list := byPayment[row.PaymentID]
		if len(list) > 0 {
			views[i].RefundTicket = list[0].userTicket()
		}
		status, ok := accountStatus[row.AccountID]
		if !ok {
			status = model.AccountActive
		}
		ord := orderRow{
			ID:                      row.RechargeID,
			AccountID:               row.AccountID,
			PaymentID:               row.PaymentID,
			OrderScene:              model.OrderSceneDirectPurchase,
			DirectIntentState:       row.IntentState,
			PaymentState:            row.PaymentState,
			CreditState:             row.CreditState,
			CreditFailureCode:       row.CreditFailureCode,
			PaidAt:                  row.PaidAt,
			MerchantAllowRefund:     row.MerchantAllowRefund,
			MerchantAllowUserRefund: row.MerchantAllowUserRefund,
		}
		refundable, reason := evaluateUserRefundEligibility(ord, list, status, now)
		views[i].UserRefundable = refundable
		views[i].UserRefundDisabledReason = reason
	}
	return nil
}

func strconvFormatInt(v int64) string {
	const digits = "0123456789"
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = digits[v%10]
		v /= 10
	}
	return string(buf[i:])
}
