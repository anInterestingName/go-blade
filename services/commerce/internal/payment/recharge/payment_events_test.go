package recharge

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-blade/api/events"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type recordingPaymentBroker struct {
	mu     sync.Mutex
	topics []string
	events []events.PaymentUpdatedEvent
	keys   []string
}

func (b *recordingPaymentBroker) Publish(_ context.Context, topic string, payload any, opts ...mq.PublishOption) error {
	var po mq.PublishOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&po)
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.topics = append(b.topics, topic)
	b.keys = append(b.keys, po.Key)
	if ev, ok := payload.(events.PaymentUpdatedEvent); ok {
		b.events = append(b.events, ev)
	}
	return nil
}

func (b *recordingPaymentBroker) Subscribe(string, mq.HandlerFunc, ...mq.SubscribeOption) error {
	return nil
}

func (b *recordingPaymentBroker) Close(context.Context) error {
	return nil
}

func (b *recordingPaymentBroker) snapshot() []events.PaymentUpdatedEvent {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]events.PaymentUpdatedEvent, len(b.events))
	copy(out, b.events)
	return out
}

func readOutboxPaymentEvents(t *testing.T, db *gorm.DB) []events.PaymentUpdatedEvent {
	t.Helper()
	var records []mq.OutboxRecord
	require.NoError(t, db.Order("created_at ASC, id ASC").Find(&records).Error)
	allowedKeys := map[string]bool{
		"tenant_id":    true,
		"buyer_id":     true,
		"biz_type":     true,
		"biz_id":       true,
		"state":        true,
		"credit_state": true,
		"order_id":     true,
		"updated_at":   true,
	}
	out := make([]events.PaymentUpdatedEvent, 0, len(records))
	for _, rec := range records {
		require.Equal(t, events.TopicPaymentUpdated, rec.Topic)
		require.Equal(t, rec.TenantID, rec.MessageKey)

		// 严格脱敏校验：JSON 载荷仅允许 8 个白名单键，严禁出现商户号、流水号、二维码或卡密字段。
		var raw map[string]any
		require.NoError(t, json.Unmarshal([]byte(rec.Payload), &raw))
		for k := range raw {
			require.Truef(t, allowedKeys[k], "unexpected non-redacted field in payment.updated payload: %s", k)
		}

		var ev events.PaymentUpdatedEvent
		require.NoError(t, json.Unmarshal([]byte(rec.Payload), &ev))
		require.Equal(t, rec.TenantID, ev.TenantID)
		_, err := time.Parse(time.RFC3339Nano, ev.UpdatedAt)
		require.NoError(t, err, "updated_at must be valid RFC3339Nano")
		out = append(out, ev)
	}
	return out
}

func installAssetTablesForPaymentEvents(t *testing.T, db *gorm.DB) {
	t.Helper()
	ddls := []string{
		`CREATE TABLE IF NOT EXISTS blade_commerce_asset_account (
			id INTEGER PRIMARY KEY,
			owner_id INTEGER NOT NULL,
			owner_dept_id INTEGER NOT NULL DEFAULT 0,
			asset_type TEXT NOT NULL DEFAULT 'POINTS',
			available INTEGER NOT NULL DEFAULT 0,
			lock_version INTEGER NOT NULL DEFAULT 1,
			state_revision INTEGER NOT NULL DEFAULT 1,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL DEFAULT 1,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS blade_commerce_asset_entry (
			id INTEGER PRIMARY KEY,
			account_id INTEGER NOT NULL,
			account_revision INTEGER NOT NULL,
			delta INTEGER NOT NULL,
			before_value INTEGER NOT NULL,
			after_value INTEGER NOT NULL,
			source_type TEXT NOT NULL,
			source_id INTEGER NOT NULL,
			reason TEXT NOT NULL,
			reversal_of_id INTEGER,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			UNIQUE (tenant_id, source_type, source_id)
		)`,
	}
	for _, ddl := range ddls {
		require.NoError(t, db.Exec(ddl).Error)
	}
}

func installDirectPurchaseTableForEvents(t *testing.T, db *gorm.DB) {
	t.Helper()
	require.NoError(t, db.Exec(`CREATE TABLE IF NOT EXISTS blade_commerce_direct_purchase (
		id INTEGER PRIMARY KEY,
		recharge_id INTEGER NOT NULL,
		buyer_id INTEGER NOT NULL,
		buyer_dept_id INTEGER NOT NULL DEFAULT 0,
		product_id INTEGER NOT NULL,
		sku_id INTEGER NOT NULL,
		sale_revision INTEGER NOT NULL DEFAULT 1,
		delivery_type TEXT NOT NULL,
		product_name TEXT NOT NULL,
		sku_name TEXT NOT NULL,
		quantity INTEGER NOT NULL DEFAULT 1,
		unit_points INTEGER NOT NULL,
		total_points INTEGER NOT NULL,
		use_balance BOOLEAN NOT NULL DEFAULT 0,
		expected_balance_points INTEGER NOT NULL DEFAULT 0,
		cash_points INTEGER NOT NULL,
		cash_amount_fen INTEGER NOT NULL,
		cash_method TEXT NOT NULL,
		original_points INTEGER NOT NULL DEFAULT 0,
		credit_points INTEGER NOT NULL DEFAULT 0,
		credit_source_order_id INTEGER,
		credit_source_subscription_id INTEGER,
		credit_detail_json TEXT NOT NULL DEFAULT '',
		quote_expires_at DATETIME,
		vpn_change_action TEXT NOT NULL DEFAULT '',
		vpn_confirmation TEXT NOT NULL DEFAULT '',
		intent_state TEXT NOT NULL,
		order_id INTEGER,
		fallback_reason TEXT NOT NULL DEFAULT '',
		fulfill_attempts INTEGER NOT NULL DEFAULT 0,
		fulfilled_at DATETIME,
		tenant_id TEXT NOT NULL,
		create_user INTEGER NOT NULL DEFAULT 0,
		create_dept INTEGER NOT NULL DEFAULT 0,
		create_time DATETIME NOT NULL,
		update_user INTEGER NOT NULL DEFAULT 0,
		update_time DATETIME NOT NULL,
		status INTEGER NOT NULL DEFAULT 1,
		is_deleted INTEGER NOT NULL DEFAULT 0
	)`).Error)
}

func TestPaymentUpdatedRechargeTransitionsAndRedaction(t *testing.T) {
	svc, db := unitSQLiteService(t)
	installAssetTablesForPaymentEvents(t, db)
	installDirectPurchaseTableForEvents(t, db)
	require.NoError(t, db.AutoMigrate(&mq.OutboxRecord{}))

	var flushCalls atomic.Int32
	pub := &PaymentEventPublisher{
		MQEnabled:   true,
		FlushOutbox: func(context.Context) { flushCalls.Add(1) },
	}
	svc.EventPublisher = pub

	now := domain.Now()
	adminCtx := jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 1, DeptID: 1})
	m, err := svc.Configuration.SavePaymentMerchant(adminCtx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Alipay, Name: "ali-events", MerchantRef: "2088999", AppRef: "2026999", Revision: "0",
		CredentialFields: map[string]string{"key": "secret-key"},
	})
	require.NoError(t, err)
	merchantID, err := domain.ID(m.Id)
	require.NoError(t, err)

	accID := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID: accID, OwnerID: 701, OwnerDeptID: 10, AssetType: model.AssetPoints,
		Available: 0, LockVersion: 1, StateRevision: 1, TenantID: "shop",
		CreateUser: 701, CreateDept: 10, CreateTime: now, UpdateUser: 701, UpdateTime: now,
		Status: model.AccountActive, IsDeleted: 0,
	}).Error)

	seedRecharge := func(recID, payID snowflake.ID, creditState, payState string, nextCheck *time.Time, nextCredit *time.Time) {
		require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
			"id": recID, "buyer_id": 701, "buyer_dept_id": 10, "account_id": accID,
			"request_id": "req-" + recID.String(), "request_hash": make([]byte, 32),
			"package_id": 3001, "package_revision": 1, "package_name": "测试充值",
			"amount_fen": 500, "currency": channel.CNY, "points": 500,
			"credit_state": creditState, "next_credit_at": nextCredit,
			"order_scene": model.OrderSceneRecharge, "tenant_id": "shop",
			"create_user": 701, "create_dept": 10, "create_time": now, "update_user": 701, "update_time": now,
		}).Error)
		require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
			"id": payID, "recharge_id": recID, "merchant_id": merchantID, "channel": channel.Alipay,
			"merchant_revision": 1, "credential_version": 1, "method": channel.Alipay, "terminal": channel.Desktop,
			"merchant_order_no": "M" + payID.String(), "state": payState,
			"checkout_kind": "QR", "checkout_value": "https://secret-qr.example/pay?token=abc",
			"expires_at": now.Add(15 * time.Minute), "next_check_at": nextCheck,
			"tenant_id": "shop", "create_time": now, "update_time": now,
		}).Error)
	}

	sysCtx, sysSession := svc.systemSession(context.Background())

	// 1. 充值确认实收 -> PAID/PENDING；重复确认幂等不再重复产生事件。
	recPaid, payPaid := snowflake.NextID(), snowflake.NextID()
	seedRecharge(recPaid, payPaid, "UNPAID", "PENDING", nil, nil)
	var rowPaid orderRow
	require.NoError(t, orderQuery(sysSession).Where("r.id = ?", recPaid).Take(&rowPaid).Error)
	route := configuration.Route{MerchantID: merchantID, Channel: channel.Alipay, MerchantRef: "2088999", AppRef: "2026999"}
	fact := channel.Payment{
		OrderNo: rowPaid.MerchantOrderNo, TradeNo: "SECRET_TRADE_NO_1", MerchantRef: "2088999", AppRef: "2026999",
		Method: channel.Alipay, AmountFen: 500, Currency: channel.CNY, State: channel.PaymentPaid, PaidAt: now,
	}
	_, err = confirmPaidInternalWithPub(sysCtx, sysSession, rowPaid, route, fact, pub)
	require.NoError(t, err)
	_, err = confirmPaidInternalWithPub(sysCtx, sysSession, rowPaid, route, fact, pub)
	require.NoError(t, err)

	// 2. 充值入账 -> PAID/CREDITED。
	require.NoError(t, postCreditWithPub(sysCtx, sysSession, recPaid, pub))

	// 3. 买家主动取消充值 -> CLOSED/CANCELLED。
	recCancel, payCancel := snowflake.NextID(), snowflake.NextID()
	seedRecharge(recCancel, payCancel, "UNPAID", "PENDING", nil, nil)
	require.NoError(t, svc.closeAndReleaseLocally(sysCtx, sysSession, recCancel, 701))

	// 4. 超时关单充值 -> CLOSED/CANCELLED。
	recExpire, payExpire := snowflake.NextID(), snowflake.NextID()
	lease := now.Add(45 * time.Second)
	seedRecharge(recExpire, payExpire, "UNPAID", "PENDING", &lease, nil)
	require.NoError(t, closePaymentAndReleasePromoWithPub(sysCtx, sysSession, recExpire, payExpire, lease, pub))

	// 5. 退款完成 REFUND_HELD -> CANCELLED（refund_worker 路径）。
	recRef, payRef := snowflake.NextID(), snowflake.NextID()
	seedRecharge(recRef, payRef, "REFUND_HELD", "PAID", nil, nil)
	refID := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_payment_refund").Create(map[string]any{
		"id": refID, "payment_id": payRef, "merchant_id": merchantID,
		"request_id": "req-ref-" + refID.String(), "reason": "test refund",
		"merchant_refund_no": "R" + refID.String(),
		"hold_mode":          "CREDIT_PAUSE", "state": "PENDING",
		"next_check_at": lease, "tenant_id": "shop",
		"create_user": 701, "create_time": now, "update_user": 701, "update_time": now,
	}).Error)
	var rowRef orderRow
	require.NoError(t, orderQuery(sysSession).Where("r.id = ?", recRef).Take(&rowRef).Error)
	require.NoError(t, completeRefundWithPub(sysCtx, sysSession, rowRef, refundRow{ID: refID}, lease, channel.Refund{
		OrderNo: rowRef.MerchantOrderNo, RefundNo: "R" + refID.String(), ChannelNumber: "SECRET_REFUND_NO",
		AmountFen: 500, Currency: channel.CNY, State: channel.RefundSucceeded, RefundedAt: now,
	}, pub))

	// 6. 人工核实退款成功 REFUND_HELD -> CANCELLED（review.go 路径）。
	recManual, payManual := snowflake.NextID(), snowflake.NextID()
	seedRecharge(recManual, payManual, "REFUND_HELD", "PAID", nil, nil)
	manualRefID := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_payment_refund").Create(map[string]any{
		"id": manualRefID, "payment_id": payManual, "merchant_id": merchantID,
		"request_id": "req-mref-" + manualRefID.String(), "reason": "test manual refund",
		"merchant_refund_no": "R" + manualRefID.String(),
		"hold_mode":          "CREDIT_PAUSE", "state": "MANUAL_CONFIRM", "revision": 2,
		"tenant_id": "shop", "create_user": 701, "create_time": now, "update_user": 701, "update_time": now,
	}).Error)
	_, err = svc.ResolveManualRefund(database.WithDataScope(adminCtx, database.DataScope{Type: database.DataScopeAll}), &v1.ResolveManualRefundRequest{
		Id: manualRefID.String(), Revision: "2", Outcome: "CONFIRMED_SUCCEEDED",
		ChannelRefundNo: "SECRET_MANUAL_REF", Note: "已核实渠道退款",
	})
	require.NoError(t, err)

	evs := readOutboxPaymentEvents(t, db)
	require.Len(t, evs, 6)
	require.Equal(t, events.PaymentUpdatedEvent{
		TenantID: "shop", BuyerID: 701, BizType: "RECHARGE", BizID: events.ID(recPaid),
		State: "PAID", CreditState: "PENDING", UpdatedAt: evs[0].UpdatedAt,
	}, evs[0])
	require.Equal(t, events.PaymentUpdatedEvent{
		TenantID: "shop", BuyerID: 701, BizType: "RECHARGE", BizID: events.ID(recPaid),
		State: "PAID", CreditState: "CREDITED", UpdatedAt: evs[1].UpdatedAt,
	}, evs[1])
	require.Equal(t, events.PaymentUpdatedEvent{
		TenantID: "shop", BuyerID: 701, BizType: "RECHARGE", BizID: events.ID(recCancel),
		State: "CLOSED", CreditState: "CANCELLED", UpdatedAt: evs[2].UpdatedAt,
	}, evs[2])
	require.Equal(t, events.PaymentUpdatedEvent{
		TenantID: "shop", BuyerID: 701, BizType: "RECHARGE", BizID: events.ID(recExpire),
		State: "CLOSED", CreditState: "CANCELLED", UpdatedAt: evs[3].UpdatedAt,
	}, evs[3])
	require.Equal(t, events.PaymentUpdatedEvent{
		TenantID: "shop", BuyerID: 701, BizType: "RECHARGE", BizID: events.ID(recRef),
		State: "PAID", CreditState: "CANCELLED", UpdatedAt: evs[4].UpdatedAt,
	}, evs[4])
	require.Equal(t, events.PaymentUpdatedEvent{
		TenantID: "shop", BuyerID: 701, BizType: "RECHARGE", BizID: events.ID(recManual),
		State: "PAID", CreditState: "CANCELLED", UpdatedAt: evs[5].UpdatedAt,
	}, evs[5])

	require.Eventually(t, func() bool {
		return flushCalls.Load() >= 6
	}, 2*time.Second, 10*time.Millisecond)
}

func TestPaymentUpdatedDirectPurchaseTransitions(t *testing.T) {
	svc, db := unitSQLiteService(t)
	installAssetTablesForPaymentEvents(t, db)
	installDirectPurchaseTableForEvents(t, db)
	require.NoError(t, db.AutoMigrate(&mq.OutboxRecord{}))

	var flushCalls atomic.Int32
	pub := &PaymentEventPublisher{
		MQEnabled:   true,
		FlushOutbox: func(context.Context) { flushCalls.Add(1) },
	}
	svc.EventPublisher = pub

	now := domain.Now()
	adminCtx := jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 1, DeptID: 1})
	buyerCtx := jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 701, DeptID: 10})
	m, err := svc.Configuration.SavePaymentMerchant(adminCtx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Alipay, Name: "ali-dp-events", MerchantRef: "2088777", AppRef: "2026777", Revision: "0",
		CredentialFields: map[string]string{"key": "secret-key"},
	})
	require.NoError(t, err)
	merchantID, err := domain.ID(m.Id)
	require.NoError(t, err)

	sysCtx, sysSession := svc.systemSession(context.Background())

	// 1. 直购支付实收 -> PAID_PENDING_FULFILL。
	recPaid, dpPaid, _ := seedPaidDirectFixture(t, db, merchantID, model.DirectPurchaseStateUnpaid, "UNPAID", "PENDING")
	var rowPaid orderRow
	require.NoError(t, orderQuery(sysSession).Where("r.id = ?", recPaid).Take(&rowPaid).Error)
	route := configuration.Route{MerchantID: merchantID, Channel: channel.Alipay, MerchantRef: "2088777", AppRef: "2026777"}
	_, err = confirmPaidInternalWithPub(sysCtx, sysSession, rowPaid, route, channel.Payment{
		OrderNo: rowPaid.MerchantOrderNo, TradeNo: "DP_TRADE_SECRET", MerchantRef: "2088777", AppRef: "2026777",
		Method: channel.Alipay, AmountFen: 500, Currency: channel.CNY, State: channel.PaymentPaid, PaidAt: now,
	}, pub)
	require.NoError(t, err)

	// 2. 直购买家取消 -> CLOSED。
	_, dpCancel, _ := seedPaidDirectFixture(t, db, merchantID, model.DirectPurchaseStateUnpaid, "UNPAID", "CLOSED")
	_, err = svc.CancelMyDirectPurchase(buyerCtx, dpCancel.String())
	require.NoError(t, err)

	// 3. 直购超时关单 -> CLOSED。
	recExpire, dpExpire, payExpire := seedPaidDirectFixture(t, db, merchantID, model.DirectPurchaseStateUnpaid, "UNPAID", "PENDING")
	lease := now.Add(45 * time.Second)
	require.NoError(t, db.Table("blade_commerce_payment_order").Where("id = ?", payExpire).Update("next_check_at", lease).Error)
	require.NoError(t, closePaymentAndReleasePromoWithPub(sysCtx, sysSession, recExpire, payExpire, lease, pub))

	// 4. 直购成交 -> COMPLETED（经 order.WithDirectPurchaseEventHook 同事务写入）。
	orderID := snowflake.NextID()
	recDone, dpDone, _ := seedPaidDirectFixture(t, db, merchantID, model.DirectPurchaseStatePaidPendingFulfill, "PENDING", "PAID")
	svc.DirectFulfiller = &stubDirectFulfiller{
		handler: func(hookCtx context.Context, s *domain.Session, _ snowflake.ID) (DirectFulfillOutcome, error) {
			err := s.Transaction(hookCtx, func(tx *domain.Session) error {
				return tx.Live("direct_purchase").Where("id = ?", dpDone).Updates(tx.Updates(map[string]any{
					"intent_state": model.DirectPurchaseStateCompleted,
					"order_id":     orderID,
				})).Error
			})
			require.NoError(t, err)
			// 通过 order.WithDirectPurchaseEventHook 注入的钩子必须在事务内执行。
			return DirectFulfillOutcome{
					Handled: true, Transitioned: true, Completed: true,
					DirectID: dpDone, BuyerID: 701, OrderID: orderID,
				}, s.Transaction(hookCtx, func(tx *domain.Session) error {
					domain.InvokeDirectPurchaseEventHook(hookCtx, tx, events.PaymentUpdatedEvent{
						TenantID: "shop", BuyerID: 701, BizType: "DIRECT_PURCHASE", BizID: events.ID(dpDone),
						State: model.DirectPurchaseStateCompleted, CreditState: "CREDITED", OrderID: events.ID(orderID),
						UpdatedAt: now.UTC().Format(time.RFC3339Nano),
					})
					return nil
				})
		},
	}
	require.NoError(t, svc.fulfillDirectPurchase(sysCtx, sysSession, recDone))

	// 5. 直购兜底转余额 -> FALLBACK_CREDITED。
	recFB, dpFB, _ := seedPaidDirectFixture(t, db, merchantID, model.DirectPurchaseStatePaidPendingFulfill, "PENDING", "PAID")
	svc.DirectFulfiller = &stubDirectFulfiller{
		handler: func(hookCtx context.Context, s *domain.Session, _ snowflake.ID) (DirectFulfillOutcome, error) {
			return DirectFulfillOutcome{
					Handled: true, Transitioned: true, Fallback: true,
					DirectID: dpFB, BuyerID: 701, FallbackReason: model.FallbackReasonOutOfStock,
				}, s.Transaction(hookCtx, func(tx *domain.Session) error {
					domain.InvokeDirectPurchaseEventHook(hookCtx, tx, events.PaymentUpdatedEvent{
						TenantID: "shop", BuyerID: 701, BizType: "DIRECT_PURCHASE", BizID: events.ID(dpFB),
						State: model.DirectPurchaseStateFallbackCredited, CreditState: "CREDITED",
						UpdatedAt: now.UTC().Format(time.RFC3339Nano),
					})
					return nil
				})
		},
	}
	require.NoError(t, svc.fulfillDirectPurchase(sysCtx, sysSession, recFB))

	evs := readOutboxPaymentEvents(t, db)
	require.Len(t, evs, 5)
	require.Equal(t, model.DirectPurchaseStatePaidPendingFulfill, evs[0].State)
	require.Equal(t, events.ID(dpPaid), evs[0].BizID)
	require.Equal(t, "DIRECT_PURCHASE", evs[0].BizType)
	require.Equal(t, "PENDING", evs[0].CreditState)

	require.Equal(t, model.DirectPurchaseStateClosed, evs[1].State)
	require.Equal(t, events.ID(dpCancel), evs[1].BizID)

	require.Equal(t, model.DirectPurchaseStateClosed, evs[2].State)
	require.Equal(t, events.ID(dpExpire), evs[2].BizID)

	require.Equal(t, model.DirectPurchaseStateCompleted, evs[3].State)
	require.Equal(t, events.ID(dpDone), evs[3].BizID)
	require.Equal(t, events.ID(orderID), evs[3].OrderID)
	require.Equal(t, "CREDITED", evs[3].CreditState)

	require.Equal(t, model.DirectPurchaseStateFallbackCredited, evs[4].State)
	require.Equal(t, events.ID(dpFB), evs[4].BizID)
	require.Equal(t, events.ID(0), evs[4].OrderID)
	require.Equal(t, "CREDITED", evs[4].CreditState)

	require.Eventually(t, func() bool {
		return flushCalls.Load() >= 5
	}, 2*time.Second, 10*time.Millisecond)
}

func TestPaymentUpdatedMQDisabledAndFaultIsolation(t *testing.T) {
	svc, db := unitSQLiteService(t)
	installAssetTablesForPaymentEvents(t, db)
	require.NoError(t, db.AutoMigrate(&mq.OutboxRecord{}))

	now := domain.Now()
	accID := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID: accID, OwnerID: 702, OwnerDeptID: 10, AssetType: model.AssetPoints,
		Available: 0, LockVersion: 1, StateRevision: 1, TenantID: "shop",
		CreateUser: 702, CreateDept: 10, CreateTime: now, UpdateUser: 702, UpdateTime: now,
		Status: model.AccountActive, IsDeleted: 0,
	}).Error)

	seedPending := func() snowflake.ID {
		recID := snowflake.NextID()
		require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
			"id": recID, "buyer_id": 702, "buyer_dept_id": 10, "account_id": accID,
			"request_id": "req-" + recID.String(), "request_hash": make([]byte, 32),
			"package_id": 3001, "package_revision": 1, "package_name": "测试充值",
			"amount_fen": 500, "currency": channel.CNY, "points": 500,
			"credit_state": "PENDING", "next_credit_at": now,
			"order_scene": model.OrderSceneRecharge, "tenant_id": "shop",
			"create_user": 702, "create_dept": 10, "create_time": now, "update_user": 702, "update_time": now,
		}).Error)
		return recID
	}

	sysCtx, sysSession := svc.systemSession(context.Background())

	// 1. MQEnabled=false 时即使 blade_mq_outbox 表存在也不写入消息、不调用 FlushOutbox。
	var disabledFlush atomic.Int32
	disabledPub := &PaymentEventPublisher{
		MQEnabled:   false,
		FlushOutbox: func(context.Context) { disabledFlush.Add(1) },
	}
	rec1 := seedPending()
	require.NoError(t, postCreditWithPub(sysCtx, sysSession, rec1, disabledPub))
	var outboxCount int64
	require.NoError(t, db.Model(&mq.OutboxRecord{}).Count(&outboxCount).Error)
	require.Equal(t, int64(0), outboxCount)
	require.Equal(t, int32(0), disabledFlush.Load())

	// 2. Outbox 写入失败（通过 SQLite 触发器模拟故障）绝不回滚资金入账主事务。
	require.NoError(t, db.Exec(`CREATE TRIGGER fail_outbox_insert BEFORE INSERT ON blade_mq_outbox
		BEGIN SELECT RAISE(ABORT, 'simulated outbox failure'); END;`).Error)
	faultPub := &PaymentEventPublisher{
		MQEnabled:   true,
		FlushOutbox: func(context.Context) { panic("simulated flush panic") },
	}
	rec2 := seedPending()
	require.NoError(t, postCreditWithPub(sysCtx, sysSession, rec2, faultPub))
	var creditState string
	require.NoError(t, db.Table("blade_commerce_recharge_order").Where("id = ?", rec2).Pluck("credit_state", &creditState).Error)
	require.Equal(t, "CREDITED", creditState)
	var available int64
	require.NoError(t, db.Table("blade_commerce_asset_account").Where("id = ?", accID).Pluck("available", &available).Error)
	require.Equal(t, int64(1000), available)
	require.NoError(t, db.Exec(`DROP TRIGGER fail_outbox_insert`).Error)

	// 3. FlushOutbox panic 隔离不影响主事务提交。
	panicPub := &PaymentEventPublisher{
		MQEnabled:   true,
		FlushOutbox: func(context.Context) { panic("flush boom") },
	}
	rec3 := seedPending()
	require.NoError(t, postCreditWithPub(sysCtx, sysSession, rec3, panicPub))
	evs := readOutboxPaymentEvents(t, db)
	require.Len(t, evs, 1)
	require.Equal(t, events.ID(rec3), evs[0].BizID)
}

func TestPaymentUpdatedDirectFallbackWithoutOutboxTable(t *testing.T) {
	svc, db := unitSQLiteService(t)
	installAssetTablesForPaymentEvents(t, db)
	// 故意不建 blade_mq_outbox 表，模拟无 Outbox 表的内存/SQLite 单测环境。
	broker := &recordingPaymentBroker{}
	pub := &PaymentEventPublisher{
		MQEnabled: true,
		Broker:    broker,
	}

	now := domain.Now()
	accID := snowflake.NextID()
	recID := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID: accID, OwnerID: 703, OwnerDeptID: 10, AssetType: model.AssetPoints,
		Available: 0, LockVersion: 1, StateRevision: 1, TenantID: "shop",
		CreateUser: 703, CreateDept: 10, CreateTime: now, UpdateUser: 703, UpdateTime: now,
		Status: model.AccountActive, IsDeleted: 0,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": recID, "buyer_id": 703, "buyer_dept_id": 10, "account_id": accID,
		"request_id": "req-" + recID.String(), "request_hash": make([]byte, 32),
		"package_id": 3001, "package_revision": 1, "package_name": "测试充值",
		"amount_fen": 500, "currency": channel.CNY, "points": 500,
		"credit_state": "PENDING", "next_credit_at": now,
		"order_scene": model.OrderSceneRecharge, "tenant_id": "shop",
		"create_user": 703, "create_dept": 10, "create_time": now, "update_user": 703, "update_time": now,
	}).Error)

	sysCtx, sysSession := svc.systemSession(context.Background())
	require.NoError(t, postCreditWithPub(sysCtx, sysSession, recID, pub))

	require.Eventually(t, func() bool {
		return len(broker.snapshot()) == 1
	}, 2*time.Second, 10*time.Millisecond)
	ev := broker.snapshot()[0]
	require.Equal(t, "shop", ev.TenantID)
	require.Equal(t, events.ID(703), ev.BuyerID)
	require.Equal(t, "RECHARGE", ev.BizType)
	require.Equal(t, events.ID(recID), ev.BizID)
	require.Equal(t, "PAID", ev.State)
	require.Equal(t, "CREDITED", ev.CreditState)
}

func TestPaymentEventPublisher_PreProbeAndWaitFlush(t *testing.T) {
	_, db := unitSQLiteService(t)
	// 1. 构造期预探测：无表环境立即缓存 outboxStateAbsent。
	broker := &recordingPaymentBroker{}
	absentPub := NewPaymentEventPublisher(db, broker, nil)
	require.Equal(t, outboxStateAbsent, absentPub.outboxState.Load())

	// 2. 有表环境预探测缓存 outboxStatePresent。
	require.NoError(t, db.AutoMigrate(&mq.OutboxRecord{}))
	started := make(chan struct{})
	release := make(chan struct{})
	var finished atomic.Bool
	pub := NewPaymentEventPublisher(db, broker, func(context.Context) {
		close(started)
		<-release
		finished.Store(true)
	})
	require.Equal(t, outboxStatePresent, pub.outboxState.Load())

	pub.flushAfterCommit(context.Background(), paymentUpdatedDispatch{hasOutbox: true})
	<-started

	// WaitFlush 超时返回 context.DeadlineExceeded。
	shortCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, pub.WaitFlush(shortCtx), context.DeadlineExceeded)

	// 放行后 WaitFlush 正常排空返回 nil，且停机后新提交任务被拒绝。
	close(release)
	require.NoError(t, pub.WaitFlush(context.Background()))
	require.True(t, finished.Load())

	pub.flushAfterCommit(context.Background(), paymentUpdatedDispatch{hasOutbox: false, event: events.PaymentUpdatedEvent{
		TenantID: "shop", BuyerID: 1, BizType: PaymentEventBizTypeRecharge, BizID: 1,
	}})
	require.Empty(t, broker.snapshot())
}
