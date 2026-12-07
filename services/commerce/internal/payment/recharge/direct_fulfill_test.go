package recharge

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/persistence"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"gorm.io/gorm"
)

type stubDirectFulfiller struct {
	mu      sync.Mutex
	calls   []snowflake.ID
	handler func(context.Context, *domain.Session, snowflake.ID) (DirectFulfillOutcome, error)
}

func (f *stubDirectFulfiller) FulfillDirectPurchase(ctx context.Context, session *domain.Session, rechargeID snowflake.ID) (DirectFulfillOutcome, error) {
	f.mu.Lock()
	f.calls = append(f.calls, rechargeID)
	f.mu.Unlock()
	return f.handler(ctx, session, rechargeID)
}

type stubDirectDeskClient struct {
	DeskInboxClient
	mu   sync.Mutex
	reqs []*deskv1.SendTargetedNotificationRequest
}

func (d *stubDirectDeskClient) SendTargetedNotification(_ context.Context, in *deskv1.SendTargetedNotificationRequest, _ ...grpc.CallOption) (*deskv1.SendTargetedNotificationResponse, error) {
	d.mu.Lock()
	d.reqs = append(d.reqs, in)
	d.mu.Unlock()
	return &deskv1.SendTargetedNotificationResponse{}, nil
}

func seedPaidDirectFixture(t *testing.T, db *gorm.DB, merchantID snowflake.ID, dpState, creditState, paymentState string) (snowflake.ID, snowflake.ID, snowflake.ID) {
	t.Helper()
	now := domain.Now()
	recID := snowflake.NextID()
	dpID := snowflake.NextID()
	payID := snowflake.NextID()
	accID := snowflake.NextID()

	require.NoError(t, db.Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID:            accID,
		OwnerID:       701,
		OwnerDeptID:   10,
		AssetType:     model.AssetPoints,
		Available:     0,
		LockVersion:   1,
		StateRevision: 1,
		TenantID:      "shop",
		CreateUser:    701,
		CreateDept:    10,
		CreateTime:    now,
		UpdateUser:    701,
		UpdateTime:    now,
		Status:        model.AccountActive,
		IsDeleted:     0,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id":                  recID,
		"buyer_id":            701,
		"buyer_dept_id":       10,
		"account_id":          accID,
		"request_id":          fmt.Sprintf("req-dp-%d", recID),
		"request_hash":        make([]byte, 32),
		"package_id":          nil,
		"package_revision":    0,
		"package_name":        "直付测试商品",
		"pricing_mode":        PricingModeDirect,
		"original_amount_fen": 500,
		"amount_fen":          500,
		"currency":            channel.CNY,
		"points":              500,
		"credit_state":        creditState,
		"next_credit_at":      now,
		"order_scene":         model.OrderSceneDirectPurchase,
		"tenant_id":           "shop",
		"create_user":         701,
		"create_dept":         10,
		"create_time":         now,
		"update_user":         701,
		"update_time":         now,
		"status":              1,
		"is_deleted":          0,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_direct_purchase").Create(&model.DirectPurchase{
		ID:                    dpID,
		RechargeID:            recID,
		BuyerID:               701,
		BuyerDeptID:           10,
		ProductID:             snowflake.NextID(),
		SKUID:                 snowflake.NextID(),
		SaleRevision:          1,
		DeliveryType:          model.DeliveryCard,
		ProductName:           "直付测试商品",
		SKUName:               "月卡",
		Quantity:              1,
		UnitPoints:            500,
		TotalPoints:           500,
		UseBalance:            false,
		ExpectedBalancePoints: 0,
		CashPoints:            500,
		CashAmountFen:         500,
		CashMethod:            channel.Alipay,
		IntentState:           dpState,
		TenantID:              "shop",
		CreateUser:            701,
		CreateDept:            10,
		CreateTime:            now,
		UpdateUser:            701,
		UpdateTime:            now,
		Status:                1,
		IsDeleted:             0,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
		"id":                 payID,
		"recharge_id":        recID,
		"merchant_id":        merchantID,
		"channel":            channel.Alipay,
		"merchant_revision":  1,
		"credential_version": 1,
		"method":             channel.Alipay,
		"terminal":           channel.Desktop,
		"merchant_order_no":  payID.String(),
		"state":              paymentState,
		"expires_at":         now.Add(15 * time.Minute),
		"next_check_at":      now.Add(30 * time.Second),
		"tenant_id":          "shop",
		"create_time":        now,
		"update_time":        now,
	}).Error)
	return recID, dpID, payID
}

func TestConfirmPaid_PushesDirectPurchaseAndTriggersNonBlockingFulfill(t *testing.T) {
	svc, db, _, _ := setupDirectCheckoutFixture(t)
	require.NoError(t, persistence.InitSQLiteSchema(context.Background(), db))

	var merchant struct {
		ID snowflake.ID `gorm:"column:id"`
	}
	require.NoError(t, db.Table("blade_commerce_payment_merchant").Select("id").Take(&merchant).Error)

	recID, dpID, payID := seedPaidDirectFixture(t, db, merchant.ID, model.DirectPurchaseStateUnpaid, "UNPAID", "PENDING")

	gate := make(chan struct{})
	var fulfilled atomic.Bool
	svc.DirectFulfiller = &stubDirectFulfiller{
		handler: func(ctx context.Context, _ *domain.Session, id snowflake.ID) (DirectFulfillOutcome, error) {
			<-gate
			fulfilled.Store(true)
			return DirectFulfillOutcome{
				Handled:      true,
				Transitioned: true,
				Completed:    true,
				DirectID:     dpID,
				BuyerID:      701,
				OrderID:      snowflake.NextID(),
			}, nil
		},
	}

	svc.NewAdapter = func(channel.Merchant) (channel.Adapter, error) {
		return unitNotifyAdapter{
			provider: channel.Alipay,
			verify: func(channel.Notice) (channel.Payment, error) {
				return channel.Payment{
					State:       channel.PaymentPaid,
					OrderNo:     payID.String(),
					TradeNo:     "ali-trade-001",
					MerchantRef: "20880001",
					AppRef:      "20260001",
					Method:      channel.Alipay,
					AmountFen:   500,
					Currency:    channel.CNY,
					PaidAt:      domain.Now(),
				}, nil
			},
		}, nil
	}

	reply, err := svc.Notify(context.Background(), &v1.PaymentNotificationRequest{
		Channel:    channel.Alipay,
		MerchantId: merchant.ID.String(),
		Body:       []byte("paid"),
	})
	require.NoError(t, err)
	require.Equal(t, int32(200), reply.Status)
	// 验证渠道 ACK 未被阻塞。
	require.False(t, fulfilled.Load())

	// 同事务已推进直付意图至 PAID_PENDING_FULFILL。
	var dpRow struct {
		IntentState string `gorm:"column:intent_state"`
	}
	require.NoError(t, db.Table("blade_commerce_direct_purchase").Select("intent_state").Where("id = ?", dpID).Take(&dpRow).Error)
	require.Equal(t, model.DirectPurchaseStatePaidPendingFulfill, dpRow.IntentState)

	// 放行异步成交并等待完成。
	close(gate)
	require.Eventually(t, fulfilled.Load, 2*time.Second, 10*time.Millisecond)
	_ = recID
}

func TestWorkerRoutingAndFallbackNotifyAndHighFrequencyAlert(t *testing.T) {
	svc, db, _, _ := setupDirectCheckoutFixture(t)
	var merchant struct {
		ID snowflake.ID `gorm:"column:id"`
	}
	require.NoError(t, db.Table("blade_commerce_payment_merchant").Select("id").Take(&merchant).Error)

	deskStub := &stubDirectDeskClient{}
	svc.DirectPurchaseNotifier = NewDeskDirectPurchaseNotifier("shop", deskStub)

	// 预先写入 4 笔过去 10 分钟内的 FALLBACK_CREDITED 记录，再触发第 5 笔应产生 [ALERT]。
	now := domain.Now()
	for i := 0; i < 4; i++ {
		_, histDP, _ := seedPaidDirectFixture(t, db, merchant.ID, model.DirectPurchaseStateFallbackCredited, "CREDITED", "PAID")
		require.NoError(t, db.Table("blade_commerce_direct_purchase").
			Where("id = ?", histDP).
			Update("fulfilled_at", now.Add(-time.Duration(i+1)*time.Minute)).Error)
	}

	// 1 笔普通 RECHARGE 待入账 + 1 笔 DIRECT_PURCHASE 待成交。
	recDirect, dpDirect, _ := seedPaidDirectFixture(t, db, merchant.ID, model.DirectPurchaseStatePaidPendingFulfill, "PENDING", "PAID")
	recNormal := snowflake.NextID()
	accNormal := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID: accNormal, OwnerID: 702, OwnerDeptID: 10, AssetType: model.AssetPoints,
		Available: 0, LockVersion: 1, StateRevision: 1, TenantID: "shop",
		CreateUser: 702, CreateDept: 10, CreateTime: now, UpdateUser: 702, UpdateTime: now, Status: model.AccountActive,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": recNormal, "buyer_id": 702, "buyer_dept_id": 10, "account_id": accNormal,
		"request_id": fmt.Sprintf("req-norm-%d", recNormal), "request_hash": make([]byte, 32),
		"package_id": nil, "package_revision": 0, "package_name": "普通充值",
		"pricing_mode": PricingModeCustom, "original_amount_fen": 1000, "amount_fen": 1000,
		"currency": channel.CNY, "points": 1000, "credit_state": "PENDING",
		"next_credit_at": now.Add(-time.Second), "order_scene": model.OrderSceneRecharge,
		"tenant_id": "shop", "create_user": 702, "create_dept": 10, "create_time": now, "update_user": 702, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)

	fulfiller := &stubDirectFulfiller{
		handler: func(_ context.Context, s *domain.Session, id snowflake.ID) (DirectFulfillOutcome, error) {
			require.NoError(t, s.Live("direct_purchase").Where("id = ?", dpDirect).Updates(map[string]any{
				"intent_state":    model.DirectPurchaseStateFallbackCredited,
				"fallback_reason": model.FallbackReasonOutOfStock,
				"fulfilled_at":    domain.Now(),
			}).Error)
			require.NoError(t, s.Live("recharge_order").Where("id = ?", id).Updates(map[string]any{
				"credit_state":   "CREDITED",
				"next_credit_at": nil,
			}).Error)
			return DirectFulfillOutcome{
				Handled:        true,
				Transitioned:   true,
				Fallback:       true,
				DirectID:       dpDirect,
				BuyerID:        701,
				ProductName:    "直付测试商品",
				SKUName:        "月卡",
				CashAmountFen:  500,
				FallbackReason: model.FallbackReasonOutOfStock,
			}, nil
		},
	}
	svc.DirectFulfiller = fulfiller

	logCap := logger.CaptureForTest(t)

	ctx, session := svc.systemSession(tenant.WithTenant(context.Background(), "shop"))
	worked, err := svc.runCreditBatch(ctx, session)
	require.NoError(t, err)
	require.True(t, worked)

	// 普通 RECHARGE 走原 CreditRecharge 入账成功。
	var normRow struct {
		CreditState string `gorm:"column:credit_state"`
	}
	require.NoError(t, db.Table("blade_commerce_recharge_order").Select("credit_state").Where("id = ?", recNormal).Take(&normRow).Error)
	require.Equal(t, "CREDITED", normRow.CreditState)
	var normAccRow struct {
		Available int64 `gorm:"column:available"`
	}
	require.NoError(t, db.Table("blade_commerce_asset_account").Select("available").Where("id = ?", accNormal).Take(&normAccRow).Error)
	require.Equal(t, int64(1000), normAccRow.Available)

	// DIRECT_PURCHASE 仅走 DirectFulfiller，且触发 Desk 定向通知。
	require.Equal(t, []snowflake.ID{recDirect}, fulfiller.calls)
	require.Len(t, deskStub.reqs, 1)
	req := deskStub.reqs[0]
	require.Equal(t, "shop", req.TenantId)
	require.Equal(t, []int64{701}, req.RecipientUserIds)
	require.Equal(t, "DIRECT_PURCHASE_FALLBACK", req.EventType)
	require.Equal(t, "DIRECT_PURCHASE_FALLBACK", req.BizType)
	require.Equal(t, dpDirect.Int64(), req.BizId)
	require.Equal(t, "/commerce/my-orders?view=direct&id="+dpDirect.String(), req.ActionUrl)
	require.Equal(t, "INFO", req.ActionStatus)

	// 第 5 笔 FALLBACK_CREDITED 输出结构化高频兜底告警（不再使用 [ALERT] 文本前缀）。
	require.NotContains(t, logCap.Raw(), "[ALERT]")
	var spikeEntry map[string]any
	for _, entry := range logCap.Entries() {
		if entry[logger.FieldEvent] == "commerce.direct_fulfill.fallback_spike" {
			spikeEntry = entry
			break
		}
	}
	require.NotNil(t, spikeEntry, "expected commerce.direct_fulfill.fallback_spike alert log, raw=%s", logCap.Raw())
	require.Equal(t, "ERROR", spikeEntry[logger.FieldLevel])
	require.Equal(t, "commerce.payment.direct_fulfill", spikeEntry[logger.FieldComponent])
	require.Equal(t, true, spikeEntry["alert"])
	require.Equal(t, "shop", spikeEntry[logger.FieldTenantID])
	require.Equal(t, dpDirect.String(), spikeEntry["direct_purchase_id"])
	require.Equal(t, recDirect.String(), spikeEntry["recharge_id"])
	require.Equal(t, model.FallbackReasonOutOfStock, spikeEntry["fallback_reason"])
	require.Equal(t, float64(5), spikeEntry["hourly_fallback_count"])
}
