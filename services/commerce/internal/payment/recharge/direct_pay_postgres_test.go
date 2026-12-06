//go:build integration

package recharge_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/inventory"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/order"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/go-blade/services/commerce/internal/payment/recharge"
	"github.com/go-blade/services/commerce/internal/reconciliation"
	"github.com/go-blade/services/commerce/internal/schema"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"gorm.io/gorm"
)

type pgDirectCatalogAdapter struct {
	catalog catalog.Service
}

func (a pgDirectCatalogAdapter) VerifyDirectPurchase(ctx context.Context, s *domain.Session, skuID snowflake.ID, revision int64, quantity int32) (*recharge.DirectPurchaseVerification, error) {
	checked, err := a.catalog.VerifyPurchase(ctx, s, skuID, revision, quantity)
	if err != nil || checked == nil {
		return nil, err
	}
	return &recharge.DirectPurchaseVerification{Payload: checked}, nil
}

func (a pgDirectCatalogAdapter) RequireDirectSales(ctx context.Context, providerCode string) error {
	return a.catalog.Providers.RequireSales(ctx, providerCode)
}

func (a pgDirectCatalogAdapter) LockSaleableSKU(ctx context.Context, tx *domain.Session, skuID snowflake.ID, _ *recharge.DirectPurchaseVerification) (*model.Product, *model.SKU, error) {
	product, sku, err := catalog.Parent(ctx, tx, skuID, false)
	if err != nil {
		return nil, nil, err
	}
	if err := catalog.Saleable(ctx, tx, product, sku); err != nil {
		return nil, nil, err
	}
	return product, sku, nil
}

type pgDirectFulfillerAdapter struct {
	order order.Service
}

func (a pgDirectFulfillerAdapter) FulfillDirectPurchase(ctx context.Context, session *domain.Session, rechargeID snowflake.ID) (recharge.DirectFulfillOutcome, error) {
	res, err := a.order.FulfillDirectPurchase(ctx, session, rechargeID)
	if err != nil {
		return recharge.DirectFulfillOutcome{}, err
	}
	return recharge.DirectFulfillOutcome{
		Handled:        res.Handled,
		Transitioned:   res.Transitioned,
		Completed:      res.Completed,
		Fallback:       res.Fallback,
		DirectID:       res.DirectID,
		BuyerID:        res.BuyerID,
		OrderID:        res.OrderID,
		ProductName:    res.ProductName,
		SKUName:        res.SKUName,
		CashAmountFen:  res.CashAmountFen,
		FallbackReason: res.FallbackReason,
	}, nil
}

type pgDirectDeskStub struct {
	recharge.DeskInboxClient
	mu   sync.Mutex
	reqs []*deskv1.SendTargetedNotificationRequest
}

func (d *pgDirectDeskStub) SendTargetedNotification(_ context.Context, in *deskv1.SendTargetedNotificationRequest, _ ...grpc.CallOption) (*deskv1.SendTargetedNotificationResponse, error) {
	d.mu.Lock()
	d.reqs = append(d.reqs, in)
	d.mu.Unlock()
	return &deskv1.SendTargetedNotificationResponse{}, nil
}

type pgDirectSettingsStub struct {
	configuration.SettingsClient
	enabled atomic.Bool
}

func (s *pgDirectSettingsStub) GetBool(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error) {
	return settings.BoolResult{Value: s.enabled.Load(), Version: 1}, nil
}

func (s *pgDirectSettingsStub) GetManagedBool(ctx context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	return s.GetBool(ctx, def, mode)
}

type pgDirectChannelAdapter struct {
	channel.Adapter
	mu         sync.Mutex
	provider   string
	merchantID string
	appRef     string
	merchant   string
	queryState channel.PaymentState
	refunded   map[string]channel.Refund
}

func (a *pgDirectChannelAdapter) Checkout(_ context.Context, req channel.CheckoutRequest) (channel.Checkout, error) {
	return channel.Checkout{
		State: channel.PaymentPending,
		Kind:  "QR",
		Value: "https://pay.example.test/qr/" + req.OrderNo,
	}, nil
}

func (a *pgDirectChannelAdapter) QueryPayment(_ context.Context, orderNo string) (channel.Payment, error) {
	state := a.queryState
	if state == "" {
		state = channel.PaymentPending
	}
	return channel.Payment{
		OrderNo:     orderNo,
		MerchantRef: a.merchant,
		AppRef:      a.appRef,
		State:       state,
		Currency:    channel.CNY,
	}, nil
}

func (a *pgDirectChannelAdapter) ClosePayment(context.Context, string) (channel.PaymentState, error) {
	return channel.PaymentClosed, nil
}

func (a *pgDirectChannelAdapter) VerifyPaymentNotice(_ context.Context, n channel.Notice) (channel.Payment, error) {
	var payload struct {
		OrderNo   string `json:"order_no"`
		Method    string `json:"method"`
		AmountFen int64  `json:"amount_fen"`
		TradeNo   string `json:"trade_no"`
	}
	if err := json.Unmarshal(n.Body, &payload); err != nil || payload.OrderNo == "" {
		return channel.Payment{}, channel.ErrSignature
	}
	return channel.Payment{
		State:       channel.PaymentPaid,
		OrderNo:     payload.OrderNo,
		TradeNo:     payload.TradeNo,
		MerchantRef: a.merchant,
		AppRef:      a.appRef,
		Method:      payload.Method,
		AmountFen:   payload.AmountFen,
		Currency:    channel.CNY,
		PaidAt:      domain.Now(),
	}, nil
}

func (a *pgDirectChannelAdapter) AcknowledgePayment(persisted bool) channel.Acknowledgement {
	return channel.PaymentAcknowledgement(a.provider, persisted)
}

func (a *pgDirectChannelAdapter) Refund(_ context.Context, req channel.RefundRequest) (channel.Refund, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	res := channel.Refund{
		State:         channel.RefundSucceeded,
		OrderNo:       req.OrderNo,
		TradeNo:       req.TradeNo,
		RefundNo:      req.RefundNo,
		ChannelNumber: "CHREF-" + req.RefundNo,
		AmountFen:     req.AmountFen,
		Currency:      channel.CNY,
		RefundedAt:    domain.Now(),
	}
	if a.refunded == nil {
		a.refunded = make(map[string]channel.Refund)
	}
	a.refunded[req.RefundNo] = res
	return res, nil
}

func (a *pgDirectChannelAdapter) QueryRefund(_ context.Context, req channel.RefundRequest) (channel.Refund, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if res, ok := a.refunded[req.RefundNo]; ok {
		return res, nil
	}
	return channel.Refund{OrderNo: req.OrderNo, TradeNo: req.TradeNo, RefundNo: req.RefundNo, State: channel.RefundNotFound}, nil
}

func pgUserCtx(ctx context.Context, tid string, uid, dept int64) context.Context {
	return jwt.WithClaims(tenant.WithTenant(ctx, tid), &jwt.BladeClaims{TenantID: tid, UserID: uid, DeptID: dept})
}

func assertPGCode(t *testing.T, err error, code int) {
	t.Helper()
	var ce *xerr.CodeError
	require.ErrorAs(t, err, &ce)
	require.Equal(t, code, ce.Code)
}

func setupPGDirectServices(t *testing.T) (recharge.Service, recharge.Service, order.Service, asset.Service, reconciliation.Service, *pgDirectDeskStub, snowflake.ID, string) {
	t.Helper()
	raw := os.Getenv("BLADE_TEST_POSTGRES_DSN")
	if raw == "" {
		t.Skip("需要可创建隔离数据库的 BLADE_TEST_POSTGRES_DSN")
	}
	dsn, err := url.Parse(raw)
	require.NoError(t, err)
	openDB := func() *gorm.DB {
		db, openErr := database.InitGorm(database.Config{Driver: database.DriverPostgres, DSN: dsn.String(), LogLevel: "silent"})
		require.NoError(t, openErr)
		pool, poolErr := db.DB()
		require.NoError(t, poolErr)
		t.Cleanup(func() { require.NoError(t, pool.Close()) })
		return db
	}
	root := openDB()
	name := "blade_direct_pg_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	require.NoError(t, root.Exec("CREATE DATABASE "+name+" TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'").Error)
	t.Cleanup(func() { require.NoError(t, root.Exec("DROP DATABASE "+name).Error) })
	dsn.Path, dsn.RawPath = "/"+name, ""

	db := openDB()
	dbSecond := openDB()
	require.NoError(t, schema.ApplyPostgreSQL(t.Context(), db, filepath.Join("..", "..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")))

	keyFile := filepath.Join(t.TempDir(), "keys.yaml")
	require.NoError(t, os.WriteFile(keyFile, []byte("Active: fixture\nKeys:\n  fixture: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\n"), 0600))
	payKeys, err := configuration.LoadKeyring(keyFile)
	require.NoError(t, err)

	opts := &pgDirectSettingsStub{}
	opts.enabled.Store(true)

	cardKey := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32)))
	cardHash := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("h", 32)))
	cardKeys, err := inventory.NewKeyring("v1", map[string]string{"v1": cardKey}, cardHash)
	require.NoError(t, err)

	inv := inventory.Service{DB: db, Tenant: "shop", Keys: cardKeys}
	cat := catalog.Service{DB: db, Tenant: "shop"}
	ord := order.Service{DB: db, Tenant: "shop", Inventory: inv, Catalog: cat}
	ast := asset.Service{DB: db, Tenant: "shop"}
	rec := reconciliation.Service{DB: db, Tenant: "shop"}

	deskStub := &pgDirectDeskStub{}
	fulfiller := pgDirectFulfillerAdapter{order: ord}
	notifier := recharge.NewDeskDirectPurchaseNotifier("shop", deskStub)

	cfg := configuration.Service{
		DB:                  db,
		Tenant:              "shop",
		Keys:                payKeys,
		Settings:            opts,
		Supports:            channel.Supports,
		DefaultNotifyOrigin: "https://gateway.example.test",
		DefaultReturnURL:    "https://saber.example.test/commerce/my-points",
		ValidateCredentials: func(string, string, string, map[string]string) error { return nil },
	}
	first := recharge.Service{
		Configuration:          cfg,
		DirectFulfiller:        fulfiller,
		DirectPurchaseNotifier: notifier,
	}
	second := first
	second.Configuration.DB = dbSecond

	// 准备商品：1 张高价月卡库存，用于并发抢单测试。
	admin := database.WithDataScope(pgUserCtx(t.Context(), "shop", 700, 10), database.DataScope{Type: database.DataScopeAll})
	catRes, err := cat.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "PG直付测试", Status: 1})
	require.NoError(t, err)
	prodRes, err := cat.SaveProduct(admin, &v1.SaveProductRequest{
		CategoryId: catRes.Id, Code: "pg-direct-card", Name: "PG直付月卡", DeliveryType: model.DeliveryCard,
	})
	require.NoError(t, err)
	skuRes, err := cat.SaveSKU(admin, &v1.SaveSKURequest{
		ProductId: prodRes.Id, Code: "pg-direct-sku", Name: "月卡", PointsPrice: "500", Status: 1,
	})
	require.NoError(t, err)

	skuID, err := domain.ID(skuRes.Id)
	require.NoError(t, err)
	pre, err := inv.Preview(admin, &v1.PreviewCardsRequest{SkuId: skuRes.Id, Contents: []string{"PG-CARD-LAST-001"}, SourceName: "pg"})
	require.NoError(t, err)
	require.True(t, pre.Valid)
	_, err = inv.Import(admin, &v1.ImportCardsRequest{
		SkuId: skuRes.Id, Contents: []string{"PG-CARD-LAST-001"}, SourceName: "pg", PreviewDigest: pre.PreviewDigest, RequestId: "pg-import-last-01",
	})
	require.NoError(t, err)
	_, err = cat.SetProductStatus(admin, &v1.SetProductStatusRequest{Id: prodRes.Id, Status: 2, LockVersion: prodRes.LockVersion})
	require.NoError(t, err)
	detail, err := cat.GetProduct(admin, prodRes.Id, false)
	require.NoError(t, err)
	require.Len(t, detail.Skus, 1)

	return first, second, ord, ast, rec, deskStub, skuID, detail.Skus[0].SaleRevision
}

func enablePGMerchant(t *testing.T, ctx context.Context, s recharge.Service, ch, ref, gatewayURL string) *v1.PaymentMerchant {
	t.Helper()
	fields := map[string]string{"private_key": "simulated"}
	if ch == channel.Epay {
		fields = map[string]string{"pid": ref, "key": "secret"}
	}
	req := &v1.SavePaymentMerchantRequest{
		Channel: ch, Name: ref, MerchantRef: ref, AppRef: "fixture", GatewayUrl: gatewayURL, Revision: "0",
		AllowRefund: true, AllowUserRefund: true,
	}
	m, err := s.Configuration.SavePaymentMerchant(ctx, req)
	require.NoError(t, err)
	m, err = s.Configuration.ReplacePaymentCredential(ctx, &v1.ReplacePaymentCredentialRequest{
		Id: m.Id, Revision: m.Revision, CredentialFields: fields,
	})
	require.NoError(t, err)
	req.Id, req.Revision, req.Enabled = m.Id, m.Revision, true
	m, err = s.Configuration.SavePaymentMerchant(ctx, req)
	require.NoError(t, err)
	return m
}

func TestPostgreSQLDirectPayConcurrentLastCardFallbackAndReconcile(t *testing.T) {
	first, second, ordSvc, astSvc, recSvc, deskStub, skuID, saleRev := setupPGDirectServices(t)
	ops := database.WithDataScope(pgUserCtx(t.Context(), "shop", 700, 10), database.DataScope{Type: database.DataScopeAll})
	catSvc := ordSvc.Catalog

	m := enablePGMerchant(t, ops, first, channel.WeChat, "pg-wx-direct", "")
	_, err := first.Configuration.SavePaymentBinding(ops, &v1.SavePaymentBindingRequest{
		Method: channel.WeChat, MerchantId: m.Id, Enabled: true, Revision: "0", Sort: 1,
	})
	require.NoError(t, err)

	adapter := &pgDirectChannelAdapter{provider: channel.WeChat, merchantID: m.Id, appRef: "fixture", merchant: "pg-wx-direct"}
	factory := func(channel.Merchant) (channel.Adapter, error) { return adapter, nil }
	first.NewAdapter, second.NewAdapter = factory, factory

	buyers := []int64{801, 802, 803, 804}
	checkouts := make([]*v1.DirectPurchaseCheckout, len(buyers))
	for i, uid := range buyers {
		buyerCtx := pgUserCtx(t.Context(), "shop", uid, 10)
		svc := first
		if i%2 != 0 {
			svc = second
		}
		out, coErr := svc.CheckoutDirectPurchaseWithCatalog(buyerCtx, pgDirectCatalogAdapter{catalog: catSvc}, &v1.CheckoutDirectPurchaseRequest{
			SkuId: skuID.String(), Quantity: 1, SaleRevision: saleRev,
			UseBalance: false, ExpectedBalancePoints: "0", ExpectedCashAmountFen: "500",
			Method: channel.WeChat, Terminal: channel.Desktop,
			RequestId: fmt.Sprintf("pg-dp-last-%d-0001", uid),
		})
		require.NoError(t, coErr)
		require.Equal(t, model.DirectPurchaseStateUnpaid, out.Intent.IntentState)
		checkouts[i] = out
	}

	shopCtx := tenant.WithTenant(t.Context(), "shop")
	db := first.Configuration.DB.WithContext(shopCtx)
	orderNos := make([]string, len(buyers))
	for i, out := range checkouts {
		var row struct {
			MerchantOrderNo string `gorm:"column:merchant_order_no"`
		}
		require.NoError(t, db.Table("blade_commerce_payment_order").
			Select("merchant_order_no").
			Where("tenant_id = 'shop' AND recharge_id = ?", out.Intent.RechargeId).
			Take(&row).Error)
		orderNos[i] = row.MerchantOrderNo
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	notifyErrs := make([]error, len(buyers))
	for i := range buyers {
		wg.Go(func() {
			<-start
			svc := first
			if i%2 != 0 {
				svc = second
			}
			body, _ := json.Marshal(map[string]any{
				"order_no":   orderNos[i],
				"method":     channel.WeChat,
				"amount_fen": 500,
				"trade_no":   "WX-LAST-" + orderNos[i],
			})
			reply, nErr := svc.Notify(t.Context(), &v1.PaymentNotificationRequest{
				Channel: channel.WeChat, MerchantId: m.Id, Body: body,
			})
			if nErr != nil {
				notifyErrs[i] = nErr
				return
			}
			if reply.Status != 204 {
				notifyErrs[i] = fmt.Errorf("unexpected notify status %d", reply.Status)
			}
		})
	}
	close(start)
	wg.Wait()
	for _, nErr := range notifyErrs {
		require.NoError(t, nErr)
	}

	// 等待 4 个异步成交/兜底任务全部到达终态。
	require.Eventually(t, func() bool {
		var pending int64
		if err := db.Table("blade_commerce_direct_purchase").
			Where("tenant_id = 'shop' AND intent_state = ?", model.DirectPurchaseStatePaidPendingFulfill).
			Count(&pending).Error; err != nil {
			return false
		}
		return pending == 0
	}, 8*time.Second, 20*time.Millisecond)

	var completedDP, fallbackDP []model.DirectPurchase
	require.NoError(t, db.Table("blade_commerce_direct_purchase").
		Where("tenant_id = 'shop' AND intent_state = ?", model.DirectPurchaseStateCompleted).
		Find(&completedDP).Error)
	require.NoError(t, db.Table("blade_commerce_direct_purchase").
		Where("tenant_id = 'shop' AND intent_state = ?", model.DirectPurchaseStateFallbackCredited).
		Find(&fallbackDP).Error)

	require.Len(t, completedDP, 1, "最后 1 张卡密仅允许 1 人抢单成交")
	require.Len(t, fallbackDP, 3, "其余 3 人必须安全落入 FALLBACK_CREDITED")
	winner := completedDP[0]
	require.NotNil(t, winner.OrderID)

	// 验证库存未超卖：仅 1 张已售卡密。
	var soldCards int64
	require.NoError(t, db.Table("blade_commerce_card").
		Where("tenant_id = 'shop' AND sku_id = ? AND status = ?", skuID, model.CardSold).
		Count(&soldCards).Error)
	require.EqualValues(t, 1, soldCards)

	// 验证兜底买家余额全部为 500、原因码为 OUT_OF_STOCK，且收到 Desk 通知。
	for _, fb := range fallbackDP {
		require.Equal(t, model.FallbackReasonOutOfStock, fb.FallbackReason)
		require.Nil(t, fb.OrderID)
		bal, bErr := astSvc.MyAsset(pgUserCtx(t.Context(), "shop", fb.BuyerID.Int64(), 10))
		require.NoError(t, bErr)
		require.Equal(t, "500", bal.Available)
	}
	require.Eventually(t, func() bool {
		deskStub.mu.Lock()
		defer deskStub.mu.Unlock()
		return len(deskStub.reqs) == 3
	}, 3*time.Second, 20*time.Millisecond)

	// 验证胜出者余额为 0，且订单构成/充值隔离/过账折叠/退款拦截全一致。
	winnerCtx := pgUserCtx(t.Context(), "shop", winner.BuyerID.Int64(), 10)
	winnerBal, err := astSvc.MyAsset(winnerCtx)
	require.NoError(t, err)
	require.Equal(t, "0", winnerBal.Available)

	winnerOrder, err := ordSvc.Get(winnerCtx, winner.OrderID.String(), true)
	require.NoError(t, err)
	require.Equal(t, model.SettlementDirectPay, winnerOrder.Order.SettlementMethod)
	require.Equal(t, "0", winnerOrder.Order.BalancePoints)
	require.Equal(t, "500", winnerOrder.Order.CashPoints)
	require.Equal(t, "500", winnerOrder.Order.CashAmountFen)
	require.Equal(t, channel.WeChat, winnerOrder.Order.CashMethod)
	require.Equal(t, winner.ID.String(), winnerOrder.Order.DirectPurchaseId)
	require.Equal(t, winner.RechargeID.String(), winnerOrder.Order.RechargeId)

	// 买家充值记录隔离 + 运营双向筛选。
	for _, uid := range buyers {
		mine, mErr := first.ListMine(pgUserCtx(t.Context(), "shop", uid, 10), &v1.RechargeListRequest{Current: 1, Size: 20})
		require.NoError(t, mErr)
		require.Equal(t, "0", mine.Total)
	}
	adminDirect, err := first.ListAdmin(ops, &v1.AdminRechargeListRequest{Current: 1, Size: 20, OrderScene: model.OrderSceneDirectPurchase})
	require.NoError(t, err)
	require.Equal(t, "4", adminDirect.Total)

	// 买家余额明细过账折叠：胜出者默认 0 条，展开 2 条且带 order_id；兜底买家默认展示 +500。
	foldedEntries, err := astSvc.ListEntries(winnerCtx, &v1.EntryListRequest{Current: 1, Size: 20}, true)
	require.NoError(t, err)
	require.EqualValues(t, 0, foldedEntries.Total)
	expandedEntries, err := astSvc.ListEntries(winnerCtx, &v1.EntryListRequest{Current: 1, Size: 20, IncludeDirectPassThrough: true}, true)
	require.NoError(t, err)
	require.EqualValues(t, 2, expandedEntries.Total)
	require.Equal(t, winner.OrderID.String(), expandedEntries.Records[0].OrderId)
	require.Equal(t, winner.OrderID.String(), expandedEntries.Records[1].OrderId)

	fbCtx := pgUserCtx(t.Context(), "shop", fallbackDP[0].BuyerID.Int64(), 10)
	fbEntries, err := astSvc.ListEntries(fbCtx, &v1.EntryListRequest{Current: 1, Size: 20}, true)
	require.NoError(t, err)
	require.EqualValues(t, 1, fbEntries.Total)
	require.Empty(t, fbEntries.Records[0].OrderId)

	// 防绕过退款：胜出者调用 ApplyMyRefundScoped 被 48236 拦截；兜底买家走通申请->审批->worker原路退款。
	_, err = first.ApplyMyRefundScoped(winnerCtx, &v1.ApplyMyRefundRequest{
		RechargeId: winner.RechargeID.String(), RequestId: "pg-apply-winner-001", Reason: "尝试绕过",
	}, true)
	assertPGCode(t, err, xerr.CommerceDirectOrderRefundBlocked)

	fbTicket, err := first.ApplyMyRefundScoped(fbCtx, &v1.ApplyMyRefundRequest{
		RechargeId: fallbackDP[0].RechargeID.String(), RequestId: "pg-apply-fallback-01", Reason: "售罄转余额原路退回",
	}, true)
	require.NoError(t, err)
	require.Equal(t, "PENDING_REVIEW", fbTicket.State)

	_, err = first.ApproveRefundReview(ops, &v1.ApproveRefundReviewRequest{
		Id: fbTicket.Id, Revision: fbTicket.Revision, Note: "核实售罄兜底允许退款",
	})
	require.NoError(t, err)

	workerCtx, stopWorker := context.WithCancel(t.Context())
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		first.Run(workerCtx)
	}()
	require.Eventually(t, func() bool {
		adm, admErr := first.GetAdmin(ops, fallbackDP[0].RechargeID.String())
		return admErr == nil && adm.Order.RefundState == "SUCCEEDED"
	}, 8*time.Second, 30*time.Millisecond)
	stopWorker()
	<-workerDone

	fbBalAfter, err := astSvc.MyAsset(fbCtx)
	require.NoError(t, err)
	require.Equal(t, "0", fbBalAfter.Available)

	// 全库对账（含 DIRECT_PAY 订单、退款占用与 ACCOUNT_CHAIN）零差异。
	recResult, err := recSvc.Check(ops, &v1.ReconcileRequest{
		FromTime: domain.Now().Add(-time.Hour).Format(time.RFC3339Nano),
		ToTime:   domain.Now().Add(500 * time.Millisecond).Format(time.RFC3339Nano),
	}, false)
	require.NoError(t, err)
	require.Empty(t, recResult.Records)
	require.False(t, recResult.Truncated)
}

func TestPostgreSQLDirectPayMixedBalanceExhaustionAndEpayLatePaid(t *testing.T) {
	first, _, ordSvc, astSvc, recSvc, _, skuID, saleRev := setupPGDirectServices(t)
	shopCtx := tenant.WithTenant(t.Context(), "shop")
	db := first.Configuration.DB.WithContext(shopCtx)
	ops := database.WithDataScope(pgUserCtx(t.Context(), "shop", 700, 10), database.DataScope{Type: database.DataScopeAll})
	catSvc := ordSvc.Catalog

	// 补导入第 2 张卡密供 EPAY 迟到实收成交测试。
	pre, err := ordSvc.Inventory.Preview(ops, &v1.PreviewCardsRequest{SkuId: skuID.String(), Contents: []string{"PG-CARD-EPAY-002"}, SourceName: "pg2"})
	require.NoError(t, err)
	_, err = ordSvc.Inventory.Import(ops, &v1.ImportCardsRequest{
		SkuId: skuID.String(), Contents: []string{"PG-CARD-EPAY-002"}, SourceName: "pg2", PreviewDigest: pre.PreviewDigest, RequestId: "pg-import-epay-02",
	})
	require.NoError(t, err)

	epayMerchant := enablePGMerchant(t, ops, first, channel.Epay, "pid-epay", "https://epay.example.test")
	_, err = first.Configuration.SavePaymentBinding(ops, &v1.SavePaymentBindingRequest{
		Method: channel.Alipay, MerchantId: epayMerchant.Id, Enabled: true, Revision: "0", Sort: 1,
	})
	require.NoError(t, err)

	adapter := &pgDirectChannelAdapter{provider: channel.Epay, merchantID: epayMerchant.Id, appRef: epayMerchant.AppRef, merchant: "pid-epay", queryState: channel.PaymentPending}
	first.NewAdapter = func(channel.Merchant) (channel.Adapter, error) { return adapter, nil }

	// A. 组合支付等付期间余额被并发花光 -> INSUFFICIENT_BALANCE 兜底转余额，不扣负。
	buyerA := pgUserCtx(t.Context(), "shop", 811, 10)
	_, err = astSvc.Adjust(ops, &v1.AdjustPointsRequest{
		OwnerId: "811", AssetType: "POINTS", Delta: "200", Reason: "initial", RequestId: "pg-mix-init-0811",
	}, 10)
	require.NoError(t, err)

	coA, err := first.CheckoutDirectPurchaseWithCatalog(buyerA, pgDirectCatalogAdapter{catalog: catSvc}, &v1.CheckoutDirectPurchaseRequest{
		SkuId: skuID.String(), Quantity: 1, SaleRevision: saleRev,
		UseBalance: true, ExpectedBalancePoints: "200", ExpectedCashAmountFen: "300",
		Method: channel.Alipay, Terminal: channel.Desktop, RequestId: "pg-dp-mix-exhaust-811",
	})
	require.NoError(t, err)

	// 模拟等付期间在另一端花掉 150，仅剩 50。
	_, err = astSvc.Adjust(ops, &v1.AdjustPointsRequest{
		OwnerId: "811", AssetType: "POINTS", Delta: "-150", Reason: "concurrent spend", RequestId: "pg-mix-spend-0811",
	}, 10)
	require.NoError(t, err)

	var rowA struct {
		MerchantOrderNo string `gorm:"column:merchant_order_no"`
	}
	require.NoError(t, db.Table("blade_commerce_payment_order").
		Select("merchant_order_no").
		Where("tenant_id = 'shop' AND recharge_id = ?", coA.Intent.RechargeId).
		Take(&rowA).Error)
	bodyA, _ := json.Marshal(map[string]any{"order_no": rowA.MerchantOrderNo, "method": channel.Alipay, "amount_fen": 300, "trade_no": "EP-811"})
	_, err = first.Notify(t.Context(), &v1.PaymentNotificationRequest{Channel: channel.Epay, MerchantId: epayMerchant.Id, Body: bodyA})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var dp model.DirectPurchase
		_ = db.Table("blade_commerce_direct_purchase").Where("id = ?", coA.Intent.Id).Take(&dp).Error
		return dp.IntentState == model.DirectPurchaseStateFallbackCredited
	}, 5*time.Second, 20*time.Millisecond)

	var dpA model.DirectPurchase
	require.NoError(t, db.Table("blade_commerce_direct_purchase").Where("id = ?", coA.Intent.Id).Take(&dpA).Error)
	require.Equal(t, model.FallbackReasonInsufficientBalance, dpA.FallbackReason)
	balA, err := astSvc.MyAsset(buyerA)
	require.NoError(t, err)
	require.Equal(t, "350", balA.Available)

	// B. EPAY V1 买家先本地取消 -> 迟到实收回调自动恢复并成交为 MIXED 订单（balance=100, cash=400）。
	buyerB := pgUserCtx(t.Context(), "shop", 812, 10)
	_, err = astSvc.Adjust(ops, &v1.AdjustPointsRequest{
		OwnerId: "812", AssetType: "POINTS", Delta: "100", Reason: "initial", RequestId: "pg-mix-init-0812",
	}, 10)
	require.NoError(t, err)

	coB, err := first.CheckoutDirectPurchaseWithCatalog(buyerB, pgDirectCatalogAdapter{catalog: catSvc}, &v1.CheckoutDirectPurchaseRequest{
		SkuId: skuID.String(), Quantity: 1, SaleRevision: saleRev,
		UseBalance: true, ExpectedBalancePoints: "100", ExpectedCashAmountFen: "400",
		Method: channel.Alipay, Terminal: channel.Desktop, RequestId: "pg-dp-epay-late-812",
	})
	require.NoError(t, err)

	cancelledB, err := first.CancelMyDirectPurchase(buyerB, coB.Intent.Id)
	require.NoError(t, err)
	require.Equal(t, model.DirectPurchaseStateClosed, cancelledB.IntentState)

	var rowB struct {
		MerchantOrderNo string `gorm:"column:merchant_order_no"`
	}
	require.NoError(t, db.Table("blade_commerce_payment_order").
		Select("merchant_order_no").
		Where("tenant_id = 'shop' AND recharge_id = ?", coB.Intent.RechargeId).
		Take(&rowB).Error)
	bodyB, _ := json.Marshal(map[string]any{"order_no": rowB.MerchantOrderNo, "method": channel.Alipay, "amount_fen": 400, "trade_no": "EP-LATE-812"})
	_, err = first.Notify(t.Context(), &v1.PaymentNotificationRequest{Channel: channel.Epay, MerchantId: epayMerchant.Id, Body: bodyB})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		var dp model.DirectPurchase
		_ = db.Table("blade_commerce_direct_purchase").Where("id = ?", coB.Intent.Id).Take(&dp).Error
		return dp.IntentState == model.DirectPurchaseStateCompleted
	}, 5*time.Second, 20*time.Millisecond)

	var dpB model.DirectPurchase
	require.NoError(t, db.Table("blade_commerce_direct_purchase").Where("id = ?", coB.Intent.Id).Take(&dpB).Error)
	require.NotNil(t, dpB.OrderID)

	ordB, err := ordSvc.Get(buyerB, dpB.OrderID.String(), true)
	require.NoError(t, err)
	require.Equal(t, model.SettlementMixed, ordB.Order.SettlementMethod)
	require.Equal(t, "100", ordB.Order.BalancePoints)
	require.Equal(t, "400", ordB.Order.CashPoints)
	require.Equal(t, "400", ordB.Order.CashAmountFen)
	require.Equal(t, channel.Alipay, ordB.Order.CashMethod)
	require.Equal(t, coB.Intent.Id, ordB.Order.DirectPurchaseId)
	require.Equal(t, coB.Intent.RechargeId, ordB.Order.RechargeId)

	balB, err := astSvc.MyAsset(buyerB)
	require.NoError(t, err)
	require.Equal(t, "0", balB.Available)

	// MIXED 订单的余额明细不折叠（保留初始充值 +100、DIRECT_PAY +400、REDEMPTION -500）。
	entriesB, err := astSvc.ListEntries(buyerB, &v1.EntryListRequest{Current: 1, Size: 20}, true)
	require.NoError(t, err)
	require.EqualValues(t, 3, entriesB.Total)

	// 对账零差异。
	recResult, err := recSvc.Check(ops, &v1.ReconcileRequest{
		FromTime: domain.Now().Add(-time.Hour).Format(time.RFC3339Nano),
		ToTime:   domain.Now().Add(500 * time.Millisecond).Format(time.RFC3339Nano),
	}, false)
	require.NoError(t, err)
	require.Empty(t, recResult.Records)
	require.False(t, recResult.Truncated)
}

type pgBalancePayChecker struct {
	cfg configuration.Service
}

func (c pgBalancePayChecker) BalancePayAllowed(ctx context.Context) (bool, error) {
	session, err := domain.Open(ctx, c.cfg.DB, c.cfg.Tenant)
	if err != nil {
		return false, err
	}
	policy, err := c.cfg.PlatformPolicy(ctx, session)
	if err != nil {
		return false, err
	}
	return policy.BalancePayEnabled, nil
}

func TestPostgreSQLPlatformPolicyGuardBlocksRedeemAndComboCheckout(t *testing.T) {
	first, _, ordSvc, astSvc, _, _, skuID, saleRev := setupPGDirectServices(t)
	ordSvc.BalancePay = pgBalancePayChecker{cfg: first.Configuration}
	shopCtx := tenant.WithTenant(t.Context(), "shop")
	db := first.Configuration.DB.WithContext(shopCtx)
	ops := database.WithDataScope(pgUserCtx(t.Context(), "shop", 700, 10), database.DataScope{Type: database.DataScopeAll})
	catSvc := ordSvc.Catalog

	merchant := enablePGMerchant(t, ops, first, channel.Alipay, "ali-policy-guard", "")
	_, err := first.Configuration.SavePaymentBinding(ops, &v1.SavePaymentBindingRequest{
		Method: channel.Alipay, MerchantId: merchant.Id, Enabled: true, Revision: "0", Sort: 1,
	})
	require.NoError(t, err)
	adapter := &pgDirectChannelAdapter{provider: channel.Alipay, merchantID: merchant.Id, appRef: merchant.AppRef, merchant: "ali-policy-guard", queryState: channel.PaymentPending}
	first.NewAdapter = func(channel.Merchant) (channel.Adapter, error) { return adapter, nil }

	buyer := pgUserCtx(t.Context(), "shop", 815, 10)
	_, err = astSvc.Adjust(ops, &v1.AdjustPointsRequest{
		OwnerId: "815", AssetType: "POINTS", Delta: "500", Reason: "initial", RequestId: "pg-policy-init-815",
	}, 10)
	require.NoError(t, err)

	// 1. 关闭余额支付：Redeem 必须被 48237 拦截且不落订单、不扣余额。
	saved, err := first.Configuration.SavePaymentSettings(ops, &v1.SavePaymentSettingsRequest{
		Scope: "PLATFORM_POLICY",
		PlatformPolicy: &v1.PaymentPlatformPolicy{
			BalancePayEnabled: false,
			BalancePaySort:    0,
			ComboPayEnabled:   true,
			DefaultMethod:     configuration.DefaultMethodAlipay,
			Revision:          "0",
		},
	})
	require.NoError(t, err)
	_, err = ordSvc.Redeem(buyer, &v1.RedeemRequest{
		SkuId: skuID.String(), Quantity: 1, SaleRevision: saleRev, SettlementMethod: model.AssetPoints, RequestId: "pg-policy-redeem-blocked",
	})
	assertPGCode(t, err, xerr.CommerceBalancePayDisabled)

	var orderCount int64
	require.NoError(t, db.Table("blade_commerce_order").Where("tenant_id = 'shop' AND buyer_id = 815").Count(&orderCount).Error)
	require.Zero(t, orderCount)
	bal, err := astSvc.MyAsset(buyer)
	require.NoError(t, err)
	require.Equal(t, "500", bal.Available)

	// 2. 开启余额支付但关闭组合支付：use_balance=true 被 48238 拦截，use_balance=false 正常放行。
	_, err = first.Configuration.SavePaymentSettings(ops, &v1.SavePaymentSettingsRequest{
		Scope: "PLATFORM_POLICY",
		PlatformPolicy: &v1.PaymentPlatformPolicy{
			BalancePayEnabled: true,
			BalancePaySort:    0,
			ComboPayEnabled:   false,
			DefaultMethod:     configuration.DefaultMethodBalance,
			Revision:          saved.PlatformPolicy.Revision,
		},
	})
	require.NoError(t, err)

	_, err = first.CheckoutDirectPurchaseWithCatalog(buyer, pgDirectCatalogAdapter{catalog: catSvc}, &v1.CheckoutDirectPurchaseRequest{
		SkuId: skuID.String(), Quantity: 1, SaleRevision: saleRev,
		UseBalance: true, ExpectedBalancePoints: "200", ExpectedCashAmountFen: "300",
		Method: channel.Alipay, Terminal: channel.Desktop, RequestId: "pg-policy-combo-blocked",
	})
	assertPGCode(t, err, xerr.CommerceComboPayDisabled)
	var dpBlocked int64
	require.NoError(t, db.Table("blade_commerce_direct_purchase").Where("tenant_id = 'shop' AND buyer_id = 815").Count(&dpBlocked).Error)
	require.Zero(t, dpBlocked)

	pureDirect, err := first.CheckoutDirectPurchaseWithCatalog(buyer, pgDirectCatalogAdapter{catalog: catSvc}, &v1.CheckoutDirectPurchaseRequest{
		SkuId: skuID.String(), Quantity: 1, SaleRevision: saleRev,
		UseBalance: false, ExpectedBalancePoints: "0", ExpectedCashAmountFen: "500",
		Method: channel.Alipay, Terminal: channel.Desktop, RequestId: "pg-policy-pure-direct-ok",
	})
	require.NoError(t, err)
	require.Equal(t, model.DirectPurchaseStateUnpaid, pureDirect.Intent.IntentState)

	options, err := first.Configuration.ListDirectPayOptions(buyer, &v1.RechargeOptionsRequest{Terminal: channel.Desktop})
	require.NoError(t, err)
	require.True(t, options.BalancePayEnabled)
	require.False(t, options.ComboPayEnabled)
	require.Equal(t, configuration.DefaultMethodBalance, options.DefaultMethod)
	require.Len(t, options.OrderedMethods, 2)
	require.Equal(t, configuration.DefaultMethodBalance, options.OrderedMethods[0].Method)
	require.Equal(t, channel.Alipay, options.OrderedMethods[1].Method)

	// 3. 余额支付恢复开启后，Redeem 正常成交并扣减余额。
	redeemed, err := ordSvc.Redeem(buyer, &v1.RedeemRequest{
		SkuId: skuID.String(), Quantity: 1, SaleRevision: saleRev, SettlementMethod: model.AssetPoints, RequestId: "pg-policy-redeem-ok",
	})
	require.NoError(t, err)
	require.Equal(t, model.AssetPoints, redeemed.Order.SettlementMethod)
	balAfter, err := astSvc.MyAsset(buyer)
	require.NoError(t, err)
	require.Equal(t, "0", balAfter.Available)
}
