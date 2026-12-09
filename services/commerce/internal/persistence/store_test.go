// Package persistence 验证实际创建、白名单更新、逻辑删除、Raw/JOIN 隔离和不可变写入边界。
package persistence

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/model"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

func actorContext(tenantID string, user, dept int64) context.Context {
	ctx := tenant.WithTenant(context.Background(), tenantID)
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: tenantID, UserID: user, DeptID: dept, Category: jwt.TokenTypeAccess})
	return database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
}

func sqliteStore(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	pool, _ := db.DB()
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() { pool.Close() })
	for _, p := range []gorm.Plugin{tenant.NewTenantPlugin(), database.NewAuditPlugin(), database.NewDataScopePlugin()} {
		if err := db.Use(p); err != nil {
			t.Fatal(err)
		}
	}
	if err := InitSQLiteSchema(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	return db
}

// TestStoreWriteContract 验证对应边界的成功、拒绝或恢复行为。
func TestStoreWriteContract(t *testing.T) { exerciseWriteContract(t, sqliteStore(t)) }

func exerciseWriteContract(t *testing.T, db *gorm.DB) {
	t.Helper()
	ctx := actorContext("shop", 7, 81)
	s := New(db, "shop")
	category := model.Category{Name: "首个类目", Sort: 8, TenantID: "shop", CreateUser: 999, UpdateUser: 999, CreateTime: time.Unix(0, 0), UpdateTime: time.Unix(0, 0)}
	if err := s.Create(ctx, &category); err != nil {
		t.Fatal(err)
	}
	if category.ID <= 0 || category.CreateUser != 7 || category.CreateDept != 81 || category.UpdateUser != 7 || category.CreateTime.Before(time.Now().Add(-time.Minute)) || category.CreateTime.Nanosecond()%int(time.Millisecond) != 0 {
		t.Fatalf("server metadata missing: %+v", category)
	}
	createdAt := category.CreateTime
	var loaded model.Category
	if err := s.GetCatalog(ctx, category.ID, &loaded); err != nil {
		t.Fatal(err)
	}
	attempt := loaded
	attempt.Name = "unsafe Save"
	attempt.UpdateUser = 999
	if err := db.WithContext(ctx).Save(&attempt).Error; !errors.Is(err, model.ErrManagedWrite) {
		t.Fatal("generic Save was accepted", err)
	}
	if err := db.WithContext(ctx).Delete(&loaded).Error; !errors.Is(err, model.ErrManagedWrite) {
		t.Fatal("physical deletion was accepted", err)
	}
	loaded.Name = "修改后"
	loaded.Sort = 0
	loaded.CreateUser = 999
	loaded.CreateDept = 999
	loaded.CreateTime = time.Unix(0, 0)
	if err := s.UpdateCatalog(actorContext("shop", 8, 82), &loaded); err != nil {
		t.Fatal(err)
	}
	if err := s.GetCatalog(ctx, category.ID, &loaded); err != nil {
		t.Fatal(err)
	}
	if loaded.CreateUser != 7 || loaded.CreateDept != 81 || !loaded.CreateTime.Equal(createdAt) || loaded.UpdateUser != 8 || loaded.UpdateTime.Before(createdAt) || loaded.Sort != 0 || loaded.LockVersion != 2 {
		t.Fatalf("immutable metadata or update actor violated: %+v", loaded)
	}
	stale := loaded
	stale.LockVersion = 1
	if err := s.UpdateCatalog(ctx, &stale); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	wrong := model.Category{Name: "越界", TenantID: "other"}
	if err := s.Create(ctx, &wrong); !errors.Is(err, ErrTenant) {
		t.Fatal(err)
	}
	if err := s.Create(actorContext("other", 7, 81), &wrong); !errors.Is(err, ErrIdentity) {
		t.Fatal(err)
	}
	if err := s.GetCatalog(actorContext("other", 7, 81), category.ID, &model.Category{}); !errors.Is(err, ErrIdentity) {
		t.Fatal(err)
	}
	if err := s.Create(context.Background(), &model.Category{Name: "anonymous"}); !errors.Is(err, ErrIdentity) {
		t.Fatal(err)
	}
	selfCtx := database.WithDataScope(actorContext("shop", 88, 88), database.DataScope{Type: database.DataScopeSelf})
	if err := s.GetCatalog(selfCtx, category.ID, &model.Category{}); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatal(err)
	}
	unionCtx := database.WithDataScope(actorContext("shop", 88, 88), database.DataScope{Type: database.DataScopeUnion, DeptIDs: []int64{81}})
	if err := s.GetCatalog(unionCtx, category.ID, &model.Category{}); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteCatalog(actorContext("shop", 9, 83), &loaded); err != nil {
		t.Fatal(err)
	}
	if err := s.GetCatalog(ctx, loaded.ID, &model.Category{}); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatal(err)
	}
	if err := s.UpdateCatalog(ctx, &loaded); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	// Raw 访问必须自行指定租户与删除条件，不能假定插件拦截。
	var row model.Category
	if err := db.Raw("SELECT * FROM blade_commerce_category WHERE tenant_id = ? AND id = ?", "shop", loaded.ID).Scan(&row).Error; err != nil {
		t.Fatal(err)
	}
	if row.IsDeleted != 1 || row.UpdateUser != 9 {
		t.Fatalf("logical delete not persisted: %+v", row)
	}
	p := model.Product{CategoryID: loaded.ID, Code: "deleted-parent", Name: "不可创建", DeliveryType: model.DeliveryCard}
	if err := s.Create(ctx, &p); !errors.Is(err, ErrReference) {
		t.Fatal(err)
	}
	other := New(db, "other")
	foreign := model.Category{Name: "其他租户"}
	if err := other.Create(actorContext("other", 17, 18), &foreign); err != nil {
		t.Fatal(err)
	}
	p.CategoryID = foreign.ID
	if err := s.Create(ctx, &p); !errors.Is(err, ErrReference) {
		t.Fatal(err)
	}
	// 账户/订单/卡密以及精简事实表不进入通用改删路径。
	for _, entity := range []any{&model.ProductAsset{}, &model.CardBatch{}, &model.AssetAccount{}, &model.Order{}, &model.OrderItem{}, &model.Card{}, &model.AssetEntry{}, &model.Settlement{}, &model.Entitlement{}, &model.Delivery{}, &model.Request{}} {
		if err := s.UpdateCatalog(ctx, entity); !errors.Is(err, ErrImmutable) {
			t.Fatalf("%T: %v", entity, err)
		}
		if err := s.DeleteCatalog(ctx, entity); !errors.Is(err, ErrImmutable) {
			t.Fatalf("%T: %v", entity, err)
		}
	}
	rollback := errors.New("injected transaction failure")
	var rolled model.Category
	if err := s.InTx(ctx, func(tx *Store) error {
		rolled.Name = "rollback"
		if err := tx.Create(ctx, &rolled); err != nil {
			return err
		}
		return rollback
	}); !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	if err := s.GetCatalog(ctx, rolled.ID, &model.Category{}); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatal(err)
	}
}

type facts struct {
	category   model.Category
	product    model.Product
	sku        model.SKU
	account    model.AssetAccount
	order      model.Order
	item       model.OrderItem
	batch      model.CardBatch
	card       model.Card
	entry      model.AssetEntry
	settlement model.Settlement
	delivery   model.Delivery
	request    model.Request
}

func createCardFacts(t *testing.T, db *gorm.DB) facts {
	t.Helper()
	ctx := actorContext("shop", 7, 81)
	s := New(db, "shop")
	var f facts
	create := func(v any) {
		t.Helper()
		if err := s.Create(ctx, v); err != nil {
			t.Fatalf("%T: %v", v, err)
		}
	}
	f.category.Name = "卡密类目"
	create(&f.category)
	f.product = model.Product{CategoryID: f.category.ID, Code: snowflake.NextID().String(), Name: "卡密商品", DeliveryType: model.DeliveryCard, Description: "test"}
	create(&f.product)
	f.sku = model.SKU{ProductID: f.product.ID, Code: snowflake.NextID().String(), Name: "规格", PointsPrice: 10}
	create(&f.sku)
	f.account = model.AssetAccount{OwnerID: 17, OwnerDeptID: 81, AssetType: model.AssetPoints}
	create(&f.account)
	f.order = model.Order{OrderNo: snowflake.NextID().String(), BuyerID: 17, BuyerDeptID: 81, SettlementMethod: model.AssetPoints, Unit: model.UnitPoint, TotalPoints: 10, CompletedTime: time.Now().UTC().Truncate(time.Millisecond)}
	create(&f.order)
	f.item = model.OrderItem{OrderID: f.order.ID, ProductID: f.product.ID, SKUID: f.sku.ID, ProductName: f.product.Name, SKUName: f.sku.Name, SKUCode: f.sku.Code, SaleRevision: 1, DeliveryType: model.DeliveryCard, PointsPrice: 10, Quantity: 1, TotalPoints: 10}
	create(&f.item)
	f.batch = model.CardBatch{SKUID: f.sku.ID, RequestID: strings.Repeat("a", 16), SourceName: "test", ContentDigest: strings.Repeat("a", 64), CardCount: 1}
	create(&f.batch)
	f.card = model.Card{SKUID: f.sku.ID, BatchID: f.batch.ID, Ciphertext: []byte("synthetic-ciphertext"), KeyVersion: "test-key", ContentHash: strings.Repeat("b", 64)}
	create(&f.card)
	// 专用兑换写入将在07实现；这里只用显式带租户/状态的测试 SQL 构造已售关系，不声称完成兑换。
	now := time.Now().UTC().Truncate(time.Millisecond)
	r := db.WithContext(ctx).Exec("UPDATE blade_commerce_card SET status = 2, order_item_id = ?, sold_time = ?, update_user = ?, update_time = ? WHERE tenant_id = ? AND id = ? AND is_deleted = 0 AND status = 1", f.item.ID, now, 7, now, "shop", f.card.ID)
	if r.Error != nil || r.RowsAffected != 1 {
		t.Fatal(r.Error, r.RowsAffected)
	}
	f.entry = model.AssetEntry{AccountID: f.account.ID, AccountRevision: 1, Delta: -10, BeforeValue: 10, AfterValue: 0, SourceType: "REDEMPTION", SourceID: f.order.ID, Reason: "test"}
	create(&f.entry)
	f.settlement = model.Settlement{OrderID: f.order.ID, Method: model.AssetPoints, Unit: model.UnitPoint, Amount: 10, AssetEntryID: &f.entry.ID}
	create(&f.settlement)
	f.delivery = model.Delivery{OrderItemID: f.item.ID, UnitNo: 1, DeliveryType: model.DeliveryCard, CardID: &f.card.ID}
	create(&f.delivery)
	f.request = model.Request{ActorID: 7, Operation: "REDEEM", RequestID: strings.Repeat("b", 16), ParamsDigest: strings.Repeat("c", 64), ResultType: "ORDER", ResultID: f.order.ID}
	create(&f.request)
	return f
}

// TestAllModelFactsAndJoinIsolation 验证对应边界的成功、拒绝或恢复行为。
func TestAllModelFactsAndJoinIsolation(t *testing.T) { exerciseFacts(t, sqliteStore(t)) }

func exerciseFacts(t *testing.T, db *gorm.DB) {
	t.Helper()
	f := createCardFacts(t, db)
	ctx := actorContext("shop", 7, 81)
	s := New(db, "shop")
	if err := db.WithContext(ctx).Model(&f.entry).Update("reason", "overwrite").Error; !errors.Is(err, model.ErrManagedWrite) {
		t.Fatal("immutable fact overwrite accepted", err)
	}
	foreign := New(db, "other")
	foreignAccount := model.AssetAccount{OwnerID: 17, AssetType: model.AssetPoints}
	if err := foreign.Create(actorContext("other", 7, 81), &foreignAccount); err != nil {
		t.Fatal(err)
	}
	wrong := model.AssetEntry{AccountID: foreignAccount.ID, AccountRevision: 1, Delta: 10, BeforeValue: 0, AfterValue: 10, SourceType: "MANUAL", SourceID: 1, Reason: "synthetic"}
	if err := s.Create(ctx, &wrong); !errors.Is(err, ErrReference) {
		t.Fatal(err)
	}
	wrongEntryID := snowflake.NextID()
	wrongSettlement := model.Settlement{OrderID: f.order.ID, Method: model.AssetPoints, Unit: model.UnitPoint, Amount: 10, AssetEntryID: &wrongEntryID}
	if err := s.Create(ctx, &wrongSettlement); !errors.Is(err, ErrReference) {
		t.Fatal(err)
	}
	// 两个额外不可变资料模型与FILE交付，同样通过真实创建入口。
	p := model.Product{CategoryID: f.category.ID, Code: snowflake.NextID().String(), Name: "资料商品", DeliveryType: model.DeliveryFile, Description: "test"}
	if err := s.Create(ctx, &p); err != nil {
		t.Fatal(err)
	}
	sku := model.SKU{ProductID: p.ID, Code: snowflake.NextID().String(), Name: "资料规格", PointsPrice: 10}
	if err := s.Create(ctx, &sku); err != nil {
		t.Fatal(err)
	}
	asset := model.ProductAsset{SKUID: sku.ID, Version: 1, AttachID: snowflake.NextID(), ResourceVersion: "test-version", DisplayName: "test.pdf", ContentSHA256: strings.Repeat("d", 64)}
	if err := s.Create(ctx, &asset); err != nil {
		t.Fatal(err)
	}
	order := f.order
	order.ID = 0
	order.OrderNo = snowflake.NextID().String()
	if err := s.Create(ctx, &order); err != nil {
		t.Fatal(err)
	}
	name := "test.pdf"
	item := model.OrderItem{OrderID: order.ID, ProductID: p.ID, SKUID: sku.ID, ProductName: p.Name, SKUName: sku.Name, SKUCode: sku.Code, SaleRevision: 1, DeliveryType: model.DeliveryFile, PointsPrice: 10, Quantity: 1, TotalPoints: 10, ProductAssetID: &asset.ID, AssetDisplayName: &name}
	if err := s.Create(ctx, &item); err != nil {
		t.Fatal(err)
	}
	entitlement := model.Entitlement{BuyerID: order.BuyerID, BuyerDeptID: order.BuyerDeptID, OrderItemID: item.ID, ProductAssetID: asset.ID}
	if err := s.Create(ctx, &entitlement); err != nil {
		t.Fatal(err)
	}
	delivery := model.Delivery{OrderItemID: item.ID, UnitNo: 1, DeliveryType: model.DeliveryFile, EntitlementID: &entitlement.ID}
	if err := s.Create(ctx, &delivery); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteCatalog(ctx, &f.category); !errors.Is(err, ErrReference) {
		t.Fatal(err)
	}
	if err := s.DeleteCatalog(ctx, &f.product); !errors.Is(err, ErrReference) {
		t.Fatal(err)
	}
	if err := s.DeleteCatalog(ctx, &f.sku); !errors.Is(err, ErrReference) {
		t.Fatal(err)
	}
	// 仅被已逻辑删除卡密引用的规格可正常逻辑删除，不能被 is_deleted=1 永久锁定。
	unusedSKU := model.SKU{ProductID: f.product.ID, Code: snowflake.NextID().String(), Name: "待删规格", PointsPrice: 10}
	if err := s.Create(ctx, &unusedSKU); err != nil {
		t.Fatal(err)
	}
	unusedBatch := model.CardBatch{SKUID: unusedSKU.ID, RequestID: strings.Repeat("f", 16), SourceName: "deleted-card-batch", ContentDigest: strings.Repeat("f", 64), CardCount: 1}
	if err := s.Create(ctx, &unusedBatch); err != nil {
		t.Fatal(err)
	}
	deletedCard := model.Card{SKUID: unusedSKU.ID, BatchID: unusedBatch.ID, Ciphertext: []byte("synthetic-deleted-card"), KeyVersion: "test-key", ContentHash: strings.Repeat("e", 64)}
	if err := s.Create(ctx, &deletedCard); err != nil {
		t.Fatal(err)
	}
	if err := db.WithContext(ctx).Table("blade_commerce_card").Where("tenant_id = ? AND id = ?", "shop", deletedCard.ID).Update("is_deleted", 1).Error; err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteCatalog(ctx, &unusedSKU); err != nil {
		t.Fatalf("expected SKU with only soft-deleted card to delete cleanly, got %v", err)
	}
}

// TestDirectPayModelsAndPartialIndexes 验证 DirectPurchase 模型、Order 支付构成扩展、AssetEntry DIRECT_PAY 来源与 SQLite 部分唯一索引。
func TestDirectPayModelsAndPartialIndexes(t *testing.T) {
	db := sqliteStore(t)
	ctx := actorContext("shop", 7, 81)
	s := New(db, "shop")
	if err := InitSQLiteSchema(ctx, nil); err == nil {
		t.Fatal("expected InitSQLiteSchema(nil) to fail")
	}

	cat := model.Category{Name: "直付类目"}
	if err := s.Create(ctx, &cat); err != nil {
		t.Fatal(err)
	}
	prod := model.Product{CategoryID: cat.ID, Code: "dp-prod", Name: "直付商品", DeliveryType: model.DeliveryCard, Description: "test"}
	if err := s.Create(ctx, &prod); err != nil {
		t.Fatal(err)
	}
	sku := model.SKU{ProductID: prod.ID, Code: "dp-sku", Name: "直付规格", PointsPrice: 500}
	if err := s.Create(ctx, &sku); err != nil {
		t.Fatal(err)
	}
	acc := model.AssetAccount{OwnerID: 17, OwnerDeptID: 81, AssetType: model.AssetPoints}
	if err := s.Create(ctx, &acc); err != nil {
		t.Fatal(err)
	}

	// 1. 多笔未关联订单的 DirectPurchase (order_id IS NULL) 允许共存，但相同 recharge_id 唯一拦截。
	r1, r2 := snowflake.NextID(), snowflake.NextID()
	dp1 := model.DirectPurchase{
		RechargeID: r1, BuyerID: 17, BuyerDeptID: 81, ProductID: prod.ID, SKUID: sku.ID,
		SaleRevision: 1, DeliveryType: model.DeliveryCard, ProductName: prod.Name, SKUName: sku.Name,
		Quantity: 1, UnitPoints: 500, TotalPoints: 500, UseBalance: false, ExpectedBalancePoints: 0,
		CashPoints: 500, CashAmountFen: 500, CashMethod: "WECHAT", IntentState: model.DirectPurchaseStateUnpaid,
	}
	if err := s.Create(ctx, &dp1); err != nil {
		t.Fatal(err)
	}
	dp2 := dp1
	dp2.ID = 0
	dp2.RechargeID = r2
	if err := s.Create(ctx, &dp2); err != nil {
		t.Fatalf("multiple order_id=NULL direct purchases should coexist: %v", err)
	}
	dpDupRecharge := dp1
	dpDupRecharge.ID = 0
	if err := s.Create(ctx, &dpDupRecharge); err == nil {
		t.Fatal("expected duplicate (tenant_id, recharge_id) to fail uq_c_direct_purchase_recharge")
	}

	// 2. Order 支付构成扩展与 uk_c_order_direct_purchase 部分唯一索引（允许多个 NULL，禁止重复非 NULL）。
	balOrd1 := model.Order{
		OrderNo: snowflake.NextID().String(), BuyerID: 17, BuyerDeptID: 81,
		SettlementMethod: model.SettlementBalance, Unit: model.UnitPoint, TotalPoints: 100,
		BalancePoints: 100, CompletedTime: time.Now().UTC().Truncate(time.Millisecond),
	}
	balOrd2 := balOrd1
	balOrd2.OrderNo = snowflake.NextID().String()
	if err := s.Create(ctx, &balOrd1); err != nil {
		t.Fatal(err)
	}
	if err := s.Create(ctx, &balOrd2); err != nil {
		t.Fatalf("multiple balance orders with direct_purchase_id=NULL should coexist: %v", err)
	}

	mixedOrd := model.Order{
		OrderNo: snowflake.NextID().String(), BuyerID: 17, BuyerDeptID: 81,
		SettlementMethod: model.SettlementMixed, Unit: model.UnitPoint, TotalPoints: 500,
		BalancePoints: 200, CashPoints: 300, CashAmountFen: 300, CashMethod: "ALIPAY",
		DirectPurchaseID: &dp1.ID, CompletedTime: time.Now().UTC().Truncate(time.Millisecond),
	}
	if err := s.Create(ctx, &mixedOrd); err != nil {
		t.Fatal(err)
	}
	dupOrderDP := mixedOrd
	dupOrderDP.ID = 0
	dupOrderDP.OrderNo = snowflake.NextID().String()
	if err := s.Create(ctx, &dupOrderDP); err == nil {
		t.Fatal("expected duplicate (tenant_id, direct_purchase_id) to fail uk_c_order_direct_purchase")
	}

	// 3. AssetEntry SourceDirectPay = "DIRECT_PAY" 与 uq_c_asset_entry_payment_source 防重。
	entry1 := model.AssetEntry{
		AccountID: acc.ID, AccountRevision: 1, Delta: 500, BeforeValue: 0, AfterValue: 500,
		SourceType: model.SourceDirectPay, SourceID: r1, Reason: "商品直付收款入账",
	}
	if err := s.Create(ctx, &entry1); err != nil {
		t.Fatal(err)
	}
	entryDup := model.AssetEntry{
		AccountID: acc.ID, AccountRevision: 2, Delta: 500, BeforeValue: 500, AfterValue: 1000,
		SourceType: model.SourceDirectPay, SourceID: r1, Reason: "重复直付入账",
	}
	if err := s.Create(ctx, &entryDup); err == nil {
		t.Fatal("expected duplicate DIRECT_PAY source_id to fail uq_c_asset_entry_payment_source")
	}
}

// TestCatalogCardDeliveryV2Whitelist 验证商品模板、SKU 8个交付覆盖列及订单项格式快照的持久化白名单与默认值。
func TestCatalogCardDeliveryV2Whitelist(t *testing.T) {
	db := sqliteStore(t)
	ctx := actorContext("shop", 7, 81)
	s := New(db, "shop")
	cat := model.Category{Name: "卡密类目"}
	if err := s.Create(ctx, &cat); err != nil {
		t.Fatal(err)
	}
	prod := model.Product{
		CategoryID:     cat.ID,
		Code:           "v2-prod",
		Name:           "V2商品",
		DeliveryType:   model.DeliveryCard,
		CardFormatJSON: `{"mode":"structured","delimiter":"----","fields":[{"label":"账号","required":true,"sensitive":false},{"label":"密码","required":true,"sensitive":true}]}`,
		Refundable:     true,
	}
	if err := s.Create(ctx, &prod); err != nil {
		t.Fatal(err)
	}

	sku := model.SKU{
		ProductID:   prod.ID,
		Code:        "v2-sku",
		Name:        "默认继承规格",
		PointsPrice: 10,
	}
	if err := s.Create(ctx, &sku); err != nil {
		t.Fatal(err)
	}
	if sku.UsageGuideMode != model.SKUUsageGuideInherit || sku.NoticeMode != model.SKUNoticeInherit || sku.CardFormatMode != model.SKUCardFormatInherit {
		t.Fatalf("expected default inherit modes, got %+v", sku)
	}

	var loadedSKU model.SKU
	if err := s.GetCatalog(ctx, sku.ID, &loadedSKU); err != nil {
		t.Fatal(err)
	}
	loadedSKU.UsageButtonText = "规格按钮"
	loadedSKU.RedeemURL = "https://sku.example.com/{code}"
	loadedSKU.UsageGuideMode = model.SKUUsageGuideCustom
	loadedSKU.UsageGuide = "规格步骤"
	loadedSKU.NoticeMode = model.SKUNoticePrepend
	loadedSKU.ExchangeNotice = "规格前置须知"
	loadedSKU.CardFormatMode = model.SKUCardFormatCustom
	loadedSKU.CardFormatJSON = `{"mode":"structured","delimiter":"|","fields":[{"label":"卡号","required":true,"sensitive":false},{"label":"卡密","required":true,"sensitive":true}]}`
	if err := s.UpdateCatalog(actorContext("shop", 8, 82), &loadedSKU); err != nil {
		t.Fatal(err)
	}

	var updatedSKU model.SKU
	if err := s.GetCatalog(ctx, sku.ID, &updatedSKU); err != nil {
		t.Fatal(err)
	}
	if updatedSKU.UsageButtonText != "规格按钮" ||
		updatedSKU.RedeemURL != "https://sku.example.com/{code}" ||
		updatedSKU.UsageGuideMode != model.SKUUsageGuideCustom ||
		updatedSKU.UsageGuide != "规格步骤" ||
		updatedSKU.NoticeMode != model.SKUNoticePrepend ||
		updatedSKU.ExchangeNotice != "规格前置须知" ||
		updatedSKU.CardFormatMode != model.SKUCardFormatCustom ||
		updatedSKU.CardFormatJSON != loadedSKU.CardFormatJSON {
		t.Fatalf("unexpected updated SKU delivery fields: %+v", updatedSKU)
	}

	prod.CardFormatJSON = ""
	prod.LockVersion = 1
	if err := s.UpdateCatalog(actorContext("shop", 8, 82), &prod); err != nil {
		t.Fatal(err)
	}
	var updatedProd model.Product
	if err := s.GetCatalog(ctx, prod.ID, &updatedProd); err != nil {
		t.Fatal(err)
	}
	if updatedProd.CardFormatJSON != "" {
		t.Fatalf("expected cleared product card_format_json, got %q", updatedProd.CardFormatJSON)
	}

	ord := model.Order{
		OrderNo:          snowflake.NextID().String(),
		BuyerID:          17,
		BuyerDeptID:      81,
		SettlementMethod: model.AssetPoints,
		Unit:             model.UnitPoint,
		TotalPoints:      10,
		CompletedTime:    time.Now().UTC().Truncate(time.Millisecond),
	}
	if err := s.Create(ctx, &ord); err != nil {
		t.Fatal(err)
	}
	item := model.OrderItem{
		OrderID:        ord.ID,
		ProductID:      prod.ID,
		SKUID:          sku.ID,
		ProductName:    prod.Name,
		SKUName:        updatedSKU.Name,
		SKUCode:        updatedSKU.Code,
		SaleRevision:   1,
		DeliveryType:   model.DeliveryCard,
		PointsPrice:    10,
		Quantity:       1,
		TotalPoints:    10,
		CardFormatJSON: updatedSKU.CardFormatJSON,
	}
	if err := s.Create(ctx, &item); err != nil {
		t.Fatal(err)
	}
	var persistedFormat string
	if err := db.WithContext(ctx).Table("blade_commerce_order_item").Select("card_format_json").Where("tenant_id = ? AND id = ?", "shop", item.ID).Scan(&persistedFormat).Error; err != nil {
		t.Fatal(err)
	}
	if persistedFormat != updatedSKU.CardFormatJSON {
		t.Fatalf("expected persisted order_item.card_format_json %q, got %q", updatedSKU.CardFormatJSON, persistedFormat)
	}
}

// TestStoreSKUCoverAttachIDAndShopPolicyShelfDefault 验证 SKU cover_attach_id 设值/置空清空、OrderItem 封面快照及 ShopPolicy 默认 flat 补齐。
func TestStoreSKUCoverAttachIDAndShopPolicyShelfDefault(t *testing.T) {
	db := sqliteStore(t)
	ctx := actorContext("shop", 7, 81)
	s := New(db, "shop")

	// 1. ShopPolicy 建行时若 ShelfDisplayMode 为空，显式默认置为 flat。
	policy := model.ShopPolicy{DefaultExchangeNotice: "测试须知"}
	if err := s.Create(ctx, &policy); err != nil {
		t.Fatal(err)
	}
	if policy.ShelfDisplayMode != "flat" || policy.StockDisplayMode != "exact" || policy.LowStockThreshold != 5 {
		t.Fatalf("expected default policy values (flat/exact/5), got %+v", policy)
	}
	var persistedPolicy model.ShopPolicy
	if err := db.WithContext(ctx).Table("blade_commerce_shop_policy").Where("tenant_id = ? AND id = ?", "shop", policy.ID).Take(&persistedPolicy).Error; err != nil {
		t.Fatal(err)
	}
	if persistedPolicy.ShelfDisplayMode != "flat" {
		t.Fatalf("expected persisted shelf_display_mode=flat, got %q", persistedPolicy.ShelfDisplayMode)
	}

	// 2. SKU cover_attach_id 支持建行、UpdateCatalog 设值与显式置 nil 清空。
	cat := model.Category{Name: "封面测试类目"}
	if err := s.Create(ctx, &cat); err != nil {
		t.Fatal(err)
	}
	prod := model.Product{CategoryID: cat.ID, Code: "cov-prod", Name: "封面商品", DeliveryType: model.DeliveryCard}
	if err := s.Create(ctx, &prod); err != nil {
		t.Fatal(err)
	}
	sku := model.SKU{ProductID: prod.ID, Code: "cov-sku", Name: "默认档", PointsPrice: 100}
	if err := s.Create(ctx, &sku); err != nil {
		t.Fatal(err)
	}
	var loaded model.SKU
	if err := s.GetCatalog(ctx, sku.ID, &loaded); err != nil {
		t.Fatal(err)
	}
	if loaded.CoverAttachID != nil {
		t.Fatalf("expected initial sku cover_attach_id nil, got %v", loaded.CoverAttachID)
	}

	coverID := snowflake.ID(88001)
	loaded.CoverAttachID = &coverID
	if err := s.UpdateCatalog(ctx, &loaded); err != nil {
		t.Fatal(err)
	}
	if err := s.GetCatalog(ctx, sku.ID, &loaded); err != nil {
		t.Fatal(err)
	}
	if loaded.CoverAttachID == nil || *loaded.CoverAttachID != coverID {
		t.Fatalf("expected updated sku cover_attach_id=%d, got %v", coverID, loaded.CoverAttachID)
	}

	// 显式清空 cover_attach_id 为 nil 必须真实落库为 NULL。
	loaded.CoverAttachID = nil
	if err := s.UpdateCatalog(ctx, &loaded); err != nil {
		t.Fatal(err)
	}
	var cleared model.SKU
	if err := s.GetCatalog(ctx, sku.ID, &cleared); err != nil {
		t.Fatal(err)
	}
	if cleared.CoverAttachID != nil {
		t.Fatalf("expected cleared sku cover_attach_id nil, got %v", *cleared.CoverAttachID)
	}

	// 3. OrderItem 支持持久化 cover_attach_id 快照。
	ord := model.Order{
		OrderNo:          snowflake.NextID().String(),
		BuyerID:          17,
		BuyerDeptID:      81,
		SettlementMethod: model.AssetPoints,
		Unit:             model.UnitPoint,
		TotalPoints:      100,
		CompletedTime:    time.Now().UTC().Truncate(time.Millisecond),
	}
	if err := s.Create(ctx, &ord); err != nil {
		t.Fatal(err)
	}
	item := model.OrderItem{
		OrderID:       ord.ID,
		ProductID:     prod.ID,
		SKUID:         sku.ID,
		ProductName:   prod.Name,
		SKUName:       sku.Name,
		SKUCode:       sku.Code,
		SaleRevision:  1,
		DeliveryType:  model.DeliveryCard,
		PointsPrice:   100,
		Quantity:      1,
		TotalPoints:   100,
		CoverAttachID: &coverID,
	}
	if err := s.Create(ctx, &item); err != nil {
		t.Fatal(err)
	}
	var persistedItem model.OrderItem
	if err := db.WithContext(ctx).Table("blade_commerce_order_item").Select("cover_attach_id").Where("tenant_id = ? AND id = ?", "shop", item.ID).Take(&persistedItem).Error; err != nil {
		t.Fatal(err)
	}
	if persistedItem.CoverAttachID == nil || *persistedItem.CoverAttachID != coverID {
		t.Fatalf("expected persisted order_item.cover_attach_id=%d, got %v", coverID, persistedItem.CoverAttachID)
	}
}

// TestDeleteCatalogSKULockOrderNoUpgrade 验证 DeleteCatalog(SKU) 直接对 product 加引用锁、对 sku 加 UPDATE 锁，绝不触发 FOR SHARE -> UPDATE 锁升级。
func TestDeleteCatalogSKULockOrderNoUpgrade(t *testing.T) {
	db := sqliteStore(t)
	ctx := actorContext("shop", 7, 81)
	s := New(db, "shop")

	cat := model.Category{Name: "SKU删除类目"}
	if err := s.Create(ctx, &cat); err != nil {
		t.Fatal(err)
	}
	prod := model.Product{CategoryID: cat.ID, Code: "del-sku-prod", Name: "SKU删除商品", DeliveryType: model.DeliveryCard}
	if err := s.Create(ctx, &prod); err != nil {
		t.Fatal(err)
	}
	sku := model.SKU{ProductID: prod.ID, Code: "del-sku-1", Name: "待删规格", PointsPrice: 100}
	if err := s.Create(ctx, &sku); err != nil {
		t.Fatal(err)
	}

	var events []string
	if err := db.Callback().Query().Before("gorm:query").Register("test:sku_delete_lock_order", func(tx *gorm.DB) {
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok {
				events = append(events, tx.Statement.Table+":"+lk.Strength)
			}
		}
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Callback().Row().Before("gorm:row").Register("test:sku_delete_raw_ref", func(tx *gorm.DB) {
		if strings.Contains(tx.Statement.SQL.String(), "blade_commerce_product") {
			events = append(events, "raw:blade_commerce_product")
		}
		if strings.Contains(tx.Statement.SQL.String(), "blade_commerce_sku") {
			events = append(events, "raw:blade_commerce_sku")
		}
	}); err != nil {
		t.Fatal(err)
	}

	// 版本不匹配不得删除。
	stale := sku
	stale.LockVersion = 99
	if err := s.DeleteCatalog(ctx, &stale); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("expected ErrRecordNotFound on stale lock_version, got %v", err)
	}

	// 正常删除：只能出现 raw:blade_commerce_product + blade_commerce_sku:UPDATE，严禁先对 sku 做 raw/SHARE 再 UPDATE。
	events = nil
	if err := s.DeleteCatalog(ctx, &sku); err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || events[0] != "raw:blade_commerce_product" || events[1] != "blade_commerce_sku:UPDATE" {
		t.Fatalf("unexpected lock/reference sequence for DeleteCatalog(SKU): %v", events)
	}
}

type sqlCaptureLogger struct {
	logger.Interface
	sqls []string
}

func (l *sqlCaptureLogger) LogMode(logger.LogLevel) logger.Interface { return l }
func (l *sqlCaptureLogger) Info(context.Context, string, ...any)     {}
func (l *sqlCaptureLogger) Warn(context.Context, string, ...any)     {}
func (l *sqlCaptureLogger) Error(context.Context, string, ...any)    {}
func (l *sqlCaptureLogger) Trace(_ context.Context, _ time.Time, fc func() (string, int64), _ error) {
	sql, _ := fc()
	l.sqls = append(l.sqls, sql)
}

// TestCreateDeliveries_LargeBatchNoSavepoint 验证超过单批 250 条的 CreateDeliveries 在事务内执行时不会产生隐式 SAVEPOINT。
func TestCreateDeliveries_LargeBatchNoSavepoint(t *testing.T) {
	db := sqliteStore(t)
	ctx := actorContext("shop", 7, 81)
	s := New(db, "shop")

	cat := model.Category{Name: "大批量交付类目"}
	if err := s.Create(ctx, &cat); err != nil {
		t.Fatal(err)
	}
	prod := model.Product{CategoryID: cat.ID, Code: "batch-del-prod", Name: "大批量卡密商品", DeliveryType: model.DeliveryCard}
	if err := s.Create(ctx, &prod); err != nil {
		t.Fatal(err)
	}
	sku := model.SKU{ProductID: prod.ID, Code: "batch-del-sku", Name: "大批量规格", PointsPrice: 1}
	if err := s.Create(ctx, &sku); err != nil {
		t.Fatal(err)
	}
	const total = 300
	ord := model.Order{
		OrderNo: snowflake.NextID().String(), BuyerID: 17, BuyerDeptID: 81,
		SettlementMethod: model.AssetPoints, Unit: model.UnitPoint, TotalPoints: total,
		CompletedTime: time.Now().UTC().Truncate(time.Millisecond),
	}
	if err := s.Create(ctx, &ord); err != nil {
		t.Fatal(err)
	}
	item := model.OrderItem{
		OrderID: ord.ID, ProductID: prod.ID, SKUID: sku.ID, ProductName: prod.Name, SKUName: sku.Name,
		SKUCode: sku.Code, SaleRevision: 1, DeliveryType: model.DeliveryCard, PointsPrice: 1,
		Quantity: total, TotalPoints: total,
	}
	if err := s.Create(ctx, &item); err != nil {
		t.Fatal(err)
	}
	batch := model.CardBatch{
		SKUID: sku.ID, RequestID: strings.Repeat("d", 16), SourceName: "batch-300",
		ContentDigest: strings.Repeat("e", 64), CardCount: total,
	}
	if err := s.Create(ctx, &batch); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	deliveries := make([]model.Delivery, 0, total)
	for i := 0; i < total; i++ {
		card := model.Card{
			SKUID: sku.ID, BatchID: batch.ID, Ciphertext: []byte("cipher"),
			KeyVersion: "test-key", ContentHash: strings.Repeat("a", 58) + string([]byte{'0' + byte(i/100), '0' + byte((i/10)%10), '0' + byte(i%10)}),
		}
		if err := s.Create(ctx, &card); err != nil {
			t.Fatal(err)
		}
		if err := db.WithContext(ctx).Exec(
			"UPDATE blade_commerce_card SET status = 2, order_item_id = ?, sold_time = ?, update_user = ?, update_time = ? WHERE tenant_id = ? AND id = ? AND is_deleted = 0 AND status = 1",
			item.ID, now, 7, now, "shop", card.ID,
		).Error; err != nil {
			t.Fatal(err)
		}
		cardID := card.ID
		deliveries = append(deliveries, model.Delivery{
			OrderItemID:  item.ID,
			UnitNo:       int32(i + 1),
			DeliveryType: model.DeliveryCard,
			CardID:       &cardID,
		})
	}

	spy := &sqlCaptureLogger{}
	spyStore := New(db.Session(&gorm.Session{Logger: spy}), "shop")
	if err := spyStore.InTx(ctx, func(tx *Store) error {
		return tx.CreateDeliveries(ctx, deliveries)
	}); err != nil {
		t.Fatal(err)
	}

	var savepointCount int
	for _, sql := range spy.sqls {
		if strings.Contains(strings.ToUpper(sql), "SAVEPOINT") {
			savepointCount++
		}
	}
	if savepointCount != 0 {
		t.Fatalf("expected 0 SAVEPOINT during 300-row CreateDeliveries in tx, got %d (%v)", savepointCount, spy.sqls)
	}

	var persisted int64
	if err := db.WithContext(ctx).Table("blade_commerce_delivery").Where("tenant_id = ? AND order_item_id = ?", "shop", item.ID).Count(&persisted).Error; err != nil {
		t.Fatal(err)
	}
	if persisted != total {
		t.Fatalf("expected %d persisted deliveries, got %d", total, persisted)
	}
}
