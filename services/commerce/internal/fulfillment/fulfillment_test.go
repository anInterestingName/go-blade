package fulfillment

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/persistence"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type sqlRecorder struct {
	mu   sync.Mutex
	sqls []string
}

func (r *sqlRecorder) LogMode(gormlogger.LogLevel) gormlogger.Interface { return r }
func (r *sqlRecorder) Info(context.Context, string, ...any)             {}
func (r *sqlRecorder) Warn(context.Context, string, ...any)             {}
func (r *sqlRecorder) Error(context.Context, string, ...any)            {}
func (r *sqlRecorder) Trace(_ context.Context, _ time.Time, fc func() (string, int64), _ error) {
	sql, _ := fc()
	r.mu.Lock()
	r.sqls = append(r.sqls, sql)
	r.mu.Unlock()
}

func (r *sqlRecorder) reset() {
	r.mu.Lock()
	r.sqls = nil
	r.mu.Unlock()
}

func (r *sqlRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.sqls))
	copy(out, r.sqls)
	return out
}

func setupFulfillmentTestDB(t *testing.T) (*gorm.DB, *sqlRecorder) {
	t.Helper()
	rec := &sqlRecorder{}
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: rec})
	require.NoError(t, err)
	pool, err := db.DB()
	require.NoError(t, err)
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = pool.Close() })
	for _, p := range []gorm.Plugin{tenant.NewTenantPlugin(), database.NewAuditPlugin(), database.NewDataScopePlugin()} {
		require.NoError(t, db.Use(p))
	}
	require.NoError(t, persistence.InitSQLiteSchema(context.Background(), db))
	return db, rec
}

func fulfillmentActorCtx(tenantID string, userID, deptID int64) context.Context {
	ctx := tenant.WithTenant(context.Background(), tenantID)
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: tenantID, UserID: userID, DeptID: deptID, Category: jwt.TokenTypeAccess})
	return database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
}

// TestComplete100CardsBatchSQLBudgetAndNoSavepoint 验证 100 张卡密履约 SQL 数 < 15 且零 SAVEPOINT。
func TestComplete100CardsBatchSQLBudgetAndNoSavepoint(t *testing.T) {
	db, rec := setupFulfillmentTestDB(t)
	ctx := fulfillmentActorCtx("shop", 101, 10)
	store := persistence.New(db, "shop")

	cat := model.Category{Name: "卡密分类"}
	require.NoError(t, store.Create(ctx, &cat))
	prod := model.Product{CategoryID: cat.ID, Code: "prod-100", Name: "批量卡密", DeliveryType: model.DeliveryCard}
	require.NoError(t, store.Create(ctx, &prod))
	sku := model.SKU{ProductID: prod.ID, Code: "sku-100", Name: "标准规格", PointsPrice: 10}
	require.NoError(t, store.Create(ctx, &sku))
	batch := model.CardBatch{
		SKUID: sku.ID, RequestID: "batch_req_100_0001", SourceName: "batch",
		ContentDigest: strings.Repeat("a", 64), CardCount: 100,
	}
	require.NoError(t, store.Create(ctx, &batch))

	cards := make([]model.Card, 100)
	for j := range cards {
		cards[j] = model.Card{
			SKUID:       sku.ID,
			BatchID:     batch.ID,
			Ciphertext:  []byte("synthetic-encrypted-payload-0001"),
			KeyVersion:  "v1",
			ContentHash: strings.Repeat("b", 60) + string([]byte{'0' + byte(j/100), '0' + byte((j/10)%10), '0' + byte(j%10), 'x'}),
		}
	}
	require.NoError(t, store.CreateCards(ctx, cards))

	ord := model.Order{
		OrderNo: "P10001", BuyerID: 101, BuyerDeptID: 10,
		SettlementMethod: model.AssetPoints, Unit: model.UnitPoint,
		TotalPoints: 1000, CompletedTime: domain.Now(),
	}
	require.NoError(t, store.Create(ctx, &ord))
	item := model.OrderItem{
		OrderID: ord.ID, ProductID: prod.ID, SKUID: sku.ID,
		ProductName: prod.Name, SKUName: sku.Name, SKUCode: sku.Code,
		SaleRevision: 1, DeliveryType: model.DeliveryCard,
		PointsPrice: 10, Quantity: 100, TotalPoints: 1000,
	}
	require.NoError(t, store.Create(ctx, &item))

	sess, err := domain.Open(ctx, db, "shop")
	require.NoError(t, err)

	rec.reset()
	err = sess.Transaction(ctx, func(tx *domain.Session) error {
		return Complete(ctx, tx, ord, item, cards)
	})
	require.NoError(t, err)

	sqls := rec.snapshot()
	require.Less(t, len(sqls), 15, "100 卡密履约 SQL 数必须小于 15，实际=%d: %v", len(sqls), sqls)
	for _, sql := range sqls {
		require.NotContains(t, strings.ToUpper(sql), "SAVEPOINT", "禁止出现子事务 SAVEPOINT: %s", sql)
	}

	var soldCount int64
	require.NoError(t, db.Table("blade_commerce_card").
		Where("tenant_id = 'shop' AND order_item_id = ? AND status = ?", item.ID, model.CardSold).
		Count(&soldCount).Error)
	require.EqualValues(t, 100, soldCount)

	var deliveryCount int64
	require.NoError(t, db.Table("blade_commerce_delivery").
		Where("tenant_id = 'shop' AND order_item_id = ? AND delivery_type = ?", item.ID, model.DeliveryCard).
		Count(&deliveryCount).Error)
	require.EqualValues(t, 100, deliveryCount)

	// 校验非法数量/错规格被安全拦截且不影响已售记录。
	err = sess.Transaction(ctx, func(tx *domain.Session) error {
		return Complete(ctx, tx, ord, item, cards[:1])
	})
	var ce *xerr.CodeError
	require.ErrorAs(t, err, &ce)
	require.Equal(t, xerr.CommerceStockInsufficient, ce.Code)

	err = sess.Transaction(ctx, func(tx *domain.Session) error {
		badItem := item
		badItem.SKUID = snowflake.NextID()
		badItem.Quantity = 1
		return Complete(ctx, tx, ord, badItem, cards[:1])
	})
	require.ErrorAs(t, err, &ce)
	require.Equal(t, xerr.CommerceConflict, ce.Code)
}
