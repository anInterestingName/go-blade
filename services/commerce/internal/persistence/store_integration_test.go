//go:build integration

// Package persistence 在真实隔离 PostgreSQL 上验证写入契约、数据库约束和并发 CAS。
package persistence

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"
)

// TestPostgreSQLCommerceUniqueForeignKeyAndCheckConstraints 验证对应边界的成功、拒绝或恢复行为。
func TestPostgreSQLCommerceUniqueForeignKeyAndCheckConstraints(t *testing.T) {
	db := testkit.PostgreSQLDatabase(t, filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations"))
	f := createCardFacts(t, db)
	ctx := actorContext("shop", 7, 81)
	s := New(db, "shop")
	expect := func(err error, code string, index string) {
		t.Helper()
		var e *pgconn.PgError
		if !errors.As(err, &e) || e.Code != code || e.ConstraintName != index {
			t.Fatalf("want PostgreSQL %s %s; got %v", code, index, err)
		}
	}
	clone := func(table string, id snowflake.ID, overrides map[string]any) error {
		row := map[string]any{}
		if err := db.Table(table).Where("id = ?", id).Take(&row).Error; err != nil {
			t.Fatal(err)
		}
		row["id"] = snowflake.NextID()
		for k, v := range overrides {
			row[k] = v
		}
		return db.Table(table).Create(row).Error
	}
	for _, tc := range []struct {
		name, table string
		id          snowflake.ID
		overrides   map[string]any
		index       string
	}{
		{"account", "blade_commerce_asset_account", f.account.ID, nil, "uq_c_asset_account_owner"},
		{"card hash", "blade_commerce_card", f.card.ID, nil, "uq_c_card_hash"},
		{"entry revision", "blade_commerce_asset_entry", f.entry.ID, map[string]any{"source_id": snowflake.NextID()}, "uq_c_asset_entry_revision"},
		{"entry source", "blade_commerce_asset_entry", f.entry.ID, map[string]any{"account_revision": 2}, "uq_c_asset_entry_source"},
		{"request", "blade_commerce_request", f.request.ID, nil, "uq_c_request_key"},
		{"order number", "blade_commerce_order", f.order.ID, nil, "uq_c_order_no"},
		{"order item", "blade_commerce_order_item", f.item.ID, nil, "uq_c_order_item_order"},
		{"single card delivery", "blade_commerce_delivery", f.delivery.ID, map[string]any{"unit_no": 2}, "uq_c_delivery_card"},
	} {
		t.Run(tc.name, func(t *testing.T) { expect(clone(tc.table, tc.id, tc.overrides), "23505", tc.index) })
	}
	order := f.order
	order.ID = 0
	order.OrderNo = snowflake.NextID().String()
	if err := s.Create(ctx, &order); err != nil {
		t.Fatal(err)
	}
	expect(clone("blade_commerce_settlement", f.settlement.ID, map[string]any{"order_id": order.ID}), "23505", "uq_c_settlement_entry")
	manual := model.AssetEntry{AccountID: f.account.ID, AccountRevision: 2, Delta: 1, BeforeValue: 0, AfterValue: 1, SourceType: "MANUAL", SourceID: snowflake.NextID(), Reason: "synthetic manual"}
	if err := s.Create(ctx, &manual); err != nil {
		t.Fatal(err)
	}
	expect(clone("blade_commerce_settlement", f.settlement.ID, map[string]any{"asset_entry_id": manual.ID}), "23505", "uq_c_settlement_order")
	reversal := model.AssetEntry{AccountID: f.account.ID, AccountRevision: 3, Delta: -1, BeforeValue: 1, AfterValue: 0, SourceType: "REVERSAL", SourceID: snowflake.NextID(), Reason: "synthetic reversal", ReversalOfID: &manual.ID}
	if err := s.Create(ctx, &reversal); err != nil {
		t.Fatal(err)
	}
	expect(clone("blade_commerce_asset_entry", reversal.ID, map[string]any{"account_revision": 4, "source_id": snowflake.NextID()}), "23505", "uq_c_asset_entry_reversal")
	// 直接 SQL 绕过应用检查仍由同租户复合外键兜底。
	expect(clone("blade_commerce_asset_entry", f.entry.ID, map[string]any{"tenant_id": "other"}), "23503", "fk_c_asset_entry_1")
	expect(db.Exec("UPDATE blade_commerce_asset_account SET available = -1 WHERE tenant_id = ? AND id = ?", "shop", f.account.ID).Error, "23514", "ck_c_asset_account_2")
	expect(db.Exec("UPDATE blade_commerce_asset_account SET is_deleted = 1 WHERE tenant_id = ? AND id = ?", "shop", f.account.ID).Error, "23514", "ck_c_asset_account_5")
	expect(db.Exec("UPDATE blade_commerce_category SET status = 0 WHERE tenant_id = ? AND id = ?", "shop", f.category.ID).Error, "23514", "ck_c_category_2")
	// 逻辑删除永久占用编码；大小写是两个不同编码。
	p := model.Product{CategoryID: f.category.ID, Code: "CaseCode", Name: "temporary", DeliveryType: model.DeliveryCard, Description: "test"}
	if err := s.Create(ctx, &p); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteCatalog(ctx, &p); err != nil {
		t.Fatal(err)
	}
	dup := p
	dup.ID = 0
	expect(s.Create(ctx, &dup), "23505", "uq_c_product_code")
	dup.Code = "casecode"
	dup.ID = 0
	if err := s.Create(ctx, &dup); err != nil {
		t.Fatal(err)
	}
}

func exerciseConcurrentCASAndDeletedParent(t *testing.T, db *gorm.DB) {
	ctx := actorContext("shop", 7, 81)
	s := New(db, "shop")
	category := model.Category{Name: "CAS"}
	if err := s.Create(ctx, &category); err != nil {
		t.Fatal(err)
	}
	var successes atomic.Int32
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for range 2 {
		wg.Go(func() {
			copy := category
			copy.Name = "changed"
			err := s.UpdateCatalog(ctx, &copy)
			if err == nil {
				successes.Add(1)
			} else {
				errs <- err
			}
		})
	}
	wg.Wait()
	close(errs)
	if successes.Load() != 1 {
		t.Fatal(successes.Load())
	}
	for err := range errs {
		if !errors.Is(err, ErrConflict) {
			t.Fatal(err)
		}
	}
	if err := s.GetCatalog(ctx, category.ID, &category); err != nil {
		t.Fatal(err)
	}
	p := model.Product{CategoryID: category.ID, Code: snowflake.NextID().String(), Name: "parent", DeliveryType: model.DeliveryCard, Description: "test"}
	if err := s.Create(ctx, &p); err != nil {
		t.Fatal(err)
	}
	// 创建 SKU 和删除父商品竞争同一商品行锁，不能同时成功产生有效孤儿。
	start := make(chan struct{})
	createErr, deleteErr := make(chan error, 1), make(chan error, 1)
	go func() {
		<-start
		createErr <- s.Create(ctx, &model.SKU{ProductID: p.ID, Code: snowflake.NextID().String(), Name: "child", PointsPrice: 1})
	}()
	go func() { <-start; copy := p; deleteErr <- s.DeleteCatalog(ctx, &copy) }()
	close(start)
	a, b := <-createErr, <-deleteErr
	if a == nil && b == nil {
		t.Fatal("deleted parent acquired a live child")
	}
	if a != nil && !errors.Is(a, ErrReference) {
		t.Fatal(a)
	}
	if b != nil && !errors.Is(b, ErrReference) {
		t.Fatal(b)
	}
	var orphan int64
	if err := db.WithContext(context.Background()).Raw(`SELECT COUNT(*) FROM blade_commerce_sku s JOIN blade_commerce_product p ON p.id=s.product_id AND p.tenant_id=s.tenant_id WHERE s.tenant_id=? AND p.tenant_id=? AND s.is_deleted=0 AND p.is_deleted=1`, "shop", "shop").Scan(&orphan).Error; err != nil {
		t.Fatal(err)
	}
	if orphan != 0 {
		t.Fatal(orphan)
	}
}
