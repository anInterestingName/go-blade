// Package server 验证事务故障、整批导入、算术边界及只读差异定位。
package server

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/xerr"
	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"
)

// TestEveryRedemptionWriteRollsBack 验证每个持久化步骤失败后所有事实回滚，同号恢复可成功。
func TestEveryRedemptionWriteRollsBack(t *testing.T) {
	exerciseFaults(t, func(t *testing.T) *Server { return service(t, sqliteDB(t)) })
}

// TestBoundedDeadlockRetryAndCatalogCAS 验证整笔死锁重试不携带回滚主键，以及目录CAS和多级环校验。
func TestBoundedDeadlockRetryAndCatalogCAS(t *testing.T) {
	s := service(t, sqliteDB(t))
	ctx := actor(7)
	attempts := 0
	must(t, s.db.Callback().Create().After("gorm:create").Register("test_deadlock", func(tx *gorm.DB) {
		if tx.Statement.Table == "blade_commerce_category" {
			attempts++
			if attempts < 3 {
				tx.AddError(&pgconn.PgError{Code: "40P01", Message: "synthetic deadlock"})
			}
		}
	}))
	parent, e := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "root", Status: 1})
	must(t, e)
	s.db.Callback().Create().Remove("test_deadlock")
	if attempts != 3 {
		t.Fatal("bounded whole transaction retry")
	}
	child, e := s.SaveCategory(ctx, &v1.SaveCategoryRequest{ParentId: parent.Id, Name: "child", Status: 1})
	must(t, e)
	_, e = s.SaveCategory(ctx, &v1.SaveCategoryRequest{Id: parent.Id, ParentId: child.Id, Name: "cycle", Status: 1, LockVersion: parent.LockVersion})
	if e == nil {
		t.Fatal("indirect cycle")
	}
	p, e := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: parent.Id, Code: "cas_product", Name: "draft", DeliveryType: "CARD"})
	must(t, e)
	_, e = s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: p.Id, Status: 2, LockVersion: p.LockVersion})
	wantCode(t, e, xerr.CommerceNotSaleable)
	sku, e := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: p.Id, Code: "cas_sku", Name: "SKU", PointsPrice: "1", Status: 1})
	must(t, e)
	updated, e := s.SaveSKU(ctx, &v1.SaveSKURequest{Id: sku.Id, ProductId: p.Id, Code: "cas_sku", Name: "SKU changed", PointsPrice: "2", Status: 1, LockVersion: sku.LockVersion})
	must(t, e)
	if updated.SaleRevision != "2" || updated.LockVersion != "2" {
		t.Fatal("separate revisions")
	}
	_, e = s.SaveSKU(ctx, &v1.SaveSKURequest{Id: sku.Id, ProductId: p.Id, Code: "cas_sku", Name: "stale", PointsPrice: "3", Status: 1, LockVersion: sku.LockVersion})
	wantCode(t, e, xerr.CommerceConflict)
	_, e = s.DeleteSKU(ctx, &v1.DeleteRequest{Id: sku.Id, LockVersion: updated.LockVersion})
	must(t, e)
	_, e = s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: p.Id, Code: "cas_sku", Name: "reused deleted", PointsPrice: "1", Status: 1})
	if e == nil {
		t.Fatal("deleted code reused")
	}
	file, e := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: parent.Id, Code: "missing_file", Name: "FILE draft", DeliveryType: "FILE"})
	must(t, e)
	_, e = s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: file.Id, Code: "missing_file_sku", Name: "FILE", PointsPrice: "1", Status: 1})
	must(t, e)
	_, e = s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: file.Id, Status: 2, LockVersion: file.LockVersion})
	wantCode(t, e, xerr.CommerceFileUnavailable)
}

func exerciseFaults(t *testing.T, newServer func(*testing.T) *Server) {
	for _, kind := range []string{"CARD", "FILE"} {
		stages := []string{"request:create", "order:create", "order_item:create", "asset_account:update", "asset_entry:create", "settlement:create", "delivery:create"}
		if kind == "CARD" {
			stages = append(stages, "card:update")
		} else {
			stages = append(stages, "entitlement:create")
		}
		for _, stage := range stages {
			t.Run(kind+"_"+stage, func(t *testing.T) {
				s := newServer(t)
				_, _, sku := seed(t, s, kind, 2)
				fund(t, s, 8, "50", "fault_funding_001")
				req := redeemRequest(t, s, sku, "fault_redemption1")
				before := snapshot(t, s.db)
				parts := strings.Split(stage, ":")
				callback := func(tx *gorm.DB) {
					if tx.Statement.Table == "blade_commerce_"+parts[0] {
						tx.AddError(fmt.Errorf("synthetic fault after %s", stage))
					}
				}
				name := "test_commerce_fault"
				if parts[1] == "create" {
					must(t, s.db.Callback().Create().After("gorm:create").Register(name, callback))
					t.Cleanup(func() { s.db.Callback().Create().Remove(name) })
				} else {
					must(t, s.db.Callback().Update().After("gorm:update").Register(name, callback))
					t.Cleanup(func() { s.db.Callback().Update().Remove(name) })
				}
				_, e := s.Redeem(actor(8), req)
				if e == nil {
					t.Fatal("fault committed")
				}
				if !reflect.DeepEqual(before, snapshot(t, s.db)) {
					t.Fatal("partial transaction")
				}
				if parts[1] == "create" {
					s.db.Callback().Create().Remove(name)
				} else {
					s.db.Callback().Update().Remove(name)
				}
				_, e = s.Redeem(actor(8), req)
				must(t, e)
			})
		}
	}
}

// TestImportReplayAndWholeBatchFailure 验证全批拒绝、历史去重及导入失败回滚。
func TestImportReplayAndWholeBatchFailure(t *testing.T) { exerciseImport(t, service(t, sqliteDB(t))) }

func exerciseImport(t *testing.T, s *Server) {
	_, _, sku := seed(t, s, "CARD", 1)
	ctx := actor(7)
	for _, contents := range [][]string{{""}, {"same", "same"}, {strings.Repeat("x", 513)}, {"synthetic-card-0000"}} {
		p, e := s.PreviewCards(ctx, &v1.PreviewCardsRequest{SkuId: sku, Contents: contents, SourceName: "synthetic"})
		must(t, e)
		if p.Valid || p.ErrorCount == 0 || p.PreviewDigest != "" {
			t.Fatal("invalid preview")
		}
	}
	rows := []string{"synthetic-new-1", "synthetic-new-2"}
	pre, e := s.PreviewCards(ctx, &v1.PreviewCardsRequest{SkuId: sku, Contents: rows, SourceName: "synthetic"})
	must(t, e)
	req := &v1.ImportCardsRequest{SkuId: sku, Contents: rows, SourceName: "synthetic", PreviewDigest: pre.PreviewDigest, RequestId: "import_recovery_01"}
	before := snapshot(t, s.db)
	must(t, s.db.Callback().Create().After("gorm:create").Register("test_import_fault", func(tx *gorm.DB) {
		if tx.Statement.Table == "blade_commerce_card" {
			tx.AddError(fmt.Errorf("synthetic card insertion failure"))
		}
	}))
	_, e = s.ImportCards(ctx, req)
	if e == nil {
		t.Fatal("import fault committed")
	}
	s.db.Callback().Create().Remove("test_import_fault")
	if !reflect.DeepEqual(before, snapshot(t, s.db)) {
		t.Fatal("partial import")
	}
	batch, e := s.ImportCards(ctx, req)
	must(t, e)
	replay, e := s.ImportCards(ctx, req)
	must(t, e)
	if replay.Id != batch.Id {
		t.Fatal("import replay")
	}
	req.RequestId = "import_duplicate02"
	_, e = s.ImportCards(ctx, req)
	wantCode(t, e, xerr.CommerceImportInvalid)
	cards, e := s.ListCards(ctx, &v1.InventoryListRequest{SkuId: sku})
	must(t, e)
	id := cards.Records[0].Id
	_, e = s.SetCardStatus(ctx, &v1.SetCardStatusRequest{Id: id, Status: 3})
	must(t, e)
	_, e = s.SetCardStatus(ctx, &v1.SetCardStatusRequest{Id: id, Status: 1})
	must(t, e)
}

// TestArithmeticAndReconcileDifferences 验证余额溢出、未知方法与合成差异定位。
func TestArithmeticAndReconcileDifferences(t *testing.T) {
	s := service(t, sqliteDB(t))
	ctx := actor(7)
	_, _, sku := seed(t, s, "CARD", 1)
	fund(t, s, 8, "9223372036854775807", "maximum_funding01")
	_, e := s.AdjustPoints(ctx, &v1.AdjustPointsRequest{OwnerId: "8", AssetType: "POINTS", Delta: "1", Reason: "overflow", RequestId: "maximum_overflow1"})
	wantCode(t, e, xerr.CommerceArithmeticInvalid)
	r := redeemRequest(t, s, sku, "unsupported_type1")
	r.SettlementMethod = "BALANCE"
	_, e = s.Redeem(actor(8), r)
	wantCode(t, e, xerr.CommerceMethodUnsupported)
	q := s.db.Table("blade_commerce_asset_account").Where("tenant_id = ? AND owner_id = ?", "shop", 8).Update("available", 9)
	must(t, q.Error)
	before := snapshot(t, s.db)
	report, e := s.Reconcile(ctx, &v1.ReconcileRequest{FromTime: time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano), ToTime: time.Now().UTC().Add(300 * time.Millisecond).Format(time.RFC3339Nano)})
	must(t, e)
	if len(report.Records) != 1 || report.Records[0].Kind != "ACCOUNT_CHAIN" {
		t.Fatal("difference missing")
	}
	if !reflect.DeepEqual(before, snapshot(t, s.db)) {
		t.Fatal("auto repair")
	}
}

// TestRestrictedReconciliationDoesNotInventDifferences 验证关联超范围时不越权读取、不产生假差异。
func TestRestrictedReconciliationDoesNotInventDifferences(t *testing.T) {
	s := service(t, sqliteDB(t))
	_, _, sku := seed(t, s, "CARD", 1)
	fund(t, s, 8, "20", "scope_funding_001")
	_, e := s.Redeem(actor(8), redeemRequest(t, s, sku, "scope_redemption1"))
	must(t, e)
	must(t, s.db.Table("blade_commerce_card").Where("tenant_id = ?", "shop").Update("create_dept", 99).Error)
	must(t, s.db.Table("blade_commerce_asset_account").Where("tenant_id = ?", "shop").Update("owner_dept_id", 99).Error)
	s.policy = testPolicy{scope: database.DataScope{Type: database.DataScopeDept, DeptID: 81}}
	out, e := s.Reconcile(actor(7), &v1.ReconcileRequest{FromTime: time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano), ToTime: time.Now().UTC().Add(100 * time.Millisecond).Format(time.RFC3339Nano)})
	must(t, e)
	if len(out.Records) != 0 || !out.Truncated {
		t.Fatal("out of scope association reported as corruption")
	}
}

// TestReconciliationCursorPagination 验证稳定根对象分页、过滤绑定和全程只读。
func TestReconciliationCursorPagination(t *testing.T) { exercisePagination(t, service(t, sqliteDB(t))) }

func exercisePagination(t *testing.T, s *Server) {
	_, _, sku := seed(t, s, "CARD", 4)
	fund(t, s, 8, "100", "pagination_fund01")
	for j := 0; j < 4; j++ {
		_, e := s.Redeem(actor(8), redeemRequest(t, s, sku, fmt.Sprintf("pagination_order_%02d", j)))
		must(t, e)
	}
	req := &v1.ReconcileRequest{FromTime: time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano), ToTime: time.Now().UTC().Add(100 * time.Millisecond).Format(time.RFC3339Nano), PageSize: 2}
	before := snapshot(t, s.db)
	roots := int32(0)
	pages := 0
	var firstCursor string
	for {
		out, e := s.Reconcile(actor(7), req)
		must(t, e)
		pages++
		roots += out.ScannedRoots
		if len(out.Records) != 0 || out.ScannedRoots > 2 {
			t.Fatal("pagination result")
		}
		if out.NextCursor == "" {
			if out.Truncated {
				t.Fatal("unexpected incomplete final page")
			}
			break
		}
		if !out.Truncated || out.NextCursor == req.Cursor {
			t.Fatal("cursor did not advance")
		}
		if firstCursor == "" {
			firstCursor = out.NextCursor
		}
		req.Cursor = out.NextCursor
		if pages > 5 {
			t.Fatal("pagination loop")
		}
	}
	if roots != 5 || pages != 3 || !reflect.DeepEqual(before, snapshot(t, s.db)) {
		t.Fatal("pagination roots or read-only contract")
	}
	req.Cursor = firstCursor
	req.FromTime = time.Now().UTC().Add(-2 * time.Hour).Format(time.RFC3339Nano)
	_, e := s.Reconcile(actor(7), req)
	wantCode(t, e, xerr.RequestParamError)
	// 指定账户也能跨账户页和订单页继续，不能在订单阶段丢失owner过滤。
	accounts, e := s.ListAccounts(actor(7), &v1.AccountListRequest{OwnerId: "8"})
	must(t, e)
	req.AccountId = accounts.Records[0].Id
	req.Cursor = ""
	req.PageSize = 1
	count := int32(0)
	for j := 0; j < 7; j++ {
		out, e := s.Reconcile(actor(7), req)
		must(t, e)
		count += out.ScannedRoots
		req.Cursor = out.NextCursor
		if out.NextCursor == "" {
			break
		}
	}
	if count != 5 {
		t.Fatal("account cursor lost owner filter")
	}
}
