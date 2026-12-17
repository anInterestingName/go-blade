// Package server 验证C批次实际RPC入口的权限、账本、库存、兑换与历史交付。
package server

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	rv1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/inventory"
	"github.com/go-blade/services/commerce/internal/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type testPolicy struct {
	scope database.DataScope
	deny  bool
}

// Authorize 提供隔离测试的可信范围，生产不装配此策略。

func (p testPolicy) Authorize(ctx context.Context, action string, target snowflake.ID) (context.Context, snowflake.ID, error) {
	if p.deny || !strings.HasPrefix(action, "commerce:") {
		return ctx, 0, xerr.NewCodeError(xerr.Forbidden, "无操作权限")
	}
	return database.WithDataScope(ctx, p.scope), 81, nil
}

type testResource struct {
	fail    bool
	version string
}

// RegisterCommerceAsset 返回隔离合成资料版本。

func (r *testResource) RegisterCommerceAsset(ctx context.Context, req *rv1.RegisterCommerceAssetRequest, _ ...grpc.CallOption) (*rv1.RegisterCommerceAssetResponse, error) {
	if r.fail {
		return nil, errors.New("synthetic resource failure")
	}
	return &rv1.RegisterCommerceAssetResponse{AttachId: req.AttachId, ResourceVersion: r.version, DisplayName: "synthetic.txt", ContentSha256: strings.Repeat("a", 64)}, nil
}

// ValidateCommerceCover 返回隔离合成封面验证结果。
func (r *testResource) ValidateCommerceCover(ctx context.Context, req *rv1.RegisterCommerceAssetRequest, o ...grpc.CallOption) (*rv1.RegisterCommerceAssetResponse, error) {
	return r.RegisterCommerceAsset(ctx, req, o...)
}

// SignCommerceAsset 返回隔离合成 S3/MinIO 60 秒预签名直链。
func (r *testResource) SignCommerceAsset(ctx context.Context, req *rv1.SignCommerceAssetRequest, _ ...grpc.CallOption) (*rv1.SignCommerceAssetResponse, error) {
	if r.fail {
		return nil, errors.New("synthetic resource failure")
	}
	return &rv1.SignCommerceAssetResponse{
		Url:       "https://oss.example.test/blade/shop/20261211/synthetic.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Expires=60&response-content-disposition=attachment",
		ExpiresIn: 60,
	}, nil
}

func actor(uid int64) context.Context {
	ctx := tenant.WithTenant(context.Background(), "shop")
	return jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "shop", UserID: uid, DeptID: 81, Category: jwt.TokenTypeAccess})
}

func cloneRedeem(r *v1.RedeemRequest) *v1.RedeemRequest { return proto.Clone(r).(*v1.RedeemRequest) }

func models() []any {
	return []any{&model.Category{}, &model.Product{}, &model.ShopPolicy{}, &model.SKU{}, &model.ProductAsset{}, &model.CardBatch{}, &model.AssetAccount{}, &model.Order{}, &model.OrderItem{}, &model.Card{}, &model.AssetEntry{}, &model.Settlement{}, &model.Entitlement{}, &model.Delivery{}, &model.Request{}, &model.ServiceBinding{}, &model.FulfillmentTask{}, &model.DirectPurchase{}, &model.UpgradeQuote{}}
}

func sqliteDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, e := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent), TranslateError: true})
	must(t, e)
	pool, _ := db.DB()
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() { pool.Close() })
	for _, plugin := range []gorm.Plugin{tenant.NewTenantPlugin(), database.NewAuditPlugin(), database.NewDataScopePlugin()} {
		must(t, db.Use(plugin))
	}
	for _, entity := range models() {
		stmt := &gorm.Statement{DB: db}
		must(t, stmt.Parse(entity))
		columns := []string{}
		for _, f := range stmt.Schema.Fields {
			decl := f.DBName + " " + strings.ReplaceAll(db.Dialector.DataTypeOf(f), "datetime(3)", "datetime")
			if f.PrimaryKey {
				decl += " PRIMARY KEY"
			}
			if f.NotNull {
				decl += " NOT NULL"
			}
			columns = append(columns, decl)
		}
		must(t, db.Exec("CREATE TABLE "+stmt.Schema.Table+" ("+strings.Join(columns, ",")+")").Error)
	}
	for _, idx := range []struct{ table, cols string }{{"request", "tenant_id,actor_id,operation,request_id"}, {"product", "tenant_id,code"}, {"sku", "tenant_id,code"}, {"asset_account", "tenant_id,owner_id,asset_type"}, {"asset_entry", "tenant_id,reversal_of_id"}, {"service_binding", "tenant_id,sku_id"}, {"fulfillment_task", "tenant_id,order_id"}} {
		must(t, db.Exec("CREATE UNIQUE INDEX test_"+idx.table+" ON blade_commerce_"+idx.table+" ("+idx.cols+")").Error)
	}
	must(t, db.Exec("CREATE UNIQUE INDEX test_card ON blade_commerce_card (tenant_id,sku_id,content_hash) WHERE is_deleted = 0").Error)
	must(t, db.Exec("CREATE UNIQUE INDEX test_shop_policy ON blade_commerce_shop_policy (tenant_id) WHERE is_deleted = 0").Error)
	return db
}

func must(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}
func wantCode(t *testing.T, e error, code int) {
	t.Helper()
	if e == nil {
		t.Fatalf("wanted business error %d", code)
	}
	actual, _, ok := xerr.ParseGrpcBizError(status.Convert(e).Message())
	if !ok || actual != code {
		t.Fatalf("wanted %d, got %v", code, e)
	}
}

func service(t *testing.T, db *gorm.DB) *Server {
	t.Helper()
	key := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32)))
	hash := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("h", 32)))
	keys, e := inventory.NewKeyring("v1", map[string]string{"v1": key}, hash)
	must(t, e)
	return New(db, "shop", keys, &testResource{version: "resource-v1"}, testPolicy{scope: database.DataScope{Type: database.DataScopeAll}})
}

func seed(t *testing.T, s *Server, kind string, count int) (string, string, string) {
	t.Helper()
	ctx := actor(7)
	c, e := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "Synthetic category", Status: 1})
	must(t, e)
	p, e := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: c.Id, Code: "product_" + kind, Name: "Before product", DeliveryType: kind})
	must(t, e)
	sku, e := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: p.Id, Code: "sku_" + kind, Name: "Before SKU", PointsPrice: "10", Status: 1})
	must(t, e)
	if kind == "CARD" {
		rows := []string{}
		for j := 0; j < count; j++ {
			rows = append(rows, fmt.Sprintf("synthetic-card-%04d", j))
		}
		if count > 0 {
			pre, e := s.PreviewCards(ctx, &v1.PreviewCardsRequest{SkuId: sku.Id, Contents: rows, SourceName: "synthetic"})
			must(t, e)
			if !pre.Valid {
				t.Fatal("preview rejected")
			}
			_, e = s.ImportCards(ctx, &v1.ImportCardsRequest{SkuId: sku.Id, Contents: rows, SourceName: "synthetic", PreviewDigest: pre.PreviewDigest, RequestId: "import_synthetic_01"})
			must(t, e)
		}
	} else {
		_, e = s.BindFile(ctx, &v1.BindFileRequest{SkuId: sku.Id, AttachId: "99", LockVersion: sku.LockVersion})
		must(t, e)
	}
	_, e = s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: p.Id, Status: 2, LockVersion: p.LockVersion})
	must(t, e)
	detail, e := s.GetShopProduct(ctx, &v1.IDRequest{Id: p.Id})
	must(t, e)
	return c.Id, p.Id, detail.Skus[0].Id
}

func fund(t *testing.T, s *Server, uid int64, delta, key string) *v1.Entry {
	t.Helper()
	e, err := s.AdjustPoints(actor(7), &v1.AdjustPointsRequest{OwnerId: strconv.FormatInt(uid, 10), AssetType: "POINTS", Delta: delta, Reason: "synthetic funding", RequestId: key})
	must(t, err)
	return e
}

func redeemRequest(t *testing.T, s *Server, sku, key string) *v1.RedeemRequest {
	t.Helper()
	var row model.SKU
	must(t, s.db.WithContext(actor(7)).Table("blade_commerce_sku").Where("id = ?", sku).Take(&row).Error)
	return &v1.RedeemRequest{SkuId: sku, Quantity: 1, SaleRevision: strconv.FormatInt(row.SaleRevision, 10), SettlementMethod: "POINTS", RequestId: key}
}

// TestCatalogAssetsInventoryAndDelivery 验证真实领域路径、幂等与历史快照。
func TestCatalogAssetsInventoryAndDelivery(t *testing.T) {
	exerciseBusiness(t, service(t, sqliteDB(t)))
}

func exerciseBusiness(t *testing.T, s *Server) {
	ctx := actor(7)
	buyer := actor(8)
	category, product, sku := seed(t, s, "CARD", 3)
	zero, e := s.GetMyAsset(buyer, &v1.Empty{})
	must(t, e)
	if zero.Available != "0" || zero.Id != "" || zero.StateRevision != "1" {
		t.Fatal("missing account contract")
	}
	entry := fund(t, s, 8, "100", "fund_synthetic_0001")
	again := fund(t, s, 8, "100", "fund_synthetic_0001")
	if again.Id != entry.Id {
		t.Fatal("adjust replay")
	}
	_, e = s.AdjustPoints(ctx, &v1.AdjustPointsRequest{OwnerId: "8", AssetType: "POINTS", Delta: "101", Reason: "synthetic funding", RequestId: "fund_synthetic_0001"})
	wantCode(t, e, xerr.CommerceRequestConflict)
	for _, price := range []string{"0", "-1", "1e3", "01", "9223372036854775808"} {
		_, e = s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: product, Code: "invalid", Name: "test", PointsPrice: price, Status: 1})
		if e == nil {
			t.Fatal("invalid price accepted")
		}
	}
	_, e = s.SaveCategory(ctx, &v1.SaveCategoryRequest{Id: category, ParentId: category, Name: "cycle", Status: 1, LockVersion: "1"})
	if e == nil {
		t.Fatal("category cycle")
	}
	_, e = s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: category, Code: "product_CARD", Name: "duplicate", DeliveryType: "CARD"})
	if s.db.Dialector.Name() != "sqlite" {
		wantCode(t, e, xerr.CommerceCodeDuplicate)
	} else if e == nil {
		t.Fatal("duplicate code")
	}
	_, e = s.GetShopProduct(tenant.WithTenant(buyer, "other"), &v1.IDRequest{Id: product})
	wantCode(t, e, xerr.Unauthorized)
	req := redeemRequest(t, s, sku, "redeem_synthetic01")
	ord, e := s.Redeem(buyer, req)
	must(t, e)
	replay, e := s.Redeem(buyer, req)
	must(t, e)
	if replay.Order.Id != ord.Order.Id {
		t.Fatal("redemption replay")
	}
	copy := cloneRedeem(req)
	copy.Quantity = 2
	_, e = s.Redeem(buyer, copy)
	wantCode(t, e, xerr.CommerceRequestConflict)
	asset, e := s.GetMyAsset(buyer, &v1.Empty{})
	must(t, e)
	if asset.Available != "90" {
		t.Fatal("balance")
	}
	_, e = s.ReverseEntry(ctx, &v1.ReverseEntryRequest{EntryId: ord.AssetEntryId, Reason: "cannot reverse redemption", RequestId: "reverse_redeem_01"})
	wantCode(t, e, xerr.CommerceReversalForbidden)
	_, e = s.ReverseEntry(ctx, &v1.ReverseEntryRequest{EntryId: entry.Id, Reason: "insufficient original credit", RequestId: "reverse_original1"})
	wantCode(t, e, xerr.CommercePointsInsufficient)
	for _, reader := range []*Server{s, service(t, s.db)} {
		delivery, e := reader.GetMyDelivery(buyer, &v1.IDRequest{Id: ord.Order.Id})
		must(t, e)
		if len(delivery.Records) != 1 || delivery.Records[0].CardContent != "synthetic-card-0000" {
			t.Fatal("delivery")
		}
	}
	_, e = s.GetMyDelivery(actor(9), &v1.IDRequest{Id: ord.Order.Id})
	wantCode(t, e, xerr.CommerceNotFound)
	_, e = s.GetMyDelivery(ctx, &v1.IDRequest{Id: ord.Order.Id})
	wantCode(t, e, xerr.CommerceNotFound)
	detail, e := s.GetProduct(ctx, &v1.IDRequest{Id: product})
	must(t, e)
	_, e = s.SaveProduct(ctx, &v1.SaveProductRequest{Id: product, CategoryId: category, Code: "product_CARD", Name: "After product", DeliveryType: "CARD", LockVersion: detail.Product.LockVersion})
	must(t, e)
	old, e := s.GetMyOrder(buyer, &v1.IDRequest{Id: ord.Order.Id})
	must(t, e)
	if old.Item.ProductName != "Before product" || old.Item.PointsPrice != "10" {
		t.Fatal("historical snapshot mutated")
	}
	stale := cloneRedeem(req)
	stale.RequestId = "redeem_stale_0001"
	_, e = s.Redeem(buyer, stale)
	wantCode(t, e, xerr.CommerceSaleChanged)
	_, e = s.SetAccountStatus(ctx, &v1.SetAccountStatusRequest{Id: asset.Id, Status: 2, StateRevision: asset.StateRevision})
	must(t, e)
	_, e = s.Redeem(buyer, redeemRequest(t, s, sku, "redeem_frozen_001"))
	wantCode(t, e, xerr.CommerceAccountFrozen)
	_, e = s.SetAccountStatus(ctx, &v1.SetAccountStatusRequest{Id: asset.Id, Status: 1, StateRevision: "1"})
	wantCode(t, e, xerr.CommerceConflict)
	_, e = s.SetAccountStatus(ctx, &v1.SetAccountStatusRequest{Id: asset.Id, Status: 1, StateRevision: "2"})
	must(t, e)
	debit := fund(t, s, 8, "-5", "manual_debit_0001")
	reverse, e := s.ReverseEntry(ctx, &v1.ReverseEntryRequest{EntryId: debit.Id, Reason: "synthetic reversal", RequestId: "manual_reverse_01"})
	must(t, e)
	againReverse, e := s.ReverseEntry(ctx, &v1.ReverseEntryRequest{EntryId: debit.Id, Reason: "synthetic reversal", RequestId: "manual_reverse_01"})
	must(t, e)
	if reverse.Id != againReverse.Id {
		t.Fatal("reverse replay")
	}
	_, e = s.ReverseEntry(ctx, &v1.ReverseEntryRequest{EntryId: debit.Id, Reason: "second reversal", RequestId: "manual_reverse_02"})
	wantCode(t, e, xerr.CommerceReversalForbidden)
	before := snapshot(t, s.db)
	rec, e := s.Reconcile(ctx, &v1.ReconcileRequest{FromTime: time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano), ToTime: time.Now().UTC().Add(300 * time.Millisecond).Format(time.RFC3339Nano)})
	must(t, e)
	if len(rec.Records) != 0 || rec.Truncated {
		t.Fatalf("false reconciliation: %v", rec)
	}
	if !reflect.DeepEqual(before, snapshot(t, s.db)) {
		t.Fatal("reconciliation wrote data")
	}
	detail, e = s.GetProduct(ctx, &v1.IDRequest{Id: product})
	must(t, e)
	_, e = s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: product, Status: 3, LockVersion: detail.Product.LockVersion})
	must(t, e)
	_, e = s.GetShopProduct(buyer, &v1.IDRequest{Id: product})
	wantCode(t, e, xerr.CommerceNotFound)
	replay, e = s.Redeem(buyer, req)
	must(t, e)
	if replay.Order.Id != ord.Order.Id {
		t.Fatal("unpublished replay")
	}
	_, e = s.DeleteSKU(ctx, &v1.DeleteRequest{Id: sku, LockVersion: detail.Skus[0].LockVersion})
	wantCode(t, e, xerr.CommerceDeleteForbidden)
	_, e = s.ListMyEntries(buyer, &v1.EntryListRequest{AccountId: asset.Id})
	wantCode(t, e, xerr.RequestParamError)
	_, e = s.ListMyOrders(buyer, &v1.OrderListRequest{BuyerId: "7"})
	wantCode(t, e, xerr.RequestParamError)
	cards, e := s.ListCards(ctx, &v1.InventoryListRequest{})
	must(t, e)
	for _, card := range cards.Records {
		if card.MaskedContent != "******" {
			t.Fatal("admin plaintext")
		}
	}
	// 合成历史逻辑删除不能让成交快照和已分配交付依赖当前商品。
	must(t, s.db.Table("blade_commerce_product").Where("id = ? AND tenant_id = ?", product, "shop").Update("is_deleted", 1).Error)
	_, e = s.GetMyOrder(buyer, &v1.IDRequest{Id: ord.Order.Id})
	must(t, e)
	_, e = s.GetMyDelivery(buyer, &v1.IDRequest{Id: ord.Order.Id})
	must(t, e)
}

func snapshot(t *testing.T, db *gorm.DB) map[string]string {
	t.Helper()
	db = db.WithContext(actor(7))
	result := map[string]string{}
	for _, entity := range models() {
		stmt := &gorm.Statement{DB: db}
		must(t, stmt.Parse(entity))
		var count int64
		must(t, db.Table(stmt.Schema.Table).Count(&count).Error)
		result[stmt.Schema.Table] = strconv.FormatInt(count, 10)
	}
	var accounts []model.AssetAccount
	must(t, db.Table("blade_commerce_asset_account").Order("id").Find(&accounts).Error)
	for _, a := range accounts {
		result["account:"+a.ID.String()] = fmt.Sprintf("%d:%d:%d:%d", a.Available, a.LockVersion, a.StateRevision, a.Status)
	}
	var cards []model.Card
	must(t, db.Table("blade_commerce_card").Order("id").Find(&cards).Error)
	for _, c := range cards {
		result["card:"+c.ID.String()] = fmt.Sprintf("%d:%v", c.Status, c.OrderItemID)
	}
	return result
}

// TestBackendRequiresTrustedScope 验证空策略、权限拒绝和他人部门范围不会放行。
func TestBackendRequiresTrustedScope(t *testing.T) {
	db := sqliteDB(t)
	s := service(t, db)
	_, product, _ := seed(t, s, "CARD", 1)
	s.policy = nil
	_, e := s.GetProduct(actor(7), &v1.IDRequest{Id: product})
	wantCode(t, e, xerr.CommerceScopeUnavailable)
	_, e = s.GetMyAsset(actor(8), &v1.Empty{})
	wantCode(t, e, xerr.CommerceScopeUnavailable)
	s.policy = testPolicy{deny: true}
	_, e = s.GetProduct(actor(7), &v1.IDRequest{Id: product})
	wantCode(t, e, xerr.Forbidden)
	_, e = s.GetMyAsset(actor(8), &v1.Empty{})
	wantCode(t, e, xerr.Forbidden)
	s.policy = testPolicy{scope: database.DataScope{Type: database.DataScopeDept, DeptID: 99}}
	_, e = s.GetProduct(actor(7), &v1.IDRequest{Id: product})
	wantCode(t, e, xerr.CommerceNotFound)
	if _, e = s.GetMyAsset(context.Background(), &v1.Empty{}); status.Code(e) != codes.Unauthenticated {
		t.Fatal("unauthenticated access")
	}
}

// TestFileVersionsAndDownloadFailurePreserveRights 验证FILE绑定、本人权益和Resource故障无再扣分。
func TestFileVersionsAndDownloadFailurePreserveRights(t *testing.T) {
	exerciseFiles(t, service(t, sqliteDB(t)))
}

func exerciseFiles(t *testing.T, s *Server) {
	ctx := actor(7)
	buyer := actor(8)
	_, p, sku := seed(t, s, "FILE", 0)
	fund(t, s, 8, "100", "file_fund_000001")
	r := redeemRequest(t, s, sku, "file_redeem_00001")
	r.Quantity = 2
	_, e := s.Redeem(buyer, r)
	wantCode(t, e, xerr.RequestParamError)
	r.Quantity = 1
	ord, e := s.Redeem(buyer, r)
	must(t, e)
	delivered, e := s.GetMyDelivery(buyer, &v1.IDRequest{Id: ord.Order.Id})
	must(t, e)
	id := delivered.Records[0].EntitlementId
	before := snapshot(t, s.db)
	_, e = s.GetMyDownload(actor(9), &v1.IDRequest{Id: id})
	wantCode(t, e, xerr.CommerceNotFound)
	download, e := s.GetMyDownload(buyer, &v1.IDRequest{Id: id})
	must(t, e)
	if download.ExpiresIn != 60 || !strings.HasPrefix(download.Url, "https://oss.example.test/") || download.DisplayName != "synthetic.txt" {
		t.Fatalf("unexpected S3 download result: %+v", download)
	}
	var entRow model.Entitlement
	must(t, s.db.WithContext(buyer).Table("blade_commerce_entitlement").Where("id = ?", id).Take(&entRow).Error)
	if entRow.DownloadCount != 1 || entRow.FirstDownloadedAt == nil {
		t.Fatalf("expected download_count=1 and first_downloaded_at set, got count=%d first=%v", entRow.DownloadCount, entRow.FirstDownloadedAt)
	}
	resource := s.files.Resource.(*testResource)
	resource.fail = true
	_, e = s.GetMyDownload(buyer, &v1.IDRequest{Id: id})
	wantCode(t, e, xerr.CommerceFileUnavailable)
	resource.fail = false
	var entAfterFail model.Entitlement
	must(t, s.db.WithContext(buyer).Table("blade_commerce_entitlement").Where("id = ?", id).Take(&entAfterFail).Error)
	if entAfterFail.DownloadCount != 1 {
		t.Fatalf("failed download must not increment download_count, got %d", entAfterFail.DownloadCount)
	}
	resource.version = "resource-v2"
	detail, e := s.GetProduct(ctx, &v1.IDRequest{Id: p})
	must(t, e)
	_, e = s.BindFile(ctx, &v1.BindFileRequest{SkuId: sku, AttachId: "100", LockVersion: detail.Skus[0].LockVersion})
	must(t, e)
	history, e := s.GetMyOrder(buyer, &v1.IDRequest{Id: ord.Order.Id})
	must(t, e)
	if history.Item.ProductAssetId != ord.Item.ProductAssetId {
		t.Fatal("historical FILE version changed")
	}
	// 绑定只增加一个不可变资料版本，不修改账户、订单、权益或交付。
	after := snapshot(t, s.db)
	delete(before, "blade_commerce_product_asset")
	delete(after, "blade_commerce_product_asset")
	if !reflect.DeepEqual(before, after) {
		t.Fatal("download or bind changed settlement")
	}
}

// TestCardUsageGuideSnapshotAndBuyerMarking 验证卡密使用引导校验、成交不可变快照与买家自助使用标记联动。
func TestCardUsageGuideSnapshotAndBuyerMarking(t *testing.T) {
	s := service(t, sqliteDB(t))
	ctx := actor(7)
	buyer := actor(8)
	otherBuyer := actor(9)

	cat, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "Card Cat", Status: 1})
	must(t, err)

	// 非 CARD 商品禁止配置卡密使用引导。
	_, err = s.SaveProduct(ctx, &v1.SaveProductRequest{
		CategoryId: cat.Id, Code: "file_with_guide", Name: "Bad File", DeliveryType: "FILE",
		RedeemUrl: "https://example.com/redeem",
	})
	wantCode(t, err, xerr.RequestParamError)

	// 拒绝 javascript: 等非法协议链接。
	_, err = s.SaveProduct(ctx, &v1.SaveProductRequest{
		CategoryId: cat.Id, Code: "bad_url_card", Name: "Bad URL", DeliveryType: "CARD",
		RedeemUrl: "javascript:alert(1)",
	})
	wantCode(t, err, xerr.RequestParamError)

	// 创建并上架带使用引导的 CARD 商品。
	prod, err := s.SaveProduct(ctx, &v1.SaveProductRequest{
		CategoryId: cat.Id, Code: "card_guided", Name: "Guided Card", DeliveryType: "CARD",
		UsageButtonText: "  复制并去激活  ",
		RedeemUrl:       "  https://redeem.example.com/activate?code={code}  ",
		UsageGuide:      "\r\n第一步：打开官网\r\n第二步：粘贴卡密\r\n",
	})
	must(t, err)

	sku, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: prod.Id, Code: "sku_guided", Name: "30天", PointsPrice: "10", Status: 1})
	must(t, err)
	pre, err := s.PreviewCards(ctx, &v1.PreviewCardsRequest{SkuId: sku.Id, Contents: []string{"KEY-001", "KEY-002"}, SourceName: "batch"})
	must(t, err)
	_, err = s.ImportCards(ctx, &v1.ImportCardsRequest{SkuId: sku.Id, Contents: []string{"KEY-001", "KEY-002"}, SourceName: "batch", PreviewDigest: pre.PreviewDigest, RequestId: "import_guided_0001"})
	must(t, err)
	_, err = s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: prod.Id, Status: 2, LockVersion: prod.LockVersion})
	must(t, err)

	// 买家兑换 2 份。
	fund(t, s, 8, "100", "fund_guided_0001")
	req := redeemRequest(t, s, sku.Id, "redeem_guided_0001")
	req.Quantity = 2
	ord, err := s.Redeem(buyer, req)
	must(t, err)
	if ord.Item.UsageButtonText != "复制并去激活" ||
		ord.Item.RedeemUrl != "https://redeem.example.com/activate?code={code}" ||
		ord.Item.UsageGuide != "第一步：打开官网\n第二步：粘贴卡密" ||
		ord.Order.CardUsedCount != 0 {
		t.Fatalf("unexpected initial card usage snapshot: %+v", ord)
	}

	// 商家修改商品引导，历史订单快照必须保持不变。
	latest, err := s.GetProduct(ctx, &v1.IDRequest{Id: prod.Id})
	must(t, err)
	_, err = s.SaveProduct(ctx, &v1.SaveProductRequest{
		Id: prod.Id, CategoryId: cat.Id, Code: "card_guided", Name: "Guided Card", DeliveryType: "CARD",
		LockVersion: latest.Product.LockVersion, UsageButtonText: "新按钮", RedeemUrl: "https://new.example.com", UsageGuide: "新步骤",
	})
	must(t, err)

	ordReloaded, err := s.GetMyOrder(buyer, &v1.IDRequest{Id: ord.Order.Id})
	must(t, err)
	if ordReloaded.Item.UsageButtonText != "复制并去激活" || ordReloaded.Item.RedeemUrl != "https://redeem.example.com/activate?code={code}" {
		t.Fatalf("historical order item guide mutated: %+v", ordReloaded.Item)
	}

	// 他人无权标记，越界 unit_no 拒绝。
	_, err = s.MarkMyDeliveryUsed(otherBuyer, &v1.MarkDeliveryUsedRequest{OrderId: ord.Order.Id, UnitNo: 1, Used: true})
	wantCode(t, err, xerr.CommerceNotFound)
	_, err = s.MarkMyDeliveryUsed(buyer, &v1.MarkDeliveryUsedRequest{OrderId: ord.Order.Id, UnitNo: 3, Used: true})
	wantCode(t, err, xerr.RequestParamError)

	// 标记第 1 份为已使用，并验证幂等保留原时间戳。
	marked1, err := s.MarkMyDeliveryUsed(buyer, &v1.MarkDeliveryUsedRequest{OrderId: ord.Order.Id, UnitNo: 1, Used: true})
	must(t, err)
	if marked1.BuyerUsedTime == "" || marked1.CardUsedCount != 1 {
		t.Fatalf("expected unit 1 marked: %+v", marked1)
	}
	markedAgain, err := s.MarkMyDeliveryUsed(buyer, &v1.MarkDeliveryUsedRequest{OrderId: ord.Order.Id, UnitNo: 1, Used: true})
	must(t, err)
	if markedAgain.BuyerUsedTime != marked1.BuyerUsedTime || markedAgain.CardUsedCount != 1 {
		t.Fatalf("mark idempotency violated: %+v vs %+v", markedAgain, marked1)
	}

	// 校验 GetMyDelivery、GetMyOrder 和 ListMyOrders 同步返回最新状态与计数。
	deliv, err := s.GetMyDelivery(buyer, &v1.IDRequest{Id: ord.Order.Id})
	must(t, err)
	if deliv.Records[0].BuyerUsedTime != marked1.BuyerUsedTime || deliv.Records[1].BuyerUsedTime != "" {
		t.Fatalf("unexpected delivery used times: %+v", deliv.Records)
	}
	ordAfter, err := s.GetMyOrder(buyer, &v1.IDRequest{Id: ord.Order.Id})
	must(t, err)
	if ordAfter.Order.CardUsedCount != 1 {
		t.Fatalf("expected card_used_count=1, got %d", ordAfter.Order.CardUsedCount)
	}
	listAfter, err := s.ListMyOrders(buyer, &v1.OrderListRequest{Current: 1, Size: 10})
	must(t, err)
	if len(listAfter.Records) != 1 || listAfter.Records[0].CardUsedCount != 1 {
		t.Fatalf("expected list card_used_count=1, got %+v", listAfter.Records)
	}

	// 撤销第 1 份使用标记。
	unmarked, err := s.MarkMyDeliveryUsed(buyer, &v1.MarkDeliveryUsedRequest{OrderId: ord.Order.Id, UnitNo: 1, Used: false})
	must(t, err)
	if unmarked.BuyerUsedTime != "" || unmarked.CardUsedCount != 0 {
		t.Fatalf("expected unit 1 unmarked: %+v", unmarked)
	}
}
