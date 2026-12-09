package inventory

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

func openInventoryTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent), TranslateError: true})
	require.NoError(t, err)
	pool, _ := db.DB()
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() { pool.Close() })
	for _, plugin := range []gorm.Plugin{tenant.NewTenantPlugin(), database.NewAuditPlugin(), database.NewDataScopePlugin()} {
		require.NoError(t, db.Use(plugin))
	}
	entities := []any{
		&model.Category{}, &model.Product{}, &model.ShopPolicy{}, &model.SKU{},
		&model.CardBatch{}, &model.Card{}, &model.Order{}, &model.OrderItem{}, &model.Request{},
	}
	for _, entity := range entities {
		stmt := &gorm.Statement{DB: db}
		require.NoError(t, stmt.Parse(entity))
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
		require.NoError(t, db.Exec("CREATE TABLE "+stmt.Schema.Table+" ("+strings.Join(columns, ",")+")").Error)
	}
	require.NoError(t, db.Exec("CREATE UNIQUE INDEX test_request ON blade_commerce_request (tenant_id,actor_id,operation,request_id)").Error)
	require.NoError(t, db.Exec("CREATE UNIQUE INDEX test_card_live ON blade_commerce_card (tenant_id,sku_id,content_hash) WHERE is_deleted = 0").Error)
	require.NoError(t, db.Exec("CREATE UNIQUE INDEX test_shop_policy ON blade_commerce_shop_policy (tenant_id) WHERE is_deleted = 0").Error)
	return db
}

func testInventoryCtx(tenantID string, userID, deptID int64, scope database.DataScope) context.Context {
	ctx := tenant.WithTenant(context.Background(), tenantID)
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: tenantID, UserID: userID, DeptID: deptID, Category: jwt.TokenTypeAccess})
	return database.WithDataScope(ctx, scope)
}

func seedCardCatalog(t *testing.T, db *gorm.DB, tenantID string, userID, deptID int64, prodCode, skuCode string, cardFormatJSON, skuFormatMode, skuFormatJSON string) (snowflake.ID, snowflake.ID) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Millisecond)
	catID := snowflake.NextID()
	prodID := snowflake.NextID()
	skuID := snowflake.NextID()
	ctx := database.WithSensitiveSQL(testInventoryCtx(tenantID, userID, deptID, database.DataScope{Type: database.DataScopeAll}))
	require.NoError(t, db.WithContext(ctx).Table("blade_commerce_category").Create(map[string]any{
		"id": catID, "name": "分类-" + prodCode, "sort": 1, "lock_version": 1,
		"tenant_id": tenantID, "create_user": userID, "create_dept": deptID, "create_time": now,
		"update_user": userID, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Table("blade_commerce_product").Create(map[string]any{
		"id": prodID, "category_id": catID, "code": prodCode, "name": "商品-" + prodCode,
		"delivery_type": model.DeliveryCard, "description": "", "sort": 1,
		"usage_button_text": "激活", "redeem_url": "https://spu.example.com", "usage_guide": "指南",
		"highlights": "[]", "notice_mode": "default", "exchange_notice": "", "refundable": false,
		"card_format_json": cardFormatJSON, "lock_version": 1,
		"tenant_id": tenantID, "create_user": userID, "create_dept": deptID, "create_time": now,
		"update_user": userID, "update_time": now, "status": 2, "is_deleted": 0,
	}).Error)
	if skuFormatMode == "" {
		skuFormatMode = model.SKUCardFormatInherit
	}
	require.NoError(t, db.WithContext(ctx).Table("blade_commerce_sku").Create(map[string]any{
		"id": skuID, "product_id": prodID, "code": skuCode, "name": "规格-" + skuCode,
		"points_price": 100, "sale_revision": 1, "lock_version": 1, "sort": 1,
		"usage_button_text": "", "redeem_url": "", "usage_guide_mode": model.SKUUsageGuideInherit,
		"usage_guide": "", "notice_mode": model.SKUNoticeInherit, "exchange_notice": "",
		"card_format_mode": skuFormatMode, "card_format_json": skuFormatJSON,
		"tenant_id": tenantID, "create_user": userID, "create_dept": deptID, "create_time": now,
		"update_user": userID, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	return prodID, skuID
}

func TestDigestWithOptionsBinding(t *testing.T) {
	k := testKeys(t)
	sku := snowflake.ID(1001)
	d1 := k.DigestWithOptions("shop", sku, "batch-a", false, true, []string{"A", "B"})
	d2 := k.DigestWithOptions("shop", sku, "batch-a", true, true, []string{"A", "B"})
	d3 := k.DigestWithOptions("shop", sku, "batch-a", false, false, []string{"A", "B"})
	d4 := k.DigestWithOptions("shop", sku, "batch-b", false, true, []string{"A", "B"})
	d5 := k.DigestWithOptions("shop", sku, "batch-a", false, true, []string{"A", "C"})
	d6 := k.DigestWithOptions("other", sku, "batch-a", false, true, []string{"A", "B"})
	for _, other := range []string{d2, d3, d4, d5, d6} {
		require.NotEqual(t, d1, other)
	}
	req1 := k.RequestDigest("shop", sku, "batch-a", d1, false, true, []string{"A", "B"})
	req2 := k.RequestDigest("shop", sku, "batch-a", d1, true, true, []string{"A", "B"})
	require.NotEqual(t, req1, req2)
}

func TestPreviewImportSkipDuplicatesStrictFormatAndSoftDeleteReimport(t *testing.T) {
	db := openInventoryTestDB(t)
	k := testKeys(t)
	svc := Service{DB: db, Tenant: "shop", Keys: k}
	ctx := testInventoryCtx("shop", 7, 81, database.DataScope{Type: database.DataScopeAll})

	spec := catalog.CardFormatSpec{
		Mode:      model.CardFormatStructured,
		Delimiter: "----",
		Fields: []catalog.CardFormatFieldSpec{
			{Label: "账号", Required: true, Sensitive: false},
			{Label: "密码", Required: true, Sensitive: true},
		},
	}
	specBytes, err := json.Marshal(spec)
	require.NoError(t, err)
	_, skuID := seedCardCatalog(t, db, "shop", 7, 81, "p_fmt", "sku_fmt", string(specBytes), "", "")

	// 1. 严格模式（strict_format=nil 缺省视为 true）拦截非标格式，且不回显原文。
	preBad, err := svc.Preview(ctx, &v1.PreviewCardsRequest{
		SkuId:      skuID.String(),
		SourceName: "首批",
		Contents:   []string{"acc1----pwd1", "bad-secret-line"},
	})
	require.NoError(t, err)
	require.False(t, preBad.Valid)
	require.Empty(t, preBad.PreviewDigest)
	require.EqualValues(t, 1, preBad.ErrorCount)
	require.Equal(t, "FORMAT_MISMATCH", preBad.Errors[0].Code)
	require.EqualValues(t, 2, preBad.Errors[0].Row)
	require.NotContains(t, preBad.Errors[0].Message, "bad-secret-line")

	// 2. 宽松模式（strict_format=false）放行并准确统计 relaxed_fallback_count。
	strictFalse := false
	preRelaxed, err := svc.Preview(ctx, &v1.PreviewCardsRequest{
		SkuId:        skuID.String(),
		SourceName:   " 宽松批次 ",
		Contents:     []string{"acc1----pwd1", "bad-secret-line"},
		StrictFormat: &strictFalse,
	})
	require.NoError(t, err)
	require.True(t, preRelaxed.Valid)
	require.NotEmpty(t, preRelaxed.PreviewDigest)
	require.EqualValues(t, 2, preRelaxed.AcceptedCount)
	require.EqualValues(t, 1, preRelaxed.RelaxedFallbackCount)

	// 篡改 strict_format 参数绕过预览必须被拦截。
	strictTrue := true
	_, err = svc.Import(ctx, &v1.ImportCardsRequest{
		SkuId:          skuID.String(),
		SourceName:     "宽松批次",
		Contents:       []string{"acc1----pwd1", "bad-secret-line"},
		PreviewDigest:  preRelaxed.PreviewDigest,
		RequestId:      "imp_tamper_strict_01",
		SkipDuplicates: false,
		StrictFormat:   &strictTrue,
	})
	require.Error(t, err)

	// 使用匹配参数成功入库。
	batch1, err := svc.Import(ctx, &v1.ImportCardsRequest{
		SkuId:         skuID.String(),
		SourceName:    "宽松批次",
		Contents:      []string{"acc1----pwd1", "bad-secret-line"},
		PreviewDigest: preRelaxed.PreviewDigest,
		RequestId:     "imp_relaxed_ok_0001",
		StrictFormat:  &strictFalse,
	})
	require.NoError(t, err)
	require.EqualValues(t, 2, batch1.CardCount)
	require.Equal(t, "宽松批次", batch1.SourceName)
	require.EqualValues(t, 2, batch1.AvailableCount)

	// 3. skip_duplicates=true 自动过滤批内重复与库中已存在记录。
	preSkip, err := svc.Preview(ctx, &v1.PreviewCardsRequest{
		SkuId:          skuID.String(),
		SourceName:     "跳重批次",
		Contents:       []string{"acc1----pwd1", "acc2----pwd2", "acc2----pwd2", "acc3----pwd3"},
		SkipDuplicates: true,
	})
	require.NoError(t, err)
	require.True(t, preSkip.Valid)
	require.EqualValues(t, 4, preSkip.Count)
	require.EqualValues(t, 2, preSkip.AcceptedCount)
	require.EqualValues(t, 1, preSkip.SkippedDuplicateCount)
	require.EqualValues(t, 1, preSkip.SkippedExistsCount)
	require.EqualValues(t, 0, preSkip.RelaxedFallbackCount)

	impReq := &v1.ImportCardsRequest{
		SkuId:          skuID.String(),
		SourceName:     "跳重批次",
		Contents:       []string{"acc1----pwd1", "acc2----pwd2", "acc2----pwd2", "acc3----pwd3"},
		PreviewDigest:  preSkip.PreviewDigest,
		RequestId:      "imp_skip_dup_000001",
		SkipDuplicates: true,
	}
	batch2, err := svc.Import(ctx, impReq)
	require.NoError(t, err)
	require.EqualValues(t, 2, batch2.CardCount)

	// 幂等重放：即使卡片已入库，同 RequestId + 同参数仍必须成功返回原批次。
	replayBatch2, err := svc.Import(ctx, impReq)
	require.NoError(t, err)
	require.Equal(t, batch2.Id, replayBatch2.Id)

	// 过滤后为空返回 valid=false（EX-003）。
	preAllDup, err := svc.Preview(ctx, &v1.PreviewCardsRequest{
		SkuId:          skuID.String(),
		SourceName:     "全重批次",
		Contents:       []string{"acc1----pwd1", "acc2----pwd2", "acc2----pwd2"},
		SkipDuplicates: true,
	})
	require.NoError(t, err)
	require.False(t, preAllDup.Valid)
	require.Empty(t, preAllDup.PreviewDigest)
	require.EqualValues(t, 0, preAllDup.AcceptedCount)
	require.EqualValues(t, 1, preAllDup.SkippedDuplicateCount)
	require.EqualValues(t, 2, preAllDup.SkippedExistsCount)

	// 4. 逻辑删除未售卡后可重新预览并导入；已售卡仍被 EXISTS 拦截。
	cardsPage, err := svc.ListCards(ctx, &v1.InventoryListRequest{SkuId: skuID.String(), Current: 1, Size: 20})
	require.NoError(t, err)
	require.Len(t, cardsPage.Records, 4)

	delRes, err := svc.BatchDelete(ctx, &v1.BatchDeleteCardsRequest{Ids: []string{cardsPage.Records[0].Id}})
	require.NoError(t, err)
	require.EqualValues(t, 1, delRes.SucceededCount)

	// 查找被删除的卡内容并重导（cardsPage 按 id DESC 排序，Records[0] 是最后插入的 acc3----pwd3）。
	preReimport, err := svc.Preview(ctx, &v1.PreviewCardsRequest{
		SkuId:      skuID.String(),
		SourceName: "删后重导",
		Contents:   []string{"acc3----pwd3"},
	})
	require.NoError(t, err)
	require.True(t, preReimport.Valid)
	batch3, err := svc.Import(ctx, &v1.ImportCardsRequest{
		SkuId:         skuID.String(),
		SourceName:    "删后重导",
		Contents:      []string{"acc3----pwd3"},
		PreviewDigest: preReimport.PreviewDigest,
		RequestId:     "imp_reimport_ok_001",
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, batch3.CardCount)

	// 校验非法 source_name 拒绝。
	for _, badSource := range []string{"", "   ", "a/b", "a\\b", "bad\x00src", strings.Repeat("x", 101)} {
		_, err = svc.Preview(ctx, &v1.PreviewCardsRequest{
			SkuId:      skuID.String(),
			SourceName: badSource,
			Contents:   []string{"acc4----pwd4"},
		})
		require.Error(t, err)
	}
}

func TestListSKUOptionsAndLookupIsolation(t *testing.T) {
	db := openInventoryTestDB(t)
	k := testKeys(t)
	svc := Service{DB: db, Tenant: "shop", Keys: k}
	ctx := testInventoryCtx("shop", 7, 81, database.DataScope{Type: database.DataScopeAll})
	otherCtx := testInventoryCtx("other", 9, 91, database.DataScope{Type: database.DataScopeAll})

	// 配置租户低库存阈值为 2。
	now := time.Now().UTC().Truncate(time.Millisecond)
	require.NoError(t, db.WithContext(database.WithSensitiveSQL(ctx)).Table("blade_commerce_shop_policy").Create(map[string]any{
		"id": snowflake.NextID(), "default_exchange_notice": "", "stock_display_mode": "level", "low_stock_threshold": 2,
		"shelf_display_mode": "flat", "lock_version": 1, "tenant_id": "shop", "create_user": 7, "create_dept": 81, "create_time": now,
		"update_user": 7, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)

	p1, s1 := seedCardCatalog(t, db, "shop", 7, 81, "p_opt_1", "s_opt_1", "", model.SKUCardFormatCustom, `{"mode":"structured","delimiter":"|","fields":[{"label":"卡号","required":true,"sensitive":false},{"label":"PIN","required":true,"sensitive":true}]}`)
	p2, s2 := seedCardCatalog(t, db, "shop", 7, 81, "p_opt_2", "s_opt_2", "", "", "")
	_, sOtherTenant := seedCardCatalog(t, db, "other", 9, 91, "p_other", "s_other", "", "", "")

	// 为 s1 导入 3 张（SUFFICIENT），为 s2 导入 2 张（LOW），另外建一个 0 库存停用规格和一个 0 库存启用规格。
	pre1, err := svc.Preview(ctx, &v1.PreviewCardsRequest{SkuId: s1.String(), SourceName: "b1", Contents: []string{"C1|P1", "C2|P2", "C3|P3"}})
	require.NoError(t, err)
	_, err = svc.Import(ctx, &v1.ImportCardsRequest{SkuId: s1.String(), SourceName: "b1", Contents: []string{"C1|P1", "C2|P2", "C3|P3"}, PreviewDigest: pre1.PreviewDigest, RequestId: "opt_imp_s1_000001"})
	require.NoError(t, err)

	pre2, err := svc.Preview(ctx, &v1.PreviewCardsRequest{SkuId: s2.String(), SourceName: "b2", Contents: []string{"LOW-1", "LOW-2"}})
	require.NoError(t, err)
	_, err = svc.Import(ctx, &v1.ImportCardsRequest{SkuId: s2.String(), SourceName: "b2", Contents: []string{"LOW-1", "LOW-2"}, PreviewDigest: pre2.PreviewDigest, RequestId: "opt_imp_s2_000001"})
	require.NoError(t, err)

	// 在 other 租户导入相同明文，验证租户隔离。
	otherSvc := Service{DB: db, Tenant: "other", Keys: k}
	preOther, err := otherSvc.Preview(otherCtx, &v1.PreviewCardsRequest{SkuId: sOtherTenant.String(), SourceName: "bo", Contents: []string{"LOW-1"}})
	require.NoError(t, err)
	_, err = otherSvc.Import(otherCtx, &v1.ImportCardsRequest{SkuId: sOtherTenant.String(), SourceName: "bo", Contents: []string{"LOW-1"}, PreviewDigest: preOther.PreviewDigest, RequestId: "opt_imp_other_0001"})
	require.NoError(t, err)

	opts, err := svc.ListSKUOptions(ctx, &v1.InventorySKUOptionsRequest{})
	require.NoError(t, err)
	require.EqualValues(t, 2, opts.LowStockThreshold)
	require.EqualValues(t, 2, opts.TotalSkus)
	require.EqualValues(t, 5, opts.TotalAvailable)
	require.EqualValues(t, 1, opts.AlertSkuCount)
	require.EqualValues(t, 1, opts.LowStockSkus)
	require.EqualValues(t, 0, opts.ZeroStockSkus)
	require.Len(t, opts.Records, 2)
	require.True(t, opts.Records[0].HasCustomFormat)
	require.Equal(t, "SUFFICIENT", opts.Records[0].StockStatus)
	require.Equal(t, "LOW", opts.Records[1].StockStatus)

	alertOnly, err := svc.ListSKUOptions(ctx, &v1.InventorySKUOptionsRequest{OnlyAlert: true})
	require.NoError(t, err)
	require.Len(t, alertOnly.Records, 1)
	require.Equal(t, s2.String(), alertOnly.Records[0].SkuId)
	require.EqualValues(t, 5, alertOnly.TotalAvailable)
	require.EqualValues(t, 2, alertOnly.TotalSkus)

	byProd, err := svc.ListSKUOptions(ctx, &v1.InventorySKUOptionsRequest{ProductId: p1.String()})
	require.NoError(t, err)
	require.Len(t, byProd.Records, 1)
	require.Equal(t, s1.String(), byProd.Records[0].SkuId)

	// 盲索引反查：跨 SKU 查询仅命中当前租户 shop 的记录，且掩码为 ******。
	lookup, err := svc.LookupByContent(ctx, &v1.LookupCardByContentRequest{CardContent: "  LOW-1  "})
	require.NoError(t, err)
	require.Len(t, lookup.Records, 1)
	require.Equal(t, p2.String(), lookup.Records[0].ProductId)
	require.Equal(t, s2.String(), lookup.Records[0].SkuId)
	require.Equal(t, "******", lookup.Records[0].MaskedContent)
	require.Equal(t, "b2", lookup.Records[0].BatchSourceName)

	// 指定错误 sku_id 返回空，不报错。
	miss, err := svc.LookupByContent(ctx, &v1.LookupCardByContentRequest{CardContent: "LOW-1", SkuId: s1.String()})
	require.NoError(t, err)
	require.Empty(t, miss.Records)

	// 逻辑删除后盲索引不再命中。
	_, err = svc.BatchDelete(ctx, &v1.BatchDeleteCardsRequest{Ids: []string{lookup.Records[0].Id}})
	require.NoError(t, err)
	afterDel, err := svc.LookupByContent(ctx, &v1.LookupCardByContentRequest{CardContent: "LOW-1"})
	require.NoError(t, err)
	require.Empty(t, afterDel.Records)

	// 非法空/控制字符查询拒绝且错误不回显明文。
	_, err = svc.LookupByContent(ctx, &v1.LookupCardByContentRequest{CardContent: "secret\x00leak"})
	require.Error(t, err)
	require.NotContains(t, err.Error(), "secret")
	_ = xerr.CommerceNotFound
}

func TestBatchOperationsTransactionRetryResetsResult(t *testing.T) {
	db := openInventoryTestDB(t)
	k := testKeys(t)
	svc := Service{DB: db, Tenant: "shop", Keys: k}
	ctx := testInventoryCtx("shop", 7, 81, database.DataScope{Type: database.DataScopeAll})

	_, skuID := seedCardCatalog(t, db, "shop", 7, 81, "p_retry", "s_retry", "", "", "")
	pre, err := svc.Preview(ctx, &v1.PreviewCardsRequest{
		SkuId: skuID.String(), SourceName: "retry-batch", Contents: []string{"R-1", "R-2", "R-3"},
	})
	require.NoError(t, err)
	batch, err := svc.Import(ctx, &v1.ImportCardsRequest{
		SkuId: skuID.String(), SourceName: "retry-batch", Contents: []string{"R-1", "R-2", "R-3"},
		PreviewDigest: pre.PreviewDigest, RequestId: "imp_retry_m7_0001",
	})
	require.NoError(t, err)

	cardsPage, err := svc.ListCards(ctx, &v1.InventoryListRequest{SkuId: skuID.String(), Current: 1, Size: 20})
	require.NoError(t, err)
	require.Len(t, cardsPage.Records, 3)

	// 将其中一张卡标记为已售，一张保持可售，一张先停用，确保每次事务执行都会产生 skipped/failure 与 succeeded 记录。
	soldID := cardsPage.Records[0].Id
	disabledID := cardsPage.Records[1].Id
	availID := cardsPage.Records[2].Id
	require.NoError(t, db.Table("blade_commerce_card").Where("id = ?", soldID).Update("status", model.CardSold).Error)
	_, err = svc.BatchSetStatus(ctx, &v1.BatchSetCardStatusRequest{
		Ids: []string{disabledID}, Status: int32(model.CardDisabled),
	})
	require.NoError(t, err)

	var injectDeadlock atomic.Bool
	var attempts atomic.Int32
	require.NoError(t, db.Callback().Update().After("gorm:update").Register("test:m7_retry_deadlock", func(tx *gorm.DB) {
		if injectDeadlock.Load() && attempts.Add(1) == 1 {
			_ = tx.AddError(&pgconn.PgError{Code: "40P01", Message: "deadlock detected"})
		}
	}))

	// 1. BatchSetStatus 事务首轮因死锁回滚重试，第二轮不得叠加第一轮的 skipped/failure 计数。
	injectDeadlock.Store(true)
	attempts.Store(0)
	setRes, err := svc.BatchSetStatus(ctx, &v1.BatchSetCardStatusRequest{
		Ids:    []string{soldID, disabledID, availID},
		Status: int32(model.CardDisabled),
	})
	injectDeadlock.Store(false)
	require.NoError(t, err)
	require.EqualValues(t, 2, attempts.Load())
	require.EqualValues(t, 1, setRes.SucceededCount)
	require.Equal(t, []string{availID}, setRes.SucceededIds)
	require.EqualValues(t, 2, setRes.SkippedCount)
	require.EqualValues(t, 1, setRes.SkippedSoldCount)
	require.Equal(t, []string{soldID, disabledID}, setRes.SkippedIds)
	require.Len(t, setRes.Failures, 2)

	// 2. BatchOperateByScope 事务首轮因死锁回滚重试，第二轮不得叠加第一轮的 skipped 计数或切片。
	injectDeadlock.Store(true)
	attempts.Store(0)
	scopeRes, err := svc.BatchOperateByScope(ctx, &v1.BatchOperateCardsByScopeRequest{
		BatchId: batch.Id,
		Action:  scopeActionEnableDisabled,
	})
	injectDeadlock.Store(false)
	require.NoError(t, err)
	require.EqualValues(t, 2, attempts.Load())
	require.EqualValues(t, 2, scopeRes.SucceededCount)
	require.Len(t, scopeRes.SucceededIds, 2)
	require.EqualValues(t, 1, scopeRes.SkippedCount)
	require.EqualValues(t, 1, scopeRes.SkippedSoldCount)
	require.Equal(t, []string{soldID}, scopeRes.SkippedIds)
}

// TestPreviewReadOnlyNoTransactionAndSellBatch 验证 Preview 无写锁事务开销及 SellBatch 批量出售语义。
func TestPreviewReadOnlyNoTransactionAndSellBatch(t *testing.T) {
	db := openInventoryTestDB(t)
	ctx := testInventoryCtx("shop", 9, 10, database.DataScope{Type: database.DataScopeAll})
	_, skuID := seedCardCatalog(t, db, "shop", 9, 10, "prev-ro", "sku-ro", "", "", "")

	var txCount, lockCount atomic.Int32
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:count_tx_and_lock", func(tx *gorm.DB) {
		if _, inTx := tx.Statement.ConnPool.(gorm.TxCommitter); inTx {
			txCount.Add(1)
		}
		if _, ok := tx.Statement.Clauses["FOR"]; ok {
			lockCount.Add(1)
		}
	}))

	svc := Service{DB: db, Tenant: "shop", Keys: testKeys(t)}
	txCount.Store(0)
	lockCount.Store(0)
	pre, err := svc.Preview(ctx, &v1.PreviewCardsRequest{
		SkuId:      skuID.String(),
		SourceName: "read-only-preview",
		Contents:   []string{"RO-CARD-1", "RO-CARD-2"},
	})
	require.NoError(t, err)
	require.True(t, pre.Valid)
	require.EqualValues(t, 2, pre.AcceptedCount)
	require.Zero(t, txCount.Load(), "只读 Preview 不应开启数据库事务")
	require.Zero(t, lockCount.Load(), "只读 Preview 不应添加任何行锁")

	_, err = svc.Import(ctx, &v1.ImportCardsRequest{
		SkuId:         skuID.String(),
		SourceName:    "read-only-preview",
		Contents:      []string{"RO-CARD-1", "RO-CARD-2"},
		PreviewDigest: pre.PreviewDigest,
		RequestId:     "imp_sell_batch_0001",
	})
	require.NoError(t, err)

	var cards []model.Card
	require.NoError(t, db.WithContext(ctx).Table("blade_commerce_card").Where("tenant_id = 'shop' AND sku_id = ?", skuID).Order("id ASC").Find(&cards).Error)
	require.Len(t, cards, 2)

	sess, err := domain.Open(ctx, db, "shop")
	require.NoError(t, err)
	require.Error(t, SellBatch(ctx, sess, nil, snowflake.ID(1)))

	itemID := snowflake.NextID()
	require.NoError(t, sess.Transaction(ctx, func(tx *domain.Session) error {
		return SellBatch(ctx, tx, []snowflake.ID{cards[0].ID, cards[1].ID}, itemID)
	}))

	// 重复出售必须返回 CommerceConflict。
	err = sess.Transaction(ctx, func(tx *domain.Session) error {
		return SellBatch(ctx, tx, []snowflake.ID{cards[0].ID}, snowflake.NextID())
	})
	var ce *xerr.CodeError
	require.ErrorAs(t, err, &ce)
	require.Equal(t, xerr.CommerceConflict, ce.Code)
}

// TestLockCatalogForCards_ProductAndSKULockShare 验证 BatchSetStatus/BatchDelete/Transfer 中 lockCatalogForCards 对 product/sku 使用 FOR SHARE 而非 FOR UPDATE。
func TestLockCatalogForCards_ProductAndSKULockShare(t *testing.T) {
	db := openInventoryTestDB(t)
	k := testKeys(t)
	svc := Service{DB: db, Tenant: "shop", Keys: k}
	ctx := testInventoryCtx("shop", 7, 81, database.DataScope{Type: database.DataScopeAll})

	_, sku1 := seedCardCatalog(t, db, "shop", 7, 81, "p_lock_1", "s_lock_1", "", "", "")
	_, sku2 := seedCardCatalog(t, db, "shop", 7, 81, "p_lock_2", "s_lock_2", "", "", "")

	pre, err := svc.Preview(ctx, &v1.PreviewCardsRequest{
		SkuId:      sku1.String(),
		SourceName: "lock-batch",
		Contents:   []string{"LK-CARD-1", "LK-CARD-2", "LK-CARD-3"},
	})
	require.NoError(t, err)
	_, err = svc.Import(ctx, &v1.ImportCardsRequest{
		SkuId:         sku1.String(),
		SourceName:    "lock-batch",
		Contents:      []string{"LK-CARD-1", "LK-CARD-2", "LK-CARD-3"},
		PreviewDigest: pre.PreviewDigest,
		RequestId:     "imp_lock_share_0001",
	})
	require.NoError(t, err)

	page, err := svc.ListCards(ctx, &v1.InventoryListRequest{SkuId: sku1.String(), Current: 1, Size: 10})
	require.NoError(t, err)
	require.Len(t, page.Records, 3)

	type lockEvent struct {
		table    string
		strength string
	}
	var events []lockEvent
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:lock_catalog_share", func(tx *gorm.DB) {
		if tx.Statement == nil {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if locking, ok := c.Expression.(clause.Locking); ok {
				events = append(events, lockEvent{table: tx.Statement.Table, strength: locking.Strength})
			}
		}
	}))

	assertCatalogLocks := func(op string) {
		t.Helper()
		require.Contains(t, events, lockEvent{table: "blade_commerce_product", strength: "SHARE"}, op)
		require.Contains(t, events, lockEvent{table: "blade_commerce_sku", strength: "SHARE"}, op)
		require.Contains(t, events, lockEvent{table: "blade_commerce_card", strength: "UPDATE"}, op)
		require.NotContains(t, events, lockEvent{table: "blade_commerce_product", strength: "UPDATE"}, op)
		require.NotContains(t, events, lockEvent{table: "blade_commerce_sku", strength: "UPDATE"}, op)
	}

	events = nil
	_, err = svc.BatchSetStatus(ctx, &v1.BatchSetCardStatusRequest{
		Ids:    []string{page.Records[0].Id},
		Status: int32(model.CardDisabled),
	})
	require.NoError(t, err)
	assertCatalogLocks("BatchSetStatus")

	events = nil
	_, err = svc.Transfer(ctx, &v1.TransferCardsRequest{
		Ids:         []string{page.Records[1].Id},
		TargetSkuId: sku2.String(),
		SourceName:  "lock-transfer",
	})
	require.NoError(t, err)
	assertCatalogLocks("Transfer")

	events = nil
	_, err = svc.BatchDelete(ctx, &v1.BatchDeleteCardsRequest{
		Ids: []string{page.Records[2].Id},
	})
	require.NoError(t, err)
	assertCatalogLocks("BatchDelete")
}
