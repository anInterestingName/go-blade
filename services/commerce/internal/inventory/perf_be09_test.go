package inventory

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestListSKUOptions_PerfBE09_PreAggregatedSubqueryAndLargeSample 验证 ListSKUOptions 先按 sku_id 预聚合可用卡密再 JOIN，避免全卡表 26 列 GROUP BY。
func TestListSKUOptions_PerfBE09_PreAggregatedSubqueryAndLargeSample(t *testing.T) {
	db := openInventoryTestDB(t)
	var mu sync.Mutex
	var sqlLogs []string
	var sqlCount atomic.Int32
	require.NoError(t, db.Callback().Query().After("gorm:query").Register("test:inv_sku_opts_budget", func(tx *gorm.DB) {
		sqlCount.Add(1)
		if tx.Statement != nil {
			mu.Lock()
			sqlLogs = append(sqlLogs, tx.Statement.SQL.String())
			mu.Unlock()
		}
	}))

	k := testKeys(t)
	svc := Service{DB: db, Tenant: "shop", Keys: k}
	ctx := testInventoryCtx("shop", 7, 81, database.DataScope{Type: database.DataScopeAll})
	writeCtx := database.WithSensitiveSQL(ctx)
	now := time.Now().UTC().Truncate(time.Millisecond)

	const skuTotal = 25
	expectedAvail := make(map[string]int64, skuTotal)
	for i := 1; i <= skuTotal; i++ {
		_, skuID := seedCardCatalog(t, db, "shop", 7, 81, fmt.Sprintf("perf_p_%02d", i), fmt.Sprintf("perf_s_%02d", i), "", "", "")
		avail := i % 5
		expectedAvail[skuID.String()] = int64(avail)

		batchID := snowflake.NextID()
		contents := make([]string, 0, avail+2)
		for c := 0; c < avail; c++ {
			contents = append(contents, fmt.Sprintf("CARD-%02d-%02d", i, c))
		}
		// 额外写入 1 张已售(status=2)和 1 张逻辑删除(is_deleted=1)，不应计入可用库存。
		soldCard := model.Card{
			ID:          snowflake.NextID(),
			SKUID:       skuID,
			BatchID:     batchID,
			Ciphertext:  []byte("sold"),
			KeyVersion:  "k1",
			ContentHash: fmt.Sprintf("sold-%02d", i),
			TenantID:    "shop",
			CreateUser:  7,
			CreateDept:  81,
			CreateTime:  now,
			UpdateUser:  7,
			UpdateTime:  now,
			Status:      model.CardSold,
			IsDeleted:   0,
		}
		delCard := soldCard
		delCard.ID = snowflake.NextID()
		delCard.ContentHash = fmt.Sprintf("del-%02d", i)
		delCard.Status = model.CardAvailable
		delCard.IsDeleted = 1
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_card").Create(&soldCard).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_card").Create(&delCard).Error)

		if len(contents) > 0 {
			pre, preErr := svc.Preview(ctx, &v1.PreviewCardsRequest{
				SkuId:      skuID.String(),
				SourceName: fmt.Sprintf("batch-%02d", i),
				Contents:   contents,
			})
			require.NoError(t, preErr)
			_, impErr := svc.Import(ctx, &v1.ImportCardsRequest{
				SkuId:         skuID.String(),
				SourceName:    fmt.Sprintf("batch-%02d", i),
				Contents:      contents,
				PreviewDigest: pre.PreviewDigest,
				RequestId:     fmt.Sprintf("imp_perf_be09_%04d", i),
			})
			require.NoError(t, impErr)
		}
	}

	sqlCount.Store(0)
	mu.Lock()
	sqlLogs = nil
	mu.Unlock()

	res, err := svc.ListSKUOptions(ctx, &v1.InventorySKUOptionsRequest{})
	require.NoError(t, err)
	require.Len(t, res.Records, skuTotal)
	for _, rec := range res.Records {
		want, ok := expectedAvail[rec.SkuId]
		require.True(t, ok, "unexpected sku_id %s", rec.SkuId)
		require.EqualValues(t, want, rec.AvailableCount, "sku=%s", rec.SkuId)
	}
	require.LessOrEqual(t, sqlCount.Load(), int32(4), "ListSKUOptions 应仅执行常数条 SQL")

	mu.Lock()
	joinedSQL := strings.Join(sqlLogs, "\n")
	mu.Unlock()
	require.Contains(t, joinedSQL, "GROUP BY `sku_id`", "应先按 sku_id 预聚合卡密库存")
	require.NotContains(t, joinedSQL, "GROUP BY blade_commerce_sku.id,", "不应在主查询对全量 SKU 列执行宽 GROUP BY")
}
