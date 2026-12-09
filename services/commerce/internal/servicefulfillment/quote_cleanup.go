package servicefulfillment

import (
	"context"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/model"
)

const (
	// 保留 24 小时宽限期，确保延迟到达的直付回调仍可匹配报价并精确落入 QUOTE_EXPIRED 退回余额兜底。
	upgradeQuoteRetention       = 24 * time.Hour
	upgradeQuoteCleanupInterval = time.Hour
	upgradeQuoteCleanupBatch    = 500
	upgradeQuoteCleanupMaxBatch = 10
)

// CleanupExpiredUpgradeQuotes 按租户有界分批删除超过保留期的未消费过期升级报价单。
func (w Worker) CleanupExpiredUpgradeQuotes(ctx context.Context, now time.Time) (int64, error) {
	if w.DB == nil {
		return 0, nil
	}
	queryCtx := tenant.WithTenant(database.WithSensitiveSQL(ctx), w.Tenant)
	cutoff := now.UTC().Add(-upgradeQuoteRetention)
	table := (model.UpgradeQuote{}).TableName()
	sql := `DELETE FROM ` + table + `
WHERE tenant_id = ?
  AND id IN (
    SELECT id
    FROM ` + table + `
    WHERE tenant_id = ? AND consumed_order_id IS NULL AND expires_at < ?
    ORDER BY expires_at, id
    LIMIT ?
  )`
	var deleted int64
	for batch := 0; batch < upgradeQuoteCleanupMaxBatch && queryCtx.Err() == nil; batch++ {
		res := w.pollDB().WithContext(database.WithSkipTracing(queryCtx)).Exec(
			sql, w.Tenant, w.Tenant, cutoff, upgradeQuoteCleanupBatch,
		)
		if res.Error != nil {
			fulfillmentWorkerLogger.Warn(queryCtx, "清理过期升级报价单失败",
				logger.Event("commerce.upgrade_quote.cleanup_failed"),
				logger.String(logger.FieldTenantID, w.Tenant),
				logger.String("reason", fulfillmentErrorCategory(res.Error)),
			)
			return deleted, res.Error
		}
		deleted += res.RowsAffected
		if res.RowsAffected < upgradeQuoteCleanupBatch {
			break
		}
	}
	return deleted, nil
}
