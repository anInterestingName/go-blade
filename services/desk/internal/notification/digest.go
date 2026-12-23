package notification

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/desk/internal/model"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var errDigestConflict = errors.New("digest bucket concurrent conflict")

// DigestItemSnapshot 保存于 blade_notif_digest_bucket.items_json 的单条脱敏摘要快照。
type DigestItemSnapshot struct {
	EventRecordID string `json:"event_record_id"`
	Title         string `json:"title"`
	Summary       string `json:"summary"`
	ActionURL     string `json:"action_url,omitempty"`
	OccurredAt    string `json:"occurred_at"`
}

// DigestEnqueueInput 描述向摘要聚合桶原子合入一条通知事件的输入。
type DigestEnqueueInput struct {
	TenantID   string
	Channel    string // "EMAIL" | "WEBHOOK"
	TargetType string // "USER" | "WEBHOOK_CHANNEL"
	TargetID   int64
	EventCode  string
	DigestMode string // "DIGEST_5M" | "DIGEST_1H"
	Item       DigestItemSnapshot
	Now        time.Time
	WindowEnd  time.Time // 可选；为空时按 DigestMode 自动计算
}

// DigestBucketKey 构造摘要聚合桶唯一键。
func DigestBucketKey(channel, targetType string, targetID int64, eventCode, digestMode string) string {
	return fmt.Sprintf("%s:%s:%d:%s:%s",
		strings.ToUpper(strings.TrimSpace(channel)),
		strings.ToUpper(strings.TrimSpace(targetType)),
		targetID,
		strings.TrimSpace(eventCode),
		strings.ToUpper(strings.TrimSpace(digestMode)),
	)
}

// ComputeDigestWindowEnd 计算给定摘要模式的聚合窗口截止时间（UTC）。
func ComputeDigestWindowEnd(now time.Time, digestMode string) time.Time {
	base := now.UTC().Truncate(time.Millisecond)
	switch NormalizeDigestMode(digestMode) {
	case model.NotifEmailDigest1H:
		return base.Add(time.Hour)
	default:
		return base.Add(5 * time.Minute)
	}
}

// ComputeNextQuietEnd 计算指定 IANA 时区下一次到达免打扰结束分钟数 endMin 的 UTC 时刻。
func ComputeNextQuietEnd(now time.Time, endMin int16, timezone string) time.Time {
	tz := strings.TrimSpace(timezone)
	if tz == "" {
		tz = DefaultQuietTimezone
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		loc = time.UTC
	}
	local := now.In(loc)
	hour := int(endMin) / 60
	minute := int(endMin) % 60
	candidate := time.Date(local.Year(), local.Month(), local.Day(), hour, minute, 0, 0, loc)
	if !candidate.After(local) {
		candidate = candidate.AddDate(0, 0, 1)
	}
	return candidate.UTC().Truncate(time.Millisecond)
}

// EnqueueDigestItem 原子将单条通知合入对应 (tenant_id, bucket_key) 的 COLLECTING 桶。
// 超过 MaxDigestItems (50) 条时保留前 50 条快照并累加 overflow_count。
// 并发冲突通过外层短事务完整回滚重试收敛，绝不复写已中止事务（避免 PostgreSQL SQLSTATE 25P02）。
func EnqueueDigestItem(ctx context.Context, db *gorm.DB, in DigestEnqueueInput) (*model.NotifDigestBucket, error) {
	if db == nil {
		return nil, errors.New("digest database not initialized")
	}
	tenantID := strings.TrimSpace(in.TenantID)
	if tenantID == "" {
		return nil, errors.New("digest tenant_id is required")
	}
	channel := strings.ToUpper(strings.TrimSpace(in.Channel))
	targetType := strings.ToUpper(strings.TrimSpace(in.TargetType))
	if targetType == "" {
		targetType = "USER"
	}
	digestMode := NormalizeDigestMode(in.DigestMode)
	if digestMode != model.NotifEmailDigest5M && digestMode != model.NotifEmailDigest1H {
		digestMode = model.NotifEmailDigest5M
	}

	now := in.Now.UTC().Truncate(time.Millisecond)
	if in.Now.IsZero() {
		now = time.Now().UTC().Truncate(time.Millisecond)
	}
	windowEnd := in.WindowEnd.UTC().Truncate(time.Millisecond)
	if in.WindowEnd.IsZero() {
		windowEnd = ComputeDigestWindowEnd(now, digestMode)
	}

	item := DigestItemSnapshot{
		EventRecordID: strings.TrimSpace(in.Item.EventRecordID),
		Title:         truncateStr(flattenMailVar(in.Item.Title), 160),
		Summary:       truncateStr(flattenMailVar(in.Item.Summary), 240),
		ActionURL:     truncateStr(strings.TrimSpace(in.Item.ActionURL), 256),
		OccurredAt:    strings.TrimSpace(in.Item.OccurredAt),
	}
	if item.OccurredAt == "" {
		item.OccurredAt = now.Format(time.RFC3339)
	}

	bucketKey := DigestBucketKey(channel, targetType, in.TargetID, in.EventCode, digestMode)
	dbCtx := tenant.WithTenant(ctx, tenantID)

	const maxAttempts = 24
	for attempt := 0; attempt < maxAttempts; attempt++ {
		var result model.NotifDigestBucket
		txErr := db.WithContext(dbCtx).Transaction(func(tx *gorm.DB) error {
			var existing model.NotifDigestBucket
			q := tx.Where("tenant_id = ? AND bucket_key = ? AND is_deleted = 0 AND bucket_state = ?",
				tenantID, bucketKey, model.DigestStateCollecting)
			if tx.Dialector != nil && tx.Dialector.Name() == database.DriverPostgres {
				q = q.Clauses(clause.Locking{Strength: "UPDATE"})
			}
			findErr := q.First(&existing).Error
			if findErr == nil {
				var items []DigestItemSnapshot
				_ = json.Unmarshal([]byte(existing.ItemsJSON), &items)
				newItemCount := existing.ItemCount + 1
				newOverflow := existing.OverflowCount
				if len(items) < model.MaxDigestItems {
					items = append(items, item)
				} else {
					newOverflow++
				}
				itemsBytes, _ := json.Marshal(items)
				res := tx.Model(&model.NotifDigestBucket{}).
					Where("id = ? AND tenant_id = ? AND bucket_state = ? AND item_count = ?",
						existing.ID, tenantID, model.DigestStateCollecting, existing.ItemCount).
					Updates(map[string]any{
						"item_count":     newItemCount,
						"overflow_count": newOverflow,
						"items_json":     string(itemsBytes),
						"update_time":    now,
					})
				if res.Error != nil {
					return res.Error
				}
				if res.RowsAffected == 0 {
					return errDigestConflict
				}
				existing.ItemCount = newItemCount
				existing.OverflowCount = newOverflow
				existing.ItemsJSON = string(itemsBytes)
				existing.UpdateTime = now
				result = existing
				return nil
			}
			if !errors.Is(findErr, gorm.ErrRecordNotFound) {
				return findErr
			}

			itemsBytes, _ := json.Marshal([]DigestItemSnapshot{item})
			bucket := model.NotifDigestBucket{
				ID:            snowflake.NextID(),
				BucketKey:     bucketKey,
				Channel:       channel,
				TargetType:    targetType,
				TargetID:      snowflake.ID(in.TargetID),
				EventCode:     strings.TrimSpace(in.EventCode),
				DigestMode:    digestMode,
				WindowEndAt:   windowEnd,
				ItemCount:     1,
				OverflowCount: 0,
				ItemsJSON:     string(itemsBytes),
				BucketState:   model.DigestStateCollecting,
				TenantID:      tenantID,
				CreateTime:    now,
				UpdateTime:    now,
				Status:        1,
				IsDeleted:     0,
			}
			if createErr := tx.Select("*").Create(&bucket).Error; createErr != nil {
				if database.ClassifyError(createErr) == database.ErrorDuplicateKey {
					return errDigestConflict
				}
				return createErr
			}
			result = bucket
			return nil
		})
		if txErr == nil {
			return &result, nil
		}
		if errors.Is(txErr, errDigestConflict) || isSQLiteBusyError(txErr) {
			time.Sleep(time.Duration(attempt+1) * 2 * time.Millisecond)
			continue
		}
		return nil, txErr
	}
	return nil, errDigestConflict
}

func isSQLiteBusyError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "database is locked") || strings.Contains(msg, "sqlite_busy")
}
