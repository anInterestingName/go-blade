// Package servicefulfillment 管理业务服务的持久任务、重投与结果核对。
package servicefulfillment

import (
	"context"
	"time"

	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

// TaskStatus 返回可向订单页展示的稳定状态。
func TaskStatus(state int32) string {
	switch fv1.FulfillmentStatus(state) {
	case 0:
		return "DISPATCH_PENDING"
	case fulfillment.Processing:
		return "PROCESSING"
	case fulfillment.Delivered:
		return "DELIVERED"
	case fulfillment.NotDelivered:
		return "NOT_DELIVERED"
	default:
		return "UNCERTAIN"
	}
}

// ParseTaskStatus 解析已知的枚举履约状态并映射为持久任务状态值；UNCERTAIN 表示非已知终态/中间态，不对应单一数值。
func ParseTaskStatus(raw string) (int32, bool) {
	switch raw {
	case "DISPATCH_PENDING":
		return 0, true
	case "PROCESSING":
		return int32(fulfillment.Processing), true
	case "DELIVERED":
		return int32(fulfillment.Delivered), true
	case "NOT_DELIVERED":
		return int32(fulfillment.NotDelivered), true
	default:
		return 0, false
	}
}

// IsValidTaskStatus 判断是否为订单对外暴露的合法履约状态字符串。
func IsValidTaskStatus(raw string) bool {
	if raw == "UNCERTAIN" {
		return true
	}
	_, ok := ParseTaskStatus(raw)
	return ok
}

// KnownTaskStates 返回有明确映射的持久任务状态数值切片，与 TaskStatus 保持一致。
func KnownTaskStates() []int32 {
	return []int32{0, int32(fulfillment.Processing), int32(fulfillment.Delivered), int32(fulfillment.NotDelivered)}
}

// Enqueue 在买家扣分事务中保存固定履约标识和成交权益快照。
func Enqueue(ctx context.Context, s *domain.Session, order model.Order, binding model.ServiceBinding, item model.OrderItem, terms *fv1.PurchaseTerms) error {
	now := domain.Now()
	snapshot := binding.DisplayJSON
	if terms != nil {
		var err error
		snapshot, err = withTaskSnapshotField(snapshot, purchaseTermsField, terms)
		if err != nil {
			return err
		}
		snapshot, err = withTaskSnapshotField(snapshot, productIDField, item.ProductID.String())
		if err != nil {
			return err
		}
	}
	task := model.FulfillmentTask{
		ID: snowflake.NextID(), OrderID: order.ID, BuyerID: order.BuyerID, ProviderCode: binding.ProviderCode,
		VersionID: binding.VersionID, Quantity: item.Quantity, DisplayJSON: snapshot,
		TenantID: s.Tenant, NextAttempt: &now, CreateTime: now, UpdateTime: now,
	}
	return s.DB.WithContext(database.WithSensitiveSQL(ctx)).Create(&task).Error
}

// Worker 在租户内用可过期领取和 CAS 拦截重复并发派发。
type Worker struct {
	// DB 是商城连接池。
	DB *gorm.DB
	// Tenant 是商城经营租户。
	Tenant string
	// Providers 是可信路由，保留已停售商品的交付方。
	Providers Providers
}

// Run 持续消费到期任务，在商城停机时取消调用并等候可恢复租约。
func (w Worker) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for batch := 0; batch < 20 && ctx.Err() == nil; batch++ {
				found, err := w.DispatchOne(ctx)
				if err != nil && ctx.Err() == nil {
					logx.WithContext(ctx).Error("商城持久履约任务处理失败")
				}
				if err != nil || !found {
					break
				}
			}
		}
	}
}

// DispatchOne 处理一个到期任务。网络调用发生在领取提交之后。
func (w Worker) DispatchOne(ctx context.Context) (bool, error) {
	ctx = tenant.WithTenant(database.WithSensitiveSQL(ctx), w.Tenant)
	tasks := func(queryCtx context.Context, db *gorm.DB) *gorm.DB {
		return db.WithContext(queryCtx).Table((model.FulfillmentTask{}).TableName()).Where("tenant_id = ?", w.Tenant)
	}
	pollDB := w.DB
	if gl, ok := w.DB.Logger.(*database.GormLogger); ok && gl.LogLevel > gormlogger.Warn {
		pollDB = w.DB.Session(&gorm.Session{Logger: gl.LogMode(gormlogger.Warn)})
	}
	now := domain.Now()
	var due []model.FulfillmentTask
	query := tasks(database.WithSkipTracing(ctx), pollDB).Where("next_attempt <= ?", now)
	if len(w.Providers) == 0 {
		query = query.Where("state = ?", int32(fulfillment.NotDelivered))
	}
	err := query.Order("next_attempt,id").Limit(1).Find(&due).Error
	if err != nil {
		return false, err
	}
	if len(due) == 0 {
		return false, nil
	}
	task := due[0]
	token := snowflake.NextID()
	next := now.Add(30 * time.Second)
	confirmed := task.State == int32(fulfillment.NotDelivered)
	lease := map[string]any{"lease_token": token, "next_attempt": next, "update_time": now}
	if !confirmed {
		lease["state"] = int32(fulfillment.Uncertain)
	}
	claim := tasks(ctx, w.DB).Where("id = ? AND lease_token = ? AND next_attempt <= ?", task.ID, task.LeaseToken, now).
		Updates(lease)
	if claim.Error != nil || claim.RowsAffected == 0 {
		return claim.Error == nil, claim.Error
	}
	if confirmed {
		return true, w.refund(ctx, task, token)
	}
	result := w.dispatch(ctx, &task)
	now = domain.Now()
	retry := now.Add(5 * time.Second)
	changes := map[string]any{"state": int32(fulfillment.Uncertain), "next_attempt": retry, "update_time": now}
	switch result.GetStatus() {
	case fulfillment.Processing:
		changes["state"] = int32(fulfillment.Processing)
		if period := result.GetReservation(); period != nil && task.ProviderCode == config.VPNProviderCode {
			snapshot, err := withTaskSnapshotField(task.DisplayJSON, reservationField, period)
			if err != nil {
				return true, err
			}
			changes["display_json"] = snapshot
		}
		if scheduled := time.Unix(result.GetNextCheckAt(), 0).UTC(); scheduled.After(retry) {
			if limit := now.Add(24 * time.Hour); scheduled.After(limit) {
				scheduled = limit
			}
			changes["next_attempt"] = scheduled
		}
	case fulfillment.Delivered:
		changes["state"], changes["resource_id"], changes["next_attempt"] = int32(fulfillment.Delivered), result.GetResourceId(), nil
		if expiry := result.GetRenewedExpiresAt(); expiry != 0 && task.ProviderCode == config.VPNProviderCode {
			snapshot, err := withTaskSnapshotField(task.DisplayJSON, renewedExpiryField, expiry)
			if err != nil {
				return true, err
			}
			changes["display_json"] = snapshot
		}
	case fulfillment.NotDelivered:
		changes["state"], changes["failure_code"], changes["next_attempt"] = int32(fulfillment.NotDelivered), result.GetFailureCode(), next
	}
	if ctx.Err() != nil {
		return true, ctx.Err()
	}
	saved := tasks(ctx, w.DB).Where("id = ? AND lease_token = ?", task.ID, token).Updates(changes)
	if saved.Error != nil || saved.RowsAffected != 1 || result.GetStatus() != fulfillment.NotDelivered {
		return true, saved.Error
	}
	return true, w.refund(ctx, task, token)
}

// refund 把退款入账与结束重试放在同一事务。失败时保留已确认的履约结论和可过期租约。
func (w Worker) refund(ctx context.Context, task model.FulfillmentTask, token snowflake.ID) error {
	s := domain.Session{DB: w.DB, Tenant: w.Tenant}
	return s.Transaction(ctx, func(tx *domain.Session) error {
		finish := tx.Table("fulfillment_task").Where("id = ? AND lease_token = ? AND state = ? AND next_attempt IS NOT NULL AND failure_code <> '' AND resource_id = ''",
			task.ID, token, int32(fulfillment.NotDelivered)).Updates(map[string]any{"next_attempt": nil, "update_time": domain.Now()})
		if finish.Error != nil || finish.RowsAffected != 1 {
			return finish.Error
		}
		return asset.RefundFulfillment(ctx, tx, task)
	})
}

func (w Worker) dispatch(ctx context.Context, task *model.FulfillmentTask) *fv1.FulfillmentResult {
	provider, err := w.Providers.resolve(ctx, task.ProviderCode)
	if err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	request := &fv1.GetFulfillmentRequest{FulfillmentId: task.ID.String(), BuyerId: task.BuyerID.String()}
	var productID string
	var terms *fv1.PurchaseTerms
	if task.ProviderCode == config.VPNProviderCode {
		if err := readTaskSnapshotField(task.DisplayJSON, purchaseTermsField, &terms); err != nil {
			return nil
		}
		if err := readTaskSnapshotField(task.DisplayJSON, productIDField, &productID); err != nil {
			return nil
		}
	}
	var result *fv1.FulfillmentResult
	if task.State != 0 {
		result, err = provider.Client.GetFulfillment(ctx, request)
	}
	if task.State == 0 || status.Code(err) == codes.NotFound {
		result, err = provider.Client.SubmitFulfillment(ctx, &fv1.SubmitFulfillmentRequest{
			FulfillmentId: request.FulfillmentId, OrderId: task.OrderID.String(), BuyerId: request.BuyerId,
			VersionId: task.VersionID, Quantity: task.Quantity, PurchaseTerms: terms, ProductId: productID,
		})
	}
	if err != nil {
		return nil
	}
	if direct := terms.GetDirectRenewal(); direct != nil {
		if result.GetReservation() != nil || result.GetStatus() == fulfillment.Delivered &&
			(result.GetRenewedExpiresAt() != direct.GetExpiresAt() || result.GetResourceId() != direct.GetSubscriptionId()) {
			return nil
		}
	}
	return result
}
