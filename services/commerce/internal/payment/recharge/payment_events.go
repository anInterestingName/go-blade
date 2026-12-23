package recharge

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-blade/api/events"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/domain"
	"gorm.io/gorm"
)

var paymentEventLogger = logger.Component("commerce.payment.events")

const (
	// PaymentEventBizTypeRecharge 表示充值单支付状态变更事件。
	PaymentEventBizTypeRecharge = "RECHARGE"
	// PaymentEventBizTypeDirectPurchase 表示商品直购意图状态变更事件。
	PaymentEventBizTypeDirectPurchase = "DIRECT_PURCHASE"

	paymentEventFlushTimeout = 2 * time.Second
)

const (
	outboxStateUnknown int32 = 0
	outboxStatePresent int32 = 1
	outboxStateAbsent  int32 = 2
)

// PaymentEventPublisher 封装支付与直购状态变更事件的同事务 Outbox 写入与提交后非阻塞刷新。
// MQEnabled 为 false 或未注入时全部操作均安全跳过，避免未启用 MQ 时向 blade_mq_outbox 堆积消息。
type PaymentEventPublisher struct {
	// MQEnabled 显式指示当前进程是否启用了 MQ 与 Outbox Relay。
	MQEnabled bool
	// DB 指向非事务根数据库连接，用于在事务外探测 blade_mq_outbox 是否存在。
	DB *gorm.DB
	// Broker 在无 blade_mq_outbox 表的内存/SQLite 单测模式下用于安全直发。
	Broker mq.Broker
	// FlushOutbox 在业务事务提交后非阻塞触发一次 Outbox 投递。
	FlushOutbox func(context.Context)

	outboxState atomic.Int32
	flushMu     sync.Mutex
	flushClosed bool
	flushWG     sync.WaitGroup
}

// NewPaymentEventPublisher 构造支付状态事件发布器，并在非事务连接上预探测 blade_mq_outbox 表是否存在。
func NewPaymentEventPublisher(db *gorm.DB, broker mq.Broker, flushOutbox func(context.Context)) *PaymentEventPublisher {
	pub := &PaymentEventPublisher{
		MQEnabled:   broker != nil,
		DB:          db,
		Broker:      broker,
		FlushOutbox: flushOutbox,
	}
	if pub.MQEnabled && db != nil {
		pub.ProbeOutbox(db)
	}
	return pub
}

// ProbeOutbox 使用非事务 DB 句柄预探测 blade_mq_outbox 是否存在并缓存结果，避免在业务事务内触发元数据探测。
func (p *PaymentEventPublisher) ProbeOutbox(db *gorm.DB) bool {
	if p == nil || db == nil {
		return false
	}
	if db.Migrator().HasTable(&mq.OutboxRecord{}) {
		p.outboxState.Store(outboxStatePresent)
		return true
	}
	p.outboxState.Store(outboxStateAbsent)
	return false
}

// WaitFlush 拒绝新的异步 Flush 任务并等待在途任务完成或 ctx 超时，供优雅停机排空。
func (p *PaymentEventPublisher) WaitFlush(ctx context.Context) error {
	if p == nil {
		return nil
	}
	p.flushMu.Lock()
	p.flushClosed = true
	p.flushMu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		p.flushWG.Wait()
	}()
	if ctx == nil {
		<-done
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type paymentUpdatedDispatch struct {
	hasOutbox bool
	event     events.PaymentUpdatedEvent
}

// normalizePaymentUpdatedEvent 校验并生成严格脱敏的 PaymentUpdatedEvent 副本。
func normalizePaymentUpdatedEvent(defaultTenant string, ev events.PaymentUpdatedEvent) (events.PaymentUpdatedEvent, bool) {
	cleanTenant := strings.TrimSpace(ev.TenantID)
	if cleanTenant == "" {
		cleanTenant = strings.TrimSpace(defaultTenant)
	}
	if cleanTenant == "" || ev.BuyerID <= 0 || ev.BizID <= 0 {
		return events.PaymentUpdatedEvent{}, false
	}
	if ev.BizType != PaymentEventBizTypeRecharge && ev.BizType != PaymentEventBizTypeDirectPurchase {
		return events.PaymentUpdatedEvent{}, false
	}
	updatedAt := strings.TrimSpace(ev.UpdatedAt)
	if updatedAt == "" {
		updatedAt = domain.Now().UTC().Format(time.RFC3339Nano)
	}
	return events.PaymentUpdatedEvent{
		TenantID:    cleanTenant,
		BuyerID:     ev.BuyerID,
		BizType:     ev.BizType,
		BizID:       ev.BizID,
		State:       ev.State,
		CreditState: ev.CreditState,
		OrderID:     ev.OrderID,
		UpdatedAt:   updatedAt,
	}, true
}

func (p *PaymentEventPublisher) outboxAvailable(txDB *gorm.DB) bool {
	if p == nil {
		return false
	}
	switch p.outboxState.Load() {
	case outboxStatePresent:
		return true
	case outboxStateAbsent:
		return false
	}
	// 优先使用独立非事务 DB 句柄探测，绝不在活跃事务内执行 HasTable；
	// 仅在未注入 DB 且未调用 ProbeOutbox 的历史单测构造模式下兼容一次性探测并缓存。
	if p.DB != nil {
		return p.ProbeOutbox(p.DB)
	}
	if txDB == nil {
		return false
	}
	return p.ProbeOutbox(txDB)
}

// publishPaymentUpdatedInTx 在给定业务事务内安全写入脱敏的 TopicPaymentUpdated Outbox 事件。
// 内部通过 SavePoint 隔离写入异常，任何失败仅记录日志，绝不回滚或阻塞资金与履约主事务。
func publishPaymentUpdatedInTx(
	ctx context.Context,
	pub *PaymentEventPublisher,
	tx *domain.Session,
	ev events.PaymentUpdatedEvent,
) (paymentUpdatedDispatch, bool) {
	if pub == nil || !pub.MQEnabled || tx == nil || tx.DB == nil {
		return paymentUpdatedDispatch{}, false
	}
	clean, ok := normalizePaymentUpdatedEvent(tx.Tenant, ev)
	if !ok {
		return paymentUpdatedDispatch{}, false
	}
	if !pub.outboxAvailable(tx.DB) {
		if pub.Broker == nil {
			return paymentUpdatedDispatch{}, false
		}
		return paymentUpdatedDispatch{hasOutbox: false, event: clean}, true
	}
	if ctx == nil {
		ctx = context.Background()
	}
	pubCtx := tenant.WithTenant(ctx, clean.TenantID)
	err := tx.DB.WithContext(pubCtx).Transaction(func(sp *gorm.DB) error {
		return mq.PublishInTx(pubCtx, sp, events.TopicPaymentUpdated, clean, mq.WithKey(clean.TenantID))
	})
	if err != nil {
		paymentEventLogger.Warn(pubCtx, "支付状态事件写入 Outbox 失败，已隔离不影响主事务",
			logger.Event("commerce.payment_event.outbox_write_failed"),
			logger.String("biz_type", clean.BizType),
			logger.String("biz_id", clean.BizID.String()),
			logger.String("reason", errorCategory(err)),
		)
		return paymentUpdatedDispatch{}, false
	}
	return paymentUpdatedDispatch{hasOutbox: true, event: clean}, true
}

func (p *PaymentEventPublisher) flushAfterCommit(ctx context.Context, dispatches ...paymentUpdatedDispatch) {
	if p == nil || !p.MQEnabled || len(dispatches) == 0 {
		return
	}
	var needFlush bool
	var directEvents []events.PaymentUpdatedEvent
	var seenDirect map[string]struct{}
	for _, d := range dispatches {
		if d.hasOutbox {
			needFlush = true
		} else if p.Broker != nil && d.event.TenantID != "" {
			if seenDirect == nil {
				seenDirect = make(map[string]struct{}, len(dispatches))
			}
			key := d.event.TenantID + "|" + d.event.BizType + "|" + d.event.BizID.String() + "|" + d.event.State + "|" + d.event.CreditState + "|" + d.event.OrderID.String()
			if _, dup := seenDirect[key]; dup {
				continue
			}
			seenDirect[key] = struct{}{}
			directEvents = append(directEvents, d.event)
		}
	}
	if !needFlush && len(directEvents) == 0 {
		return
	}
	if needFlush && p.FlushOutbox == nil && len(directEvents) == 0 {
		return
	}
	p.flushMu.Lock()
	if p.flushClosed {
		p.flushMu.Unlock()
		return
	}
	p.flushWG.Add(1)
	p.flushMu.Unlock()

	baseCtx := context.Background()
	if ctx != nil {
		baseCtx = context.WithoutCancel(ctx)
	}
	flushFn := p.FlushOutbox
	broker := p.Broker
	go func() {
		defer p.flushWG.Done()
		defer func() {
			if recover() != nil {
				paymentEventLogger.Warn(baseCtx, "支付状态事件异步投递发生异常",
					logger.Event("commerce.payment_event.flush_panic"),
				)
			}
		}()
		callCtx, cancel := context.WithTimeout(baseCtx, paymentEventFlushTimeout)
		defer cancel()
		if needFlush && flushFn != nil {
			flushFn(callCtx)
		}
		for _, ev := range directEvents {
			evCtx := tenant.WithTenant(callCtx, ev.TenantID)
			if err := broker.Publish(evCtx, events.TopicPaymentUpdated, ev, mq.WithKey(ev.TenantID)); err != nil {
				paymentEventLogger.Warn(evCtx, "支付状态事件直发失败",
					logger.Event("commerce.payment_event.direct_publish_failed"),
					logger.String("biz_type", ev.BizType),
					logger.String("biz_id", ev.BizID.String()),
					logger.String("reason", errorCategory(err)),
				)
			}
		}
	}()
}
