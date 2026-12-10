package recharge

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
)

var directFulfillLogger = logger.Component("commerce.payment.direct_fulfill")

const (
	directFulfillAsyncTimeout     = 10 * time.Second
	defaultDirectFulfillWorkers   = 8
	defaultDirectFulfillQueueSize = 256
	directFallbackAlertThreshold  = int64(5)
	directFallbackAlertWindow     = time.Hour
)

type directFulfillTask struct {
	ctx context.Context
	fn  func(context.Context)
}

// DirectFulfillDispatcher 为直付实收后异步成交提供有界工作协程池、有界队列与优雅停机排空。
type DirectFulfillDispatcher struct {
	workers   int
	queueSize int
	startOnce sync.Once
	mu        sync.Mutex
	closed    bool
	queue     chan directFulfillTask
	wg        sync.WaitGroup
}

// NewDirectFulfillDispatcher 创建有界直付异步成交调度器；非正数参数使用默认工作池与队列上限。
func NewDirectFulfillDispatcher(workers, queueSize int) *DirectFulfillDispatcher {
	if workers <= 0 {
		workers = defaultDirectFulfillWorkers
	}
	if queueSize <= 0 {
		queueSize = defaultDirectFulfillQueueSize
	}
	return &DirectFulfillDispatcher{
		workers:   workers,
		queueSize: queueSize,
	}
}

var defaultDirectFulfillDispatcher = NewDirectFulfillDispatcher(defaultDirectFulfillWorkers, defaultDirectFulfillQueueSize)

func (d *DirectFulfillDispatcher) ensureStarted() {
	d.startOnce.Do(func() {
		workers := d.workers
		if workers <= 0 {
			workers = defaultDirectFulfillWorkers
		}
		queueSize := d.queueSize
		if queueSize <= 0 {
			queueSize = defaultDirectFulfillQueueSize
		}
		d.queue = make(chan directFulfillTask, queueSize)
		for range workers {
			d.wg.Add(1)
			go func() {
				defer d.wg.Done()
				for task := range d.queue {
					d.runTask(task)
				}
			}()
		}
	})
}

func (d *DirectFulfillDispatcher) runTask(task directFulfillTask) {
	if task.fn == nil {
		return
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			directFulfillLogger.Error(task.ctx, "直付实收异步成交发生异常",
				logger.Event("commerce.direct_fulfill.panic"),
			)
		}
	}()
	task.fn(task.ctx)
}

// Submit 非阻塞投递异步成交任务；队列已满或调度器已停机时返回 false，由后台轮询接手兜底。
func (d *DirectFulfillDispatcher) Submit(ctx context.Context, fn func(context.Context)) bool {
	if d == nil || fn == nil {
		return false
	}
	d.ensureStarted()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.queue == nil {
		return false
	}
	select {
	case d.queue <- directFulfillTask{ctx: ctx, fn: fn}:
		return true
	default:
		return false
	}
}

// Drain 拒绝新任务并排空队列与在途工作协程，直到全部完成或 ctx 超时取消。
func (d *DirectFulfillDispatcher) Drain(ctx context.Context) error {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	if !d.closed {
		d.closed = true
		if d.queue != nil {
			close(d.queue)
		}
	}
	d.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		d.wg.Wait()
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

// DirectFulfillOutcome 描述直付实收后原子成交或转余额兜底的结构化结果。
type DirectFulfillOutcome struct {
	Handled        bool
	Transitioned   bool
	Completed      bool
	Fallback       bool
	DirectID       snowflake.ID
	BuyerID        snowflake.ID
	OrderID        snowflake.ID
	ProductName    string
	SKUName        string
	CashAmountFen  int64
	FallbackReason string
}

// DirectFulfiller 抽象订单域提供的直付原子成交与 FALLBACK_CREDITED 兜底编排。
type DirectFulfiller interface {
	FulfillDirectPurchase(ctx context.Context, session *domain.Session, rechargeID snowflake.ID) (DirectFulfillOutcome, error)
}

// DirectPurchaseNotifier 在直付兜底转余额后向买家本人推送工作台通知。
type DirectPurchaseNotifier interface {
	NotifyDirectPurchaseFallback(ctx context.Context, outcome DirectFulfillOutcome)
}

// TryFulfillDirectPurchase 在实收确认后尝试立即执行一次直付入账与自动成交；失败不阻断支付确认，由后台轮询接手。
func (s Service) TryFulfillDirectPurchase(ctx context.Context, rechargeID snowflake.ID) error {
	if s.Configuration.DB == nil || s.Configuration.Tenant == "" || rechargeID <= 0 {
		return nil
	}
	callCtx, session := s.systemSession(ctx)
	return s.fulfillDirectPurchase(callCtx, session, rechargeID)
}

func (s Service) triggerDirectPurchaseAsync(ctx context.Context, rechargeID snowflake.ID) {
	if s.DirectFulfiller == nil || s.Configuration.DB == nil || s.Configuration.Tenant == "" || rechargeID <= 0 {
		return
	}
	baseCtx := tenant.WithTenant(context.WithoutCancel(ctx), s.Configuration.Tenant)
	dispatcher := s.DirectFulfillPool
	if dispatcher == nil {
		dispatcher = defaultDirectFulfillDispatcher
	}
	accepted := dispatcher.Submit(baseCtx, func(taskCtx context.Context) {
		callCtx, cancel := context.WithTimeout(taskCtx, directFulfillAsyncTimeout)
		defer cancel()
		if err := s.TryFulfillDirectPurchase(callCtx, rechargeID); err != nil && callCtx.Err() == nil {
			directFulfillLogger.Error(callCtx, "直付即时成交失败，交由后台轮询补偿",
				logger.Event("commerce.direct_fulfill.async_retry"),
				logger.String("recharge_id", rechargeID.String()),
				logger.String("reason", errorCategory(err)),
			)
		}
	})
	if !accepted {
		directFulfillLogger.Warn(baseCtx, "直付异步成交队列已满或正在停机，交由后台轮询补偿",
			logger.Event("commerce.direct_fulfill.async_dropped"),
			logger.String("recharge_id", rechargeID.String()),
		)
	}
}

func (s Service) fulfillDirectPurchase(ctx context.Context, session *domain.Session, rechargeID snowflake.ID) error {
	if s.DirectFulfiller == nil {
		return errors.New("direct purchase fulfiller unavailable")
	}
	outcome, err := s.DirectFulfiller.FulfillDirectPurchase(ctx, session, rechargeID)
	if err != nil {
		return err
	}
	if !outcome.Handled || !outcome.Transitioned {
		return nil
	}
	if outcome.Completed {
		directFulfillLogger.Info(ctx, "直付商品实收自动成交",
			logger.Event("commerce.direct_fulfill.completed"),
			logger.String("direct_purchase_id", outcome.DirectID.String()),
			logger.String("recharge_id", rechargeID.String()),
			logger.String("order_scene", model.OrderSceneDirectPurchase),
			logger.String("order_id", outcome.OrderID.String()),
		)
		return nil
	}
	if outcome.Fallback {
		directFulfillLogger.Warn(ctx, "直付商品触发转余额兜底",
			logger.Event("commerce.direct_fulfill.fallback"),
			logger.String("direct_purchase_id", outcome.DirectID.String()),
			logger.String("recharge_id", rechargeID.String()),
			logger.String("order_scene", model.OrderSceneDirectPurchase),
			logger.String("fallback_reason", outcome.FallbackReason),
		)
		s.checkHighFrequencyDirectFallback(ctx, session, rechargeID, outcome)
		if s.DirectPurchaseNotifier != nil {
			s.DirectPurchaseNotifier.NotifyDirectPurchaseFallback(ctx, outcome)
		}
	}
	return nil
}

func (s Service) checkHighFrequencyDirectFallback(ctx context.Context, session *domain.Session, rechargeID snowflake.ID, outcome DirectFulfillOutcome) {
	if session == nil || session.DB == nil {
		return
	}
	since := domain.Now().Add(-directFallbackAlertWindow)
	var count int64
	if err := session.Live("direct_purchase").
		Where("intent_state = ? AND fulfilled_at >= ?", model.DirectPurchaseStateFallbackCredited, since).
		Count(&count).Error; err != nil {
		return
	}
	if count >= directFallbackAlertThreshold {
		directFulfillLogger.Error(ctx, "单小时内直付兜底转余额高频触发，请检查商品库存或改价频率",
			logger.Event("commerce.direct_fulfill.fallback_spike"),
			logger.Bool("alert", true),
			logger.String(logger.FieldTenantID, session.Tenant),
			logger.String("direct_purchase_id", outcome.DirectID.String()),
			logger.String("recharge_id", rechargeID.String()),
			logger.String("fallback_reason", outcome.FallbackReason),
			logger.Int64("hourly_fallback_count", count),
		)
	}
}
