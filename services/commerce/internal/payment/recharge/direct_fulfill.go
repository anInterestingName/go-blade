package recharge

import (
	"context"
	"errors"
	"time"

	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
)

var directFulfillLogger = logger.Component("commerce.payment.direct_fulfill")

const (
	directFulfillAsyncTimeout    = 10 * time.Second
	directFallbackAlertThreshold = int64(5)
	directFallbackAlertWindow    = time.Hour
)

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
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				directFulfillLogger.Error(baseCtx, "直付实收异步成交发生异常",
					logger.Event("commerce.direct_fulfill.panic"),
					logger.String("recharge_id", rechargeID.String()),
				)
			}
		}()
		callCtx, cancel := context.WithTimeout(baseCtx, directFulfillAsyncTimeout)
		defer cancel()
		if err := s.TryFulfillDirectPurchase(callCtx, rechargeID); err != nil && callCtx.Err() == nil {
			directFulfillLogger.Error(callCtx, "直付即时成交失败，交由后台轮询补偿",
				logger.Event("commerce.direct_fulfill.async_retry"),
				logger.String("recharge_id", rechargeID.String()),
				logger.String("reason", errorCategory(err)),
			)
		}
	}()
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
