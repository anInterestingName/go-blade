package domain

import (
	"context"

	"github.com/go-blade/api/events"
)

// DirectPurchaseEventHook 在直付终态（COMPLETED / FALLBACK_CREDITED）状态落库同一事务内被调用。
// 回调内部须自行通过 savepoint/容错确保任何失败绝不回滚资金与履约主事务。
type DirectPurchaseEventHook func(ctx context.Context, tx *Session, ev events.PaymentUpdatedEvent)

type directPurchaseEventHookKey struct{}

// WithDirectPurchaseEventHook 将同事务直付状态事件钩子注入上下文，供 order 与 payment/recharge 零耦合协同。
func WithDirectPurchaseEventHook(ctx context.Context, hook DirectPurchaseEventHook) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if hook == nil {
		return ctx
	}
	return context.WithValue(ctx, directPurchaseEventHookKey{}, hook)
}

// InvokeDirectPurchaseEventHook 触发上下文中注册的直付终态同事务事件钩子；未注册时安全空操作。
func InvokeDirectPurchaseEventHook(ctx context.Context, tx *Session, ev events.PaymentUpdatedEvent) {
	if ctx == nil || tx == nil {
		return
	}
	hook, _ := ctx.Value(directPurchaseEventHookKey{}).(DirectPurchaseEventHook)
	if hook != nil {
		hook(ctx, tx, ev)
	}
}
