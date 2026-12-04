// Package mail 验证后台投递的有界受理和优雅排空。
package mail

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/go-blade/pkg/i18n"
)

type failedSender struct{}

func (failedSender) Send(context.Context, string, string) error { return errors.New("offline") }

type budgetSender struct{ budget chan time.Duration }

type purposeSink struct {
	budgetSender
	received chan deliveryOptions
}

type deliveryOptions struct {
	purpose string
	locale  string
}

// SendWithPurpose 记录队列交给发送器的用途与语言。
func (s purposeSink) SendWithPurpose(ctx context.Context, _, _, purpose string) error {
	s.received <- deliveryOptions{purpose: purpose, locale: i18n.FromLocale(ctx)}
	return nil
}

// TestDispatcherPreservesPurposeAndLocale 验证异步邮件保留请求用途与语言。
func TestDispatcherPreservesPurposeAndLocale(t *testing.T) {
	sink := purposeSink{budgetSender{make(chan time.Duration, 1)}, make(chan deliveryOptions, 1)}
	d := NewDispatcher(sink)
	request, finishRequest := context.WithCancel(i18n.WithLocale(t.Context(), i18n.LocaleEN))
	defer finishRequest()
	if err := d.Submit(request, Delivery{To: "inbox@example.test", Code: "123456", Purpose: PurposePasswordReset}); err != nil {
		t.Fatal(err)
	}
	finishRequest()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := d.Close(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-sink.received:
		if got != (deliveryOptions{purpose: PurposePasswordReset, locale: i18n.LocaleEN}) {
			t.Fatalf("unexpected delivery options: %+v", got)
		}
	default:
		t.Fatal("purpose-aware sender was not used")
	}
}

// Send 回传队列实际提供的投递预算，不执行外部发送。
func (s budgetSender) Send(ctx context.Context, _, _ string) error {
	deadline, _ := ctx.Deadline()
	s.budget <- time.Until(deadline)
	return nil
}

// TestDispatcherDeliveryBudget 验证后台任务不会以旧的短期限提前中断慢速 SMTP。
func TestDispatcherDeliveryBudget(t *testing.T) {
	budget := make(chan time.Duration, 1)
	d := NewDispatcher(budgetSender{budget: budget})
	if err := d.Submit(t.Context(), Delivery{To: "inbox@example.test", Code: "123456"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := d.Close(ctx); err != nil {
		t.Fatal(err)
	}
	remaining := <-budget
	if remaining < 55*time.Second || remaining > DeliveryTimeout {
		t.Fatalf("unexpected delivery budget: %s", remaining)
	}
}

// TestDispatcherDrainsAndRevokes 验证投递失败会撤销凭证，关闭后不再受理。
func TestDispatcherDrainsAndRevokes(t *testing.T) {
	d := NewDispatcher(failedSender{})
	revoked := make(chan struct{}, 1)
	if err := d.Submit(t.Context(), Delivery{To: "inbox@example.test", Code: "123456", Failed: func(context.Context) { revoked <- struct{}{} }}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := d.Close(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-revoked:
	default:
		t.Fatal("failed delivery retained code")
	}
	if d.Submit(t.Context(), Delivery{}) == nil {
		t.Fatal("accepted after close")
	}
}
