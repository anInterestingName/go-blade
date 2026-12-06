// Package mail 验证后台投递的有界受理和优雅排空。
package mail

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	pkgtrace "github.com/go-blade/pkg/trace"
)

type failedSender struct{}

func (failedSender) Send(context.Context, string, string) error { return errors.New("offline") }

type budgetSender struct{ budget chan time.Duration }

type purposeSink struct {
	budgetSender
	received chan deliveryOptions
}

type deliveryOptions struct {
	purpose   string
	locale    string
	tenantID  string
	requestID string
	traceID   string
	hasClaims bool
}

// SendWithPurpose 记录队列交给发送器的用途、租户、语言、追踪标识与用户态隔离状态。
func (s purposeSink) SendWithPurpose(ctx context.Context, _, _, purpose string) error {
	reqID, _ := ctx.Value(pkgrpc.MetadataRequestID).(string)
	s.received <- deliveryOptions{
		purpose:   purpose,
		locale:    i18n.FromLocale(ctx),
		tenantID:  tenant.FromTenant(ctx),
		requestID: reqID,
		traceID:   pkgtrace.TraceIDFromContext(ctx),
		hasClaims: jwt.FromClaims(ctx) != nil,
	}
	return nil
}

// TestDispatcherPreservesPurposeAndLocale 验证异步邮件保留请求用途、租户、语言与追踪标识，同时剥离用户身份。
func TestDispatcherPreservesPurposeAndLocale(t *testing.T) {
	sink := purposeSink{budgetSender{make(chan time.Duration, 1)}, make(chan deliveryOptions, 1)}
	d := NewDispatcher(sink)
	reqCtx := tenant.WithTenant(i18n.WithLocale(t.Context(), i18n.LocaleEN), "100001")
	reqCtx = pkgtrace.WithTraceID(reqCtx, "trace-dispatch-1")
	reqCtx = context.WithValue(reqCtx, pkgrpc.MetadataRequestID, "req-dispatch-1")
	reqCtx = jwt.WithClaims(reqCtx, &jwt.BladeClaims{TenantID: "100001", UserID: 9})
	request, finishRequest := context.WithCancel(reqCtx)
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
		want := deliveryOptions{
			purpose:   PurposePasswordReset,
			locale:    i18n.LocaleEN,
			tenantID:  "100001",
			requestID: "req-dispatch-1",
			traceID:   "trace-dispatch-1",
			hasClaims: false,
		}
		if got != want {
			t.Fatalf("unexpected delivery options: got=%+v want=%+v", got, want)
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

// TestDispatcherDrainsAndRevokes 验证投递失败会透传租户并撤销凭证，关闭后不再受理。
func TestDispatcherDrainsAndRevokes(t *testing.T) {
	d := NewDispatcher(failedSender{})
	revokedTenant := make(chan string, 1)
	submitCtx := tenant.WithTenant(t.Context(), "200002")
	if err := d.Submit(submitCtx, Delivery{To: "inbox@example.test", Code: "123456", Purpose: PurposeRegister, Failed: func(cleanup context.Context) {
		revokedTenant <- tenant.FromTenant(cleanup)
	}}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := d.Close(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case tid := <-revokedTenant:
		if tid != "200002" {
			t.Fatalf("unexpected failure callback tenant: %q", tid)
		}
	default:
		t.Fatal("failed delivery retained code")
	}
	if d.Submit(t.Context(), Delivery{}) == nil {
		t.Fatal("accepted after close")
	}
}
