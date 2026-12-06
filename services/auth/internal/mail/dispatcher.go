// Package mail 提供有界邮件投递队列，使公开发送接口不暴露SMTP耗时。
package mail

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/go-blade/pkg/i18n"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	pkgtrace "github.com/go-blade/pkg/trace"
	"google.golang.org/grpc/metadata"
)

// Delivery 表示只驻留内存的待投递邮件，失败回调负责撤销对应验证码。
type Delivery struct {
	// To 目标收件地址，仅驻留投递任务内存。
	To string
	// Code 验证码明文，仅用于内存投递，不持久化或记录日志。
	Code string
	// Purpose 指定验证码邮件文案的用途。
	Purpose string
	// Failed 投递失败时撤销对应nonce的回调。
	Failed func(context.Context)
}

type queuedDelivery struct {
	Delivery
	tenantID  string
	locale    string
	requestID string
	traceID   string
	traceMD   metadata.MD
}

// Dispatcher 使用固定容量与两个worker投递邮件，关闭时排空，超时取消在途投递。
type Dispatcher struct {
	mu     sync.RWMutex
	closed bool
	jobs   chan queuedDelivery
	done   chan struct{}
	cancel context.CancelFunc
}

// NewDispatcher 创建有界邮件投递器，不持久化验证码明文。
func NewDispatcher(sender Sender) *Dispatcher {
	ctx, cancel := context.WithCancel(context.Background())
	d := &Dispatcher{jobs: make(chan queuedDelivery, 64), done: make(chan struct{}), cancel: cancel}
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range d.jobs {
				workerCtx := tenant.WithTenant(i18n.WithLocale(ctx, job.locale), job.tenantID)
				if len(job.traceMD) > 0 {
					workerCtx = pkgtrace.ExtractGRPCMetadata(workerCtx, job.traceMD)
				}
				if job.traceID != "" && pkgtrace.TraceIDFromContext(workerCtx) == "" {
					workerCtx = pkgtrace.WithTraceID(workerCtx, job.traceID)
				}
				if job.requestID != "" {
					workerCtx = context.WithValue(workerCtx, pkgrpc.MetadataRequestID, job.requestID)
				}
				sendCtx, stop := context.WithTimeout(workerCtx, DeliveryTimeout)
				err := SendWithPurpose(sendCtx, sender, job.To, job.Code, job.Purpose)
				stop()
				if err != nil && job.Failed != nil {
					cleanupBase := tenant.WithTenant(context.Background(), job.tenantID)
					if job.traceID != "" {
						cleanupBase = pkgtrace.WithTraceID(cleanupBase, job.traceID)
					}
					cleanup, done := context.WithTimeout(cleanupBase, 2*time.Second)
					job.Failed(cleanup)
					done()
				}
			}
		}()
	}
	go func() { wg.Wait(); close(d.done) }()
	return d
}

// Submit 非阻塞受理邮件，满队列或已关闭时拒绝，不宣称已完成发送。
func (d *Dispatcher) Submit(ctx context.Context, delivery Delivery) error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return errors.New("mail dispatcher closed")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	traceMD := metadata.New(nil)
	pkgtrace.InjectGRPCMetadata(ctx, traceMD)
	reqID, _ := ctx.Value(pkgrpc.MetadataRequestID).(string)
	queued := queuedDelivery{
		Delivery:  delivery,
		tenantID:  tenant.FromTenant(ctx),
		locale:    i18n.FromLocale(ctx),
		requestID: reqID,
		traceID:   pkgtrace.TraceIDFromContext(ctx),
		traceMD:   traceMD,
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case d.jobs <- queued:
		return nil
	default:
		return errors.New("mail dispatcher full")
	}
}

// Close 停止接收并排空队列；超时取消在途SMTP，不阻塞服务停机。
func (d *Dispatcher) Close(ctx context.Context) error {
	d.mu.Lock()
	if !d.closed {
		d.closed = true
		close(d.jobs)
	}
	d.mu.Unlock()
	select {
	case <-d.done:
		d.cancel()
		return nil
	case <-ctx.Done():
		d.cancel()
		return ctx.Err()
	}
}
