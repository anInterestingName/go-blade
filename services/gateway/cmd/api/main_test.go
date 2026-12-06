package main

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type orderedBroker struct {
	mu      sync.Mutex
	events  []string
	publish chan struct{}
}

func (b *orderedBroker) record(ev string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.events = append(b.events, ev)
}

func (b *orderedBroker) Publish(_ context.Context, topic string, _ any, _ ...mq.PublishOption) error {
	if b.publish != nil {
		<-b.publish
	}
	b.record("publish:" + topic)
	return nil
}

func (b *orderedBroker) Subscribe(string, mq.HandlerFunc, ...mq.SubscribeOption) error {
	return nil
}

func (b *orderedBroker) Close(context.Context) error {
	b.record("broker-close")
	return nil
}

func TestRegisterLifecycleHooks_ShutdownPhaseOrder(t *testing.T) {
	releasePublish := make(chan struct{})
	broker := &orderedBroker{publish: releasePublish}

	svcCtx := svc.NewServiceContext(config.Config{
		Auth: config.AuthConfig{AccessSecret: "gateway-lifecycle-test-secret-32b"},
	}, broker)
	defer svcCtx.Close()

	require.NoError(t, svcCtx.AuditPipeline.Record(context.Background(), auditlog.Entry{
		TenantID: "000000",
		Method:   "POST",
		Path:     "/blade-system/post/submit",
	}))

	lc := lifecycle.NewManager(5 * time.Second)
	lc.Register("servers-stop", lifecycle.PhaseServerStop, func(context.Context) error {
		broker.record("server-stop")
		close(releasePublish)
		return nil
	})
	registerLifecycleHooks(lc, svcCtx, nil)

	require.NoError(t, lc.Shutdown(context.Background()))

	broker.mu.Lock()
	defer broker.mu.Unlock()
	assert.Equal(t, []string{
		"server-stop",
		"publish:" + auditlog.AuditEventTopic,
		"broker-close",
	}, broker.events)
}
