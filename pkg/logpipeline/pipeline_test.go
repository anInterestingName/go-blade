package logpipeline

import (
	"context"
	"errors"
	"testing"

	"github.com/go-blade/pkg/mq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type sampleEntry struct {
	TenantID string `json:"tenant_id"`
	Value    string `json:"value"`
}

type failRecorder struct{}

func (failRecorder) Record(context.Context, sampleEntry) error {
	return errors.New("sink unavailable")
}

func TestPipelineRecorders_MemoryMQLogAndMulti(t *testing.T) {
	mem := NewMemoryRecorder(2, func(e *sampleEntry) {
		if e.TenantID == "" {
			e.TenantID = "000000"
		}
	})
	broker := mq.NewMemoryBroker(mq.Config{Driver: mq.DriverMemory, ServiceName: "pipeline-test"})
	defer func() { _ = broker.Close(context.Background()) }()

	received := make(chan sampleEntry, 4)
	require.NoError(t, broker.Subscribe("blade.test.pipeline", func(_ context.Context, msg mq.Message) error {
		var e sampleEntry
		if err := msg.DecodeJSON(&e); err == nil {
			received <- e
		}
		return nil
	}))

	mqRec := NewMQRecorder(broker, "blade.test.pipeline", func(e *sampleEntry) string {
		return e.TenantID
	})
	logRec := NewLogRecorder("test log", "payload", func(e *sampleEntry) {
		if e.Value == "raw" {
			e.Value = "masked"
		}
	})

	multi := NewMultiRecorder[sampleEntry](nil, mem, mqRec, logRec, failRecorder{})
	err := multi.Record(context.Background(), sampleEntry{Value: "raw"})
	require.EqualError(t, err, "sink unavailable")

	// 写入超过容量 2 的条目，验证环形淘汰。
	require.NoError(t, mem.Record(context.Background(), sampleEntry{TenantID: "1", Value: "v2"}))
	require.NoError(t, mem.Record(context.Background(), sampleEntry{TenantID: "2", Value: "v3"}))
	entries := mem.Entries()
	require.Len(t, entries, 2)
	assert.Equal(t, "v2", entries[0].Value)
	assert.Equal(t, "v3", entries[1].Value)

	msg := <-received
	assert.Equal(t, "raw", msg.Value)
}
