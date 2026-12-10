package sse

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHub_TenantIsolationAndUserTargeting(t *testing.T) {
	hub := NewHub()

	c1, unreg1 := hub.Register("000000", 1001)
	defer unreg1()
	c2, unreg2 := hub.Register("000000", 1002)
	defer unreg2()
	cOther, unregOther := hub.Register("100001", 2001)
	defer unregOther()

	assert.Equal(t, 3, hub.ClientCount())

	// 1. 按租户 "000000" 广播：c1 和 c2 收到，cOther (租户 100001) 不会收到
	count := hub.BroadcastToTenant("000000", Event{
		Event: "notice.published",
		Data:  map[string]string{"title": "系统维护"},
	})
	assert.Equal(t, 2, count)

	ev1 := <-c1.Events
	ev2 := <-c2.Events
	assert.Equal(t, "notice.published", ev1.Event)
	assert.Equal(t, "notice.published", ev2.Event)
	assert.Len(t, cOther.Events, 0)

	// 2. 按用户 1002 定向单播
	uCount := hub.SendToUser("000000", 1002, Event{
		Event: "private.msg",
		Data:  "hello 1002",
	})
	assert.Equal(t, 1, uCount)
	assert.Len(t, c1.Events, 0)
	evPrivate := <-c2.Events
	assert.Equal(t, "private.msg", evPrivate.Event)
}

func TestStreamHandler_HTTPStreaming(t *testing.T) {
	hub := NewHub()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := tenant.WithTenant(r.Context(), "888000")
		hub.StreamHandler()(w, r.WithContext(ctx))
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/stream", nil)
	require.NoError(t, err)

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	assert.Contains(t, resp.Header.Get("Content-Type"), "text/event-stream")

	reader := bufio.NewReader(resp.Body)
	// 读取首个 connected 事件
	line1, err := reader.ReadString('\n')
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(line1, "id: "))

	// 异步向租户 888000 广播一条公告事件
	go func() {
		time.Sleep(25 * time.Millisecond)
		hub.BroadcastToTenant("888000", Event{
			ID:    "evt-99",
			Event: "notice.published",
			Data:  map[string]string{"title": "实时公告推送"},
		})
	}()

	var collected strings.Builder
	for i := 0; i < 6; i++ {
		line, rErr := reader.ReadString('\n')
		if rErr != nil {
			break
		}
		collected.WriteString(line)
		if strings.Contains(collected.String(), "实时公告推送") {
			break
		}
	}
	assert.Contains(t, collected.String(), "event: notice.published")
	assert.Contains(t, collected.String(), "实时公告推送")
}

// TestSlowConsumerDisconnect 验证积压满后显式断开慢消费者，禁止静默丢失后仍声称在线。
func TestSlowConsumerDisconnect(t *testing.T) {
	hub := NewHub()
	client, unregister := hub.Register("100001", 1)
	defer unregister()
	other, cleanup := hub.Register("100002", 2)
	defer cleanup()
	for i := 0; i < 33; i++ {
		hub.BroadcastToTenant("100001", Event{Event: "notice.published", Data: "fixture"})
	}
	select {
	case <-client.Done:
	default:
		t.Fatal("慢消费者必须收到断开信号")
	}
	require.Empty(t, other.Events)
	select {
	case <-other.Done:
		t.Fatal("其他租户不能被断开")
	default:
	}
}

type blockingResponseWriter struct {
	*httptest.ResponseRecorder
	connected chan struct{}
	blocked   chan struct{}
	release   chan struct{}
	writes    int
}

func (w *blockingResponseWriter) Write(p []byte) (int, error) {
	w.writes++
	switch w.writes {
	case 1:
		n, err := w.ResponseRecorder.Write(p)
		close(w.connected)
		return n, err
	case 2:
		close(w.blocked)
		<-w.release
		return w.ResponseRecorder.Write(p)
	default:
		return w.ResponseRecorder.Write(p)
	}
}

// TestHub_ResyncPayloadConfigurable 验证默认及自定义 resync 事件载荷均能按配置下发。
func TestHub_ResyncPayloadConfigurable(t *testing.T) {
	defaultHub := NewHub()
	require.Equal(t, DefaultResyncPayload, defaultHub.getResyncPayload())

	customHub := NewHub(WithResyncPayload("消费过慢，请刷新列表"))
	require.Equal(t, "消费过慢，请刷新列表", customHub.getResyncPayload())

	req := httptest.NewRequest(http.MethodGet, "/stream", nil)
	ctx, cancel := context.WithCancel(req.Context())
	defer cancel()
	req = req.WithContext(ctx)

	rec := httptest.NewRecorder()
	w := &blockingResponseWriter{
		ResponseRecorder: rec,
		connected:        make(chan struct{}),
		blocked:          make(chan struct{}),
		release:          make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(w.release) })
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		customHub.StreamHandler()(w, req)
	}()
	defer func() {
		cancel()
		release()
		<-done
	}()

	select {
	case <-w.connected:
	case <-time.After(time.Second):
		t.Fatal("stream handler did not send connected event")
	}

	customHub.BroadcastToTenant("000000", Event{Event: "ping", Data: "first"})
	select {
	case <-w.blocked:
	case <-time.After(time.Second):
		t.Fatal("stream handler did not block on slow write")
	}

	// 缓冲区容量为 32，写入第 33 条必定溢出并关闭 client.Done
	for i := 0; i < 33; i++ {
		delivered := customHub.BroadcastToTenant("000000", Event{Event: "ping", Data: i})
		if i == 32 {
			assert.Equal(t, 0, delivered)
		}
	}

	release()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("slow consumer handler did not exit")
	}

	body := rec.Body.String()
	assert.Contains(t, body, "event: resync")
	assert.Contains(t, body, "data: 消费过慢，请刷新列表")
}

func TestEvent_Format_SanitizesControlCharsAndNormalizesCR(t *testing.T) {
	ev := Event{
		ID:    "evt-1\r\nevent: injected\x00",
		Event: "notice\r\ndata: fake\n\x00",
		Data:  "line1\r\nline2\rline3\nline4\r\r\nline5",
	}
	formatted := string(ev.Format())

	assert.NotContains(t, formatted, "\r")
	assert.NotContains(t, formatted, "\x00")
	assert.Equal(t,
		"id: evt-1event: injected\n"+
			"event: noticedata: fake\n"+
			"data: line1\n"+
			"data: line2\n"+
			"data: line3\n"+
			"data: line4\n"+
			"data: \n"+
			"data: line5\n\n",
		formatted,
	)

	byteEv := Event{
		ID:    "b1\r",
		Event: "bytes\x00",
		Data:  []byte("a\rb\r\nc"),
	}
	assert.Equal(t,
		"id: b1\n"+
			"event: bytes\n"+
			"data: a\n"+
			"data: b\n"+
			"data: c\n\n",
		string(byteEv.Format()),
	)
}

type countingMarshalPayload struct {
	calls *atomic.Int32
	Msg   string `json:"msg"`
}

func (p countingMarshalPayload) MarshalJSON() ([]byte, error) {
	p.calls.Add(1)
	return json.Marshal(struct {
		Msg string `json:"msg"`
	}{Msg: p.Msg})
}

func TestHub_SecondaryIndexesAndPreEncodedFrame(t *testing.T) {
	hub := NewHub()
	c1, unreg1 := hub.Register("t1", 101)
	c2, unreg2 := hub.Register("t1", 102)
	c3, unreg3 := hub.Register("t1", 101)
	_, unregOther := hub.Register("t2", 101)

	var marshalCalls atomic.Int32
	n := hub.BroadcastToTenant("t1", Event{
		ID:    "evt-pre",
		Event: "notice.published",
		Data:  countingMarshalPayload{calls: &marshalCalls, Msg: "once"},
	})
	require.Equal(t, 3, n)
	require.Equal(t, int32(1), marshalCalls.Load(), "广播给 3 个同租户客户端时载荷仅应编码 1 次")

	ev1 := <-c1.Events
	ev2 := <-c2.Events
	ev3 := <-c3.Events
	// 再次调用 Format() 应直接复用预编码字节，不重复 MarshalJSON
	require.Equal(t, "id: evt-pre\nevent: notice.published\ndata: {\"msg\":\"once\"}\n\n", string(ev1.Format()))
	require.Equal(t, ev1.Format(), ev2.Format())
	require.Equal(t, ev1.Format(), ev3.Format())
	require.Equal(t, int32(1), marshalCalls.Load())

	// 无在线客户端时跳过编码
	nZero := hub.BroadcastToTenant("empty-tenant", Event{
		Event: "notice.published",
		Data:  countingMarshalPayload{calls: &marshalCalls, Msg: "skip"},
	})
	require.Equal(t, 0, nZero)
	require.Equal(t, int32(1), marshalCalls.Load())

	// 注销清理二级索引不留空洞
	unreg1()
	unreg2()
	unreg3()
	unregOther()

	hub.mu.RLock()
	require.Empty(t, hub.byTenant)
	require.Empty(t, hub.byUser)
	hub.mu.RUnlock()
}
