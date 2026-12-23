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

	"github.com/go-blade/pkg/jwt"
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

	// 注销清理二级与三级索引不留空洞
	unreg1()
	unreg2()
	unreg3()
	unregOther()

	hub.mu.RLock()
	require.Empty(t, hub.byTenant)
	require.Empty(t, hub.byUser)
	require.Empty(t, hub.bySession)
	hub.mu.RUnlock()
}

func TestHub_DefaultsAndHeartbeatInterval(t *testing.T) {
	hub := NewHub()
	require.Equal(t, 25*time.Second, DefaultHeartbeatInterval)
	require.Equal(t, 8, DefaultMaxConnsPerUser)
	require.Equal(t, 25*time.Second, hub.getHeartbeatInterval())
	require.Equal(t, 8, hub.maxConnsPerUser)

	fastHub := NewHub(WithHeartbeatInterval(20 * time.Millisecond))
	require.Equal(t, 20*time.Millisecond, fastHub.getHeartbeatInterval())

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := tenant.WithTenant(r.Context(), "100001")
		fastHub.StreamHandler()(w, r.WithContext(ctx))
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/stream", nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	var collected strings.Builder
	for i := 0; i < 10; i++ {
		line, rErr := reader.ReadString('\n')
		if rErr != nil {
			break
		}
		collected.WriteString(line)
		if strings.Contains(collected.String(), ": heartbeat") {
			break
		}
	}
	assert.Contains(t, collected.String(), ": heartbeat")
}

func TestHub_MaxConnsPerUserEvictsOldestWithResync(t *testing.T) {
	hub := NewHub(WithMaxConnsPerUser(3), WithResyncPayload("too many connections"))

	var clients []*Client
	for i := 0; i < 4; i++ {
		c, unreg := hub.RegisterWithSession("t1", 42, "sess-"+string(rune('a'+i)))
		defer unreg()
		clients = append(clients, c)
	}
	// 同租户其他用户与跨租户同用户 ID 不受影响
	otherUser, unregOtherUser := hub.RegisterWithSession("t1", 43, "sess-other")
	defer unregOtherUser()
	otherTenant, unregOtherTenant := hub.RegisterWithSession("t2", 42, "sess-t2")
	defer unregOtherTenant()

	require.Equal(t, 5, hub.ClientCount())

	// 第 1 条（最老）应被淘汰并收到 resync 事件帧且 Done 关闭
	select {
	case <-clients[0].Done:
	default:
		t.Fatal("oldest connection must be closed on maxConnsPerUser eviction")
	}
	ev, ok := <-clients[0].Events
	require.True(t, ok)
	assert.Equal(t, "resync", ev.Event)
	assert.Equal(t, "too many connections", ev.Data)

	// 其余 3 条连接与无关用户/租户保持在线
	for _, c := range []*Client{clients[1], clients[2], clients[3], otherUser, otherTenant} {
		select {
		case <-c.Done:
			t.Fatalf("client %s should remain connected", c.ID)
		default:
		}
	}

	// 验证默认上限 8
	defaultHub := NewHub()
	var defClients []*Client
	for i := 0; i < 9; i++ {
		c, unreg := defaultHub.Register("t1", 7)
		defer unreg()
		defClients = append(defClients, c)
	}
	require.Equal(t, 8, defaultHub.ClientCount())
	select {
	case <-defClients[0].Done:
	default:
		t.Fatal("9th connection must evict the 1st connection under default maxConnsPerUser=8")
	}
}

func TestHub_DisconnectSessionAndUser_HTTPStreamOnce(t *testing.T) {
	hub := NewHub()

	c1, unreg1 := hub.RegisterWithSession("t1", 10, "sess-A")
	defer unreg1()
	c2, unreg2 := hub.RegisterWithSession("t1", 10, "sess-B")
	defer unreg2()
	cOtherTenant, unregOtherTenant := hub.RegisterWithSession("t2", 10, "sess-A")
	defer unregOtherTenant()

	// 1. 仅踢断 sess-A
	n := hub.DisconnectSession("t1", 10, "sess-A", "logout")
	assert.Equal(t, 1, n)

	select {
	case <-c1.Done:
	default:
		t.Fatal("sess-A must be disconnected")
	}
	ev := <-c1.Events
	assert.Equal(t, "session.revoked", ev.Event)
	assert.Contains(t, string(ev.Format()), `"reason":"logout"`)

	select {
	case <-c2.Done:
		t.Fatal("sess-B must remain connected")
	default:
	}
	select {
	case <-cOtherTenant.Done:
		t.Fatal("other tenant sess-A must remain connected")
	default:
	}

	// 2. 整用户踢断（sess-A 已在步骤 1 被立即摘除索引，因此仅剩 sess-B 共 1 条活跃连接）
	n = hub.DisconnectUser("t1", 10, "user_disabled")
	assert.Equal(t, 1, n)
	select {
	case <-c2.Done:
	default:
		t.Fatal("sess-B must be disconnected on DisconnectUser")
	}
	ev2 := <-c2.Events
	assert.Equal(t, "session.revoked", ev2.Event)
	assert.Contains(t, string(ev2.Format()), `"reason":"user_disabled"`)

	// 跨租户不受影响
	select {
	case <-cOtherTenant.Done:
		t.Fatal("other tenant must remain connected")
	default:
	}
}

func TestHub_StreamHandler_SessionRevokedFrameDeliveredOnce(t *testing.T) {
	hub := NewHub(WithHeartbeatInterval(50 * time.Millisecond))

	// 直接验证带 claims 与 SessionKey 的 StreamHandler
	claimsCtx := WithSessionKey(tenant.WithTenant(context.Background(), "t9"), "tok-digest-99")
	claimsCtx = jwt.WithClaims(claimsCtx, &jwt.BladeClaims{TenantID: "t9", UserID: 99})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hub.StreamHandler()(w, r.WithContext(claimsCtx))
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/stream", nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Eventually(t, func() bool {
		return hub.ClientCount() == 1
	}, time.Second, 5*time.Millisecond)

	assert.Equal(t, 1, hub.DisconnectSession("t9", 99, "tok-digest-99", "logout"))

	var body strings.Builder
	buf := make([]byte, 1024)
	for {
		n, rErr := resp.Body.Read(buf)
		if n > 0 {
			body.Write(buf[:n])
		}
		if rErr != nil {
			break
		}
	}
	content := body.String()
	assert.Equal(t, 1, strings.Count(content, "event: session.revoked"), "session.revoked must be delivered exactly once: %s", content)
	assert.Contains(t, content, `"reason":"logout"`)
}

func TestHub_ConcurrentRaceStress(t *testing.T) {
	hub := NewHub(WithMaxConnsPerUser(4))
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				sess := "s-" + string(rune('a'+(i%5)))
				_, unreg := hub.RegisterWithSession("t-race", int64(id%3+1), sess)
				hub.BroadcastToTenant("t-race", Event{Event: "notice.published", Data: i})
				hub.SendToUser("t-race", int64(id%3+1), Event{Event: "payment.updated", Data: i})
				if i%7 == 0 {
					hub.DisconnectSession("t-race", int64(id%3+1), sess, "logout")
				}
				if i%11 == 0 {
					hub.DisconnectUser("t-race", int64(id%3+1), "user_disabled")
				}
				unreg()
			}
		}(g)
	}
	wg.Wait()
	require.Equal(t, 0, hub.ClientCount())
	hub.mu.RLock()
	require.Empty(t, hub.byTenant)
	require.Empty(t, hub.byUser)
	require.Empty(t, hub.bySession)
	hub.mu.RUnlock()
}

func TestHub_DisconnectOverridesSlowConsumerAndRemovesImmediately(t *testing.T) {
	hub := NewHub()
	client, unregister := hub.RegisterWithSession("t1", 99, "sess-slow")
	defer unregister()

	// 先模拟慢消费者触发 Done（closeEvent 仍为 nil）。
	hub.mu.RLock()
	client.triggerClose(nil)
	hub.mu.RUnlock()

	select {
	case <-client.Done:
	default:
		t.Fatal("expected Done to be closed after slow-consumer triggerClose(nil)")
	}

	// 在 StreamHandler 调用 unregister 前立即下发 DisconnectSession：
	// 1) session.revoked 仍须覆盖 closeEvent（不被 resync 静默覆盖）；
	// 2) 索引与活跃计数必须立即归零，不等 unregister()。
	n := hub.DisconnectSession("t1", 99, "sess-slow", "logout")
	require.Equal(t, 1, n)
	require.Equal(t, 0, hub.ClientCount())
	hub.mu.RLock()
	require.Empty(t, hub.byTenant)
	require.Empty(t, hub.byUser)
	require.Empty(t, hub.bySession)
	hub.mu.RUnlock()

	ev := client.closeEvent.Load()
	require.NotNil(t, ev)
	assert.Equal(t, "session.revoked", ev.Event)
	assert.Contains(t, string(ev.Format()), `"reason":"logout"`)

	// 若 StreamHandler 已完成 closeWriteDone，DisconnectUser 不应重复计数 delivered，但仍应立即摘除索引。
	client2, unreg2 := hub.RegisterWithSession("t1", 100, "sess-done")
	defer unreg2()
	client2.closeWriteDone.Store(true)
	n2 := hub.DisconnectUser("t1", 100, "user_disabled")
	require.Equal(t, 0, n2)
	require.Equal(t, 0, hub.ClientCount())
}
