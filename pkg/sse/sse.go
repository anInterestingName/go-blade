// Package sse 提供支持多租户隔离与用户定向推送的 Server-Sent Events (SSE) 实时消息流底座。
package sse

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
)

const (
	// DefaultResyncPayload 慢消费者或连接上限淘汰时下发的默认 resync 事件载荷。
	DefaultResyncPayload = "stream consumer lag detected, please resync"
	// DefaultHeartbeatInterval 默认 SSE 心跳间隔（适配主流 60s 反代超时并降低空闲写包）。
	DefaultHeartbeatInterval = 25 * time.Second
	// DefaultMaxConnsPerUser 单个租户+用户默认最大并发 SSE 连接数。
	DefaultMaxConnsPerUser = 8
	// DefaultWriteTimeout 单次 SSE 帧写入超时。
	DefaultWriteTimeout = 10 * time.Second
)

type sessionKeyCtxKey struct{}

// WithSessionKey 将用于精准踢线的会话标识（如 SessionID 或令牌 SHA-256 摘要，严禁 Token 明文）写入上下文。
func WithSessionKey(ctx context.Context, sessionKey string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, sessionKeyCtxKey{}, strings.TrimSpace(sessionKey))
}

// SessionKeyFromContext 从上下文读取会话标识。
func SessionKeyFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(sessionKeyCtxKey{}).(string)
	return strings.TrimSpace(v)
}

// Event 定义通过 SSE 推送给客户端的标准事件帧。
type Event struct {
	// ID 事件唯一标识
	ID string `json:"id,omitempty"`
	// Event 事件类型名称（如 "notice.published"）
	Event string `json:"event,omitempty"`
	// Data 事件业务数据载荷
	Data any `json:"data"`

	formatted   []byte
	closeSignal bool
}

var (
	sseHeaderReplacer  = strings.NewReplacer("\r", "", "\n", "", "\x00", "")
	ssePayloadReplacer = strings.NewReplacer("\r\n", "\n", "\r", "\n")
)

// Format 将 Event 编码为符合 W3C Server-Sent Events 协议规范的文本字节流。
func (e Event) Format() []byte {
	if len(e.formatted) > 0 {
		return e.formatted
	}
	var b strings.Builder
	if e.ID != "" {
		b.WriteString("id: ")
		b.WriteString(sseHeaderReplacer.Replace(e.ID))
		b.WriteString("\n")
	}
	if e.Event != "" {
		b.WriteString("event: ")
		b.WriteString(sseHeaderReplacer.Replace(e.Event))
		b.WriteString("\n")
	}

	var payloadStr string
	switch v := e.Data.(type) {
	case string:
		payloadStr = v
	case []byte:
		payloadStr = string(v)
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			payloadStr = fmt.Sprintf("%v", v)
		} else {
			payloadStr = string(raw)
		}
	}

	payloadStr = ssePayloadReplacer.Replace(payloadStr)
	for _, line := range strings.Split(payloadStr, "\n") {
		b.WriteString("data: ")
		b.WriteString(line)
		b.WriteString("\n")
	}
	b.WriteString("\n")
	return []byte(b.String())
}

// Client 表示一个活跃的 SSE 客户端订阅连接。
type Client struct {
	// ID 客户端连接唯一标识
	ID string
	// TenantID 客户端所属租户编号
	TenantID string
	// UserID 客户端所属用户主键 ID
	UserID int64
	// SessionKey 客户端会话标识（SessionID 或令牌 SHA-256 截断摘要，不含 Token 明文）
	SessionKey string
	// ConnectedAt 连接建立时间
	ConnectedAt time.Time
	// Events 接收服务端推送事件的缓冲通道
	Events chan Event
	// Done 通知消费者断开连接并重新同步状态或退出登录。
	Done chan struct{}

	connectSeq         uint64
	disconnect         sync.Once
	disconnectRecorded atomic.Bool
	closeEvent         atomic.Pointer[Event]
	closeWriteDone     atomic.Bool
}

// triggerClose 在调用方已持有 Hub 锁（确保 c.Events 未被关闭）的前提下投递关闭事件帧并关闭 Done。
// 若慢消费者此前已触发 Done（closeEvent 为空），后到的 session.revoked 仍会写入 closeEvent，
// 确保 StreamHandler 的 writeCloseEvent 优先下发 session.revoked 而非被 resync 静默覆盖。
func (c *Client) triggerClose(ev *Event) {
	if ev != nil {
		frame := *ev
		if frame.ID == "" {
			frame.ID = snowflake.GenIDString()
		}
		frame.closeSignal = true
		frame.formatted = frame.Format()
		if existing := c.closeEvent.Load(); existing == nil || existing.Event != "session.revoked" || frame.Event == "session.revoked" {
			c.closeEvent.Store(&frame)
		}
	}
	c.disconnect.Do(func() {
		if frame := c.closeEvent.Load(); frame != nil {
			select {
			case c.Events <- *frame:
			default:
			}
		}
		close(c.Done)
	})
}

func (c *Client) recordDisconnectOnce(col *metrics.Collector, service, reason string) {
	if col == nil {
		return
	}
	if c.disconnectRecorded.CompareAndSwap(false, true) {
		col.RecordSSEDisconnect(service, reason)
	}
}

// HubOption 定义 SSE 推送中心的可选配置项。
type HubOption func(*Hub)

// WithResyncPayload 配置慢消费者或连接淘汰触发 resync 事件时下发的载荷（字符串或可 JSON 序列化对象）。
func WithResyncPayload(payload any) HubOption {
	return func(h *Hub) {
		if payload != nil {
			h.resyncPayload = payload
		}
	}
}

// WithMaxConnsPerUser 配置单个 (tenantID, userID) 最大并发 SSE 连接数（>0 时生效，超限淘汰最老连接并发送 resync 帧）。
func WithMaxConnsPerUser(max int) HubOption {
	return func(h *Hub) {
		if max > 0 {
			h.maxConnsPerUser = max
		}
	}
}

// WithHeartbeatInterval 配置 SSE 心跳帧发送间隔（>0 时生效）。
func WithHeartbeatInterval(interval time.Duration) HubOption {
	return func(h *Hub) {
		if interval > 0 {
			h.heartbeatInterval = interval
		}
	}
}

// WithServiceName 配置用于 Prometheus SSE 指标的低基数服务标签（默认 "gateway"）。
func WithServiceName(service string) HubOption {
	return func(h *Hub) {
		if clean := strings.TrimSpace(service); clean != "" {
			h.serviceName = clean
		}
	}
}

// WithMetricsCollector 注入自定义 Prometheus Collector（未设置时使用 metrics.DefaultCollector()）。
func WithMetricsCollector(col *metrics.Collector) HubOption {
	return func(h *Hub) {
		if col != nil {
			h.collector = col
		}
	}
}

type tenantUserKey struct {
	tenantID string
	userID   int64
}

type tenantUserSessionKey struct {
	tenantID   string
	userID     int64
	sessionKey string
}

// Hub 维护所有在线 SSE 客户端连接，支持按租户广播、按用户单播、按会话精准踢线与单用户连接上限淘汰。
type Hub struct {
	mu                sync.RWMutex
	clients           map[string]*Client
	byTenant          map[string]map[string]*Client
	byUser            map[tenantUserKey]map[string]*Client
	bySession         map[tenantUserSessionKey]map[string]*Client
	seq               uint64
	maxConnsPerUser   int
	heartbeatInterval time.Duration
	resyncPayload     any
	serviceName       string
	collector         *metrics.Collector
}

// NewHub 创建并初始化一个并发安全的 SSE 推送中心实例。
func NewHub(opts ...HubOption) *Hub {
	h := &Hub{
		clients:           make(map[string]*Client),
		byTenant:          make(map[string]map[string]*Client),
		byUser:            make(map[tenantUserKey]map[string]*Client),
		bySession:         make(map[tenantUserSessionKey]map[string]*Client),
		maxConnsPerUser:   DefaultMaxConnsPerUser,
		heartbeatInterval: DefaultHeartbeatInterval,
		resyncPayload:     DefaultResyncPayload,
		serviceName:       "gateway",
	}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	return h
}

func (h *Hub) metricsCollector() *metrics.Collector {
	if h != nil && h.collector != nil {
		return h.collector
	}
	return metrics.DefaultCollector()
}

func (h *Hub) serviceLabel() string {
	if h != nil && strings.TrimSpace(h.serviceName) != "" {
		return strings.TrimSpace(h.serviceName)
	}
	return "gateway"
}

// SetResyncPayload 设置慢消费者或连接淘汰断开时下发的 resync 事件载荷。
func (h *Hub) SetResyncPayload(payload any) {
	if h == nil || payload == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.resyncPayload = payload
}

func (h *Hub) getResyncPayload() any {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.resyncPayload != nil {
		return h.resyncPayload
	}
	return DefaultResyncPayload
}

func (h *Hub) getHeartbeatInterval() time.Duration {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.heartbeatInterval > 0 {
		return h.heartbeatInterval
	}
	return DefaultHeartbeatInterval
}

// removeClientLocked 在持有 h.mu 写锁时将客户端从全部索引移除并关闭 Events 通道。
func (h *Hub) removeClientLocked(c *Client) {
	if _, exists := h.clients[c.ID]; !exists {
		return
	}
	delete(h.clients, c.ID)
	if tMap := h.byTenant[c.TenantID]; tMap != nil {
		delete(tMap, c.ID)
		if len(tMap) == 0 {
			delete(h.byTenant, c.TenantID)
		}
	}
	if c.UserID > 0 {
		uk := tenantUserKey{tenantID: c.TenantID, userID: c.UserID}
		if uMap := h.byUser[uk]; uMap != nil {
			delete(uMap, c.ID)
			if len(uMap) == 0 {
				delete(h.byUser, uk)
			}
		}
		if c.SessionKey != "" {
			sk := tenantUserSessionKey{tenantID: c.TenantID, userID: c.UserID, sessionKey: c.SessionKey}
			if sMap := h.bySession[sk]; sMap != nil {
				delete(sMap, c.ID)
				if len(sMap) == 0 {
					delete(h.bySession, sk)
				}
			}
		}
	}
	close(c.Events)
	h.metricsCollector().SetSSEConnectionsActive(h.serviceLabel(), float64(len(h.clients)))
}

func (h *Hub) evictOldestLocked(uk tenantUserKey, resyncPayload any) {
	uMap := h.byUser[uk]
	if len(uMap) == 0 {
		return
	}
	var oldest *Client
	for _, c := range uMap {
		if oldest == nil || c.ConnectedAt.Before(oldest.ConnectedAt) ||
			(c.ConnectedAt.Equal(oldest.ConnectedAt) && c.connectSeq < oldest.connectSeq) {
			oldest = c
		}
	}
	if oldest == nil {
		return
	}
	ev := Event{
		ID:          snowflake.GenIDString(),
		Event:       "resync",
		Data:        resyncPayload,
		closeSignal: true,
	}
	col := h.metricsCollector()
	svc := h.serviceLabel()
	col.RecordSSEEvent(svc, "resync", metrics.SSEEventResultEvicted)
	oldest.recordDisconnectOnce(col, svc, metrics.SSEDisconnectConnLimit)
	oldest.triggerClose(&ev)
	h.removeClientLocked(oldest)
}

// Register 注册一个新的 SSE 客户端连接并返回 Client 实例与注销回调。
func (h *Hub) Register(tenantID string, userID int64) (*Client, func()) {
	return h.RegisterWithSession(tenantID, userID, "")
}

// RegisterWithSession 注册一个绑定会话标识的 SSE 客户端连接并返回 Client 实例与注销回调。
func (h *Hub) RegisterWithSession(tenantID string, userID int64, sessionKey string) (*Client, func()) {
	cleanTenant := strings.TrimSpace(tenantID)
	if cleanTenant == "" {
		cleanTenant = tenant.DefaultTenantID
	}
	cleanSession := strings.TrimSpace(sessionKey)
	now := time.Now()
	client := &Client{
		ID:          snowflake.GenIDString(),
		TenantID:    cleanTenant,
		UserID:      userID,
		SessionKey:  cleanSession,
		ConnectedAt: now,
		Events:      make(chan Event, 32),
		Done:        make(chan struct{}),
	}

	h.mu.Lock()
	h.seq++
	client.connectSeq = h.seq

	if userID > 0 && h.maxConnsPerUser > 0 {
		uk := tenantUserKey{tenantID: cleanTenant, userID: userID}
		for len(h.byUser[uk]) >= h.maxConnsPerUser {
			payload := h.resyncPayload
			if payload == nil {
				payload = DefaultResyncPayload
			}
			h.evictOldestLocked(uk, payload)
		}
	}

	h.clients[client.ID] = client
	tMap := h.byTenant[cleanTenant]
	if tMap == nil {
		tMap = make(map[string]*Client)
		h.byTenant[cleanTenant] = tMap
	}
	tMap[client.ID] = client
	if userID > 0 {
		uk := tenantUserKey{tenantID: cleanTenant, userID: userID}
		uMap := h.byUser[uk]
		if uMap == nil {
			uMap = make(map[string]*Client)
			h.byUser[uk] = uMap
		}
		uMap[client.ID] = client
		if cleanSession != "" {
			sk := tenantUserSessionKey{tenantID: cleanTenant, userID: userID, sessionKey: cleanSession}
			sMap := h.bySession[sk]
			if sMap == nil {
				sMap = make(map[string]*Client)
				h.bySession[sk] = sMap
			}
			sMap[client.ID] = client
		}
	}
	h.metricsCollector().SetSSEConnectionsActive(h.serviceLabel(), float64(len(h.clients)))
	h.mu.Unlock()

	unregister := func() {
		h.mu.Lock()
		h.removeClientLocked(client)
		h.mu.Unlock()
	}
	return client, unregister
}

// BroadcastToTenant 向指定租户下的所有在线 SSE 客户端推送一条实时事件，返回成功投递的客户端数量。
func (h *Hub) BroadcastToTenant(tenantID string, ev Event) int {
	if h == nil {
		return 0
	}
	cleanTenant := strings.TrimSpace(tenantID)
	if cleanTenant == "" {
		cleanTenant = tenant.DefaultTenantID
	}
	if ev.ID == "" {
		ev.ID = snowflake.GenIDString()
	}

	h.mu.RLock()
	defer h.mu.RUnlock()

	targets := h.byTenant[cleanTenant]
	if len(targets) == 0 {
		return 0
	}
	ev.formatted = ev.Format()

	delivered := 0
	col := h.metricsCollector()
	svc := h.serviceLabel()
	for _, c := range targets {
		select {
		case c.Events <- ev:
			delivered++
			col.RecordSSEEvent(svc, ev.Event, metrics.SSEEventResultDelivered)
		default:
			col.RecordSSEEvent(svc, ev.Event, metrics.SSEEventResultDropped)
			c.recordDisconnectOnce(col, svc, metrics.SSEDisconnectSlowConsumer)
			c.triggerClose(nil)
		}
	}
	return delivered
}

// SendToUser 向指定租户与指定 UserID 的在线 SSE 客户端定向推送一条事件。
func (h *Hub) SendToUser(tenantID string, userID int64, ev Event) int {
	if h == nil || userID <= 0 {
		return 0
	}
	cleanTenant := strings.TrimSpace(tenantID)
	if cleanTenant == "" {
		cleanTenant = tenant.DefaultTenantID
	}
	if ev.ID == "" {
		ev.ID = snowflake.GenIDString()
	}

	h.mu.RLock()
	defer h.mu.RUnlock()

	targets := h.byUser[tenantUserKey{tenantID: cleanTenant, userID: userID}]
	if len(targets) == 0 {
		return 0
	}
	ev.formatted = ev.Format()

	delivered := 0
	col := h.metricsCollector()
	svc := h.serviceLabel()
	for _, c := range targets {
		select {
		case c.Events <- ev:
			delivered++
			col.RecordSSEEvent(svc, ev.Event, metrics.SSEEventResultDelivered)
		default:
			col.RecordSSEEvent(svc, ev.Event, metrics.SSEEventResultDropped)
			c.recordDisconnectOnce(col, svc, metrics.SSEDisconnectSlowConsumer)
			c.triggerClose(nil)
		}
	}
	return delivered
}

func buildSessionRevokedEvent(tenantID string, userID int64, sessionKey, reason string) Event {
	payload := map[string]any{
		"tenant_id": tenantID,
		"user_id":   snowflake.ID(userID),
		"reason":    strings.TrimSpace(reason),
	}
	if strings.TrimSpace(sessionKey) != "" {
		payload["session_key"] = strings.TrimSpace(sessionKey)
	}
	return Event{
		ID:          snowflake.GenIDString(),
		Event:       "session.revoked",
		Data:        payload,
		closeSignal: true,
	}
}

// DisconnectSession 主动断开指定租户、用户及会话标识的在线 SSE 连接，先投递 `event: session.revoked` 再关闭 Done，并立即从索引摘除。
func (h *Hub) DisconnectSession(tenantID string, userID int64, sessionKey, reason string) int {
	if h == nil || userID <= 0 {
		return 0
	}
	cleanTenant := strings.TrimSpace(tenantID)
	cleanSession := strings.TrimSpace(sessionKey)
	if cleanTenant == "" || cleanSession == "" {
		return 0
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	tMap := h.bySession[tenantUserSessionKey{
		tenantID:   cleanTenant,
		userID:     userID,
		sessionKey: cleanSession,
	}]
	if len(tMap) == 0 {
		return 0
	}
	targets := make([]*Client, 0, len(tMap))
	for _, c := range tMap {
		targets = append(targets, c)
	}
	ev := buildSessionRevokedEvent(cleanTenant, userID, cleanSession, reason)
	col := h.metricsCollector()
	svc := h.serviceLabel()
	disconnected := 0
	for _, c := range targets {
		c.triggerClose(&ev)
		if !c.closeWriteDone.Load() {
			col.RecordSSEEvent(svc, "session.revoked", metrics.SSEEventResultDelivered)
			disconnected++
		}
		c.recordDisconnectOnce(col, svc, metrics.SSEDisconnectSessionRevoked)
		h.removeClientLocked(c)
	}
	return disconnected
}

// DisconnectUser 主动断开指定租户及用户的全部在线 SSE 连接，先投递 `event: session.revoked` 再关闭 Done，并立即从索引摘除。
func (h *Hub) DisconnectUser(tenantID string, userID int64, reason string) int {
	if h == nil || userID <= 0 {
		return 0
	}
	cleanTenant := strings.TrimSpace(tenantID)
	if cleanTenant == "" {
		return 0
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	tMap := h.byUser[tenantUserKey{tenantID: cleanTenant, userID: userID}]
	if len(tMap) == 0 {
		return 0
	}
	targets := make([]*Client, 0, len(tMap))
	for _, c := range tMap {
		targets = append(targets, c)
	}
	ev := buildSessionRevokedEvent(cleanTenant, userID, "", reason)
	col := h.metricsCollector()
	svc := h.serviceLabel()
	disconnected := 0
	for _, c := range targets {
		c.triggerClose(&ev)
		if !c.closeWriteDone.Load() {
			col.RecordSSEEvent(svc, "session.revoked", metrics.SSEEventResultDelivered)
			disconnected++
		}
		c.recordDisconnectOnce(col, svc, metrics.SSEDisconnectSessionRevoked)
		h.removeClientLocked(c)
	}
	return disconnected
}

// ClientCount 返回当前在线的 SSE 客户端连接总数。
func (h *Hub) ClientCount() int {
	if h == nil {
		return 0
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

// StreamHandler 构造标准 HTTP SSE 流式订阅处理器。
// 自动从请求上下文提取 TenantID、BladeClaims.UserID 与 SessionKey，建立 `text/event-stream` 长连接并实时推送事件帧。
func (h *Hub) StreamHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}

		ctx := r.Context()
		tenantID := tenant.FromTenant(ctx)
		var userID int64
		sessionKey := SessionKeyFromContext(ctx)
		if claims := jwt.FromClaims(ctx); claims != nil {
			userID = claims.UserID
			if claims.TenantID != "" && (tenantID == "" || tenantID == tenant.DefaultTenantID) {
				tenantID = claims.TenantID
			}
			if sessionKey == "" && claims.SessionID != "" {
				sessionKey = claims.SessionID
			}
		}

		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")

		rc := http.NewResponseController(w)
		// 解除整条长连的服务器默认写截止，仅在单次帧写入期间保留 10s 超时。
		_ = rc.SetWriteDeadline(time.Time{})

		client, unregister := h.RegisterWithSession(tenantID, userID, sessionKey)
		defer unregister()

		connectedFrame := Event{
			ID:    client.ID,
			Event: "connected",
			Data: map[string]any{
				"client_id": client.ID,
				"tenant_id": client.TenantID,
			},
		}
		write := func(frame []byte) bool {
			_ = rc.SetWriteDeadline(time.Now().Add(DefaultWriteTimeout))
			if _, err := w.Write(frame); err != nil {
				return false
			}
			flusher.Flush()
			_ = rc.SetWriteDeadline(time.Time{})
			return true
		}
		writeCloseEvent := func() {
			if !client.closeWriteDone.CompareAndSwap(false, true) {
				return
			}
			if ev := client.closeEvent.Load(); ev != nil {
				_ = write(ev.Format())
				return
			}
			_ = write(Event{Event: "resync", Data: h.getResyncPayload()}.Format())
		}
		col := h.metricsCollector()
		svc := h.serviceLabel()
		recordCloseReason := func() {
			if ev := client.closeEvent.Load(); ev != nil {
				switch ev.Event {
				case "session.revoked":
					client.recordDisconnectOnce(col, svc, metrics.SSEDisconnectSessionRevoked)
					return
				case "resync":
					client.recordDisconnectOnce(col, svc, metrics.SSEDisconnectConnLimit)
					return
				}
			}
			client.recordDisconnectOnce(col, svc, metrics.SSEDisconnectSlowConsumer)
		}
		if !write(connectedFrame.Format()) {
			client.recordDisconnectOnce(col, svc, metrics.SSEDisconnectClientClose)
			return
		}
		col.RecordSSEEvent(svc, "connected", metrics.SSEEventResultDelivered)
		heartbeat := time.NewTicker(h.getHeartbeatInterval())
		defer heartbeat.Stop()

		ctxDisconnectReason := func() string {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return metrics.SSEDisconnectTTLRotate
			}
			return metrics.SSEDisconnectClientClose
		}

		for {
			select {
			case <-ctx.Done():
				client.recordDisconnectOnce(col, svc, ctxDisconnectReason())
				return
			case <-client.Done:
				recordCloseReason()
				writeCloseEvent()
				return
			default:
			}

			select {
			case <-ctx.Done():
				client.recordDisconnectOnce(col, svc, ctxDisconnectReason())
				return
			case <-client.Done:
				recordCloseReason()
				writeCloseEvent()
				return
			case <-heartbeat.C:
				if !write([]byte(": heartbeat\n\n")) {
					client.recordDisconnectOnce(col, svc, metrics.SSEDisconnectClientClose)
					return
				}
			case ev, open := <-client.Events:
				if !open {
					recordCloseReason()
					writeCloseEvent()
					return
				}
				if ev.closeSignal {
					if !client.closeWriteDone.CompareAndSwap(false, true) {
						return
					}
					if latest := client.closeEvent.Load(); latest != nil {
						ev = *latest
					}
					if !write(ev.Format()) {
						client.recordDisconnectOnce(col, svc, metrics.SSEDisconnectClientClose)
						return
					}
					recordCloseReason()
					return
				}
				if !write(ev.Format()) {
					client.recordDisconnectOnce(col, svc, metrics.SSEDisconnectClientClose)
					return
				}
			}
		}
	}
}
