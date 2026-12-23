package metrics

import (
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	// SSEEventResultDelivered 表示 SSE 事件成功投递至目标客户端缓冲区。
	SSEEventResultDelivered = "delivered"
	// SSEEventResultDropped 表示 SSE 事件因慢消费者缓冲满或关闭被丢弃。
	SSEEventResultDropped = "dropped"
	// SSEEventResultEvicted 表示 SSE 连接因上限淘汰而被关闭。
	SSEEventResultEvicted = "evicted"

	// SSEDisconnectClientClose 表示客户端主动断开连接。
	SSEDisconnectClientClose = "client_close"
	// SSEDisconnectTTLRotate 表示到达单流最大寿命（30m 或 JWT 过期）正常轮换断开。
	SSEDisconnectTTLRotate = "ttl_rotate"
	// SSEDisconnectSlowConsumer 表示慢消费者发送缓冲满触发断开。
	SSEDisconnectSlowConsumer = "slow_consumer"
	// SSEDisconnectSessionRevoked 表示登出或权限禁用主动踢线断开。
	SSEDisconnectSessionRevoked = "session_revoked"
	// SSEDisconnectConnLimit 表示超出单用户最大连接数淘汰最老连接断开。
	SSEDisconnectConnLimit = "conn_limit"

	// NotifEventResultAccepted 表示通知事件成功接收入队。
	NotifEventResultAccepted = "accepted"
	// NotifEventResultDuplicate 表示幂等键命中且载荷一致，复用既有事件记录。
	NotifEventResultDuplicate = "duplicate"
	// NotifEventResultFailed 表示通知事件校验失败、摘要冲突或入队异常。
	NotifEventResultFailed = "failed"

	// NotifDeliveryStatusSent 表示通知投递成功。
	NotifDeliveryStatusSent = "sent"
	// NotifDeliveryStatusSuppressed 表示通知被规则引擎抑制（偏好关闭/免打扰/限流/通道不可用）。
	NotifDeliveryStatusSuppressed = "suppressed"
	// NotifDeliveryStatusFailed 表示通知单次投递失败（待重试）。
	NotifDeliveryStatusFailed = "failed"
	// NotifDeliveryStatusDeadLetter 表示通知重试耗尽进入死信。
	NotifDeliveryStatusDeadLetter = "dead_letter"
)

var defaultNotifDeliveryBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

func newSSEConnectionsActiveGauge() *prometheus.GaugeVec {
	return prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "blade_sse_connections_active",
			Help: "Current number of active SSE connections by service.",
		},
		[]string{"service"},
	)
}

func newSSEEventsTotalCounter() *prometheus.CounterVec {
	return prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "blade_sse_events_total",
			Help: "Total number of SSE events dispatched by service, event and result.",
		},
		[]string{"service", "event", "result"},
	)
}

func newSSEDisconnectsTotalCounter() *prometheus.CounterVec {
	return prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "blade_sse_disconnects_total",
			Help: "Total number of SSE disconnects by service and reason.",
		},
		[]string{"service", "reason"},
	)
}

func newNotifEventsTotalCounter() *prometheus.CounterVec {
	return prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "blade_notif_events_total",
			Help: "Total number of unified notification events ingested by event_code and result.",
		},
		[]string{"event_code", "result"},
	)
}

func newNotifDeliveriesTotalCounter() *prometheus.CounterVec {
	return prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "blade_notif_deliveries_total",
			Help: "Total number of unified notification deliveries by channel and status.",
		},
		[]string{"channel", "status"},
	)
}

func newNotifDeliveryDurationHistogram() *prometheus.HistogramVec {
	return prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "blade_notif_delivery_duration_seconds",
			Help:    "Unified notification delivery latency distributions in seconds by channel.",
			Buckets: defaultNotifDeliveryBuckets,
		},
		[]string{"channel"},
	)
}

func normalizeSSEService(service string) string {
	s := strings.TrimSpace(service)
	if s == "" {
		return "gateway"
	}
	return normalizeLowCardinalityLabel(s)
}

func normalizeSSEEvent(event string) string {
	switch strings.TrimSpace(event) {
	case "connected", "resync", "notice.published", "notice.deleted",
		"inbox.message", "inbox.resolved", "payment.updated", "session.revoked":
		return strings.TrimSpace(event)
	default:
		return "other"
	}
}

func normalizeSSEResult(result string) string {
	switch strings.TrimSpace(strings.ToLower(result)) {
	case SSEEventResultDelivered, SSEEventResultDropped, SSEEventResultEvicted:
		return strings.TrimSpace(strings.ToLower(result))
	default:
		return "other"
	}
}

func normalizeSSEDisconnectReason(reason string) string {
	switch strings.TrimSpace(strings.ToLower(reason)) {
	case SSEDisconnectClientClose, SSEDisconnectTTLRotate, SSEDisconnectSlowConsumer,
		SSEDisconnectSessionRevoked, SSEDisconnectConnLimit:
		return strings.TrimSpace(strings.ToLower(reason))
	default:
		return "other"
	}
}

func normalizeNotifEventCode(eventCode string) string {
	switch strings.TrimSpace(strings.ToLower(eventCode)) {
	case "commerce.refund.pending",
		"commerce.refund.result",
		"commerce.direct_purchase.fallback",
		"security.account.alert",
		"desk.notice.published":
		return strings.TrimSpace(strings.ToLower(eventCode))
	default:
		return "other"
	}
}

func normalizeNotifEventResult(result string) string {
	switch strings.TrimSpace(strings.ToLower(result)) {
	case NotifEventResultAccepted, NotifEventResultDuplicate, NotifEventResultFailed:
		return strings.TrimSpace(strings.ToLower(result))
	default:
		return "other"
	}
}

func normalizeNotifChannel(channel string) string {
	switch strings.TrimSpace(strings.ToUpper(channel)) {
	case "INBOX":
		return "inbox"
	case "EMAIL":
		return "email"
	case "WEBHOOK":
		return "webhook"
	case "NOTICE":
		return "notice"
	default:
		return "other"
	}
}

func normalizeNotifDeliveryStatus(status string) string {
	switch strings.TrimSpace(strings.ToLower(status)) {
	case NotifDeliveryStatusSent, NotifDeliveryStatusSuppressed, NotifDeliveryStatusFailed, NotifDeliveryStatusDeadLetter:
		return strings.TrimSpace(strings.ToLower(status))
	default:
		return "other"
	}
}

// SetSSEConnectionsActive 设置指定服务的当前活跃 SSE 连接数。
func (c *Collector) SetSSEConnectionsActive(service string, count float64) {
	if c == nil || c.SSEConnectionsActive == nil {
		return
	}
	if count < 0 {
		count = 0
	}
	c.SSEConnectionsActive.WithLabelValues(normalizeSSEService(service)).Set(count)
}

// SetSSEConnectionsActive 向全局默认 Collector 设置指定服务的当前活跃 SSE 连接数。
func SetSSEConnectionsActive(service string, count float64) {
	DefaultCollector().SetSSEConnectionsActive(service, count)
}

// RecordSSEEvent 记录一次 SSE 事件推送结果（低基数：service, event, result）。
func (c *Collector) RecordSSEEvent(service, event, result string) {
	if c == nil || c.SSEEventsTotal == nil {
		return
	}
	c.SSEEventsTotal.WithLabelValues(
		normalizeSSEService(service),
		normalizeSSEEvent(event),
		normalizeSSEResult(result),
	).Inc()
}

// RecordSSEEvent 向全局默认 Collector 记录一次 SSE 事件推送结果。
func RecordSSEEvent(service, event, result string) {
	DefaultCollector().RecordSSEEvent(service, event, result)
}

// RecordSSEDisconnect 记录一次 SSE 连接断开事件（低基数：service, reason）。
func (c *Collector) RecordSSEDisconnect(service, reason string) {
	if c == nil || c.SSEDisconnectsTotal == nil {
		return
	}
	c.SSEDisconnectsTotal.WithLabelValues(
		normalizeSSEService(service),
		normalizeSSEDisconnectReason(reason),
	).Inc()
}

// RecordSSEDisconnect 向全局默认 Collector 记录一次 SSE 连接断开事件。
func RecordSSEDisconnect(service, reason string) {
	DefaultCollector().RecordSSEDisconnect(service, reason)
}

// RecordNotifEvent 记录一次统一通知事件接入结果（低基数：event_code, result）。
func (c *Collector) RecordNotifEvent(eventCode, result string) {
	if c == nil || c.NotifEventsTotal == nil {
		return
	}
	c.NotifEventsTotal.WithLabelValues(
		normalizeNotifEventCode(eventCode),
		normalizeNotifEventResult(result),
	).Inc()
}

// RecordNotifEvent 向全局默认 Collector 记录一次统一通知事件接入结果。
func RecordNotifEvent(eventCode, result string) {
	DefaultCollector().RecordNotifEvent(eventCode, result)
}

// RecordNotifDelivery 记录一次统一通知渠道投递结果与可选耗时（低基数：channel, status）。
func (c *Collector) RecordNotifDelivery(channel, status string, duration time.Duration) {
	if c == nil {
		return
	}
	ch := normalizeNotifChannel(channel)
	if c.NotifDeliveriesTotal != nil {
		c.NotifDeliveriesTotal.WithLabelValues(ch, normalizeNotifDeliveryStatus(status)).Inc()
	}
	if c.NotifDeliveryDurationSeconds != nil && duration > 0 {
		c.NotifDeliveryDurationSeconds.WithLabelValues(ch).Observe(duration.Seconds())
	}
}

// RecordNotifDelivery 向全局默认 Collector 记录一次统一通知渠道投递结果与可选耗时。
func RecordNotifDelivery(channel, status string, duration time.Duration) {
	DefaultCollector().RecordNotifDelivery(channel, status, duration)
}

// ObserveNotifDeliveryDuration 记录一次统一通知渠道投递耗时直方图（低基数：channel）。
func (c *Collector) ObserveNotifDeliveryDuration(channel string, duration time.Duration) {
	if c == nil || c.NotifDeliveryDurationSeconds == nil || duration < 0 {
		return
	}
	c.NotifDeliveryDurationSeconds.WithLabelValues(normalizeNotifChannel(channel)).Observe(duration.Seconds())
}

// ObserveNotifDeliveryDuration 向全局默认 Collector 记录一次统一通知渠道投递耗时直方图。
func ObserveNotifDeliveryDuration(channel string, duration time.Duration) {
	DefaultCollector().ObserveNotifDeliveryDuration(channel, duration)
}
