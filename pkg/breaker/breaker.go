// Package breaker 提供并发安全的轻量级三态（Closed / Open / HalfOpen）自适应熔断器底座，
// 供 pkg/rpc 与 pkg/httpclient 等出站调用治理组件共用。
package breaker

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// ErrOpen 表示熔断器处于开启状态或半开探测名额已满，请求被快速失败拒绝。
var ErrOpen = errors.New("circuit breaker is open")

// State 表示熔断器的运行状态。
type State int32

const (
	// StateClosed 闭合状态：正常放行所有请求，统计连续系统级故障次数。
	StateClosed State = iota
	// StateOpen 开启状态：故障达到阈值后直接快速失败拒绝请求；冷却期满后进入半开状态。
	StateOpen
	// StateHalfOpen 半开状态：放行有限探测流量，若连续探测成功达到阈值则恢复闭合，若失败则立即重新开启。
	StateHalfOpen
)

// String 返回 State 的可读字符串名称。
func (s State) String() string {
	switch s {
	case StateClosed:
		return "Closed"
	case StateOpen:
		return "Open"
	case StateHalfOpen:
		return "HalfOpen"
	default:
		return "Unknown"
	}
}

// Config 定义三态熔断器的阈值与冷却参数。
type Config struct {
	// FailureThreshold 连续系统故障触发熔断的阈值，默认 5。
	FailureThreshold int `json:"failureThreshold,optional"`
	// OpenTimeout 熔断开启后的冷却等待时间，默认 10s。
	OpenTimeout time.Duration `json:"openTimeout,optional"`
	// HalfOpenMaxCalls 半开状态下允许探测并连续成功恢复闭合的请求数，默认 1。
	HalfOpenMaxCalls int `json:"halfOpenMaxCalls,optional"`
}

func (c *Config) applyDefaults() {
	if c.FailureThreshold <= 0 {
		c.FailureThreshold = 5
	}
	if c.OpenTimeout <= 0 {
		c.OpenTimeout = 10 * time.Second
	}
	if c.HalfOpenMaxCalls <= 0 {
		c.HalfOpenMaxCalls = 1
	}
}

// Breaker 是并发安全的轻量级三态自适应熔断器，用于保护上游免受下游雪崩影响。
type Breaker struct {
	// fastState 高 32 位存 State，低 32 位存 consecutiveFailures，仅在 StateClosed && consecutiveFailures == 0 时走无锁快路径。
	fastState           atomic.Uint64
	mu                  sync.Mutex
	cfg                 Config
	state               State
	consecutiveFailures int
	halfOpenSuccesses   int
	halfOpenInFlight    int
	openedAt            time.Time
}

func packFastState(state State, failures int) uint64 {
	return (uint64(uint32(state)) << 32) | uint64(uint32(failures))
}

func (b *Breaker) syncFastState() {
	b.fastState.Store(packFastState(b.state, b.consecutiveFailures))
}

// New 根据配置创建并初始化 Breaker 实例。
func New(cfg Config) *Breaker {
	cfg.applyDefaults()
	b := &Breaker{
		cfg:   cfg,
		state: StateClosed,
	}
	b.syncFastState()
	return b
}

// State 获取熔断器当前的实时状态（若处于 StateOpen 且已超过冷却期，自动演进至 StateHalfOpen）。
func (b *Breaker) State() State {
	if b == nil {
		return StateClosed
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state == StateOpen && time.Since(b.openedAt) >= b.cfg.OpenTimeout {
		b.state = StateHalfOpen
		b.halfOpenSuccesses = 0
		b.halfOpenInFlight = 0
		b.syncFastState()
	}
	return b.state
}

// Allow 判断当前请求是否允许放行；若熔断器开启且未过冷却期或半开探测名额已满，返回 ErrOpen。
func (b *Breaker) Allow() error {
	if b == nil {
		return nil
	}
	if State(b.fastState.Load()>>32) == StateClosed {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case StateClosed:
		return nil
	case StateOpen:
		if time.Since(b.openedAt) >= b.cfg.OpenTimeout {
			b.state = StateHalfOpen
			b.halfOpenSuccesses = 0
			b.halfOpenInFlight = 1
			b.syncFastState()
			return nil
		}
		return ErrOpen
	case StateHalfOpen:
		if b.halfOpenInFlight >= b.cfg.HalfOpenMaxCalls {
			return ErrOpen
		}
		b.halfOpenInFlight++
		return nil
	default:
		return nil
	}
}

// Record 根据调用是否发生系统级故障更新熔断器状态机。
func (b *Breaker) Record(isFailure bool) {
	if isFailure {
		b.RecordFailure()
		return
	}
	b.RecordSuccess()
}

// RecordSuccess 记录一次调用成功并推进状态机恢复。
func (b *Breaker) RecordSuccess() {
	if b == nil {
		return
	}
	// 仅当状态为 StateClosed 且连续失败计数为 0 时走原子快路径；若曾发生偶发失败则必须加锁清零。
	if b.fastState.Load() == packFastState(StateClosed, 0) {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case StateClosed:
		b.consecutiveFailures = 0
	case StateHalfOpen:
		if b.halfOpenInFlight > 0 {
			b.halfOpenInFlight--
		}
		b.halfOpenSuccesses++
		if b.halfOpenSuccesses >= b.cfg.HalfOpenMaxCalls {
			b.state = StateClosed
			b.consecutiveFailures = 0
			b.halfOpenSuccesses = 0
			b.halfOpenInFlight = 0
		}
	case StateOpen:
		// 若在 Open 状态下收到滞后成功响应，重置连续失败计数并回到 Closed
		b.state = StateClosed
		b.consecutiveFailures = 0
		b.halfOpenSuccesses = 0
		b.halfOpenInFlight = 0
	}
	b.syncFastState()
}

// RecordFailure 记录一次系统级故障并按阈值触发熔断。
func (b *Breaker) RecordFailure() {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case StateClosed:
		b.consecutiveFailures++
		if b.consecutiveFailures >= b.cfg.FailureThreshold {
			b.state = StateOpen
			b.openedAt = time.Now()
		}
	case StateHalfOpen:
		if b.halfOpenInFlight > 0 {
			b.halfOpenInFlight--
		}
		b.state = StateOpen
		b.openedAt = time.Now()
		b.halfOpenSuccesses = 0
	case StateOpen:
		b.openedAt = time.Now()
	}
	b.syncFastState()
}
