// Package svc 维护认证微服务的运行时上下文与依赖组件。
package svc

import (
	"sync"
	"time"
)

// LoginFailEntry 记录单个租户账号在进程内降级缓存中的连续登录失败状态。
type LoginFailEntry struct {
	Count    int
	ExpireAt time.Time
	Fallback bool
}

// LoginFailureStore 维护单个 ServiceContext 隔离的登录失败内存降级状态。
// ServiceContext 通过指针持有该存储，确保浅拷贝 ServiceContext 时共享计数且不复制互斥锁。
type LoginFailureStore struct {
	mu      sync.Mutex
	entries map[string]LoginFailEntry
}

// NewLoginFailureStore 构造独立的进程内登录失败计数存储。
func NewLoginFailureStore() *LoginFailureStore {
	return &LoginFailureStore{
		entries: make(map[string]LoginFailEntry),
	}
}

// GetActive 返回未过期的失败计数条目，过期条目会被惰性清理。
func (s *LoginFailureStore) GetActive(key string, now time.Time) LoginFailEntry {
	if s == nil {
		return LoginFailEntry{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	if !ok {
		return LoginFailEntry{}
	}
	if !now.Before(entry.ExpireAt) {
		delete(s.entries, key)
		return LoginFailEntry{}
	}
	return entry
}

// SyncRedisCount 在 Redis 成功累计后同步本地内存状态，保留降级期间已记录的更高计数。
func (s *LoginFailureStore) SyncRedisCount(key string, redisCount int, lockDuration time.Duration, now time.Time) int {
	if s == nil {
		return redisCount
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = make(map[string]LoginFailEntry)
	}
	entry := s.entries[key]
	if !now.Before(entry.ExpireAt) {
		entry = LoginFailEntry{ExpireAt: now.Add(lockDuration)}
	}
	if entry.Fallback {
		entry.Count++
	}
	if redisCount > entry.Count {
		entry.Count = redisCount
	}
	s.entries[key] = entry
	return entry.Count
}

// RecordFallback 在 Redis 不可用时于进程内累加失败计数并标记为降级状态。
func (s *LoginFailureStore) RecordFallback(key string, lockDuration time.Duration, now time.Time) int {
	if s == nil {
		return 1
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = make(map[string]LoginFailEntry)
	}
	entry, ok := s.entries[key]
	if !ok || !now.Before(entry.ExpireAt) {
		entry = LoginFailEntry{
			Count:    1,
			ExpireAt: now.Add(lockDuration),
		}
	} else {
		entry.Count++
	}
	entry.Fallback = true
	s.entries[key] = entry
	return entry.Count
}

// Delete 清除指定租户账号的本地登录失败记录。
func (s *LoginFailureStore) Delete(key string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.entries, key)
}
