// Package svc 维护认证微服务的运行时上下文与依赖组件。
package svc

import (
	"container/list"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// maxLoginFailEntries 限制进程内降级登录失败缓存的最大条目数，防止随机账号撞库导致内存无界增长。
	maxLoginFailEntries = 50000
	// loginFailSweepInterval 限制在共享互斥锁下全量扫描清理过期条目的最小时间间隔。
	loginFailSweepInterval = 30 * time.Second
)

// LoginFailEntry 记录单个租户账号在进程内降级缓存中的连续登录失败状态。
type LoginFailEntry struct {
	Count    int
	ExpireAt time.Time
	Fallback bool
}

type loginFailItem struct {
	key   string
	entry LoginFailEntry
}

// LoginFailureStore 维护单个 ServiceContext 隔离的登录失败内存降级状态。
// ServiceContext 通过指针持有该存储，确保浅拷贝 ServiceContext 时共享计数且不复制互斥锁。
type LoginFailureStore struct {
	hasEntries atomic.Bool
	mu         sync.Mutex
	order      *list.List
	entries    map[string]*list.Element
	lastSweep  time.Time
}

// NewLoginFailureStore 构造独立的进程内登录失败计数存储。
func NewLoginFailureStore() *LoginFailureStore {
	return &LoginFailureStore{
		order:   list.New(),
		entries: make(map[string]*list.Element),
	}
}

func (s *LoginFailureStore) initLocked() {
	if s.order == nil {
		s.order = list.New()
	}
	if s.entries == nil {
		s.entries = make(map[string]*list.Element)
	}
}

func (s *LoginFailureStore) removeElemLocked(elem *list.Element) {
	item := elem.Value.(*loginFailItem)
	s.order.Remove(elem)
	delete(s.entries, item.key)
	s.hasEntries.Store(len(s.entries) > 0)
}

func (s *LoginFailureStore) sweepExpiredLocked(now time.Time, force bool) {
	if len(s.entries) == 0 {
		return
	}
	if !force && !s.lastSweep.IsZero() && now.Sub(s.lastSweep) < loginFailSweepInterval {
		return
	}
	s.lastSweep = now
	for elem := s.order.Back(); elem != nil; {
		prev := elem.Prev()
		item := elem.Value.(*loginFailItem)
		if !now.Before(item.entry.ExpireAt) {
			s.order.Remove(elem)
			delete(s.entries, item.key)
		}
		elem = prev
	}
	s.hasEntries.Store(len(s.entries) > 0)
}

// GetActive 返回未过期的失败计数条目，过期条目会被惰性清理。
func (s *LoginFailureStore) GetActive(key string, now time.Time) LoginFailEntry {
	if s == nil || !s.hasEntries.Load() {
		return LoginFailEntry{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	elem, ok := s.entries[key]
	if !ok {
		return LoginFailEntry{}
	}
	item := elem.Value.(*loginFailItem)
	if !now.Before(item.entry.ExpireAt) {
		s.removeElemLocked(elem)
		return LoginFailEntry{}
	}
	return item.entry
}

// SyncRedisCount 在 Redis 成功累计后仅在存在未过期本地降级残留时合并计数；
// 当共享 Redis 正常且当前进程无该账号的降级残留时，不再双写本地内存映射。
func (s *LoginFailureStore) SyncRedisCount(key string, redisCount int, lockDuration time.Duration, now time.Time) int {
	if s == nil || !s.hasEntries.Load() {
		return redisCount
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	elem, ok := s.entries[key]
	if !ok {
		return redisCount
	}
	item := elem.Value.(*loginFailItem)
	if !now.Before(item.entry.ExpireAt) || !item.entry.Fallback {
		s.removeElemLocked(elem)
		return redisCount
	}
	entry := item.entry
	entry.Count++
	if redisCount > entry.Count {
		entry.Count = redisCount
	}
	if lockDuration > 0 && now.Add(lockDuration).After(entry.ExpireAt) {
		entry.ExpireAt = now.Add(lockDuration)
	}
	item.entry = entry
	s.order.MoveToFront(elem)
	return entry.Count
}

// RecordFallback 在 Redis 不可用时于进程内累加失败计数并标记为降级状态，同时维护容量上限与过期清理。
func (s *LoginFailureStore) RecordFallback(key string, lockDuration time.Duration, now time.Time) int {
	if s == nil {
		return 1
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.initLocked()

	if elem, ok := s.entries[key]; ok {
		item := elem.Value.(*loginFailItem)
		if !now.Before(item.entry.ExpireAt) {
			item.entry = LoginFailEntry{
				Count:    1,
				ExpireAt: now.Add(lockDuration),
				Fallback: true,
			}
		} else {
			item.entry.Count++
			item.entry.Fallback = true
		}
		s.order.MoveToFront(elem)
		s.hasEntries.Store(true)
		return item.entry.Count
	}

	if len(s.entries) >= maxLoginFailEntries {
		s.sweepExpiredLocked(now, false)
		for len(s.entries) >= maxLoginFailEntries {
			tail := s.order.Back()
			if tail == nil {
				break
			}
			s.removeElemLocked(tail)
		}
	}

	entry := LoginFailEntry{
		Count:    1,
		ExpireAt: now.Add(lockDuration),
		Fallback: true,
	}
	elem := s.order.PushFront(&loginFailItem{key: key, entry: entry})
	s.entries[key] = elem
	s.hasEntries.Store(true)
	return entry.Count
}

// Delete 清除指定租户账号的本地登录失败记录。
func (s *LoginFailureStore) Delete(key string) {
	if s == nil || !s.hasEntries.Load() {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if elem, ok := s.entries[key]; ok {
		s.removeElemLocked(elem)
	}
}

func (s *LoginFailureStore) len() int {
	if s == nil || !s.hasEntries.Load() {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.entries)
}
