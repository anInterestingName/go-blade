// Package cache 提供有界本地 LRU 缓存容器与进程内本地缓存清理原语。
package cache

import (
	"container/list"
	"strings"
	"time"
)

const defaultMaxLocalEntries = 10000

type localEntry[T any] struct {
	key       string
	scope     string
	val       T
	negative  bool
	expiresAt time.Time
}

type localLRU[T any] struct {
	maxEntries int
	ll         *list.List
	items      map[string]*list.Element
}

func newLocalLRU[T any](maxEntries int) *localLRU[T] {
	if maxEntries <= 0 {
		maxEntries = defaultMaxLocalEntries
	}
	return &localLRU[T]{
		maxEntries: maxEntries,
		ll:         list.New(),
		items:      make(map[string]*list.Element),
	}
}

func (l *localLRU[T]) len() int {
	if l == nil {
		return 0
	}
	return len(l.items)
}

func (l *localLRU[T]) contains(key string) bool {
	if l == nil {
		return false
	}
	_, ok := l.items[key]
	return ok
}

func (l *localLRU[T]) get(key string, now time.Time) (localEntry[T], bool) {
	var zero localEntry[T]
	if l == nil || len(l.items) == 0 {
		return zero, false
	}
	elem, ok := l.items[key]
	if !ok {
		return zero, false
	}
	ent := elem.Value.(*localEntry[T])
	if !ent.expiresAt.IsZero() && !now.Before(ent.expiresAt) {
		l.removeElement(elem)
		return zero, false
	}
	l.ll.MoveToFront(elem)
	return *ent, true
}

func (l *localLRU[T]) set(key, scope string, val T, negative bool, expiresAt time.Time) {
	if l == nil {
		return
	}
	if elem, ok := l.items[key]; ok {
		ent := elem.Value.(*localEntry[T])
		ent.scope = scope
		ent.val = val
		ent.negative = negative
		ent.expiresAt = expiresAt
		l.ll.MoveToFront(elem)
		return
	}
	ent := &localEntry[T]{
		key:       key,
		scope:     scope,
		val:       val,
		negative:  negative,
		expiresAt: expiresAt,
	}
	elem := l.ll.PushFront(ent)
	l.items[key] = elem
	for l.maxEntries > 0 && l.ll.Len() > l.maxEntries {
		back := l.ll.Back()
		if back == nil {
			break
		}
		l.removeElement(back)
	}
}

func (l *localLRU[T]) delete(keys ...string) {
	if l == nil || len(l.items) == 0 {
		return
	}
	for _, k := range keys {
		if elem, ok := l.items[k]; ok {
			l.removeElement(elem)
		}
	}
}

func (l *localLRU[T]) deleteByPrefix(prefix string) {
	if l == nil || len(l.items) == 0 {
		return
	}
	for k, elem := range l.items {
		if strings.HasPrefix(k, prefix) {
			l.removeElement(elem)
		}
	}
}

func (l *localLRU[T]) deleteByScope(scope string) {
	if l == nil || len(l.items) == 0 || scope == "" {
		return
	}
	for _, elem := range l.items {
		ent := elem.Value.(*localEntry[T])
		if ent.scope == scope {
			l.removeElement(elem)
		}
	}
}

func (l *localLRU[T]) clear() {
	if l == nil {
		return
	}
	l.ll.Init()
	clear(l.items)
}

func (l *localLRU[T]) removeElement(elem *list.Element) {
	if elem == nil {
		return
	}
	ent := elem.Value.(*localEntry[T])
	delete(l.items, ent.key)
	l.ll.Remove(elem)
}

func (c *Cache[T]) syncHasLocalEntriesLocked() {
	c.hasLocalEntries.Store(c.local != nil && c.local.len() > 0)
}

func (c *Cache[T]) ensureLocalLocked() *localLRU[T] {
	if c.local == nil {
		c.local = newLocalLRU[T](c.MaxLocalEntries)
	}
	return c.local
}

func (c *Cache[T]) readLocal(key string) (T, bool, bool) {
	var zero T
	if !c.hasLocalEntries.Load() {
		return zero, false, false
	}
	now := time.Now()
	c.mu.Lock()
	ent, ok := c.local.get(key, now)
	c.syncHasLocalEntriesLocked()
	c.mu.Unlock()
	if !ok {
		return zero, false, false
	}
	if ent.negative {
		return zero, true, true
	}
	return c.cloneValue(ent.val), true, false
}

func (c *Cache[T]) writeLocal(key, scope string, val T, negative bool, ttl time.Duration) {
	if c.DisableLocalMemory {
		return
	}
	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = time.Now().Add(ttl)
	}
	stored := val
	if !negative {
		stored = c.cloneValue(val)
	}
	c.mu.Lock()
	c.ensureLocalLocked().set(key, scope, stored, negative, expiresAt)
	c.syncHasLocalEntriesLocked()
	c.mu.Unlock()
}

func (c *Cache[T]) deleteLocalKeys(keys ...string) {
	if !c.hasLocalEntries.Load() {
		return
	}
	c.mu.Lock()
	c.local.delete(keys...)
	c.syncHasLocalEntriesLocked()
	c.mu.Unlock()
}

// PurgeLocal 从本进程 L1/本地内存中主动清理指定键（不访问 Redis）。
func (c *Cache[T]) PurgeLocal(keys ...string) {
	if c == nil || len(keys) == 0 || !c.hasLocalEntries.Load() {
		return
	}
	c.mu.Lock()
	for _, k := range keys {
		c.local.delete(k)
		if fk := c.fullKey(k); fk != k {
			c.local.delete(fk)
		}
	}
	c.syncHasLocalEntriesLocked()
	c.mu.Unlock()
}

// PurgeLocalScope 递增指定 scope 的本地代次版本号并清理本进程中该 scope 下的全部本地缓存条目（不访问 Redis）。
func (c *Cache[T]) PurgeLocalScope(scope string) {
	if c == nil || scope == "" {
		return
	}
	c.mu.Lock()
	if c.localScopeEpochs == nil {
		c.localScopeEpochs = make(map[string]int64)
	}
	c.localScopeEpochs[scope]++
	if c.local != nil {
		c.local.deleteByScope(scope)
	}
	c.syncHasLocalEntriesLocked()
	c.mu.Unlock()
}

// PurgeLocalAll 递增本地全局代次版本号并清空本进程全部本地缓存条目（不访问 Redis）。
func (c *Cache[T]) PurgeLocalAll() {
	if c == nil {
		return
	}
	c.localGlobalEpoch.Add(1)
	c.mu.Lock()
	if c.local != nil {
		c.local.clear()
	}
	if c.localScopeEpochs != nil {
		clear(c.localScopeEpochs)
	}
	c.hasLocalEntries.Store(false)
	c.mu.Unlock()
}

// 内部测试辅助方法，仅用于包内白盒测试验证本地缓存状态。
func (c *Cache[T]) localLen() int {
	if c == nil {
		return 0
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.local.len()
}

func (c *Cache[T]) hasLocalKeyForTest(key string) bool {
	if c == nil {
		return false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.local.contains(key)
}

func (c *Cache[T]) injectLocalForTest(key string, val T, ttl time.Duration) {
	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = time.Now().Add(ttl)
	}
	c.mu.Lock()
	c.ensureLocalLocked().set(key, "", val, false, expiresAt)
	c.syncHasLocalEntriesLocked()
	c.mu.Unlock()
}
