// Package channel 缓存已解析的不可变 RSA 密钥、格式化密钥文本与通道规范化结果。
package channel

import (
	"container/list"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/binary"
	"sort"
	"strings"
	"sync"
)

const maxChannelL0CacheEntries = 2048

// boundedL0Cache 维护线程安全的有界 LRU 进程内 L0 缓存，用于不可变凭据解析产物。
type boundedL0Cache[K comparable, V any] struct {
	mu      sync.Mutex
	maxSize int
	order   *list.List
	entries map[K]*list.Element
}

type l0CacheItem[K comparable, V any] struct {
	key   K
	value V
}

func newBoundedL0Cache[K comparable, V any](maxSize int) *boundedL0Cache[K, V] {
	if maxSize <= 0 {
		maxSize = maxChannelL0CacheEntries
	}
	return &boundedL0Cache[K, V]{
		maxSize: maxSize,
		order:   list.New(),
		entries: make(map[K]*list.Element, min(maxSize, 64)),
	}
}

func (c *boundedL0Cache[K, V]) get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.entries[key]; ok {
		c.order.MoveToFront(elem)
		return elem.Value.(*l0CacheItem[K, V]).value, true
	}
	var zero V
	return zero, false
}

func (c *boundedL0Cache[K, V]) put(key K, val V) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.entries[key]; ok {
		elem.Value.(*l0CacheItem[K, V]).value = val
		c.order.MoveToFront(elem)
		return
	}
	if len(c.entries) >= c.maxSize {
		if tail := c.order.Back(); tail != nil {
			c.order.Remove(tail)
			delete(c.entries, tail.Value.(*l0CacheItem[K, V]).key)
		}
	}
	elem := c.order.PushFront(&l0CacheItem[K, V]{key: key, value: val})
	c.entries[key] = elem
}

func (c *boundedL0Cache[K, V]) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

var (
	privateKeyCache    = newBoundedL0Cache[[32]byte, *rsa.PrivateKey](maxChannelL0CacheEntries)
	publicKeyCache     = newBoundedL0Cache[[32]byte, *rsa.PublicKey](maxChannelL0CacheEntries)
	sdkKeyCache        = newBoundedL0Cache[[32]byte, string](maxChannelL0CacheEntries)
	validatedCredCache = newBoundedL0Cache[[32]byte, struct{}](maxChannelL0CacheEntries)
	epayGatewayCache   = newBoundedL0Cache[string, string](maxChannelL0CacheEntries)
)

func credentialDigest(provider, merchantRef, appRef string, fields map[string]string) [32]byte {
	h := sha256.New()
	writeLenString := func(s string) {
		var lenBuf [8]byte
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(s)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write([]byte(s))
	}
	writeLenString(provider)
	writeLenString(merchantRef)
	writeLenString(appRef)
	if len(fields) > 0 {
		keys := make([]string, 0, len(fields))
		for k := range fields {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			writeLenString(k)
			writeLenString(fields[k])
		}
	}
	var sum [32]byte
	h.Sum(sum[:0])
	return sum
}

func pemDigest(pemText string) ([32]byte, string) {
	trimmed := strings.TrimSpace(pemText)
	return sha256.Sum256([]byte(trimmed)), trimmed
}
