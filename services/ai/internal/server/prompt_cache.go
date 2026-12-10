// Package server 提供 AI 提示词元信息、不可变版本快照及 L0 编译模板 AST 的分层缓存能力。
package server

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"sync"
	"time"

	aiv1 "github.com/go-blade/api/proto/ai/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/logger"
)

const (
	promptMetaCacheTTL      = 5 * time.Minute
	promptMetaNegativeTTL   = 30 * time.Second
	promptMetaMaxValueBytes = 8 * 1024

	promptVerCacheTTL       = 30 * time.Minute
	promptVerLocalL1TTL     = 5 * time.Minute
	promptVerNegativeTTL    = 30 * time.Second
	promptVerMaxValueBytes  = 128 * 1024
	promptVerMaxLocalEntry  = 4096
	promptCompiledMaxEntry  = 4096
	listPromptSelectColumns = "id, tenant_id, prompt_code, prompt_name, prompt_type, publish_mode, status, current_version_id, current_version_no, draft_dirty, lock_version, create_user, update_user, create_time, update_time"
	renderMetaSelectColumns = "id, tenant_id, prompt_code, status, current_version_id, current_version_no, lock_version"
	renderVerSelectColumns  = "id, prompt_id, version_no, prompt_code, prompt_type, fixed_instruction, user_template, variable_schema, content_hash"
)

type cachedPromptMeta struct {
	PromptID         int64  `json:"prompt_id"`
	PromptCode       string `json:"prompt_code"`
	Status           int    `json:"status"`
	CurrentVersionID int64  `json:"current_version_id,omitempty"`
	CurrentVersionNo int    `json:"current_version_no,omitempty"`
	LockVersion      int64  `json:"lock_version"`
}

type cachedPromptVersion struct {
	ID               int64  `json:"id"`
	PromptID         int64  `json:"prompt_id"`
	VersionNo        int    `json:"version_no"`
	PromptCode       string `json:"prompt_code"`
	PromptType       string `json:"prompt_type"`
	FixedInstruction string `json:"fixed_instruction"`
	UserTemplate     string `json:"user_template"`
	VariableSchema   string `json:"variable_schema"`
	ContentHash      string `json:"content_hash"`
}

func promptMetaCacheKey(tenantID, code string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(code))
	sum := sha256.Sum256([]byte(normalized))
	return cache.FormatKey("ai", "prompt_meta", strings.TrimSpace(tenantID), hex.EncodeToString(sum[:]))
}

func promptVerCacheKey(tenantID string, versionID int64) (string, error) {
	return cache.FormatKey("ai", "prompt_ver", strings.TrimSpace(tenantID), strconv.FormatInt(versionID, 10))
}

func newPromptMetaCache(remote cache.RemoteStore) *cache.Cache[cachedPromptMeta] {
	return cache.NewCache[cachedPromptMeta](cache.Options{
		Service:            "ai",
		Domain:             "prompt_meta",
		DefaultTTL:         promptMetaCacheTTL,
		NegativeTTL:        promptMetaNegativeTTL,
		MaxValueBytes:      promptMetaMaxValueBytes,
		DisableLocalMemory: true,
		LocalL1TTL:         0,
		Remote:             remote,
	})
}

func newPromptVerCache(remote cache.RemoteStore) *cache.Cache[cachedPromptVersion] {
	return cache.NewCache[cachedPromptVersion](cache.Options{
		Service:         "ai",
		Domain:          "prompt_ver",
		DefaultTTL:      promptVerCacheTTL,
		LocalL1TTL:      promptVerLocalL1TTL,
		MaxLocalEntries: promptVerMaxLocalEntry,
		NegativeTTL:     promptVerNegativeTTL,
		MaxValueBytes:   promptVerMaxValueBytes,
		Remote:          remote,
	})
}

type compiledPromptKey struct {
	versionID     int64
	contentDigest string
	maxFixedLen   int
	maxUserLen    int
	maxVarCount   int
}

type compiledPromptVersion struct {
	definitions      map[string]PromptVariableDef
	orderedNames     []string
	references       []string
	templateErrors   []*aiv1.PromptValidationIssue
	templateWarnings []*aiv1.PromptValidationIssue
	fixedSegments    []templateSegment
	userSegments     []templateSegment
}

type compiledLRUEntry struct {
	key compiledPromptKey
	val *compiledPromptVersion
}

// promptCompiledLRU 进程内 L0 有界 LRU，缓存不可变版本的编译后模板 AST 与变量定义。
type promptCompiledLRU struct {
	maxEntries int
	mu         sync.Mutex
	ll         *list.List
	items      map[compiledPromptKey]*list.Element
}

func newPromptCompiledLRU(maxEntries int) *promptCompiledLRU {
	if maxEntries <= 0 {
		maxEntries = promptCompiledMaxEntry
	}
	return &promptCompiledLRU{
		maxEntries: maxEntries,
		ll:         list.New(),
		items:      make(map[compiledPromptKey]*list.Element),
	}
}

func (l *promptCompiledLRU) get(key compiledPromptKey) (*compiledPromptVersion, bool) {
	if l == nil {
		return nil, false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if elem, ok := l.items[key]; ok {
		l.ll.MoveToFront(elem)
		return elem.Value.(*compiledLRUEntry).val, true
	}
	return nil, false
}

func (l *promptCompiledLRU) set(key compiledPromptKey, val *compiledPromptVersion) {
	if l == nil || val == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if elem, ok := l.items[key]; ok {
		elem.Value.(*compiledLRUEntry).val = val
		l.ll.MoveToFront(elem)
		return
	}
	elem := l.ll.PushFront(&compiledLRUEntry{key: key, val: val})
	l.items[key] = elem
	for l.ll.Len() > l.maxEntries {
		back := l.ll.Back()
		if back == nil {
			break
		}
		ent := back.Value.(*compiledLRUEntry)
		delete(l.items, ent.key)
		l.ll.Remove(back)
	}
}

func (l *promptCompiledLRU) len() int {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ll.Len()
}

func (s *AIServer) ensureCaches() {
	if s == nil {
		return
	}
	s.cacheOnce.Do(func() {
		var remote cache.RemoteStore
		if s.svcCtx != nil && s.svcCtx.Redis != nil {
			remote = s.svcCtx.Redis
		}
		s.metaCache = newPromptMetaCache(remote)
		s.verCache = newPromptVerCache(remote)
		s.compiledLRU = newPromptCompiledLRU(promptCompiledMaxEntry)
	})
}

func promptMetaFenceVersion(lockVersion int64) int64 {
	if lockVersion < 0 {
		return 1
	}
	return lockVersion + 1
}

func (s *AIServer) invalidatePromptMeta(ctx context.Context, tenantID, code string, lockVersion int64) {
	if s == nil {
		return
	}
	s.ensureCaches()
	key, err := promptMetaCacheKey(tenantID, code)
	if err != nil {
		return
	}
	if invErr := s.metaCache.InvalidateRevision(ctx, key, promptMetaFenceVersion(lockVersion)); invErr != nil {
		logger.Component("ai.prompt").Warn(ctx, "invalidate prompt meta cache failed",
			logger.Event("ai.prompt.meta_cache.invalidate_failed"),
			logger.String("prompt_code", code),
			logger.Err(invErr),
		)
	}
}

func (s *AIServer) getOrCompilePromptVersion(
	ver cachedPromptVersion,
	maxFixedLen, maxUserLen, maxVarCount int,
) (*compiledPromptVersion, error) {
	s.ensureCaches()
	digest := strings.TrimSpace(ver.ContentHash)
	if digest == "" {
		digest = calculatePromptContentHash(
			ver.PromptCode,
			"",
			ver.PromptType,
			ver.FixedInstruction,
			ver.UserTemplate,
			ver.VariableSchema,
		)
	}
	key := compiledPromptKey{
		versionID:     ver.ID,
		contentDigest: digest,
		maxFixedLen:   maxFixedLen,
		maxUserLen:    maxUserLen,
		maxVarCount:   maxVarCount,
	}
	if compiled, ok := s.compiledLRU.get(key); ok {
		return compiled, nil
	}
	compiled, err := compilePromptVersion(ver, maxFixedLen, maxUserLen, maxVarCount)
	if err != nil {
		return nil, err
	}
	s.compiledLRU.set(key, compiled)
	return compiled, nil
}
