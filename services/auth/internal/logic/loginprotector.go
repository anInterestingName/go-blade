// Package logic 提供基于 Redis Lua 与进程内内存双模自适应的登录防暴力破解锁定保护器。
package logic

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/i18n"
	pkgredis "github.com/go-blade/pkg/redis"
)

const (
	// DefaultMaxLoginAttempts 默认允许连续输错密码的最大次数（达到后触发临时锁定）。
	DefaultMaxLoginAttempts = 5
	// DefaultLoginLockDuration 默认账号临时锁定时长（15 分钟）。
	DefaultLoginLockDuration = 15 * time.Minute
	// loginAttemptKeyPrefix Redis 与内存防暴力破解计数键名前缀。
	loginAttemptKeyPrefix = "blade:auth:login:fail:"
)

const incrLoginFailLuaScript = `
local current = redis.call("INCR", KEYS[1])
if current == 1 then
    redis.call("EXPIRE", KEYS[1], tonumber(ARGV[1]))
else
    local ttl = redis.call("TTL", KEYS[1])
    if ttl < 0 then
        redis.call("EXPIRE", KEYS[1], tonumber(ARGV[1]))
    end
end
return current
`

type memFailEntry struct {
	count    int
	expireAt time.Time
	fallback bool
}

// LoginProtector 维护多租户账号连续登录失败计数与临时锁定状态（支持 Redis + 进程内内存双模回退）。
type LoginProtector struct {
	maxAttempts  int
	lockDuration time.Duration
	mu           sync.Mutex
	mem          map[string]memFailEntry
}

// NewLoginProtector 根据最大允许尝试次数与锁定时长创建 LoginProtector 实例。
func NewLoginProtector(maxAttempts int, lockDuration time.Duration) *LoginProtector {
	if maxAttempts <= 0 {
		maxAttempts = DefaultMaxLoginAttempts
	}
	if lockDuration <= 0 {
		lockDuration = DefaultLoginLockDuration
	}
	return &LoginProtector{
		maxAttempts:  maxAttempts,
		lockDuration: lockDuration,
		mem:          make(map[string]memFailEntry),
	}
}

func buildLoginFailKey(tenantID, account string) string {
	t := strings.TrimSpace(tenantID)
	if t == "" {
		t = "000000"
	}
	acc := strings.ToLower(strings.TrimSpace(account))
	return loginAttemptKeyPrefix + t + ":" + acc
}

// IsLocked 检查指定租户下的登录账号当前是否处于连续密码错误锁定状态。
func (p *LoginProtector) IsLocked(ctx context.Context, tenantID, account string) bool {
	if p == nil || p.maxAttempts <= 0 {
		return false
	}
	key := buildLoginFailKey(tenantID, account)
	p.mu.Lock()
	entry, ok := p.mem[key]
	if ok && !time.Now().Before(entry.expireAt) {
		delete(p.mem, key)
		entry = memFailEntry{}
	}
	p.mu.Unlock()

	if r, err := pkgredis.GetRedis(); err == nil && r != nil {
		val, getErr := r.GetCtx(ctx, key)
		if getErr == nil {
			if cnt, parseErr := strconv.Atoi(val); val != "" && parseErr == nil {
				return cnt >= p.maxAttempts || (entry.fallback && entry.count >= p.maxAttempts)
			}
			return entry.fallback && entry.count >= p.maxAttempts
		}
	}
	return entry.count >= p.maxAttempts
}

// RecordFailure 记录一次密码校验失败，返回当前窗口内累计失败次数及是否已触发锁定。
func (p *LoginProtector) RecordFailure(ctx context.Context, tenantID, account string) (int, bool) {
	if p == nil || p.maxAttempts <= 0 {
		return 0, false
	}
	key := buildLoginFailKey(tenantID, account)
	ttlSec := int(p.lockDuration.Seconds())
	if ttlSec <= 0 {
		ttlSec = 60
	}

	if r, err := pkgredis.GetRedis(); err == nil && r != nil {
		res, evalErr := r.EvalCtx(ctx, incrLoginFailLuaScript, []string{key}, strconv.Itoa(ttlSec))
		if evalErr == nil {
			if cnt, ok := res.(int64); ok {
				p.mu.Lock()
				entry := p.mem[key]
				if !time.Now().Before(entry.expireAt) {
					entry = memFailEntry{expireAt: time.Now().Add(p.lockDuration)}
				}
				if entry.fallback {
					entry.count++
				}
				if int(cnt) > entry.count {
					entry.count = int(cnt)
				}
				p.mem[key] = entry
				p.mu.Unlock()
				return entry.count, entry.count >= p.maxAttempts
			}
		}
	}

	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	entry, ok := p.mem[key]
	if !ok || !now.Before(entry.expireAt) {
		entry = memFailEntry{
			count:    1,
			expireAt: now.Add(p.lockDuration),
		}
	} else {
		entry.count++
	}
	entry.fallback = true
	p.mem[key] = entry
	return entry.count, entry.count >= p.maxAttempts
}

// ClearFailures 在用户密码验证通过后立即清除累计失败计数。
func (p *LoginProtector) ClearFailures(ctx context.Context, tenantID, account string) {
	if p == nil {
		return
	}
	key := buildLoginFailKey(tenantID, account)
	if r, err := pkgredis.GetRedis(); err == nil && r != nil {
		_, _ = r.DelCtx(ctx, key)
	}
	p.mu.Lock()
	delete(p.mem, key)
	p.mu.Unlock()
}

// UnlockAccounts 解除指定租户下账号列表的登录失败临时锁定状态，返回实际处于锁定状态并被解除的账号数。
func (p *LoginProtector) UnlockAccounts(ctx context.Context, tenantID string, accounts []string) int64 {
	if p == nil || len(accounts) == 0 {
		return 0
	}
	var unlocked int64
	seen := make(map[string]struct{}, len(accounts))
	for _, rawAcc := range accounts {
		acc := strings.ToLower(strings.TrimSpace(rawAcc))
		if acc == "" {
			continue
		}
		if _, ok := seen[acc]; ok {
			continue
		}
		seen[acc] = struct{}{}
		wasLocked := p.IsLocked(ctx, tenantID, acc)
		p.ClearFailures(ctx, tenantID, acc)
		if wasLocked {
			unlocked++
		}
	}
	return unlocked
}

// FormatLockMessage 生成友好的账号锁定提示信息。
func (p *LoginProtector) FormatLockMessage() string {
	return p.FormatLockMessageCtx(context.Background())
}

// FormatLockMessageCtx 生成请求语言对应的账号锁定提示。
func (p *LoginProtector) FormatLockMessageCtx(ctx context.Context) string {
	minutes := int(p.lockDuration.Minutes())
	if minutes <= 0 {
		return fmt.Sprintf(i18n.Text(ctx, "密码连续错误已达 %d 次，账号已临时锁定，请稍后再试", "Your account is temporarily locked after %d failed password attempts. Please try again later."), p.maxAttempts)
	}
	return fmt.Sprintf(i18n.Text(ctx, "密码连续错误已达 %d 次，账号已临时锁定 %d 分钟", "After %d failed password attempts, your account is temporarily locked for %d minutes."), p.maxAttempts, minutes)
}
