// Package logic 提供基于 Redis Lua 与进程内内存双模自适应的登录防暴力破解锁定保护器。
package logic

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/go-blade/pkg/i18n"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/svc"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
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

var incrLoginFailScript = zeroredis.NewScript(incrLoginFailLuaScript)

// LoginSecurityPolicy 表示单次判定生效的租户防暴力破解阈值与锁定时长。
type LoginSecurityPolicy struct {
	MaxAttempts  int
	LockDuration time.Duration
}

// LoginPolicyResolver 按请求上下文与租户动态解析防暴力破解策略。
type LoginPolicyResolver func(ctx context.Context, tenantID string) LoginSecurityPolicy

// LoginProtector 维护多租户账号连续登录失败计数与临时锁定状态（支持 Redis + 进程内内存双模回退）。
type LoginProtector struct {
	maxAttempts    int
	lockDuration   time.Duration
	policyResolver LoginPolicyResolver
	store          *svc.LoginFailureStore
}

// NewLoginProtector 根据固定最大允许尝试次数与锁定时长创建独立 LoginProtector 实例。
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
		store:        svc.NewLoginFailureStore(),
	}
}

// NewLoginProtectorWithPolicy 构造按租户动态解析安全策略的 LoginProtector 实例，复用传入的进程内降级存储。
func NewLoginProtectorWithPolicy(resolver LoginPolicyResolver, store *svc.LoginFailureStore) *LoginProtector {
	if store == nil {
		store = svc.NewLoginFailureStore()
	}
	return &LoginProtector{
		maxAttempts:    DefaultMaxLoginAttempts,
		lockDuration:   DefaultLoginLockDuration,
		policyResolver: resolver,
		store:          store,
	}
}

func (p *LoginProtector) resolvePolicy(ctx context.Context, tenantID string) LoginSecurityPolicy {
	if p != nil && p.policyResolver != nil {
		resolved := p.policyResolver(ctx, tenantID)
		if resolved.MaxAttempts <= 0 {
			resolved.MaxAttempts = DefaultMaxLoginAttempts
		}
		if resolved.LockDuration <= 0 {
			resolved.LockDuration = DefaultLoginLockDuration
		}
		return resolved
	}
	return LoginSecurityPolicy{
		MaxAttempts:  p.maxAttempts,
		LockDuration: p.lockDuration,
	}
}

func (p *LoginProtector) failStore() *svc.LoginFailureStore {
	if p == nil {
		return nil
	}
	return p.store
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
	if p == nil {
		return false
	}
	return p.isLockedWithPolicy(ctx, tenantID, account, p.resolvePolicy(ctx, tenantID))
}

func (p *LoginProtector) isLockedWithPolicy(ctx context.Context, tenantID, account string, policy LoginSecurityPolicy) bool {
	if p == nil || policy.MaxAttempts <= 0 {
		return false
	}
	key := buildLoginFailKey(tenantID, account)
	entry := p.failStore().GetActive(key, time.Now())

	if r, err := pkgredis.GetRedis(); err == nil && r != nil {
		val, getErr := r.GetCtx(ctx, key)
		if getErr == nil {
			if cnt, parseErr := strconv.Atoi(val); val != "" && parseErr == nil {
				return cnt >= policy.MaxAttempts || (entry.Fallback && entry.Count >= policy.MaxAttempts)
			}
			return entry.Fallback && entry.Count >= policy.MaxAttempts
		}
	}
	return entry.Count >= policy.MaxAttempts
}

// RecordFailure 记录一次密码校验失败，返回当前窗口内累计失败次数及是否已触发锁定。
func (p *LoginProtector) RecordFailure(ctx context.Context, tenantID, account string) (int, bool) {
	if p == nil {
		return 0, false
	}
	return p.recordFailureWithPolicy(ctx, tenantID, account, p.resolvePolicy(ctx, tenantID))
}

func (p *LoginProtector) recordFailureWithPolicy(ctx context.Context, tenantID, account string, policy LoginSecurityPolicy) (int, bool) {
	if p == nil || policy.MaxAttempts <= 0 {
		return 0, false
	}
	key := buildLoginFailKey(tenantID, account)
	ttlSec := int(policy.LockDuration.Seconds())
	if ttlSec <= 0 {
		ttlSec = 60
	}
	now := time.Now()

	if r, err := pkgredis.GetRedis(); err == nil && r != nil {
		res, evalErr := r.ScriptRunCtx(ctx, incrLoginFailScript, []string{key}, strconv.Itoa(ttlSec))
		if evalErr == nil {
			if cnt, ok := res.(int64); ok {
				count := p.failStore().SyncRedisCount(key, int(cnt), policy.LockDuration, now)
				return count, count >= policy.MaxAttempts
			}
		}
	}

	count := p.failStore().RecordFallback(key, policy.LockDuration, now)
	return count, count >= policy.MaxAttempts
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
	p.failStore().Delete(key)
}

// UnlockAccounts 解除指定租户下账号列表的登录失败临时锁定状态，返回实际处于锁定状态并被解除的账号数。
func (p *LoginProtector) UnlockAccounts(ctx context.Context, tenantID string, accounts []string) int64 {
	if p == nil || len(accounts) == 0 {
		return 0
	}
	var (
		unlocked       int64
		policy         LoginSecurityPolicy
		policyResolved bool
	)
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
		if !policyResolved {
			policy = p.resolvePolicy(ctx, tenantID)
			policyResolved = true
		}
		wasLocked := p.isLockedWithPolicy(ctx, tenantID, acc, policy)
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
	return p.FormatLockMessageForTenant(ctx, tenant.FromTenant(ctx))
}

// FormatLockMessageForTenant 按目标租户当前生效策略与请求语言生成账号锁定提示。
func (p *LoginProtector) FormatLockMessageForTenant(ctx context.Context, tenantID string) string {
	return p.formatLockMessageWithPolicy(ctx, p.resolvePolicy(ctx, tenantID))
}

func (p *LoginProtector) formatLockMessageWithPolicy(ctx context.Context, policy LoginSecurityPolicy) string {
	minutes := int(policy.LockDuration.Minutes())
	if minutes <= 0 {
		return fmt.Sprintf(i18n.Text(ctx, "密码连续错误已达 %d 次，账号已临时锁定，请稍后再试", "Your account is temporarily locked after %d failed password attempts. Please try again later."), policy.MaxAttempts)
	}
	return fmt.Sprintf(i18n.Text(ctx, "密码连续错误已达 %d 次，账号已临时锁定 %d 分钟", "After %d failed password attempts, your account is temporarily locked for %d minutes."), policy.MaxAttempts, minutes)
}
