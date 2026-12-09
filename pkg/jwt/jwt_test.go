package jwt

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/golang-jwt/jwt/v5"
	"github.com/redis/go-redis/v9"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

func TestJWT(t *testing.T) {
	handler, err := NewJWTHandler("secret-key-123456", 2*time.Hour, 24*time.Hour, "blade")
	if err != nil {
		t.Fatalf("new jwt handler failed: %v", err)
	}

	// 使用超过 JS MAX_SAFE_INTEGER (9007199254740991) 的雪花 ID 验证精度不丢失
	largeSnowflakeID := int64(9007199254740993)

	payload := TokenPayload{
		TenantID: "000000",
		UserID:   largeSnowflakeID,
		DeptID:   largeSnowflakeID,
		Account:  "admin",
		UserName: "系统管理员",
		RoleName: "administrator",
	}

	res, err := handler.GenerateToken(payload)
	if err != nil {
		t.Fatalf("generate token failed: %v", err)
	}

	if res.AccessToken == "" || res.RefreshToken == "" {
		t.Fatal("empty access or refresh token")
	}

	// 1. 验证 AccessToken 正常解析及雪花 ID JSON 序列化为 string
	claims, err := handler.ParseToken(res.AccessToken)
	if err != nil {
		t.Fatalf("parse token failed: %v", err)
	}
	if claims.TenantID != "000000" || claims.UserID != largeSnowflakeID || claims.Account != "admin" {
		t.Fatalf("claims content mismatch: %+v", claims)
	}
	if claims.Category != TokenTypeAccess {
		t.Fatalf("expected category access_token, got %s", claims.Category)
	}

	claimsJSON, err := json.Marshal(claims)
	if err != nil {
		t.Fatalf("marshal claims failed: %v", err)
	}
	var rawMap map[string]any
	if err := json.Unmarshal(claimsJSON, &rawMap); err != nil {
		t.Fatalf("unmarshal raw claims map failed: %v", err)
	}
	if uidStr, ok := rawMap["user_id"].(string); !ok || uidStr != "9007199254740993" {
		t.Fatalf("expected user_id serialized as string '9007199254740993', got %T: %v", rawMap["user_id"], rawMap["user_id"])
	}

	// 2. 验证拿 RefreshToken 请求 ParseToken 会被拦截
	_, err = handler.ParseToken(res.RefreshToken)
	if err != ErrTokenTypeMismatch {
		t.Fatalf("expected ErrTokenTypeMismatch when passing refresh token to ParseToken, got: %v", err)
	}

	// 3. 验证 ParseRefreshToken 可以成功解析 RefreshToken
	refreshClaims, err := handler.ParseRefreshToken(res.RefreshToken)
	if err != nil {
		t.Fatalf("parse refresh token failed: %v", err)
	}
	if refreshClaims.Account != "admin" || refreshClaims.Category != TokenTypeRefresh {
		t.Fatalf("unexpected refresh claims: %+v", refreshClaims)
	}

	// 4. 验证令牌轮换 RefreshToken（首次轮换成功）
	newRes, err := handler.RefreshToken(res.RefreshToken)
	if err != nil {
		t.Fatalf("refresh token exchange failed: %v", err)
	}
	if newRes.AccessToken == "" || newRes.RefreshToken == "" {
		t.Fatal("new tokens must not be empty")
	}
	newClaims, err := handler.ParseToken(newRes.AccessToken)
	if err != nil {
		t.Fatalf("parse new access token failed: %v", err)
	}
	if newClaims.UserID != largeSnowflakeID {
		t.Fatalf("expected user id %d, got %d", largeSnowflakeID, newClaims.UserID)
	}

	// 5. 验证旧 RefreshToken 重放攻击拦截（已被消费的 RefreshToken 再次调用必须失败）
	_, err = handler.RefreshToken(res.RefreshToken)
	if err != ErrRefreshTokenRevoked {
		t.Fatalf("expected ErrRefreshTokenRevoked on replay of old refresh token, got: %v", err)
	}

	// 6. 验证新签发的 RefreshToken 可以正常继续轮换一次
	secondRes, err := handler.RefreshToken(newRes.RefreshToken)
	if err != nil || secondRes.AccessToken == "" {
		t.Fatalf("expected new refresh token to succeed once, got err: %v", err)
	}

	// 7. 边界校验：密钥为空报错
	_, err = NewJWTHandler("", time.Hour, time.Hour, "")
	if err != ErrEmptyTokenSecret {
		t.Fatalf("expected ErrEmptyTokenSecret, got %v", err)
	}

	// 8. 大小写不敏感 Bearer 前缀解析（如 "BEARER <token>"、"bEaReR <token>"）
	for _, prefix := range []string{"Bearer ", "bearer ", "BEARER ", "bEaReR   "} {
		parsed, pErr := handler.ParseToken(prefix + secondRes.AccessToken)
		if pErr != nil || parsed.UserID != largeSnowflakeID {
			t.Fatalf("expected case-insensitive prefix %q to parse successfully, got err: %v", prefix, pErr)
		}
	}
}

func TestTokenBlacklist_RevokeAndIntercept(t *testing.T) {
	ctx := context.Background()
	handler, err := NewJWTHandler("secret-key-blacklist-test", time.Hour, 24*time.Hour, "blade")
	if err != nil {
		t.Fatalf("new jwt handler failed: %v", err)
	}

	// 1. 内存模式下签发与吊销验证
	pkgredis.SetRedis(nil)
	res, err := handler.GenerateTokenCtx(ctx, TokenPayload{
		TenantID: "000000",
		UserID:   10086,
		Account:  "revoke_user",
		UserName: "测试吊销用户",
	})
	if err != nil {
		t.Fatalf("generate token failed: %v", err)
	}

	claims, err := handler.ParseToken(res.AccessToken)
	if err != nil {
		t.Fatalf("expected valid token before revocation, got: %v", err)
	}

	if IsTokenRevoked(ctx, res.AccessToken) {
		t.Fatal("token should not be revoked yet")
	}

	// 使用 RevokeTokenWithClaims 主动吊销 AccessToken
	if err := RevokeTokenWithClaims(ctx, "Bearer "+res.AccessToken, claims); err != nil {
		t.Fatalf("RevokeTokenWithClaims failed: %v", err)
	}

	if !IsTokenRevoked(ctx, res.AccessToken) {
		t.Fatal("expected IsTokenRevoked to return true after revocation")
	}

	// 再次调用 ParseToken 必须返回 ErrTokenRevoked
	if _, err := handler.ParseToken(res.AccessToken); err != ErrTokenRevoked {
		t.Fatalf("expected ErrTokenRevoked on ParseToken, got: %v", err)
	}

	// 吊销 RefreshToken 后再次 RefreshToken 必须返回 ErrTokenRevoked
	if err := RevokeToken(ctx, res.RefreshToken, time.Minute); err != nil {
		t.Fatalf("RevokeToken on refresh token failed: %v", err)
	}
	if _, err := handler.RefreshTokenCtx(ctx, res.RefreshToken); err != ErrTokenRevoked {
		t.Fatalf("expected ErrTokenRevoked on RefreshToken, got: %v", err)
	}

	// 2. Redis + JWKSValidator + CompositeValidator 吊销拦截验证
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("start miniredis failed: %v", err)
	}
	defer mr.Close()

	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	pkgredis.SetRedis(rds)
	defer pkgredis.SetRedis(nil)

	rsaPriv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key failed: %v", err)
	}
	jwksVal := NewJWKSValidator("", time.Hour)
	jwksVal.SetRSAPublicKey("k1", &rsaPriv.PublicKey)

	rsaClaims := BladeClaims{
		TenantID: "000000",
		UserID:   20086,
		Account:  "jwks_user",
		Category: TokenTypeAccess,
		RegisteredClaims: jwt.RegisteredClaims{
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
		},
	}
	rsaTok := jwt.NewWithClaims(jwt.SigningMethodRS256, rsaClaims)
	rsaTok.Header["kid"] = "k1"
	rsaTokenStr, err := rsaTok.SignedString(rsaPriv)
	if err != nil {
		t.Fatalf("sign rsa token failed: %v", err)
	}

	comp := NewCompositeValidator(jwksVal, handler)
	if _, err := comp.ValidateToken(ctx, rsaTokenStr); err != nil {
		t.Fatalf("expected valid rsa token before revocation, got: %v", err)
	}

	if err := RevokeToken(ctx, rsaTokenStr, 10*time.Minute); err != nil {
		t.Fatalf("RevokeToken for rsa token failed: %v", err)
	}

	if _, err := jwksVal.ParseTokenWithContext(ctx, rsaTokenStr); err != ErrTokenRevoked {
		t.Fatalf("expected ErrTokenRevoked from JWKSValidator.ParseTokenWithContext, got: %v", err)
	}
	if _, err := comp.ValidateToken(ctx, rsaTokenStr); err != ErrTokenRevoked {
		t.Fatalf("expected ErrTokenRevoked from CompositeValidator.ValidateToken, got: %v", err)
	}
}

func resetTestMemBlacklist(maxSize int) {
	blacklistMu.Lock()
	memBlacklist = make(map[string]time.Time)
	memBlacklistMaxSize = maxSize
	memBlacklistWriteOps = 0
	hasMemBlacklist.Store(false)
	blacklistMu.Unlock()
}

func memBlacklistLen() int {
	blacklistMu.RLock()
	defer blacklistMu.RUnlock()
	return len(memBlacklist)
}

func TestTokenBlacklist_RedisModeDoesNotWriteMemBlacklist(t *testing.T) {
	resetTestMemBlacklist(defaultMemBlacklistMaxEntries)
	t.Cleanup(func() { resetTestMemBlacklist(defaultMemBlacklistMaxEntries) })

	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("start miniredis failed: %v", err)
	}
	defer mr.Close()

	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	pkgredis.SetRedis(rds)
	defer pkgredis.SetRedis(nil)

	ctx := context.Background()
	for i := 0; i < 10; i++ {
		tok := fmt.Sprintf("redis-only-token-%d", i)
		if err := RevokeToken(ctx, tok, 5*time.Minute); err != nil {
			t.Fatalf("RevokeToken failed: %v", err)
		}
		if !IsTokenRevoked(ctx, tok) {
			t.Fatalf("expected token %d to be revoked in Redis", i)
		}
	}

	if got := memBlacklistLen(); got != 0 {
		t.Fatalf("expected memBlacklist to remain empty in Redis mode, got %d entries", got)
	}
}

func TestTokenBlacklist_MemoryFallbackLazyExpireAndBoundedEviction(t *testing.T) {
	pkgredis.SetRedis(nil)
	resetTestMemBlacklist(3)
	t.Cleanup(func() { resetTestMemBlacklist(defaultMemBlacklistMaxEntries) })

	ctx := context.Background()

	// 1. 写入即将过期的令牌后，在后续写入时惰性清理已过期条目
	for i := 0; i < 3; i++ {
		if err := RevokeToken(ctx, fmt.Sprintf("short-%d", i), 15*time.Millisecond); err != nil {
			t.Fatalf("RevokeToken short failed: %v", err)
		}
	}
	time.Sleep(30 * time.Millisecond)

	if err := RevokeToken(ctx, "fresh-1", time.Minute); err != nil {
		t.Fatalf("RevokeToken fresh-1 failed: %v", err)
	}
	if got := memBlacklistLen(); got != 1 {
		t.Fatalf("expected expired entries to be lazily purged leaving 1 entry, got %d", got)
	}

	// 2. 达到容量上限时，优先淘汰最早过期条目，保证内存字典严格有界
	if err := RevokeToken(ctx, "fresh-soon", 2*time.Second); err != nil {
		t.Fatalf("RevokeToken fresh-soon failed: %v", err)
	}
	if err := RevokeToken(ctx, "fresh-later", 10*time.Minute); err != nil {
		t.Fatalf("RevokeToken fresh-later failed: %v", err)
	}
	if err := RevokeToken(ctx, "fresh-newest", 20*time.Minute); err != nil {
		t.Fatalf("RevokeToken fresh-newest failed: %v", err)
	}

	if got := memBlacklistLen(); got != 3 {
		t.Fatalf("expected bounded memBlacklist size 3, got %d", got)
	}
	if IsTokenRevoked(ctx, "fresh-soon") {
		t.Fatal("expected earliest-expiring entry fresh-soon to be evicted when capacity reached")
	}
	if !IsTokenRevoked(ctx, "fresh-1") || !IsTokenRevoked(ctx, "fresh-later") || !IsTokenRevoked(ctx, "fresh-newest") {
		t.Fatal("expected longer-lived entries to remain in memBlacklist")
	}
}

func TestRefreshJTI_RedisModeNoLocalWriteAndFailClosed(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("start miniredis failed: %v", err)
	}
	defer mr.Close()

	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	pkgredis.SetRedis(rds)
	defer pkgredis.SetRedis(nil)

	handler, err := NewJWTHandler("refresh-jti-redis-secret", time.Hour, 24*time.Hour, "blade")
	if err != nil {
		t.Fatalf("new jwt handler failed: %v", err)
	}

	ctx := context.Background()
	res, err := handler.GenerateTokenCtx(ctx, TokenPayload{
		TenantID: "000000",
		UserID:   1001,
		Account:  "redis_user",
	})
	if err != nil {
		t.Fatalf("generate token failed: %v", err)
	}

	// Redis 模式下 storeRefreshJTI 不得双写本地 activeRefreshJTI。
	handler.mu.Lock()
	localLen := len(handler.activeRefreshJTI)
	handler.mu.Unlock()
	if localLen != 0 {
		t.Fatalf("expected activeRefreshJTI to stay empty in Redis mode, got %d entries", localLen)
	}

	refreshed, err := handler.RefreshTokenCtx(ctx, res.RefreshToken)
	if err != nil {
		t.Fatalf("first refresh failed: %v", err)
	}
	if _, err := handler.RefreshTokenCtx(ctx, res.RefreshToken); err != ErrRefreshTokenRevoked {
		t.Fatalf("expected ErrRefreshTokenRevoked on replay, got: %v", err)
	}

	// 即使本地存在残留记录，Redis 已启用但 EvalCtx 失败时必须 Fail-Closed 拒绝刷新。
	refreshClaims, err := handler.ParseRefreshTokenCtx(ctx, refreshed.RefreshToken)
	if err != nil {
		t.Fatalf("parse refresh token failed: %v", err)
	}
	handler.mu.Lock()
	handler.activeRefreshJTI[refreshClaims.ID] = time.Now().Add(time.Hour)
	handler.mu.Unlock()

	mr.Close()

	if _, err := handler.RefreshTokenCtx(ctx, refreshed.RefreshToken); err != ErrRefreshTokenRevoked {
		t.Fatalf("expected fail-closed ErrRefreshTokenRevoked when Redis fails, got: %v", err)
	}
}

func TestRefreshJTI_MemoryFallbackLazyExpireAndBoundedEviction(t *testing.T) {
	pkgredis.SetRedis(nil)

	handler, err := NewJWTHandler("refresh-jti-mem-secret", time.Hour, 24*time.Hour, "blade")
	if err != nil {
		t.Fatalf("new jwt handler failed: %v", err)
	}
	handler.refreshJTIMaxSize = 3

	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := handler.storeRefreshJTI(ctx, fmt.Sprintf("short-jti-%d", i), 1, 15*time.Millisecond); err != nil {
			t.Fatalf("storeRefreshJTI short failed: %v", err)
		}
	}
	time.Sleep(30 * time.Millisecond)

	if err := handler.storeRefreshJTI(ctx, "fresh-jti-1", 1, time.Minute); err != nil {
		t.Fatalf("storeRefreshJTI fresh-jti-1 failed: %v", err)
	}
	handler.mu.Lock()
	gotLen := len(handler.activeRefreshJTI)
	handler.mu.Unlock()
	if gotLen != 1 {
		t.Fatalf("expected expired JTI entries to be lazily purged leaving 1 entry, got %d", gotLen)
	}

	if err := handler.storeRefreshJTI(ctx, "fresh-jti-soon", 1, 2*time.Second); err != nil {
		t.Fatalf("storeRefreshJTI fresh-jti-soon failed: %v", err)
	}
	if err := handler.storeRefreshJTI(ctx, "fresh-jti-later", 1, 10*time.Minute); err != nil {
		t.Fatalf("storeRefreshJTI fresh-jti-later failed: %v", err)
	}
	if err := handler.storeRefreshJTI(ctx, "fresh-jti-newest", 1, 20*time.Minute); err != nil {
		t.Fatalf("storeRefreshJTI fresh-jti-newest failed: %v", err)
	}

	handler.mu.Lock()
	gotLen = len(handler.activeRefreshJTI)
	handler.mu.Unlock()
	if gotLen != 3 {
		t.Fatalf("expected bounded activeRefreshJTI size 3, got %d", gotLen)
	}
	if handler.consumeRefreshJTI(ctx, "fresh-jti-soon") {
		t.Fatal("expected earliest-expiring JTI fresh-jti-soon to be evicted")
	}
	for _, id := range []string{"fresh-jti-1", "fresh-jti-later", "fresh-jti-newest"} {
		if !handler.consumeRefreshJTI(ctx, id) {
			t.Fatalf("expected JTI %s to remain consumable", id)
		}
	}
}

func TestRevokeRefreshToken_PreservesRefreshTTLAndParseRefreshTokenCtx(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("start miniredis failed: %v", err)
	}
	defer mr.Close()

	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	pkgredis.SetRedis(rds)
	defer pkgredis.SetRedis(nil)

	handler, err := NewJWTHandler("refresh-ttl-secret", 10*time.Minute, 24*time.Hour, "blade")
	if err != nil {
		t.Fatalf("new jwt handler failed: %v", err)
	}

	ctx := context.Background()
	res, err := handler.GenerateTokenCtx(ctx, TokenPayload{
		TenantID: "000000",
		UserID:   2002,
		Account:  "ttl_user",
	})
	if err != nil {
		t.Fatalf("generate token failed: %v", err)
	}

	if err := handler.RevokeRefreshToken(ctx, res.RefreshToken); err != nil {
		t.Fatalf("RevokeRefreshToken failed: %v", err)
	}

	ttl := mr.TTL(tokenBlacklistKey(res.RefreshToken))
	if ttl <= DefaultRevokeTTL || ttl > 24*time.Hour {
		t.Fatalf("expected blacklist TTL near 24h (>%v), got %v", DefaultRevokeTTL, ttl)
	}

	if _, err := handler.ParseRefreshTokenCtx(ctx, res.RefreshToken); err != ErrTokenRevoked {
		t.Fatalf("expected ErrTokenRevoked from ParseRefreshTokenCtx, got: %v", err)
	}
}

type redisGetCountHook struct {
	gets atomic.Int64
}

func (h *redisGetCountHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *redisGetCountHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *redisGetCountHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "get" {
			h.gets.Add(1)
		}
		return next(ctx, cmd)
	}
}

func TestTokenBlacklist_RedisGetCountVerifyBeforeBlacklistLookup(t *testing.T) {
	resetTestMemBlacklist(defaultMemBlacklistMaxEntries)
	t.Cleanup(func() { resetTestMemBlacklist(defaultMemBlacklistMaxEntries) })

	mr := miniredis.RunT(t)
	hook := &redisGetCountHook{}
	rds, err := zeroredis.NewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	}, zeroredis.WithHook(hook))
	if err != nil {
		t.Fatalf("new redis failed: %v", err)
	}
	pkgredis.SetRedis(rds)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	hmacHandler, err := NewJWTHandler("get-count-hmac-secret", time.Hour, 24*time.Hour, "blade")
	if err != nil {
		t.Fatalf("new jwt handler failed: %v", err)
	}
	otherHMAC, err := NewJWTHandler("other-hmac-secret", time.Hour, 24*time.Hour, "blade")
	if err != nil {
		t.Fatalf("new other jwt handler failed: %v", err)
	}

	rsaPriv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key failed: %v", err)
	}
	otherPriv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate other rsa key failed: %v", err)
	}
	jwksVal := NewJWKSValidator("", time.Hour)
	jwksVal.SetRSAPublicKey("k1", &rsaPriv.PublicKey)

	comp := NewCompositeValidator(jwksVal, hmacHandler)
	ctx := context.Background()

	// 构造各类无效/伪造/过期/错类型令牌
	hmacPair, err := hmacHandler.GenerateTokenCtx(ctx, TokenPayload{TenantID: "000000", UserID: 101, Account: "u1"})
	if err != nil {
		t.Fatalf("generate hmac token failed: %v", err)
	}
	forgedHMACPair, err := otherHMAC.GenerateTokenCtx(ctx, TokenPayload{TenantID: "000000", UserID: 102, Account: "u2"})
	if err != nil {
		t.Fatalf("generate forged hmac token failed: %v", err)
	}
	expiredHMAC, err := NewJWTHandler("get-count-hmac-secret", -time.Minute, 24*time.Hour, "blade")
	if err != nil {
		t.Fatalf("new expired hmac handler failed: %v", err)
	}
	expiredHMACPair, err := expiredHMAC.GenerateTokenCtx(ctx, TokenPayload{TenantID: "000000", UserID: 103, Account: "u3"})
	if err != nil {
		t.Fatalf("generate expired hmac token failed: %v", err)
	}

	validRSATok := jwt.NewWithClaims(jwt.SigningMethodRS256, BladeClaims{
		TenantID: "000000",
		UserID:   201,
		Account:  "rsa_user",
		Category: TokenTypeAccess,
		RegisteredClaims: jwt.RegisteredClaims{
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
		},
	})
	validRSATok.Header["kid"] = "k1"
	validRSAStr, err := validRSATok.SignedString(rsaPriv)
	if err != nil {
		t.Fatalf("sign valid rsa failed: %v", err)
	}

	forgedRSATok := jwt.NewWithClaims(jwt.SigningMethodRS256, BladeClaims{
		TenantID: "000000",
		UserID:   202,
		Category: TokenTypeAccess,
		RegisteredClaims: jwt.RegisteredClaims{
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
		},
	})
	forgedRSATok.Header["kid"] = "k1"
	forgedRSAStr, err := forgedRSATok.SignedString(otherPriv)
	if err != nil {
		t.Fatalf("sign forged rsa failed: %v", err)
	}

	// 1. 垃圾/伪造/过期/RefreshToken 访问接入接口时必须触发 0 次 Redis GET
	hook.gets.Store(0)
	invalidInputs := []string{
		"",
		"Bearer ",
		"Bearer garbage.token.value",
		"not-even-a-jwt",
		"Bearer " + forgedHMACPair.AccessToken,
		"Bearer " + expiredHMACPair.AccessToken,
		"Bearer " + hmacPair.RefreshToken,
		"Bearer " + forgedRSAStr,
	}
	for _, tok := range invalidInputs {
		if _, err := comp.ValidateToken(ctx, tok); err == nil {
			t.Fatalf("expected error for invalid token %q", tok)
		}
		if _, err := jwksVal.ParseAndValidate(ctx, tok); err == nil {
			t.Fatalf("expected error from jwksVal for %q", tok)
		}
		if _, err := hmacHandler.ParseTokenCtx(ctx, tok); err == nil {
			t.Fatalf("expected error from hmacHandler for %q", tok)
		}
	}
	if _, err := hmacHandler.ParseRefreshTokenCtx(ctx, "Bearer garbage.refresh.token"); err == nil {
		t.Fatal("expected error for garbage refresh token")
	}
	if got := hook.gets.Load(); got != 0 {
		t.Fatalf("expected 0 Redis GET calls for invalid/forged tokens, got %d", got)
	}

	// 2. 有效 JWKS Token 通过 CompositeValidator 仅触发 1 次 Redis GET
	hook.gets.Store(0)
	if _, err := comp.ValidateToken(ctx, "Bearer "+validRSAStr); err != nil {
		t.Fatalf("expected valid RSA token, got: %v", err)
	}
	if got := hook.gets.Load(); got != 1 {
		t.Fatalf("expected exactly 1 Redis GET for valid RSA token via CompositeValidator, got %d", got)
	}

	// 3. 有效 HMAC Token 通过 CompositeValidator（先 JWKS 失败再 HMAC 成功）仅触发 1 次 Redis GET
	hook.gets.Store(0)
	if _, err := comp.ValidateToken(ctx, "Bearer "+hmacPair.AccessToken); err != nil {
		t.Fatalf("expected valid HMAC token, got: %v", err)
	}
	if got := hook.gets.Load(); got != 1 {
		t.Fatalf("expected exactly 1 Redis GET for valid HMAC token via CompositeValidator, got %d", got)
	}

	// 4. 单独调用 JWKSValidator / JWTHandler 有效令牌各触发 1 次 Redis GET
	hook.gets.Store(0)
	if _, err := jwksVal.ParseAndValidate(ctx, validRSAStr); err != nil {
		t.Fatalf("expected valid RSA token from jwksVal, got: %v", err)
	}
	if _, err := hmacHandler.ParseTokenCtx(ctx, hmacPair.AccessToken); err != nil {
		t.Fatalf("expected valid HMAC token from hmacHandler, got: %v", err)
	}
	if _, err := hmacHandler.ParseRefreshTokenCtx(ctx, hmacPair.RefreshToken); err != nil {
		t.Fatalf("expected valid refresh token from hmacHandler, got: %v", err)
	}
	if got := hook.gets.Load(); got != 3 {
		t.Fatalf("expected 3 total Redis GET calls for 3 direct valid calls, got %d", got)
	}

	// 5. 吊销后仍仅触发 1 次 Redis GET 并返回 ErrTokenRevoked
	if err := RevokeToken(ctx, hmacPair.AccessToken, time.Minute); err != nil {
		t.Fatalf("RevokeToken failed: %v", err)
	}
	hook.gets.Store(0)
	if _, err := comp.ValidateToken(ctx, hmacPair.AccessToken); err != ErrTokenRevoked {
		t.Fatalf("expected ErrTokenRevoked, got: %v", err)
	}
	if got := hook.gets.Load(); got != 1 {
		t.Fatalf("expected 1 Redis GET for revoked valid token, got %d", got)
	}
}
