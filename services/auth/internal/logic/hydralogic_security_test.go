package logic

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/glebarez/sqlite"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/jwt"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/hydra"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/go-blade/services/auth/internal/types"
	golangjwt "github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
)

type hydraSecurityStub struct {
	hydra.AdminClient
	loginAccepted   int
	consentAccepted int
	logoutAccepted  int
	lastLoginBody   hydra.AcceptLoginBody
	lastConsentBody hydra.AcceptConsentBody
}

func (s *hydraSecurityStub) GetLoginRequest(ctx context.Context, challenge string) (*hydra.LoginRequest, error) {
	return &hydra.LoginRequest{Challenge: challenge, Client: hydra.OAuth2Client{ClientID: "saber-spa"}}, nil
}

func (s *hydraSecurityStub) AcceptLoginRequest(ctx context.Context, challenge string, body hydra.AcceptLoginBody) (*hydra.RedirectResponse, error) {
	s.loginAccepted++
	s.lastLoginBody = body
	return &hydra.RedirectResponse{RedirectTo: "https://issuer.example/login-ok"}, nil
}

func (s *hydraSecurityStub) GetConsentRequest(ctx context.Context, challenge string) (*hydra.ConsentRequest, error) {
	return &hydra.ConsentRequest{
		Challenge:      challenge,
		Subject:        "100001:2",
		Client:         hydra.OAuth2Client{ClientID: "saber-spa"},
		RequestedScope: []string{"openid", "profile"},
	}, nil
}

func (s *hydraSecurityStub) AcceptConsentRequest(ctx context.Context, challenge string, body hydra.AcceptConsentBody) (*hydra.RedirectResponse, error) {
	s.consentAccepted++
	s.lastConsentBody = body
	return &hydra.RedirectResponse{RedirectTo: "https://issuer.example/consent-ok"}, nil
}

func (s *hydraSecurityStub) AcceptLogoutRequest(ctx context.Context, challenge string) (*hydra.RedirectResponse, error) {
	s.logoutAccepted++
	return &hydra.RedirectResponse{RedirectTo: "https://issuer.example/logout-ok"}, nil
}

func TestHydraRememberBounds_LoginAndConsent(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "hydra-remember.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&model.User{}, &model.Role{}))

	ctx := tenant.WithTenant(t.Context(), "100001")
	pwdHash, err := model.HashPassword("Secret#1234")
	require.NoError(t, err)
	require.NoError(t, db.WithContext(ctx).Create(&model.Role{ID: 10, TenantID: "100001", RoleName: "普通用户", RoleAlias: "user", Status: 1}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.User{
		ID:       2,
		TenantID: "100001",
		Account:  "reader",
		Password: pwdHash,
		Name:     "Reader",
		RoleID:   "10",
		Status:   1,
	}).Error)

	admin := &hydraSecurityStub{}
	svcCtx := &svc.ServiceContext{
		DB:          db,
		HydraClient: admin,
		Config: config.Config{
			Auth: config.AuthConfig{
				LegacyUserIdentity: true,
				AccessSecret:       "hydra-remember-test-secret-32bytes",
				AccessExpire:       3600,
				RefreshExpire:      86400,
				Issuer:             "blade",
			},
		},
	}
	l := NewHydraLogic(ctx, svcCtx)

	// 1. Login: 拒绝 Remember=true + RememberFor<=0 或 >86400
	for _, tc := range []struct {
		remember    bool
		rememberFor int64
	}{
		{true, 0},
		{true, -1},
		{true, 86401},
		{false, -1},
		{false, 86401},
	} {
		capPair, capErr := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
		require.NoError(t, capErr)
		_, err = l.AcceptLoginChallenge(&types.AcceptLoginChallengeReq{
			LoginChallenge: "lc-invalid",
			TenantID:       "100001",
			Account:        "reader",
			Password:       "Secret#1234",
			CaptchaKey:     capPair.Key,
			CaptchaCode:    capPair.Code,
			Remember:       tc.remember,
			RememberFor:    tc.rememberFor,
		})
		require.Error(t, err, "remember=%v rememberFor=%d should fail", tc.remember, tc.rememberFor)
	}
	require.Zero(t, admin.loginAccepted)

	// 2. Login: Remember=false 时强制清零 RememberFor；Remember=true 且边界 86400 放行
	cap1, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	_, err = l.AcceptLoginChallenge(&types.AcceptLoginChallengeReq{
		LoginChallenge: "lc-no-remember",
		TenantID:       "100001",
		Account:        "reader",
		Password:       "Secret#1234",
		CaptchaKey:     cap1.Key,
		CaptchaCode:    cap1.Code,
		Remember:       false,
		RememberFor:    3600,
	})
	require.NoError(t, err)
	require.False(t, admin.lastLoginBody.Remember)
	require.Zero(t, admin.lastLoginBody.RememberFor)

	cap2, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
	require.NoError(t, err)
	_, err = l.AcceptLoginChallenge(&types.AcceptLoginChallengeReq{
		LoginChallenge: "lc-remember-max",
		TenantID:       "100001",
		Account:        "reader",
		Password:       "Secret#1234",
		CaptchaKey:     cap2.Key,
		CaptchaCode:    cap2.Code,
		Remember:       true,
		RememberFor:    86400,
	})
	require.NoError(t, err)
	require.True(t, admin.lastLoginBody.Remember)
	require.EqualValues(t, 86400, admin.lastLoginBody.RememberFor)

	// 3. Consent: 拒绝 Remember=true + RememberFor<=0 或 >86400；Remember=false 强制清零 RememberFor
	for _, tc := range []struct {
		remember    bool
		rememberFor int64
	}{
		{true, 0},
		{true, -10},
		{true, 86401},
		{false, -1},
		{false, 86401},
	} {
		_, err = l.AcceptConsentChallenge(&types.AcceptConsentChallengeReq{
			ConsentChallenge: "cc-invalid",
			GrantScope:       []string{"openid"},
			Remember:         tc.remember,
			RememberFor:      tc.rememberFor,
		})
		require.Error(t, err, "consent remember=%v rememberFor=%d should fail", tc.remember, tc.rememberFor)
	}
	require.Zero(t, admin.consentAccepted)

	_, err = l.AcceptConsentChallenge(&types.AcceptConsentChallengeReq{
		ConsentChallenge: "cc-no-remember",
		GrantScope:       []string{"openid"},
		Remember:         false,
		RememberFor:      7200,
	})
	require.NoError(t, err)
	require.False(t, admin.lastConsentBody.Remember)
	require.Zero(t, admin.lastConsentBody.RememberFor)

	_, err = l.AcceptConsentChallenge(&types.AcceptConsentChallengeReq{
		ConsentChallenge: "cc-remember-max",
		GrantScope:       []string{"openid"},
		Remember:         true,
		RememberFor:      86400,
	})
	require.NoError(t, err)
	require.True(t, admin.lastConsentBody.Remember)
	require.EqualValues(t, 86400, admin.lastConsentBody.RememberFor)
}

func TestHydraLogout_AntiFloodAndRSATTLPreserved(t *testing.T) {
	mr, err := miniredis.Run()
	require.NoError(t, err)
	defer mr.Close()

	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	pkgredis.SetRedis(rds)
	defer pkgredis.SetRedis(nil)

	jwtHandler, err := jwt.NewJWTHandler("hydra-logout-hmac-secret", 30*time.Minute, 24*time.Hour, "blade")
	require.NoError(t, err)

	rsaPriv, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	jwksVal := jwt.NewJWKSAccessValidator("", "https://issuer.example/", "blade-api", time.Hour)
	jwksVal.SetRSAPublicKey("rsa-k1", &rsaPriv.PublicKey)

	svcCtx := &svc.ServiceContext{
		JWTHandler:     jwtHandler,
		TokenValidator: jwt.NewCompositeValidator(jwksVal, jwtHandler),
		HydraClient:    &hydraSecurityStub{},
	}
	l := NewHydraLogic(t.Context(), svcCtx)

	// 1. 垃圾字符串不得写入黑名单
	_, err = l.AcceptLogoutChallenge(&types.AcceptLogoutChallengeReq{
		AccessToken:  "not-a-valid-jwt-garbage",
		RefreshToken: "also-garbage-refresh-token",
	})
	require.Error(t, err)
	require.Empty(t, mr.Keys(), "unverified garbage tokens must not be written to Redis blacklist")
	require.False(t, jwt.IsTokenRevoked(t.Context(), "not-a-valid-jwt-garbage"))
	require.False(t, jwt.IsTokenRevoked(t.Context(), "also-garbage-refresh-token"))

	// 2. RSA Access Token 通过 TokenValidator 解析 exp（8h）
	rsaClaims := golangjwt.MapClaims{
		"iss": "https://issuer.example/",
		"aud": []string{"blade-api"},
		"sub": "100001:1001",
		"exp": time.Now().Add(8 * time.Hour).Unix(),
		"ext": map[string]any{
			"tenant_id": "100001",
			"user_id":   "1001",
			"category":  jwt.TokenTypeAccess,
		},
	}
	rsaTok := golangjwt.NewWithClaims(golangjwt.SigningMethodRS256, rsaClaims)
	rsaTok.Header["kid"] = "rsa-k1"
	rsaRaw, err := rsaTok.SignedString(rsaPriv)
	require.NoError(t, err)

	respRSA, err := l.AcceptLogoutChallenge(&types.AcceptLogoutChallengeReq{AccessToken: rsaRaw})
	require.NoError(t, err)
	require.True(t, respRSA.Revoked)
	require.True(t, jwt.IsTokenRevoked(t.Context(), rsaRaw))

	// 检查 RSA 令牌 TTL 应接近 8h（远大于默认 2h），且幂等再次登出不得把 TTL 覆写为 2h
	var rsaRedisKey string
	for _, k := range mr.Keys() {
		rsaRedisKey = k
	}
	require.NotEmpty(t, rsaRedisKey)
	ttlBefore := mr.TTL(rsaRedisKey)
	require.Greater(t, ttlBefore, 6*time.Hour)

	respRSAAgain, err := l.AcceptLogoutChallenge(&types.AcceptLogoutChallengeReq{AccessToken: rsaRaw})
	require.NoError(t, err)
	require.True(t, respRSAAgain.Revoked)
	require.Greater(t, mr.TTL(rsaRedisKey), 6*time.Hour)

	// 3. HMAC Refresh Token（24h）吊销后保留完整 24h TTL，不被截断为 2h
	mr.FlushAll()
	pair, err := jwtHandler.GenerateTokenCtx(t.Context(), jwt.TokenPayload{
		TenantID: "100001",
		UserID:   1002,
		Account:  "refresh-user",
	})
	require.NoError(t, err)

	respRefresh, err := l.AcceptLogoutChallenge(&types.AcceptLogoutChallengeReq{RefreshToken: pair.RefreshToken})
	require.NoError(t, err)
	require.True(t, respRefresh.Revoked)
	require.True(t, jwt.IsTokenRevoked(t.Context(), pair.RefreshToken))

	var refreshBlacklistTTL time.Duration
	for _, k := range mr.Keys() {
		if mr.TTL(k) > 2*time.Hour {
			refreshBlacklistTTL = mr.TTL(k)
		}
	}
	require.Greater(t, refreshBlacklistTTL, 20*time.Hour, "refresh token blacklist TTL must not be truncated to 2h")
}
