package jwt

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestJWKSValidator_LocalKey(t *testing.T) {
	// 1. 生成 RSA 测试密钥对
	privKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	kid := "test-key-id-1"
	validator := NewJWKSValidator("", time.Hour)
	validator.SetRSAPublicKey(kid, &privKey.PublicKey)

	// 2. 签发带 BladeClaims 与 kid 的 Token
	claims := BladeClaims{
		TenantID: "000000",
		UserID:   18821038102,
		DeptID:   1001,
		RoleName: "admin",
		Account:  "blade_admin",
		UserName: "管理员",
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    "http://localhost:4444/",
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
			IssuedAt:  jwt.NewNumericDate(time.Now()),
		},
	}

	token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	token.Header["kid"] = kid
	tokenStr, err := token.SignedString(privKey)
	require.NoError(t, err)

	// 3. 校验与解析
	parsedClaims, err := validator.ParseAndValidate(context.Background(), "Bearer "+tokenStr)
	assert.NoError(t, err)
	assert.Equal(t, "000000", parsedClaims.TenantID)
	assert.Equal(t, int64(18821038102), parsedClaims.UserID)
	assert.Equal(t, "blade_admin", parsedClaims.Account)

	// 4. 过期 Token 测试
	expiredClaims := claims
	expiredClaims.ExpiresAt = jwt.NewNumericDate(time.Now().Add(-time.Hour))
	expiredToken := jwt.NewWithClaims(jwt.SigningMethodRS256, expiredClaims)
	expiredToken.Header["kid"] = kid
	expiredTokenStr, err := expiredToken.SignedString(privKey)
	require.NoError(t, err)

	_, err = validator.ParseAndValidate(context.Background(), expiredTokenStr)
	assert.ErrorIs(t, err, ErrTokenExpired)
}

func TestJWKSValidator_RemoteFetch(t *testing.T) {
	privKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	kid := "remote-key-1"
	nStr := base64.RawURLEncoding.EncodeToString(privKey.N.Bytes())
	eBytes := big.NewInt(int64(privKey.E)).Bytes()
	eStr := base64.RawURLEncoding.EncodeToString(eBytes)

	// 模拟 Hydra JWKS 端点
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		jwks := JSONWebKeySet{
			Keys: []JSONWebKey{
				{
					Kty: "RSA",
					Kid: kid,
					Use: "sig",
					Alg: "RS256",
					N:   nStr,
					E:   eStr,
				},
			},
		}
		_ = json.NewEncoder(w).Encode(jwks)
	}))
	defer server.Close()

	validator := NewJWKSValidator(server.URL, time.Minute)

	claims := BladeClaims{
		TenantID: "000000",
		UserID:   999,
		Account:  "remote_user",
		RegisteredClaims: jwt.RegisteredClaims{
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Minute)),
		},
	}
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	token.Header["kid"] = kid
	tokenStr, err := token.SignedString(privKey)
	require.NoError(t, err)

	parsed, err := validator.ParseAndValidate(context.Background(), tokenStr)
	assert.NoError(t, err)
	assert.Equal(t, "remote_user", parsed.Account)

	// 测试 CompositeValidator 双模回退（JWKS + HMAC）
	hmacHandler, err := NewJWTHandler("composite-secret-key", time.Hour, 24*time.Hour, "blade")
	require.NoError(t, err)
	hmacRes, err := hmacHandler.GenerateToken(TokenPayload{
		TenantID: "000000",
		UserID:   777,
		Account:  "hmac_user",
	})
	require.NoError(t, err)

	composite := NewCompositeValidator(validator, hmacHandler)

	// 1) RSA JWKS Token 通过 CompositeValidator
	c1, err := composite.ValidateToken(context.Background(), tokenStr)
	require.NoError(t, err)
	assert.Equal(t, "remote_user", c1.Account)

	// 2) HMAC Token 自动回退并验签通过
	c2, err := composite.ValidateToken(context.Background(), hmacRes.AccessToken)
	require.NoError(t, err)
	assert.Equal(t, "hmac_user", c2.Account)

	// 3) RefreshToken 必须被拦截返回 ErrTokenTypeMismatch
	_, err = composite.ValidateToken(context.Background(), hmacRes.RefreshToken)
	assert.ErrorIs(t, err, ErrTokenTypeMismatch)
}

func TestJWKSValidator_SingleflightAndCooldown(t *testing.T) {
	privKey1, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	privKey2, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	var (
		mu       sync.RWMutex
		curKid   = "key-1"
		curKey   = &privKey1.PublicKey
		fetches  atomic.Int32
		gateOnce sync.Once
	)
	fetchStarted := make(chan struct{})
	releaseFetch := make(chan struct{})

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fetches.Add(1)
		gateOnce.Do(func() {
			close(fetchStarted)
			<-releaseFetch
		})
		mu.RLock()
		kid := curKid
		pub := curKey
		mu.RUnlock()

		nStr := base64.RawURLEncoding.EncodeToString(pub.N.Bytes())
		eStr := base64.RawURLEncoding.EncodeToString(big.NewInt(int64(pub.E)).Bytes())
		_ = json.NewEncoder(w).Encode(JSONWebKeySet{
			Keys: []JSONWebKey{{
				Kty: "RSA", Kid: kid, Use: "sig", Alg: "RS256", N: nStr, E: eStr,
			}},
		})
	}))
	defer server.Close()

	validator := NewJWKSValidator(server.URL, time.Hour)
	validator.SetRefreshCooldown(30 * time.Second)

	// 1. 并发缺失同一 kid 时，singleflight 必须合并为单次远程拉取。
	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pub, gErr := validator.GetKey(context.Background(), "key-1")
			if gErr == nil && pub == nil {
				gErr = ErrJWKSKeyNotFound
			}
			errs <- gErr
		}()
	}
	<-fetchStarted
	close(releaseFetch)
	wg.Wait()
	close(errs)

	for gErr := range errs {
		require.NoError(t, gErr)
	}
	require.Equal(t, int32(1), fetches.Load(), "concurrent GetKey should coalesce via singleflight")

	// 2. 冷却期内查询未知 kid 直接返回 ErrJWKSKeyNotFound，不穿透 Hydra。
	for i := 0; i < 10; i++ {
		_, gErr := validator.GetKey(context.Background(), "unknown-kid-flood")
		require.ErrorIs(t, gErr, ErrJWKSKeyNotFound)
	}
	require.Equal(t, int32(1), fetches.Load(), "unknown kid lookups within cooldown must not hit Hydra")

	// 3. 调整冷却期并轮换密钥，过冷却期后应触发新一轮拉取。
	validator.SetRefreshCooldown(20 * time.Millisecond)
	mu.Lock()
	curKid = "key-2"
	curKey = &privKey2.PublicKey
	mu.Unlock()

	time.Sleep(30 * time.Millisecond)
	pub2, err := validator.GetKey(context.Background(), "key-2")
	require.NoError(t, err)
	require.Equal(t, privKey2.PublicKey.N, pub2.N)
	require.Equal(t, int32(2), fetches.Load())
}

func TestNewJWKSValidator_DefaultPooledTransport(t *testing.T) {
	v := NewJWKSValidator("http://127.0.0.1:4444/.well-known/jwks.json", time.Minute)
	tr, ok := v.httpClient.Transport.(*http.Transport)
	require.True(t, ok)
	require.Equal(t, 64, tr.MaxIdleConnsPerHost)
	require.GreaterOrEqual(t, tr.MaxIdleConns, 128)
}
