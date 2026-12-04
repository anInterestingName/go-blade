// Package jwt 验证 Hydra 访问令牌与 ID Token 的安全边界。
package jwt

import (
	"crypto/rand"
	"crypto/rsa"
	"testing"
	"time"

	golangjwt "github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
)

func TestJWKSAccessPolicy(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	v := NewJWKSAccessValidator("", "https://issuer.example/", "blade-api", time.Hour)
	v.SetRSAPublicKey("access", &key.PublicKey)
	for _, name := range []string{"valid", "issuer", "audience", "expired", "missing-exp", "id-token", "subject", "missing-tenant", "refresh"} {
		t.Run(name, func(t *testing.T) {
			ext := map[string]any{"tenant_id": "100001", "user_id": "1123598821738675200", "category": TokenTypeAccess}
			claims := golangjwt.MapClaims{"iss": "https://issuer.example/", "aud": []string{"blade-api"}, "sub": "100001:1123598821738675200", "exp": time.Now().Add(time.Hour).Unix(), "ext": ext}
			switch name {
			case "issuer":
				claims["iss"] = "https://other.example/"
			case "audience":
				claims["aud"] = []string{"saber"}
			case "expired":
				claims["exp"] = time.Now().Add(-time.Hour).Unix()
			case "missing-exp":
				delete(claims, "exp")
			case "id-token":
				delete(ext, "category")
			case "subject":
				claims["sub"] = "100002:1123598821738675200"
			case "missing-tenant":
				delete(ext, "tenant_id")
			case "refresh":
				ext["category"] = TokenTypeRefresh
			}
			token := golangjwt.NewWithClaims(golangjwt.SigningMethodRS256, claims)
			token.Header["kid"] = "access"
			raw, err := token.SignedString(key)
			require.NoError(t, err)
			parsed, err := v.ValidateToken(t.Context(), raw)
			if name != "valid" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, 1123598821738675200, parsed.UserID)
			require.NoError(t, RevokeTokenWithClaims(t.Context(), raw, parsed))
			_, err = v.ValidateToken(t.Context(), raw)
			require.ErrorIs(t, err, ErrTokenRevoked)
		})
	}
}
