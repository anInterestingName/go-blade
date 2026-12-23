package handler

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-blade/api/events"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/mq"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/sse"
	"github.com/go-blade/services/gateway/internal/svc"
	golangjwt "github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc"
)

type logoutAuthRPCStub struct {
	authv1.AuthServiceClient
	calls int
}

func (s *logoutAuthRPCStub) AcceptLogoutChallenge(ctx context.Context, in *authv1.AcceptLogoutChallengeRequest, opts ...grpc.CallOption) (*authv1.AcceptLogoutChallengeResponse, error) {
	s.calls++
	return &authv1.AcceptLogoutChallengeResponse{
		RedirectTo: "https://issuer.example/logged_out?ch=" + in.GetLogoutChallenge(),
	}, nil
}

func TestHandleAcceptLogoutChallenge_AntiFloodAndTTLPreserved(t *testing.T) {
	mr, err := miniredis.Run()
	require.NoError(t, err)
	defer mr.Close()

	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	pkgredis.SetRedis(rds)
	defer pkgredis.SetRedis(nil)

	jwtHandler, err := jwt.NewJWTHandler("gateway-logout-hmac-secret", 30*time.Minute, 24*time.Hour, "blade")
	require.NoError(t, err)

	rsaPriv, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	jwksVal := jwt.NewJWKSAccessValidator("", "https://issuer.example/", "blade-api", time.Hour)
	jwksVal.SetRSAPublicKey("gw-rsa-1", &rsaPriv.PublicKey)

	broker := mq.NewMemoryBroker(mq.Config{Driver: mq.DriverMemory, ServiceName: "gw-logout-test"})
	defer func() { _ = broker.Close(context.Background()) }()
	revokedCh := make(chan events.SessionRevokedEvent, 4)
	require.NoError(t, broker.Subscribe(events.TopicSessionRevoked, func(_ context.Context, msg mq.Message) error {
		var ev events.SessionRevokedEvent
		if dErr := msg.DecodeJSON(&ev); dErr == nil {
			require.Equal(t, ev.TenantID, msg.TenantID)
			revokedCh <- ev
		}
		return nil
	}, mq.WithBroadcast()))

	rpcStub := &logoutAuthRPCStub{}
	sc := &svc.ServiceContext{
		AuthClient:     rpcStub,
		JWTHandler:     jwtHandler,
		TokenValidator: jwt.NewCompositeValidator(jwksVal, jwtHandler),
		MQBroker:       broker,
	}
	h := handleAcceptLogoutChallenge(sc)

	t.Run("rejects_garbage_tokens_without_blacklist_flood", func(t *testing.T) {
		mr.FlushAll()
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/blade-auth/oauth/logout", strings.NewReader(`{"access_token":"garbage.access.token","refresh_token":"garbage.refresh.token"}`))
		h(w, req)

		var resp response.Response[map[string]any]
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		require.NotEqual(t, 200, resp.Code)
		require.Empty(t, mr.Keys(), "unverified garbage tokens must not populate Redis blacklist")
		require.False(t, jwt.IsTokenRevoked(t.Context(), "garbage.access.token"))
		require.False(t, jwt.IsTokenRevoked(t.Context(), "garbage.refresh.token"))
	})

	t.Run("garbage_tokens_with_challenge_do_not_flood_blacklist", func(t *testing.T) {
		mr.FlushAll()
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/blade-auth/oauth/logout", strings.NewReader(`{"logout_challenge":"lo-1","access_token":"bad-access","refresh_token":"bad-refresh"}`))
		h(w, req)

		var resp response.Response[map[string]any]
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		require.Equal(t, 200, resp.Code)
		require.Equal(t, "https://issuer.example/logged_out?ch=lo-1", resp.Data["redirect_to"])
		_, hasRevoked := resp.Data["revoked"]
		require.False(t, hasRevoked)
		require.Empty(t, mr.Keys())
	})

	t.Run("preserves_refresh_token_ttl_and_rsa_access_ttl", func(t *testing.T) {
		mr.FlushAll()
		pair, err := jwtHandler.GenerateTokenCtx(t.Context(), jwt.TokenPayload{
			TenantID: "000000",
			UserID:   3001,
			Account:  "gw_user",
		})
		require.NoError(t, err)

		rsaTok := golangjwt.NewWithClaims(golangjwt.SigningMethodRS256, golangjwt.MapClaims{
			"iss": "https://issuer.example/",
			"aud": []string{"blade-api"},
			"sub": "000000:3001",
			"exp": time.Now().Add(6 * time.Hour).Unix(),
			"ext": map[string]any{
				"tenant_id": "000000",
				"user_id":   "3001",
				"category":  jwt.TokenTypeAccess,
			},
		})
		rsaTok.Header["kid"] = "gw-rsa-1"
		rsaRaw, err := rsaTok.SignedString(rsaPriv)
		require.NoError(t, err)

		body, err := json.Marshal(map[string]string{
			"access_token":  rsaRaw,
			"refresh_token": pair.RefreshToken,
		})
		require.NoError(t, err)

		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/blade-auth/oauth/logout", strings.NewReader(string(body)))
		h(w, req)

		var resp response.Response[map[string]any]
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		require.Equal(t, 200, resp.Code)
		require.Equal(t, true, resp.Data["revoked"])
		require.True(t, jwt.IsTokenRevoked(t.Context(), rsaRaw))
		require.True(t, jwt.IsTokenRevoked(t.Context(), pair.RefreshToken))

		var has6h, has24h bool
		for _, k := range mr.Keys() {
			ttl := mr.TTL(k)
			if ttl > 5*time.Hour && ttl <= 6*time.Hour {
				has6h = true
			}
			if ttl > 20*time.Hour && ttl <= 24*time.Hour {
				has24h = true
			}
		}
		require.True(t, has6h, "RSA access token blacklist TTL should preserve ~6h")
		require.True(t, has24h, "refresh token blacklist TTL should preserve ~24h instead of 2h overwrite")

		// 幂等重入登出不应覆盖已有黑名单 TTL
		w2 := httptest.NewRecorder()
		req2 := httptest.NewRequest(http.MethodPost, "/blade-auth/oauth/logout", strings.NewReader(string(body)))
		h(w2, req2)
		var resp2 response.Response[map[string]any]
		require.NoError(t, json.Unmarshal(w2.Body.Bytes(), &resp2))
		require.Equal(t, 200, resp2.Code)
		require.Equal(t, true, resp2.Data["revoked"])

		var stillHas24h bool
		for _, k := range mr.Keys() {
			if mr.TTL(k) > 20*time.Hour {
				stillHas24h = true
			}
		}
		require.True(t, stillHas24h, "idempotent logout must not overwrite existing blacklist TTL")

		select {
		case ev := <-revokedCh:
			require.Equal(t, "000000", ev.TenantID)
			require.Equal(t, events.ID(3001), ev.UserID)
			require.Equal(t, sessionTokenDigest(rsaRaw), ev.TokenDigest)
			require.Equal(t, "logout", ev.Reason)
			require.NotEmpty(t, ev.RevokedAt)
			require.NotEqual(t, rsaRaw, ev.TokenDigest)
		case <-time.After(time.Second):
			t.Fatal("expected TopicSessionRevoked event to be published on logout")
		}
	})
}

type failingPublishBroker struct {
	mq.Broker
	err error
}

func (f failingPublishBroker) Publish(context.Context, string, any, ...mq.PublishOption) error {
	return f.err
}

func TestPublishSessionRevoked_LocalSSEFallback(t *testing.T) {
	claims := &jwt.BladeClaims{
		TenantID:  "000000",
		UserID:    888,
		SessionID: "sess-fallback",
	}

	t.Run("nil_broker_disconnects_local_sse", func(t *testing.T) {
		hub := sse.NewHub()
		client, unreg := hub.RegisterWithSession("000000", 888, "sess-fallback")
		defer unreg()

		sc := &svc.ServiceContext{SSEHub: hub}
		publishSessionRevoked(t.Context(), sc, claims, "", "logout")
		require.Equal(t, 0, hub.ClientCount())
		select {
		case <-client.Done:
		default:
			t.Fatal("expected local SSE connection to be disconnected when MQBroker is nil")
		}
	})

	t.Run("publish_error_disconnects_local_sse", func(t *testing.T) {
		hub := sse.NewHub()
		client, unreg := hub.RegisterWithSession("000000", 888, "sess-fallback")
		defer unreg()

		sc := &svc.ServiceContext{
			SSEHub:   hub,
			MQBroker: failingPublishBroker{err: errors.New("redis down")},
		}
		publishSessionRevoked(t.Context(), sc, claims, "", "logout")
		require.Equal(t, 0, hub.ClientCount())
		select {
		case <-client.Done:
		default:
			t.Fatal("expected local SSE connection to be disconnected when MQBroker.Publish fails")
		}
	})
}
