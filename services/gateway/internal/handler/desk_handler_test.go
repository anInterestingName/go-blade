package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	deskv1 "github.com/go-blade/api/proto/desk/v1"
	"github.com/go-blade/pkg/jwt"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/sse"
	"github.com/go-blade/services/gateway/internal/svc"
	golangjwt "github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSessionTokenDigestAndKeyResolution(t *testing.T) {
	raw := "secret.jwt.token.value"
	d1 := sessionTokenDigest("Bearer " + raw)
	d2 := sessionTokenDigest("bearer " + raw)
	d3 := sessionTokenDigest(raw)
	require.Len(t, d1, 32)
	assert.Equal(t, d1, d2)
	assert.Equal(t, d1, d3)
	assert.NotContains(t, d1, raw)
	assert.Empty(t, sessionTokenDigest(""))
	assert.Empty(t, sessionTokenDigest("Bearer   "))

	req := httptest.NewRequest(http.MethodGet, "/blade-realtime/stream", nil)
	req.Header.Set(pkgmiddleware.HeaderBladeAuth, "Bearer "+raw)

	// 无 SessionID 时使用令牌截断摘要
	assert.Equal(t, d1, resolveSSESessionKey(req, &jwt.BladeClaims{TenantID: "t1", UserID: 1}))
	// 有 SessionID 时优先使用 SessionID
	assert.Equal(t, "sess-123", resolveSSESessionKey(req, &jwt.BladeClaims{TenantID: "t1", UserID: 1, SessionID: "sess-123"}))
}

func TestHandleNoticeSSEStream_LifetimeAndSessionBinding(t *testing.T) {
	hub := sse.NewHub(sse.WithHeartbeatInterval(time.Hour))
	svcCtx := &svc.ServiceContext{SSEHub: hub}
	h := handleNoticeSSEStream(svcCtx)

	t.Run("caps_deadline_at_claims_expiry_when_shorter_than_30m", func(t *testing.T) {
		exp := time.Now().Add(120 * time.Millisecond)
		claims := &jwt.BladeClaims{
			TenantID: "100001",
			UserID:   77,
			RegisteredClaims: golangjwt.RegisteredClaims{
				ExpiresAt: golangjwt.NewNumericDate(exp),
			},
		}
		req := httptest.NewRequest(http.MethodGet, "/blade-realtime/stream", nil)
		req.Header.Set(pkgmiddleware.HeaderBladeAuth, "Bearer jwt-short-exp")
		req = req.WithContext(jwt.WithClaims(req.Context(), claims))
		rec := httptest.NewRecorder()

		start := time.Now()
		h(rec, req)
		elapsed := time.Since(start)
		assert.Less(t, elapsed, time.Second)
		assert.Contains(t, rec.Body.String(), "event: connected")
	})

	t.Run("binds_session_key_from_token_digest_and_allows_kick", func(t *testing.T) {
		rawTok := "jwt-live-stream-token"
		digest := sessionTokenDigest(rawTok)
		claims := &jwt.BladeClaims{
			TenantID: "100001",
			UserID:   88,
			RegisteredClaims: golangjwt.RegisteredClaims{
				ExpiresAt: golangjwt.NewNumericDate(time.Now().Add(2 * time.Hour)),
			},
		}
		req := httptest.NewRequest(http.MethodGet, "/blade-realtime/stream", nil)
		req.Header.Set(pkgmiddleware.HeaderBladeAuth, "Bearer "+rawTok)
		ctx, cancel := context.WithCancel(jwt.WithClaims(req.Context(), claims))
		defer cancel()
		req = req.WithContext(ctx)

		rec := httptest.NewRecorder()
		done := make(chan struct{})
		go func() {
			defer close(done)
			h(rec, req)
		}()

		require.Eventually(t, func() bool {
			return hub.ClientCount() == 1
		}, time.Second, 5*time.Millisecond)

		assert.Equal(t, 1, hub.DisconnectSession("100001", 88, digest, "logout"))
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("stream did not close after DisconnectSession")
		}
		assert.Contains(t, rec.Body.String(), "event: session.revoked")
		assert.NotContains(t, rec.Body.String(), rawTok)
	})
}

func TestToNoticeInfoVO_MapsIsRead(t *testing.T) {
	vo := toNoticeInfoVO(&deskv1.NoticeInfo{
		Id:       9007199254740993,
		TenantId: "100001",
		Title:    "已读公告",
		IsRead:   true,
	})
	require.NotNil(t, vo)
	assert.True(t, vo.IsRead)
}
