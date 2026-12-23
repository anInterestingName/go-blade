package logic

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/api/events"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestBrowserSessionLogout_CookieOnlyPublishesSessionRevoked(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "auth_logout_ev.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(
		&model.Tenant{},
		&model.User{},
		&model.Role{},
		&model.BrowserSession{},
		&model.ConsumedSessionCredential{},
	))

	broker := mq.NewMemoryBroker(mq.Config{Driver: mq.DriverMemory, ServiceName: "auth-logout-ev-test"})
	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	revokedCh := make(chan events.SessionRevokedEvent, 4)
	require.NoError(t, broker.Subscribe(events.TopicSessionRevoked, func(_ context.Context, msg mq.Message) error {
		var ev events.SessionRevokedEvent
		if dErr := msg.DecodeJSON(&ev); dErr == nil {
			require.Equal(t, ev.TenantID, msg.TenantID)
			revokedCh <- ev
		}
		return nil
	}, mq.WithBroadcast()))

	jwtHandler, err := jwt.NewJWTHandler("auth-logout-test-secret-key-123456", time.Hour, 24*time.Hour, "blade")
	require.NoError(t, err)

	ctx := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, db.Create(&model.Tenant{ID: 1, TenantID: "100001", TenantName: "租户A", Status: 1}).Error)
	pwdHash, err := model.HashPassword("Pass1234!")
	require.NoError(t, err)
	require.NoError(t, db.WithContext(ctx).Create(&model.User{
		ID:       snowflake.ID(5001),
		TenantID: "100001",
		Account:  "user@example.com",
		Email:    "user@example.com",
		Password: pwdHash,
		Status:   1,
	}).Error)

	sc := &svc.ServiceContext{
		Config: config.Config{
			Auth: config.AuthConfig{
				BrowserSessionEnabled:       true,
				BrowserSessionPolicyVersion: 1,
				AccessSecret:                "auth-logout-test-secret-key-123456",
			},
		},
		DB:         db,
		JWTHandler: jwtHandler,
		MQBroker:   broker,
	}

	now := time.Now().Unix()
	sessionID := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	verifier := "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
	require.NoError(t, db.Create(&model.BrowserSession{
		ID:                sessionID,
		FamilyID:          sessionID,
		OwnerTenant:       "100001",
		UserID:            5001,
		CredentialDigest:  sessionDigest(verifier),
		PasswordDigest:    sessionDigest(pwdHash),
		PolicyVersion:     1,
		AbsoluteExpiresAt: now + 3600,
		AuthenticatedAt:   now,
		LastUsedAt:        now,
		Version:           1,
	}).Error)

	// Cookie-only 登出（无 AccessToken）也必须广播 TopicSessionRevoked（无 Token 明文）。
	resp, err := NewBrowserSessionLogic(sc).Logout(t.Context(), &authv1.BrowserSessionCredentialRequest{
		Credential: sessionID + "." + verifier,
	})
	require.NoError(t, err)
	require.True(t, resp.GetRevoked())

	select {
	case ev := <-revokedCh:
		require.Equal(t, "100001", ev.TenantID)
		require.Equal(t, events.ID(5001), ev.UserID)
		require.Equal(t, sessionID, ev.SessionID)
		require.Equal(t, "logout", ev.Reason)
		require.Empty(t, ev.TokenDigest)
	case <-time.After(time.Second):
		t.Fatal("expected TopicSessionRevoked on cookie-only logout")
	}
}
