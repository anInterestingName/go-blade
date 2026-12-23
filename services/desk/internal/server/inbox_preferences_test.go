package server

import (
	"path/filepath"
	"testing"

	"github.com/glebarez/sqlite"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func TestNotificationPreferences_MandatoryAndDigestMode(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "notif_prefs.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&model.NotificationPreference{}))

	s := NewDeskServer(&svc.ServiceContext{DB: db})
	userCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   7001,
		DeptID:   10,
	})

	// 默认查询返回 mandatory 与 email_digest_mode
	listResp, err := s.GetNotificationPreferences(userCtx, &deskv1.GetNotificationPreferencesRequest{})
	require.NoError(t, err)
	byType := make(map[string]*deskv1.NotificationPreference, len(listResp.GetRecords()))
	for _, r := range listResp.GetRecords() {
		byType[r.GetEventType()] = r
		assert.Equal(t, model.NotifEmailDigestImmediate, r.GetEmailDigestMode())
	}
	assert.False(t, byType[model.InboxEventPaymentRefundPending].GetMandatory())
	assert.True(t, byType[model.InboxEventPaymentRefundResult].GetMandatory())
	assert.True(t, byType[model.InboxEventDirectPurchaseFallback].GetMandatory())

	// 强触达事件禁止关闭站内信
	_, err = s.SaveNotificationPreference(userCtx, &deskv1.SaveNotificationPreferenceRequest{
		EventType:    model.InboxEventPaymentRefundResult,
		InboxEnabled: false,
		EmailEnabled: true,
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// 非法聚合模式被拒绝
	_, err = s.SaveNotificationPreference(userCtx, &deskv1.SaveNotificationPreferenceRequest{
		EventType:       model.InboxEventPaymentRefundPending,
		InboxEnabled:    true,
		EmailEnabled:    true,
		EmailDigestMode: "DIGEST_99H",
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// 正常保存非强触达事件 + DIGEST_5M
	saved, err := s.SaveNotificationPreference(userCtx, &deskv1.SaveNotificationPreferenceRequest{
		EventType:       model.InboxEventPaymentRefundPending,
		InboxEnabled:    false,
		EmailEnabled:    true,
		EmailDigestMode: model.NotifEmailDigest5M,
	})
	require.NoError(t, err)
	assert.False(t, saved.GetPreference().GetInboxEnabled())
	assert.True(t, saved.GetPreference().GetEmailEnabled())
	assert.Equal(t, model.NotifEmailDigest5M, saved.GetPreference().GetEmailDigestMode())
	assert.False(t, saved.GetPreference().GetMandatory())
}
