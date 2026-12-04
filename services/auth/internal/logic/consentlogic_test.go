// Package logic 验证授权范围、账号会话与租户身份的安全边界。
package logic

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/hydra"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/go-blade/services/auth/internal/types"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type consentAdmin struct {
	hydra.AdminClient
	subject  string
	accepted int
	rejected int
	body     hydra.AcceptConsentBody
}

func (a *consentAdmin) GetConsentRequest(ctx context.Context, challenge string) (*hydra.ConsentRequest, error) {
	return &hydra.ConsentRequest{Subject: a.subject, Client: hydra.OAuth2Client{ClientID: "saber-spa"}, RequestedScope: []string{"openid", "profile"}, Context: map[string]any{"role_name": "administrator", "tenant_id": "999999", "user_id": "999"}}, nil
}
func (a *consentAdmin) AcceptConsentRequest(ctx context.Context, challenge string, body hydra.AcceptConsentBody) (*hydra.RedirectResponse, error) {
	a.accepted++
	a.body = body
	return &hydra.RedirectResponse{RedirectTo: "https://issuer.example/continue"}, nil
}
func (a *consentAdmin) RejectConsentRequest(ctx context.Context, challenge string) (*hydra.RedirectResponse, error) {
	a.rejected++
	return &hydra.RedirectResponse{RedirectTo: "https://issuer.example/denied"}, nil
}

func TestConsentDecisionUsesCurrentIdentityAndRequestedScopes(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "consent.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&model.User{}, &model.Role{}))
	ctx := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, db.WithContext(ctx).Create(&model.User{ID: 2, Account: "reader", Status: 1}).Error)
	admin := &consentAdmin{subject: "100001:2"}
	l := NewHydraLogic(ctx, &svc.ServiceContext{DB: db, HydraClient: admin})
	info, err := l.GetConsentChallenge("challenge")
	require.NoError(t, err)
	require.Equal(t, "saber-spa", info.ClientId)
	require.Zero(t, admin.accepted)
	_, err = l.AcceptConsentChallenge(&types.AcceptConsentChallengeReq{ConsentChallenge: "challenge", GrantScope: []string{"openid"}})
	require.NoError(t, err)
	require.Equal(t, []string{"openid"}, admin.body.GrantScope)
	require.Equal(t, "100001", admin.body.Session.AccessToken["tenant_id"])
	require.Equal(t, "2", admin.body.Session.AccessToken["user_id"])
	require.Equal(t, "user", admin.body.Session.AccessToken["role_name"])
	for _, req := range []*types.AcceptConsentChallengeReq{
		{ConsentChallenge: "challenge", GrantScope: []string{"admin"}},
		{ConsentChallenge: "challenge", RememberFor: 86401},
	} {
		_, err = l.AcceptConsentChallenge(req)
		require.Error(t, err)
	}
	require.Equal(t, 1, admin.accepted)
	admin.subject = "100002:2"
	_, err = l.AcceptConsentChallenge(&types.AcceptConsentChallengeReq{ConsentChallenge: "challenge"})
	require.Error(t, err, "同一用户主键不允许跨租户回退")
	admin.subject = "100001:2"
	require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("id = 2").Update("status", 2).Error)
	_, err = l.AcceptConsentChallenge(&types.AcceptConsentChallengeReq{ConsentChallenge: "challenge"})
	require.Error(t, err, "冻结账号不能使用旧 Context 授权")
	_, err = l.AcceptConsentChallenge(&types.AcceptConsentChallengeReq{ConsentChallenge: "challenge", Reject: true})
	require.NoError(t, err)
	require.Equal(t, 1, admin.rejected)
	require.Equal(t, 1, admin.accepted)
}
