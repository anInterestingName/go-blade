//go:build integration

// Package server 验证客户端目录与真实 Hydra 和 PostgreSQL 的同步。
package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/migration"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/services/auth/internal/hydra"
	"github.com/stretchr/testify/require"
)

// TestIntegration_ClientPolicyHydra 验证真实 Hydra 接受创建及 PATCH，并按新策略签发 JWT。
func TestIntegration_ClientPolicyHydra(t *testing.T) {
	admin, issuer := os.Getenv("BLADE_TEST_HYDRA_ADMIN"), os.Getenv("BLADE_TEST_HYDRA_ISSUER")
	if admin == "" || issuer == "" {
		t.Skip("需要隔离 Hydra Admin 和 Issuer")
	}
	db := testkit.PostgreSQLDatabase(t, clientPolicyMigrationDir())
	s, _, ctx, _, _, _ := authFixtureForDB(t, db)
	s.svcCtx.ClientAdmin = hydra.NewHTTPAdminClient(admin)
	s.svcCtx.Config.Auth.ClientAudiences = []string{"service-vpn"}
	req := &authv1.ClientMutationRequest{
		Action: "create", OperationKey: "hydra-policy-create", Name: "integration-machine", Kind: "machine", Scopes: []string{"blade.api.read"},
		TokenPolicy: &authv1.ClientTokenPolicy{Audiences: []string{"service-vpn"}, TenantIds: []string{"100001"}, AccessTokenSeconds: 90},
	}
	out, err := s.MutateClient(ctx, req)
	require.NoError(t, err)
	id, secret := out.Client.ClientId, out.Secret
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.svcCtx.ClientAdmin.DeleteClient(cleanup, id)
	})
	validator := jwt.NewMachineValidator(issuer+".well-known/jwks.json", issuer, nil)
	fetch := func(audience, action string, expectedStatus, life int) {
		t.Helper()
		body := url.Values{"grant_type": {"client_credentials"}, "audience": {audience}, "scope": {jwt.RPCMachineScope + " " + jwt.RPCTenantScope("100001") + " " + action}}
		tokenRequest, err := http.NewRequestWithContext(t.Context(), http.MethodPost, issuer+"oauth2/token", strings.NewReader(body.Encode()))
		require.NoError(t, err)
		tokenRequest.SetBasicAuth(id, secret)
		tokenRequest.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		result, err := (&http.Client{Timeout: 5 * time.Second}).Do(tokenRequest)
		require.NoError(t, err)
		defer result.Body.Close()
		require.Equal(t, expectedStatus, result.StatusCode)
		if expectedStatus != http.StatusOK {
			return
		}
		var data struct {
			AccessToken string `json:"access_token"`
		}
		require.NoError(t, json.NewDecoder(result.Body).Decode(&data))
		claims, err := validator.Validate(t.Context(), data.AccessToken, audience)
		require.NoError(t, err)
		require.Equal(t, id, claims.ClientID)
		require.Contains(t, claims.Scopes, jwt.RPCTenantScope("100001"))
		require.InDelta(t, life, claims.ExpiresAt.Sub(claims.IssuedAt.Time).Seconds(), 1)
	}
	fetch("service-vpn", "blade.api.read", http.StatusOK, 90)
	fetch("service-system", "blade.api.read", http.StatusBadRequest, 0)
	fetch("service-vpn", "blade.api.write", http.StatusBadRequest, 0)
	req.Action, req.OperationKey = "edit", "hydra-policy-edit-1"
	req.Id, req.Revision = out.Client.Id, out.Client.Revision
	req.TokenPolicy.AccessTokenSeconds = 120
	out, err = s.MutateClient(ctx, req)
	require.NoError(t, err)
	fetch("service-vpn", "blade.api.read", http.StatusOK, 120)
	req.OperationKey, req.Revision = "hydra-policy-edit-2", out.Client.Revision
	req.TokenPolicy.AccessTokenSeconds = 0
	out, err = s.MutateClient(ctx, req)
	require.NoError(t, err)
	require.Zero(t, out.Client.GetTokenPolicy().GetAccessTokenSeconds())
	remote, err := s.svcCtx.ClientAdmin.ReadClient(ctx, id)
	require.NoError(t, err)
	require.Empty(t, remote.MachineAccessLifespan)
}

// TestIntegration_WebClientPolicyHydra 验证 Web 客户端授权码与换发采用对应有效期。
func TestIntegration_WebClientPolicyHydra(t *testing.T) {
	admin, issuer := os.Getenv("BLADE_TEST_HYDRA_ADMIN"), os.Getenv("BLADE_TEST_HYDRA_ISSUER")
	if admin == "" || issuer == "" {
		t.Skip("需要隔离 Hydra Admin 和 Issuer")
	}
	db := testkit.PostgreSQLDatabase(t, clientPolicyMigrationDir())
	s, _, ctx, _, _, _ := authFixtureForDB(t, db)
	s.svcCtx.ClientAdmin = hydra.NewHTTPAdminClient(admin)
	s.svcCtx.Config.Auth.ClientScopes = append(s.svcCtx.Config.Auth.ClientScopes, "offline_access")
	const redirectURI = "https://app.example.test/callback"
	out, err := s.MutateClient(ctx, &authv1.ClientMutationRequest{
		Action: "create", OperationKey: "hydra-web-lifespan", Kind: "web", Name: "web-integration",
		RedirectUris: []string{redirectURI}, Scopes: []string{"openid", "offline_access"}, RefreshEnabled: true,
		TokenPolicy: &authv1.ClientTokenPolicy{AccessTokenSeconds: 90, RefreshTokenSeconds: 900},
	})
	require.NoError(t, err)
	id, secret := out.Client.ClientId, out.Secret
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.svcCtx.ClientAdmin.DeleteClient(cleanup, id)
	})
	remote, err := s.svcCtx.ClientAdmin.ReadClient(ctx, id)
	require.NoError(t, err)
	require.Equal(t, "15m0s", remote.CodeRefreshLifespan)
	require.Equal(t, remote.CodeRefreshLifespan, remote.RefreshRefreshLifespan)

	jar, err := cookiejar.New(nil)
	require.NoError(t, err)
	client := &http.Client{Jar: jar, Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	post := func(form url.Values, wantStatus int) (expires int, refresh string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, issuer+"oauth2/token", strings.NewReader(form.Encode()))
		require.NoError(t, err)
		req.SetBasicAuth(id, secret)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		resp, err := client.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, wantStatus, resp.StatusCode)
		if resp.StatusCode != http.StatusOK {
			return 0, ""
		}
		var result struct {
			Expires int    `json:"expires_in"`
			Refresh string `json:"refresh_token"`
		}
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		return result.Expires, result.Refresh
	}
	post(url.Values{"grant_type": {"client_credentials"}}, http.StatusBadRequest)
	redirect := func(endpoint string) *url.URL {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, endpoint, nil)
		require.NoError(t, err)
		resp, err := client.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Contains(t, []int{http.StatusFound, http.StatusSeeOther}, resp.StatusCode)
		location, err := resp.Location()
		require.NoError(t, err)
		return location
	}
	accept := func(kind, challenge, body string) string {
		t.Helper()
		require.NotEmpty(t, challenge)
		endpoint := admin + "/admin/oauth2/auth/requests/" + kind + "/accept?" + kind + "_challenge=" + url.QueryEscape(challenge)
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, endpoint, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		var result struct {
			Redirect string `json:"redirect_to"`
		}
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
		return result.Redirect
	}
	query := url.Values{"client_id": {id}, "redirect_uri": {redirectURI}, "response_type": {"code"}, "scope": {"openid offline_access"}, "state": {"integration-policy-state"}}
	login := redirect(issuer + "oauth2/auth?" + query.Encode())
	consent := redirect(accept("login", login.Query().Get("login_challenge"), `{"subject":"100001:1"}`))
	callback := redirect(accept("consent", consent.Query().Get("consent_challenge"), `{"grant_scope":["openid","offline_access"]}`))
	code := callback.Query().Get("code")
	require.NotEmpty(t, code)
	expires, refresh := post(url.Values{"grant_type": {"authorization_code"}, "code": {code}, "redirect_uri": {redirectURI}}, http.StatusOK)
	require.InDelta(t, 90, expires, 1)
	require.NotEmpty(t, refresh)
	expires, rotated := post(url.Values{"grant_type": {"refresh_token"}, "refresh_token": {refresh}}, http.StatusOK)
	require.InDelta(t, 90, expires, 1)
	require.True(t, rotated != "" && rotated != refresh, "Hydra 应轮换刷新凭据")
}

// TestIntegration_ClientPolicyUpgrade 验证升级保留历史修订、状态及 Hydra 继承。
func TestIntegration_ClientPolicyUpgrade(t *testing.T) {
	dir := clientPolicyMigrationDir()
	old := t.TempDir()
	files, err := filepath.Glob(filepath.Join(dir, "00000[1-8]_*.up.sql"))
	require.NoError(t, err)
	require.Len(t, files, 8)
	for _, file := range files {
		raw, err := os.ReadFile(file)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(old, filepath.Base(file)), raw, 0600))
	}
	db := testkit.PostgreSQLDatabase(t, old)
	require.NoError(t, db.Exec(`INSERT INTO blade_auth_client (id, tenant_id, client_id, metadata, state, revision)
		VALUES (77, '100001', 'historic-policy', '{"kind":"machine"}', 'ready', 12)`).Error)
	_, err = migration.NewRunner(db, os.DirFS(dir)).Up(t.Context())
	require.NoError(t, err)
	var policy, state string
	var revision int
	require.NoError(t, db.Raw("SELECT token_policy::text, state, revision FROM blade_auth_client WHERE id = 77").Row().Scan(&policy, &state, &revision))
	require.JSONEq(t, "{}", policy)
	require.Equal(t, "ready", state)
	require.Equal(t, 12, revision)
	require.Error(t, db.Exec("UPDATE blade_auth_client SET token_policy = '[]'::jsonb WHERE id = 77").Error)
}

func clientPolicyMigrationDir() string {
	return filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
}
