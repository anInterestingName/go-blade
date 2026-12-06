package integration_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/auth/internal/hydra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/status"
)

// mockHydraState 记录 httptest 模拟 Hydra Admin API 的状态。
type mockHydraState struct {
	mu               sync.Mutex
	lastLoginBody    hydra.AcceptLoginBody
	lastConsentBody  hydra.AcceptConsentBody
	savedContext     map[string]any
	savedSubject     string
	logoutAcceptedCh string
}

func startMockHydraAdminServer(t *testing.T, state *mockHydraState) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()

	mux.HandleFunc("/admin/oauth2/auth/requests/login", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		ch := r.URL.Query().Get("login_challenge")
		w.Header().Set("Content-Type", "application/json")
		switch ch {
		case "lc_skip_true":
			_ = json.NewEncoder(w).Encode(hydra.LoginRequest{
				Challenge: ch,
				Skip:      true,
				Subject:   "000000:1123598821738675200",
				Client:    hydra.OAuth2Client{ClientID: "saber-web", ClientName: "Saber Frontend"},
			})
		case "lc_normal", "lc_grpc":
			_ = json.NewEncoder(w).Encode(hydra.LoginRequest{
				Challenge:      ch,
				Skip:           false,
				Subject:        "",
				Client:         hydra.OAuth2Client{ClientID: "saber-web", ClientName: "Saber Frontend"},
				RequestedScope: []string{"openid", "offline_access", "profile"},
			})
		default:
			http.Error(w, `{"error":"not_found"}`, http.StatusNotFound)
		}
	})

	mux.HandleFunc("/admin/oauth2/auth/requests/login/accept", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		ch := r.URL.Query().Get("login_challenge")
		var body hydra.AcceptLoginBody
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		state.mu.Lock()
		state.lastLoginBody = body
		state.savedSubject = body.Subject
		state.savedContext = body.Context
		state.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(hydra.RedirectResponse{
			RedirectTo: "http://hydra.example.com/oauth2/auth?login_verifier=" + ch,
		})
	})

	mux.HandleFunc("/admin/oauth2/auth/requests/consent", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		ch := r.URL.Query().Get("consent_challenge")
		state.mu.Lock()
		sub := state.savedSubject
		ctxMap := state.savedContext
		state.mu.Unlock()

		if ch == "cc_db_fallback" {
			// 测试当 Context 为空时，通过 Subject 回查数据库组装 BladeClaims
			sub = "000000:1123598821738675200"
			ctxMap = nil
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(hydra.ConsentRequest{
			Challenge:                    ch,
			Skip:                         false,
			Subject:                      sub,
			Client:                       hydra.OAuth2Client{ClientID: "saber-web"},
			RequestedScope:               []string{"openid", "profile"},
			RequestedAccessTokenAudience: []string{"https://api.go-blade.dev"},
			Context:                      ctxMap,
		})
	})

	mux.HandleFunc("/admin/oauth2/auth/requests/consent/accept", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		ch := r.URL.Query().Get("consent_challenge")
		var body hydra.AcceptConsentBody
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		state.mu.Lock()
		state.lastConsentBody = body
		state.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(hydra.RedirectResponse{
			RedirectTo: "http://hydra.example.com/oauth2/auth?consent_verifier=" + ch,
		})
	})

	mux.HandleFunc("/admin/oauth2/auth/requests/logout", func(w http.ResponseWriter, r *http.Request) {
		ch := r.URL.Query().Get("logout_challenge")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(hydra.LogoutRequest{
			Challenge: ch,
			Subject:   "000000:1123598821738675200",
		})
	})

	mux.HandleFunc("/admin/oauth2/auth/requests/logout/accept", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		ch := r.URL.Query().Get("logout_challenge")
		state.mu.Lock()
		state.logoutAcceptedCh = ch
		state.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(hydra.RedirectResponse{
			RedirectTo: "http://saber.example.com/login?logged_out=" + ch,
		})
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func TestHydraChallengeFlow_GRPC_Integration(t *testing.T) {
	client, _, svcCtx, _ := setupAuthIntegration(t)

	hydraState := &mockHydraState{}
	hydraSrv := startMockHydraAdminServer(t, hydraState)
	svcCtx.HydraClient = hydra.NewHTTPAdminClient(hydraSrv.URL)

	ctx := tenant.WithTenant(context.Background(), "000000")

	// 1. 测试 gRPC GetLoginChallenge (skip=false)
	{
		resp, err := client.GetLoginChallenge(ctx, &authv1.GetLoginChallengeRequest{
			LoginChallenge: "lc_normal",
		})
		require.NoError(t, err)
		assert.Equal(t, "lc_normal", resp.GetChallenge())
		assert.False(t, resp.GetSkip())
		assert.Equal(t, "saber-web", resp.GetClientId())
		assert.Empty(t, resp.GetRedirectTo())
	}

	// 2. 测试 gRPC GetLoginChallenge (skip=true 自动 AcceptLogin 并返回 redirect_to)
	{
		resp, err := client.GetLoginChallenge(ctx, &authv1.GetLoginChallengeRequest{
			LoginChallenge: "lc_skip_true",
		})
		require.NoError(t, err)
		assert.True(t, resp.GetSkip())
		assert.Equal(t, "000000:1123598821738675200", resp.GetSubject())
		assert.Equal(t, "http://hydra.example.com/oauth2/auth?login_verifier=lc_skip_true", resp.GetRedirectTo())
	}

	// 3. 测试 gRPC AcceptLoginChallenge 密码错误时拒绝且不调用 Hydra AcceptLogin
	{
		capWrong, err := pkgcaptcha.GenerateCaptcha(context.Background(), time.Minute)
		require.NoError(t, err)

		_, err = client.AcceptLoginChallenge(ctx, &authv1.AcceptLoginChallengeRequest{
			LoginChallenge: "lc_normal",
			TenantId:       "000000",
			Account:        "admin",
			Password:       "wrong_password",
			CaptchaKey:     capWrong.Key,
			CaptchaCode:    capWrong.Code,
		})
		require.Error(t, err)
		st, ok := status.FromError(err)
		require.True(t, ok)
		bizCode, _, hasBiz := xerr.ParseGrpcBizError(st.Message())
		require.True(t, hasBiz)
		assert.Equal(t, xerr.PasswordError, bizCode)
	}

	// 4. 测试 gRPC AcceptLoginChallenge 验证码+多租户账号密码校验成功后向 Hydra 发送 subject 与 context
	{
		capOK, err := pkgcaptcha.GenerateCaptcha(context.Background(), time.Minute)
		require.NoError(t, err)

		resp, err := client.AcceptLoginChallenge(ctx, &authv1.AcceptLoginChallengeRequest{
			LoginChallenge: "lc_normal",
			TenantId:       "000000",
			Account:        "admin",
			Password:       "admin123",
			CaptchaKey:     capOK.Key,
			CaptchaCode:    capOK.Code,
			Remember:       true,
			RememberFor:    3600,
		})
		require.NoError(t, err)
		assert.Equal(t, "http://hydra.example.com/oauth2/auth?login_verifier=lc_normal", resp.GetRedirectTo())

		hydraState.mu.Lock()
		loginBody := hydraState.lastLoginBody
		hydraState.mu.Unlock()

		assert.Equal(t, "000000:1123598821738675200", loginBody.Subject)
		assert.True(t, loginBody.Remember)
		assert.Equal(t, int64(3600), loginBody.RememberFor)
		assert.Equal(t, "000000", loginBody.Context["tenant_id"])
		assert.Equal(t, "1123598821738675200", loginBody.Context["user_id"])
		assert.Equal(t, "1123598813738675200", loginBody.Context["dept_id"])
		assert.Equal(t, "1,2", loginBody.Context["role_id"])
		assert.Equal(t, "administrator", loginBody.Context["role_name"])
		assert.Equal(t, "admin", loginBody.Context["account"])
		assert.Equal(t, "系统管理员", loginBody.Context["user_name"])
		assert.Equal(t, "管理员", loginBody.Context["nick_name"])
	}

	// 5. 测试 gRPC AcceptConsentChallenge 自动将 BladeClaims 注入 session.access_token 和 session.id_token
	{
		resp, err := client.AcceptConsentChallenge(ctx, &authv1.AcceptConsentChallengeRequest{
			ConsentChallenge: "cc_normal",
			GrantScope:       []string{"openid", "profile"},
			Remember:         true,
			RememberFor:      7200,
		})
		require.NoError(t, err)
		assert.Equal(t, "http://hydra.example.com/oauth2/auth?consent_verifier=cc_normal", resp.GetRedirectTo())

		hydraState.mu.Lock()
		consentBody := hydraState.lastConsentBody
		hydraState.mu.Unlock()

		require.NotNil(t, consentBody.Session)
		assert.Equal(t, []string{"openid", "profile"}, consentBody.GrantScope)
		assert.Equal(t, []string{"https://api.go-blade.dev"}, consentBody.GrantAccessTokenAudience)
		assert.Equal(t, "000000", consentBody.Session.AccessToken["tenant_id"])
		assert.Equal(t, "1123598821738675200", consentBody.Session.AccessToken["user_id"])
		assert.Equal(t, "1123598813738675200", consentBody.Session.AccessToken["dept_id"])
		assert.Equal(t, "administrator", consentBody.Session.AccessToken["role_name"])
		assert.Equal(t, "admin", consentBody.Session.AccessToken["account"])
		assert.Equal(t, "access_token", consentBody.Session.AccessToken["category"])

		assert.Equal(t, "000000", consentBody.Session.IDToken["tenant_id"])
		assert.Equal(t, "1123598821738675200", consentBody.Session.IDToken["user_id"])
		assert.Equal(t, "admin", consentBody.Session.IDToken["account"])
		assert.Equal(t, "系统管理员", consentBody.Session.IDToken["user_name"])
	}

	// 6. 测试当 Hydra Consent Context 为空时，根据 Subject 回查数据库注入完整 BladeClaims
	{
		_, err := client.AcceptConsentChallenge(ctx, &authv1.AcceptConsentChallengeRequest{
			ConsentChallenge: "cc_db_fallback",
		})
		require.NoError(t, err)

		hydraState.mu.Lock()
		consentBody := hydraState.lastConsentBody
		hydraState.mu.Unlock()

		require.NotNil(t, consentBody.Session)
		assert.Equal(t, []string{"openid", "profile"}, consentBody.GrantScope)
		assert.Equal(t, "000000", consentBody.Session.AccessToken["tenant_id"])
		assert.Equal(t, "1123598821738675200", consentBody.Session.AccessToken["user_id"])
		assert.Equal(t, "administrator", consentBody.Session.AccessToken["role_name"])
	}

	// 7. 测试 gRPC AcceptLogoutChallenge 完成登出挑战
	{
		resp, err := client.AcceptLogoutChallenge(ctx, &authv1.AcceptLogoutChallengeRequest{
			LogoutChallenge: "lgc_001",
		})
		require.NoError(t, err)
		assert.Equal(t, "http://saber.example.com/login?logged_out=lgc_001", resp.GetRedirectTo())
	}
}
