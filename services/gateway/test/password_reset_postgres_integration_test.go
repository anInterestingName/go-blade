//go:build integration

// Package test 验证匿名重置经过实际网关、Auth、PostgreSQL 和 Redis 审计消费链路。
package test

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/pkg/auditlog"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/mq"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/response"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	authtestkit "github.com/go-blade/services/auth/testkit"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/go-blade/services/gateway/internal/svc"
	systemtestkit "github.com/go-blade/services/system/testkit"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"gorm.io/gorm"
)

const (
	resetPath        = "/blade-auth/password/reset/"
	resetTenant      = "350001"
	resetOrigin      = "https://password-reset.example.test"
	resetAccount     = "reset-integration1@example.test"
	resetOldPassword = "Isolated-Old-1"
	resetNewPassword = " Isolated-New-2 "
)

type passwordResetMail struct {
	code    string
	locale  string
	purpose string
}

type passwordResetInbox chan passwordResetMail

// Send 将合成验证码交给隔离测试收件箱。
func (i passwordResetInbox) Send(ctx context.Context, to, code string) error {
	return i.SendWithPurpose(ctx, to, code, "")
}

// SendWithPurpose 记录处理真实重置请求后交给投递队列的用途和语言。
func (i passwordResetInbox) SendWithPurpose(ctx context.Context, _, code, purpose string) error {
	i <- passwordResetMail{code: code, locale: i18n.FromLocale(ctx), purpose: purpose}
	return nil
}

// TestIntegration_PasswordResetPostgreSQLRedis 复用网关重置契约验证 PostgreSQL 的行锁、会话和审计。
func TestIntegration_PasswordResetPostgreSQLRedis(t *testing.T) {
	if os.Getenv("BLADE_PASSWORD_RESET_REDIS_ADDR") == "" {
		t.Skip("需要隔离 Redis 验收实例")
	}
	db := testkit.PostgreSQLDatabase(t, filepath.Join("..", "..", "..", "deploy", "sql", "postgresql", "migrations"))
	runPasswordResetWithRedis(t, db)
}

func runPasswordResetWithRedis(t *testing.T, db *gorm.DB) {
	t.Helper()
	address := os.Getenv("BLADE_PASSWORD_RESET_REDIS_ADDR")
	require.NotEmpty(t, address)
	redis, err := pkgredis.InitRedis(pkgredis.Config{Host: address, Type: "node"})
	require.NoError(t, err)
	require.True(t, redis.Ping())
	t.Cleanup(func() { pkgredis.SetRedis(nil) })
	broker, err := mq.NewBroker(mq.Config{Driver: mq.DriverRedis, ServiceName: "password-reset-test"})
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, broker.Close(ctx))
	})
	systemtestkit.NewSystemServerForExistingSchema(db, broker)

	inbox := make(passwordResetInbox, 10)
	auth, closeMail := authtestkit.NewPasswordResetAuthServer(db, redis, strings.Repeat("s", 32), inbox)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		require.NoError(t, closeMail(ctx))
	})
	listener := bufconn.Listen(1 << 20)
	t.Cleanup(func() { _ = listener.Close() })
	upstream := pkgrpc.NewServer()
	authv1.RegisterAuthServiceServer(upstream, auth)
	t.Cleanup(upstream.Stop)
	go func() { _ = upstream.Serve(listener) }()
	conn, err := pkgrpc.DialWithConfig(pkgrpc.ClientConfig{Target: "passthrough:///password-reset-auth", DisableBreaker: true, MaxRetries: 2},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	c := config.Config{
		CORSAllowedOrigins: []string{resetOrigin},
		BrowserSession:     config.BrowserSessionConfig{Enabled: true, CSRFSecret: strings.Repeat("c", 32)},
	}
	c.RestConf = rest.RestConf{Host: "127.0.0.1"}
	newGateway := func() *rest.Server {
		web := rest.MustNewServer(c.RestConf)
		t.Cleanup(web.Stop)
		handler.RegisterHandlers(web, &svc.ServiceContext{Config: c, AuthClient: authv1.NewAuthServiceClient(conn), AuditPipeline: auditlog.NewMQRecorder(broker)})
		return web
	}
	first, second := newGateway(), newGateway()
	seedPasswordResetUser(t, db)

	login := func(password string, remember bool) (*httptest.ResponseRecorder, response.Response[json.RawMessage]) {
		t.Helper()
		csrf := resetHTTP(first, http.MethodGet, "/blade-auth/session/csrf", resetTenant, nil, "")
		var token struct {
			CSRF string `json:"csrfToken"`
		}
		decodeResetData(t, csrf, &token)
		captcha := resetImage(t)
		entered := map[string]any{"account": resetAccount, "password": password, "rememberLogin": remember, "captchaKey": captcha.Key, "captchaCode": captcha.Code}
		start := resetHTTP(first, http.MethodPost, "/blade-auth/session/login", resetTenant, entered, token.CSRF, csrf.Result().Cookies()...)
		return start, parseResetResponse(t, start)
	}
	var oldCookies []*http.Cookie
	for _, remember := range []bool{false, true} {
		out, result := login(resetOldPassword, remember)
		require.True(t, result.Success, result.Msg)
		require.Len(t, out.Result().Cookies(), 1)
		oldCookies = append(oldCookies, out.Result().Cookies()[0])
	}
	for range 5 {
		_, result := login("Isolated-Wrong-3", false)
		require.False(t, result.Success)
	}
	_, locked := login(resetOldPassword, false)
	require.False(t, locked.Success)
	require.Contains(t, locked.Msg, "锁定")

	type sendResult struct {
		Accepted          bool
		Transaction       string
		RetryAfterSeconds int
	}
	send := func(tenantID, email string) (sendResult, *httptest.ResponseRecorder) {
		captcha := resetImage(t)
		out := resetHTTPWithLocale(first, http.MethodPost, resetPath+"send", tenantID, map[string]any{"email": email, "captchaKey": captcha.Key, "captchaCode": captcha.Code}, "", i18n.LocaleEN)
		var accepted sendResult
		decodeResetData(t, out, &accepted)
		require.Equal(t, "Operation succeeded", parseResetResponse(t, out).Msg)
		require.True(t, accepted.Accepted)
		require.Len(t, accepted.Transaction, 64)
		require.Equal(t, 60, accepted.RetryAfterSeconds)
		require.Equal(t, "no-store", out.Header().Get("Cache-Control"))
		return accepted, out
	}
	foreign, placeholder := send("350002", resetAccount)
	// 非确定性排序规则会忽略重音，发信仍只允许规范化后的实际邮箱。
	variant, _ := send(resetTenant, "rését-integration1@example.test")
	var pending int64
	require.NoError(t, db.Raw("SELECT COUNT(*) FROM blade_auth_email_flow WHERE tenant_id IN (?,?)", resetTenant, "350002").Scan(&pending).Error)
	require.Zero(t, pending)
	owned, accepted := send(resetTenant, resetAccount)
	require.NotEqual(t, foreign.Transaction, owned.Transaction)
	require.NotEqual(t, variant.Transaction, owned.Transaction)
	require.Equal(t, strings.ReplaceAll(placeholder.Body.String(), foreign.Transaction, "proof"), strings.ReplaceAll(accepted.Body.String(), owned.Transaction, "proof"))
	var code string
	select {
	case message := <-inbox:
		require.Equal(t, i18n.LocaleEN, message.locale)
		require.Equal(t, "reset_password", message.purpose)
		code = message.code
	case <-time.After(5 * time.Second):
		t.Fatal("收件箱未收到验证码")
	}
	require.Empty(t, inbox)
	confirm := map[string]any{"email": resetAccount, "transaction": owned.Transaction, "emailCode": code,
		"newPassword": resetNewPassword, "confirmPassword": resetNewPassword}
	blocked := resetHTTP(first, http.MethodPost, resetPath+"confirm", "350002", confirm, "")
	require.False(t, parseResetResponse(t, blocked).Success)
	results := make(chan *httptest.ResponseRecorder, 2)
	begin := make(chan struct{})
	for _, server := range []*rest.Server{first, second} {
		go func() {
			<-begin
			results <- resetHTTP(server, http.MethodPost, resetPath+"confirm", resetTenant, confirm, "")
		}()
	}
	close(begin)
	successful := 0
	for range 2 {
		out := <-results
		require.Equal(t, "no-store", out.Header().Get("Cache-Control"))
		require.Empty(t, out.Result().Cookies())
		r := parseResetResponse(t, out)
		if r.Success {
			successful++
			require.JSONEq(t, `{"reset":true}`, string(r.Data))
		} else {
			require.Contains(t, r.Msg, "邮箱验证码错误或已失效")
		}
	}
	require.Equal(t, 1, successful)

	var updated struct {
		SecurityRevision, UpdateUser int
		UpdateTime                   time.Time
	}
	require.NoError(t, db.Raw("SELECT security_revision,update_user,update_time FROM blade_user WHERE tenant_id=? AND id=350010", resetTenant).Scan(&updated).Error)
	require.Equal(t, 1, updated.SecurityRevision)
	require.Zero(t, updated.UpdateUser)
	require.True(t, updated.UpdateTime.After(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)))
	var revoked int
	require.NoError(t, db.Raw("SELECT COUNT(*) FROM blade_auth_browser_session WHERE owner_tenant=? AND user_id=350010 AND revoked_at>0", resetTenant).Scan(&revoked).Error)
	require.Equal(t, 2, revoked)
	for _, cookie := range oldCookies {
		csrf := resetHTTP(first, http.MethodGet, "/blade-auth/session/csrf", resetTenant, nil, "", cookie)
		var token struct {
			CSRF string `json:"csrfToken"`
		}
		decodeResetData(t, csrf, &token)
		refresh := resetHTTP(first, http.MethodPost, "/blade-auth/session/refresh", resetTenant, map[string]any{}, token.CSRF, append(csrf.Result().Cookies(), cookie)...)
		require.Equal(t, http.StatusOK, refresh.Code)
		result := parseResetResponse(t, refresh)
		require.False(t, result.Success)
		require.NotContains(t, result.Msg, "请求校验失败")
	}
	_, oldLogin := login(resetOldPassword, false)
	require.False(t, oldLogin.Success)
	_, newLogin := login(resetNewPassword, false)
	require.True(t, newLogin.Success, newLogin.Msg)

	type auditRow struct{ RequestBody, QueryParams, Account string }
	var auditRows []auditRow
	require.Eventually(t, func() bool {
		return db.Raw("SELECT request_body,query_params,account FROM blade_log_api WHERE path IN (?,?) AND tenant_id IN (?,?)",
			resetPath+"send", resetPath+"confirm", resetTenant, "350002").Scan(&auditRows).Error == nil && len(auditRows) == 6
	}, 8*time.Second, 100*time.Millisecond)
	for _, row := range auditRows {
		require.Empty(t, row.QueryParams)
		require.Empty(t, row.Account)
		var metadata map[string]int
		require.NoError(t, json.Unmarshal([]byte(row.RequestBody), &metadata))
		require.Contains(t, metadata, "result_code")
		require.Len(t, metadata, 1)
	}
}

func seedPasswordResetUser(t *testing.T, db *gorm.DB) {
	t.Helper()
	require.NoError(t, db.Exec("INSERT INTO blade_tenant(id,tenant_id,tenant_name) VALUES (350001,?,'测试租户'),(350002,'350002','隔离租户')", resetTenant).Error)
	require.NoError(t, db.Exec("INSERT INTO blade_role(id,tenant_id,role_name,role_alias) VALUES (350003,?,'管理员','administrator')", resetTenant).Error)
	hash, err := bcrypt.GenerateFromPassword([]byte(resetOldPassword), bcrypt.DefaultCost)
	require.NoError(t, err)
	require.NoError(t, db.Exec("INSERT INTO blade_user(id,tenant_id,account,email,password,name,role_id,update_user,update_time) VALUES (350010,?,?,?,?, '重置测试','350003',77,'2025-01-01')",
		resetTenant, resetAccount, resetAccount, string(hash)).Error)
}

func resetImage(t *testing.T) *pkgcaptcha.CaptchaResult {
	t.Helper()
	result, err := pkgcaptcha.GenerateCaptcha(t.Context(), time.Minute)
	require.NoError(t, err)
	return result
}

func resetHTTP(server *rest.Server, method, path, tenantID string, data map[string]any, csrf string, cookies ...*http.Cookie) *httptest.ResponseRecorder {
	return resetHTTPWithLocale(server, method, path, tenantID, data, csrf, i18n.DefaultLocale, cookies...)
}

func resetHTTPWithLocale(server *rest.Server, method, path, tenantID string, data map[string]any, csrf, locale string, cookies ...*http.Cookie) *httptest.ResponseRecorder {
	raw, _ := json.Marshal(data)
	r := httptest.NewRequest(method, path, bytes.NewReader(raw))
	r.Header.Set("Origin", resetOrigin)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Accept-Language", locale)
	r.Header.Set("X-CSRF-Token", csrf)
	r.Header.Set(tenant.HeaderTenantID, tenantID)
	for _, cookie := range cookies {
		r.AddCookie(cookie)
	}
	w := httptest.NewRecorder()
	server.ServeHTTP(w, r)
	return w
}

func parseResetResponse(t *testing.T, out *httptest.ResponseRecorder) response.Response[json.RawMessage] {
	t.Helper()
	var result response.Response[json.RawMessage]
	require.NoError(t, json.Unmarshal(out.Body.Bytes(), &result))
	return result
}

func decodeResetData(t *testing.T, out *httptest.ResponseRecorder, target any) {
	t.Helper()
	result := parseResetResponse(t, out)
	require.True(t, result.Success, result.Msg)
	require.NoError(t, json.Unmarshal(result.Data, target))
}
