// Package server 验证真实数据库边界、协议操作恢复及邮箱验证码生命周期。
package server

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	pkgcaptcha "github.com/go-blade/pkg/captcha"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/hydra"
	"github.com/go-blade/services/auth/internal/mail"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type actorClient struct {
	systemv1.SystemServiceClient
	permissions  []string
	roles        []string
	tenantStatus map[string]int32
}

func (a *actorClient) GetUser(ctx context.Context, r *systemv1.GetUserRequest, opts ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	return &systemv1.GetUserResponse{User: &systemv1.UserInfo{Id: r.UserId, TenantId: tenant.FromTenant(ctx), Status: 1}, Permissions: a.permissions, Roles: a.roles}, nil
}

func (a *actorClient) GetTenant(_ context.Context, req *systemv1.GetTenantRequest, _ ...grpc.CallOption) (*systemv1.GetTenantResponse, error) {
	state, ok := a.tenantStatus[req.GetTenantId()]
	if !ok {
		return nil, status.Error(codes.NotFound, "租户不存在")
	}
	return &systemv1.GetTenantResponse{Tenant: &systemv1.TenantInfo{TenantId: req.GetTenantId(), Status: state}}, nil
}

type clientBackend struct {
	clients    map[string]hydra.ManagedClient
	failCreate bool
	failDelete bool
	revoked    int
}

func (b *clientBackend) ReadClient(ctx context.Context, id string) (*hydra.ManagedClient, error) {
	c, ok := b.clients[id]
	if !ok {
		return nil, nil
	}
	return &c, nil
}
func (b *clientBackend) CreateClient(ctx context.Context, c hydra.ManagedClient) error {
	b.clients[c.ClientID] = c
	if b.failCreate {
		b.failCreate = false
		return errors.New("response lost")
	}
	return nil
}
func (b *clientBackend) PatchClient(ctx context.Context, id string, patch []map[string]any) error {
	c := b.clients[id]
	for _, p := range patch {
		if p["path"] == "/client_secret" {
			c.ClientSecret = p["value"].(string)
		}
	}
	b.clients[id] = c
	return nil
}
func (b *clientBackend) DeleteClient(ctx context.Context, id string) error {
	if b.failDelete {
		return errors.New("down")
	}
	delete(b.clients, id)
	return nil
}
func (b *clientBackend) SetClientLifespans(_ context.Context, id string, lifespans hydra.ManagedClientLifespans) error {
	c := b.clients[id]
	c.ManagedClientLifespans = lifespans
	b.clients[id] = c
	return nil
}
func (b *clientBackend) RevokeClient(ctx context.Context, id string) error { b.revoked++; return nil }

type inbox struct {
	code string
	fail bool
}

func (i *inbox) Send(ctx context.Context, email, code string) error {
	i.code = code
	if i.fail {
		return errors.New("mail down")
	}
	return nil
}

func authFixture(t *testing.T) (*AuthServer, *gorm.DB, context.Context, *actorClient, *clientBackend, *inbox) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	sql, _ := db.DB()
	sql.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sql.Close() })
	if err = db.Use(tenant.NewTenantPlugin()); err != nil {
		t.Fatal(err)
	}
	if err = db.AutoMigrate(&model.ClientRecord{}, &model.ClientOperation{}, &model.User{}, &model.Role{}, &model.EmailBinding{}, &model.EmailCode{}, &model.EmailRate{}); err != nil {
		t.Fatal(err)
	}
	return authFixtureForDB(t, db)
}

func authFixtureForDB(t *testing.T, db *gorm.DB) (*AuthServer, *gorm.DB, context.Context, *actorClient, *clientBackend, *inbox) {
	t.Helper()
	handler, err := jwt.NewJWTHandler(strings.Repeat("x", 32), time.Hour, 24*time.Hour, "blade")
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{}
	cfg.Auth.ClientSecretKey = strings.Repeat("s", 32)
	cfg.Auth.ClientScopes = []string{"blade.api.read", "openid"}
	cfg.Auth.ClientRedirectURIs = []string{"https://app.example.test/callback"}
	cfg.Email = mail.Config{Enabled: true, HMACSecret: strings.Repeat("h", 32)}
	actor := &actorClient{permissions: []string{"client:view", "client:create", "client:edit", "client:delete", "client:rotate"}}
	backend := &clientBackend{clients: map[string]hydra.ManagedClient{}}
	sink := &inbox{}
	ctx := jwt.WithClaims(tenant.WithTenant(context.Background(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 1})
	server := NewAuthServer(&svc.ServiceContext{Config: cfg, DB: db, JWTHandler: handler, SystemClient: actor, ClientAdmin: backend, MailSender: sink, LoginFailures: svc.NewLoginFailureStore()})
	server.UseSettingsClient(newFakeRuntimeSettingsClient())
	password, err := model.HashPassword("safe-password")
	if err != nil {
		t.Fatal(err)
	}
	if err = db.WithContext(ctx).Create(&model.User{ID: 1, TenantID: "100001", Account: "alice", Password: password, Name: "Alice", Email: "legacy@example.test", Status: 1}).Error; err != nil {
		t.Fatal(err)
	}
	return server, db, ctx, actor, backend, sink
}

// TestClientsRecoveryAndPermissions 验证真实目录、丢响应恢复、一次密钥、租户和实时撤权。
func TestClientsRecoveryAndPermissions(t *testing.T) {
	s, db, ctx, actor, b, _ := authFixture(t)
	verifyClientsRecoveryAndPermissions(t, s, db, ctx, actor, b)
}

func verifyClientsRecoveryAndPermissions(t *testing.T, s *AuthServer, db *gorm.DB, ctx context.Context, actor *actorClient, b *clientBackend) {
	t.Helper()
	req := &authv1.ClientMutationRequest{Action: "create", OperationKey: "client-operation-001", Name: "machine", Kind: "machine", Scopes: []string{"blade.api.read"}}
	b.failCreate = true
	if _, err := s.MutateClient(ctx, req); status.Code(err) != codes.Unavailable {
		t.Fatalf("expected uncertain operation: %v", err)
	}
	list, err := s.ListClients(ctx, nil)
	if err != nil || len(list.Records) != 1 || list.Records[0].State != "failed" {
		t.Fatalf("missing failure state: %v %v", list, err)
	}
	detail, err := s.GetClient(ctx, &authv1.GetClientRequest{Id: list.Records[0].Id})
	if err != nil || detail.RecoveryRequest == nil {
		t.Fatalf("missing recovery request: %v", err)
	}
	out, err := s.MutateClient(ctx, detail.RecoveryRequest)
	if err != nil || out.Secret == "" || len(b.clients) != 1 {
		t.Fatalf("recovery failed: %v", err)
	}
	again, err := s.MutateClient(ctx, req)
	if err != nil || !again.Replayed || again.Secret != "" {
		t.Fatal("secret replayed")
	}
	raw, _ := json.Marshal(detail)
	if strings.Contains(string(raw), out.Secret) {
		t.Fatal("secret leaked in metadata")
	}
	var operations []model.ClientOperation
	_ = db.WithContext(ctx).Find(&operations).Error
	raw, _ = json.Marshal(operations)
	if strings.Contains(string(raw), out.Secret) {
		t.Fatal("secret persisted")
	}
	other := jwt.WithClaims(tenant.WithTenant(ctx, "100002"), &jwt.BladeClaims{TenantID: "100002", UserID: 2})
	if _, err = s.GetClient(other, &authv1.GetClientRequest{Id: out.Client.Id}); status.Code(err) != codes.NotFound {
		t.Fatalf("cross tenant: %v", err)
	}
	actor.permissions = []string{"client:view"}
	if _, err = s.MutateClient(ctx, &authv1.ClientMutationRequest{Action: "rotate", OperationKey: "client-operation-002", Id: out.Client.Id, Revision: out.Client.Revision}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("revocation ignored: %v", err)
	}
	actor.permissions = append(actor.permissions, "client:rotate", "client:delete")
	rotated, err := s.MutateClient(ctx, &authv1.ClientMutationRequest{Action: "rotate", OperationKey: "client-operation-002", Id: out.Client.Id, Revision: out.Client.Revision})
	if err != nil || rotated.Secret == out.Secret || b.revoked != 1 {
		t.Fatalf("rotation: %v", err)
	}
	del := &authv1.ClientMutationRequest{Action: "delete", OperationKey: "client-operation-003", Id: out.Client.Id, Revision: rotated.Client.Revision}
	b.failDelete = true
	if _, err = s.MutateClient(ctx, del); status.Code(err) != codes.Unavailable {
		t.Fatal(err)
	}
	b.failDelete = false
	if _, err = s.MutateClient(ctx, del); err != nil {
		t.Fatal(err)
	}
	if len(b.clients) != 0 {
		t.Fatal("remote registration survived delete")
	}
}

// TestClientWebAllowlist 验证Web授权配置和精确回调白名单，拒绝旧伪CRUD字段。
func TestClientWebAllowlist(t *testing.T) {
	s, _, ctx, _, b, _ := authFixture(t)
	req := &authv1.ClientMutationRequest{Action: "create", OperationKey: "web-client-operation", Name: "web", Kind: "web", Scopes: []string{"openid"}, RedirectUris: []string{"https://app.example.test/callback?bad=1"}, RefreshEnabled: true}
	if _, err := s.MutateClient(ctx, req); status.Code(err) != codes.InvalidArgument {
		t.Fatal(err)
	}
	req.RedirectUris = []string{"https://app.example.test/callback"}
	out, err := s.MutateClient(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	remote := b.clients[out.Client.ClientId]
	if strings.Join(remote.GrantTypes, ",") != "authorization_code,refresh_token" || remote.TokenEndpointAuthMethod != "client_secret_basic" {
		t.Fatal("wrong Web protocol configuration")
	}
}

func sendCode(t *testing.T, s *AuthServer, ctx context.Context, email, purpose string) error {
	t.Helper()
	captcha, err := pkgcaptcha.GenerateCaptcha(ctx, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.SendEmailCode(ctx, &authv1.SendEmailCodeRequest{Email: email, Purpose: purpose, Password: "safe-password", CaptchaKey: captcha.Key, CaptchaCode: captcha.Code, ClientIp: "192.0.2.1"})
	return err
}
func resetEmailRate(t *testing.T, db *gorm.DB) {
	t.Helper()
	if err := db.WithContext(tenant.WithTenant(t.Context(), "100001")).Where("1=1").Delete(&model.EmailRate{}).Error; err != nil {
		t.Fatal(err)
	}
}

// TestEmailVerifiedBindingAndSingleConsumption 验证资料邮箱不能直接登录、安全绑定、摘要及多实例单次消费。
func TestEmailVerifiedBindingAndSingleConsumption(t *testing.T) {
	s, db, ctx, _, _, sink := authFixture(t)
	s.svcCtx.Config.Auth.LegacyUserIdentity = true
	if err := sendCode(t, s, ctx, "legacy@example.test", "login"); err != nil {
		t.Fatal(err)
	}
	if sink.code != "" {
		t.Fatal("unverified profile email became credential")
	}
	if err := sendCode(t, s, ctx, "login@example.test", "bind"); err != nil {
		t.Fatal(err)
	}
	bindCode := sink.code
	if _, err := s.VerifyEmailCode(ctx, &authv1.VerifyEmailCodeRequest{Email: "login@example.test", Purpose: "bind", Code: bindCode}); err != nil {
		t.Fatal(err)
	}
	resetEmailRate(t, db)
	if err := sendCode(t, s, ctx, "login@example.test", "login"); err != nil {
		t.Fatal(err)
	}
	code := sink.code
	var stored model.EmailCode
	if err := db.WithContext(ctx).First(&stored).Error; err != nil {
		t.Fatal(err)
	}
	if stored.Digest == code || len(stored.Digest) != 64 {
		t.Fatal("code not hashed")
	}
	second := NewAuthServer(s.svcCtx)
	var wg sync.WaitGroup
	var mu sync.Mutex
	success := 0
	for _, server := range []*AuthServer{s, second} {
		wg.Add(1)
		go func(server *AuthServer) {
			defer wg.Done()
			out, err := server.VerifyEmailCode(ctx, &authv1.VerifyEmailCodeRequest{Email: "login@example.test", Purpose: "login", Code: code})
			if err == nil {
				if out.TokenResult == nil {
					t.Error("missing tokens")
				}
				mu.Lock()
				success++
				mu.Unlock()
			}
		}(server)
	}
	wg.Wait()
	if success != 1 {
		t.Fatalf("single consumption successes=%d", success)
	}
	if err := db.WithContext(ctx).Model(&model.User{}).Where("id=1").UpdateColumn("email_revision", gorm.Expr("email_revision+1")).Error; err != nil {
		t.Fatal(err)
	}
	binding, err := s.GetEmailBinding(ctx, nil)
	if err != nil || binding.Email != "" {
		t.Fatal("profile change did not invalidate binding")
	}
}

// TestEmailExpiryAttemptsIsolationAndDelivery 验证过期、五次错误、租户隔离、限频及邮件失败不留下有效验证码。
func TestEmailExpiryAttemptsIsolationAndDelivery(t *testing.T) {
	s, db, ctx, _, _, sink := authFixture(t)
	s.svcCtx.Config.Auth.LegacyUserIdentity = true
	email := "bind@example.test"
	if err := sendCode(t, s, ctx, email, "bind"); err != nil {
		t.Fatal(err)
	}
	correct := sink.code
	other := jwt.WithClaims(tenant.WithTenant(ctx, "100002"), &jwt.BladeClaims{TenantID: "100002", UserID: 1})
	if _, err := s.VerifyEmailCode(other, &authv1.VerifyEmailCodeRequest{Email: email, Purpose: "bind", Code: correct}); err == nil {
		t.Fatal("cross tenant code accepted")
	}
	wrong := "000000"
	if wrong == correct {
		wrong = "111111"
	}
	for i := 0; i < 5; i++ {
		_, _ = s.VerifyEmailCode(ctx, &authv1.VerifyEmailCodeRequest{Email: email, Purpose: "bind", Code: wrong})
	}
	if _, err := s.VerifyEmailCode(ctx, &authv1.VerifyEmailCodeRequest{Email: email, Purpose: "bind", Code: correct}); err == nil {
		t.Fatal("attempt cap bypassed")
	}
	if err := sendCode(t, s, ctx, email, "bind"); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("rate bypass: %v", err)
	}
	resetEmailRate(t, db)
	if err := sendCode(t, s, ctx, email, "bind"); err != nil {
		t.Fatal(err)
	}
	if err := db.WithContext(ctx).Model(&model.EmailCode{}).Where("1=1").UpdateColumn("expires_at", time.Now().Add(-time.Minute).Unix()).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := s.VerifyEmailCode(ctx, &authv1.VerifyEmailCodeRequest{Email: email, Purpose: "bind", Code: sink.code}); err == nil {
		t.Fatal("expired code accepted")
	}
	resetEmailRate(t, db)
	sink.fail = true
	if err := sendCode(t, s, ctx, email, "bind"); err != nil {
		t.Fatal(err)
	}
	var count int64
	_ = db.WithContext(ctx).Model(&model.EmailCode{}).Count(&count).Error
	if count != 0 {
		t.Fatal("failed delivery retained code")
	}
}
