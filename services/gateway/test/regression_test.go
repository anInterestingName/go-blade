// Package test 通过独立装配的 HTTP 与 gRPC 服务验证新增功能边界。
package test

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	aiv1 "github.com/go-blade/api/proto/ai/v1"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/excel"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/mq"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/response"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	aitestkit "github.com/go-blade/services/ai/testkit"
	authtestkit "github.com/go-blade/services/auth/testkit"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/go-blade/services/gateway/internal/svc"
	resourcetestkit "github.com/go-blade/services/resource/testkit"
	systestkit "github.com/go-blade/services/system/testkit"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type regressionGateway struct {
	registrationCode string
	ctx              *svc.ServiceContext
	db               *gorm.DB
	server           *rest.Server
	auth             authv1.AuthServiceClient
	system           systemv1.SystemServiceClient
	resource         resourcev1.ResourceServiceClient
	storageEndpoint  string
	ai               aiv1.AIServiceClient
	jwt              *jwt.JWTHandler
}

func newRegressionGateway(t *testing.T) *regressionGateway {
	t.Helper()
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "regression.db")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	return newRegressionGatewayWithDB(t, db)
}

func newRegressionGatewayWithDB(t *testing.T, db *gorm.DB) *regressionGateway {
	t.Helper()
	broker := mq.NewMemoryBroker(mq.Config{ServiceName: t.Name()})
	t.Cleanup(func() { _ = broker.Close(context.Background()) })
	return newRegressionGatewayWithBroker(t, db, broker)
}

func newRegressionGatewayWithBroker(t *testing.T, db *gorm.DB, broker mq.Broker) *regressionGateway {
	t.Helper()
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	// SQLite 只有一个写连接，业务事务与后台审计消费者共享该连接。
	if db.Dialector.Name() == "sqlite" {
		sqlDB.SetMaxOpenConns(1)
	}
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))
	sink := &registrationInbox{}
	authServer, err := authtestkit.NewEmbeddedEmailAuthServer(db, nil, "regression-gateway-secret-32bytes", sink)
	require.NoError(t, err)
	authtestkit.AttachSettingsClient(authServer, &regressionDBSettingsClient{db: db})
	systemServer, err := systestkit.NewEmbeddedSystemServer(db, broker)
	require.NoError(t, err)
	resourceServer, mockS3, err := resourcetestkit.NewEmbeddedResourceServerWithMockS3(db, broker)
	require.NoError(t, err)
	t.Cleanup(mockS3.Close)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := pkgrpc.NewServer(grpc.MaxRecvMsgSize(20*1024*1024 + 4096))
	authv1.RegisterAuthServiceServer(grpcServer, authServer)
	systemv1.RegisterSystemServiceServer(grpcServer, systemServer)
	if settingsSrv, ok := systemServer.(settingsv1.SettingsServiceServer); ok {
		settingsv1.RegisterSettingsServiceServer(grpcServer, settingsSrv)
	}
	resourcev1.RegisterResourceServiceServer(grpcServer, resourceServer)
	t.Cleanup(func() { grpcServer.Stop(); _ = lis.Close() })
	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	aiServer, err := aitestkit.NewEmbeddedAIServer(db, broker, systemv1.NewSystemServiceClient(conn))
	require.NoError(t, err)
	aiv1.RegisterAIServiceServer(grpcServer, aiServer)
	go func() { _ = grpcServer.Serve(lis) }()
	c := config.Config{
		Auth: config.AuthConfig{
			AccessSecret: "regression-gateway-secret-32bytes",
			Whitelist: []string{
				"/blade-auth/oauth/token",
				"/blade-auth/oauth/captcha",
				"/blade-auth/oauth/refresh-token",
			},
		},
	}
	c.RestConf = rest.RestConf{Host: "127.0.0.1", Port: 0}
	if broker == nil {
		enabled := false
		c.MQ.Enabled = &enabled
	}
	svcCtx := svc.NewServiceContext(c, broker)
	svcCtx.AuthClient = authv1.NewAuthServiceClient(conn)
	svcCtx.SystemClient = systemv1.NewSystemServiceClient(conn)
	svcCtx.SettingsClient = settingsv1.NewSettingsServiceClient(conn)
	svcCtx.ResourceClient = resourcev1.NewResourceServiceClient(conn)
	svcCtx.AIClient = aiv1.NewAIServiceClient(conn)
	t.Cleanup(svcCtx.Close)
	server := rest.MustNewServer(c.RestConf)
	t.Cleanup(server.Stop)
	handler.RegisterHandlers(server, svcCtx)
	result := &regressionGateway{
		ctx: svcCtx, db: db, server: server, auth: svcCtx.AuthClient, system: svcCtx.SystemClient,
		resource: svcCtx.ResourceClient, storageEndpoint: mockS3.URL(), ai: svcCtx.AIClient, jwt: svcCtx.JWTHandler,
	}
	sink.receive = func(code string) { result.registrationCode = code }
	return result
}

type registrationInbox struct{ receive func(string) }

type regressionDBSettingsClient struct {
	settingsv1.SettingsServiceClient
	db *gorm.DB
}

func (c *regressionDBSettingsClient) GetRuntimeSetting(ctx context.Context, req *settingsv1.GetRuntimeSettingRequest, _ ...grpc.CallOption) (*settingsv1.GetRuntimeSettingResponse, error) {
	var def settings.Definition
	found := false
	for _, d := range authv1.SettingsDefinitions() {
		if d.Key == req.GetKey() {
			def = d
			found = true
			break
		}
	}
	if !found {
		return nil, status.Errorf(codes.NotFound, "unknown auth setting: %s", req.GetKey())
	}
	tid := tenant.FromTenant(ctx)
	var row struct {
		ParamValue  string
		LockVersion int64
	}
	res := c.db.WithContext(ctx).Table("blade_param").
		Select("param_value, lock_version").
		Where("tenant_id = ? AND param_key = ? AND status = 1 AND is_deleted = 0", tid, def.StorageKey()).
		Limit(1).
		Find(&row)
	if res.Error != nil {
		return nil, status.Error(codes.Unavailable, "settings db error")
	}
	if res.RowsAffected == 0 {
		return &settingsv1.GetRuntimeSettingResponse{
			Record: &settingsv1.SettingRecord{
				Key:       def.Key,
				ValueType: settings.TypeBool,
				Source:    settings.SourceDefault,
				Version:   0,
				Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: def.DefaultBool},
			},
		}, nil
	}
	val, err := settings.ParseBoolStorageValue(row.ParamValue)
	if err != nil {
		return nil, status.Error(codes.Internal, "invalid bool setting value")
	}
	ver := row.LockVersion
	if ver <= 0 {
		ver = 1
	}
	return &settingsv1.GetRuntimeSettingResponse{
		Record: &settingsv1.SettingRecord{
			Key:       def.Key,
			ValueType: settings.TypeBool,
			Source:    settings.SourceExplicit,
			Version:   ver,
			Value:     &settingsv1.SettingRecord_BoolValue{BoolValue: val},
		},
	}, nil
}

func (c *regressionDBSettingsClient) GetRuntimeAuthSecurityPolicy(_ context.Context, _ *settingsv1.GetRuntimeAuthSecurityPolicyRequest, _ ...grpc.CallOption) (*settingsv1.GetRuntimeAuthSecurityPolicyResponse, error) {
	return &settingsv1.GetRuntimeAuthSecurityPolicyResponse{
		MaxLoginAttempts:    5,
		LockDurationMinutes: 15,
		PasswordMinLength:   8,
		Version:             0,
	}, nil
}

func (s *registrationInbox) Send(_ context.Context, _ string, code string) error {
	if s.receive != nil {
		s.receive(code)
	}
	return nil
}

type gatewayUploadedAttach struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	Link         string `json:"link"`
	OriginalName string `json:"original_name"`
	Extension    string `json:"extension"`
}

func directUploadAttachViaRPC(t *testing.T, ctx context.Context, client resourcev1.ResourceServiceClient, filename string, data []byte, contentType string) *resourcev1.AttachInfo {
	t.Helper()
	initResp, err := client.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: filename,
		Size:             int64(len(data)),
		ContentType:      contentType,
	})
	require.NoError(t, err)
	require.Equal(t, "presigned_put", initResp.GetMode())
	require.NotEmpty(t, initResp.GetUploadUrl())

	putReq, err := http.NewRequest(http.MethodPut, initResp.GetUploadUrl(), bytes.NewReader(data))
	require.NoError(t, err)
	putReq.ContentLength = int64(len(data))
	for k, v := range initResp.GetRequiredHeaders() {
		if strings.EqualFold(k, "content-length") {
			continue
		}
		putReq.Header.Set(k, v)
	}
	putResp, err := http.DefaultClient.Do(putReq)
	require.NoError(t, err)
	_ = putResp.Body.Close()
	require.Equal(t, http.StatusOK, putResp.StatusCode)

	compResp, err := client.CompleteDirectUpload(ctx, &resourcev1.CompleteDirectUploadRequest{
		UploadId: initResp.GetUploadId(),
	})
	require.NoError(t, err)
	require.NotNil(t, compResp.GetAttach())
	return compResp.GetAttach()
}

func directUploadAttachViaGateway(t *testing.T, server *rest.Server, tenantID, accessToken, filename string, data []byte, contentType string) gatewayUploadedAttach {
	t.Helper()
	initBody, err := json.Marshal(map[string]any{
		"original_filename": filename,
		"size":              len(data),
		"content_type":      contentType,
	})
	require.NoError(t, err)
	initReq := httptest.NewRequest(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/init", bytes.NewReader(initBody))
	initReq.Header.Set("Content-Type", "application/json")
	initReq.Header.Set("Blade-Tenant-Id", tenantID)
	initReq.Header.Set("Blade-Auth", "bearer "+accessToken)
	initRec := httptest.NewRecorder()
	server.ServeHTTP(initRec, initReq)
	var initEnv response.Response[struct {
		Mode            string            `json:"mode"`
		UploadID        string            `json:"upload_id"`
		ObjectKey       string            `json:"object_key"`
		UploadURL       string            `json:"upload_url"`
		RequiredHeaders map[string]string `json:"required_headers"`
	}]
	decodeRegressionResponse(t, initRec, &initEnv)
	require.True(t, initEnv.Success, "direct-upload init failed: %s", initRec.Body.String())
	require.Equal(t, "presigned_put", initEnv.Data.Mode)
	require.NotEmpty(t, initEnv.Data.UploadURL)

	putReq, err := http.NewRequest(http.MethodPut, initEnv.Data.UploadURL, bytes.NewReader(data))
	require.NoError(t, err)
	putReq.ContentLength = int64(len(data))
	for k, v := range initEnv.Data.RequiredHeaders {
		if strings.EqualFold(k, "content-length") {
			continue
		}
		putReq.Header.Set(k, v)
	}
	putResp, err := http.DefaultClient.Do(putReq)
	require.NoError(t, err)
	_ = putResp.Body.Close()
	require.Equal(t, http.StatusOK, putResp.StatusCode)

	compReq := httptest.NewRequest(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/complete",
		strings.NewReader(fmt.Sprintf(`{"upload_id":%q}`, initEnv.Data.UploadID)))
	compReq.Header.Set("Content-Type", "application/json")
	compReq.Header.Set("Blade-Tenant-Id", tenantID)
	compReq.Header.Set("Blade-Auth", "bearer "+accessToken)
	compRec := httptest.NewRecorder()
	server.ServeHTTP(compRec, compReq)
	var compEnv response.Response[gatewayUploadedAttach]
	decodeRegressionResponse(t, compRec, &compEnv)
	require.True(t, compEnv.Success, "direct-upload complete failed: %s", compRec.Body.String())
	return compEnv.Data
}

func (g *regressionGateway) directUpload(t *testing.T, tenantID, filename string, data []byte, contentType string) gatewayUploadedAttach {
	t.Helper()
	ctx := regressionTenant(t, g, tenantID)
	claims := jwt.FromClaims(ctx)
	token, err := g.jwt.GenerateToken(jwt.TokenPayload{TenantID: tenantID, UserID: claims.UserID, RoleName: "administrator", Account: "admin"})
	require.NoError(t, err)
	return directUploadAttachViaGateway(t, g.server, tenantID, token.AccessToken, filename, data, contentType)
}

func (g *regressionGateway) request(t *testing.T, tenantID, method, path, contentType, body string) *httptest.ResponseRecorder {
	t.Helper()
	ctx := regressionTenant(t, g, tenantID)
	claims := jwt.FromClaims(ctx)
	token, err := g.jwt.GenerateToken(jwt.TokenPayload{TenantID: tenantID, UserID: claims.UserID, RoleName: "administrator", Account: "admin"})
	require.NoError(t, err)
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Blade-Auth", "bearer "+token.AccessToken)
	req.Header.Set(tenant.HeaderTenantID, tenantID)
	req.Header.Set("Content-Type", contentType)
	w := httptest.NewRecorder()
	g.server.ServeHTTP(w, req)
	return w
}

func regressionTenant(t *testing.T, g *regressionGateway, tenantID string) context.Context {
	t.Helper()
	ctx := t.Context()
	code, err := strconv.ParseInt(tenantID, 10, 64)
	require.NoError(t, err)
	userID, roleID := int64(9220000000000000000)-code, 8100000+code
	require.NoError(t, g.db.Exec("INSERT OR IGNORE INTO blade_role (id, tenant_id, role_name, role_alias, data_scope_type, is_deleted) VALUES (?, ?, '测试管理员', 'administrator', 1, 0)", roleID, tenantID).Error)
	require.NoError(t, g.db.Exec("INSERT OR IGNORE INTO blade_user (id, tenant_id, account, password, name, role_id, status, is_deleted) VALUES (?, ?, '__rbac_test_admin', 'fixture', '测试管理员', ?, 1, 0)", userID, tenantID, strconv.FormatInt(roleID, 10)).Error)
	return jwt.WithClaims(tenant.WithTenant(ctx, tenantID), &jwt.BladeClaims{TenantID: tenantID, UserID: userID, RoleID: strconv.FormatInt(roleID, 10), RoleName: "administrator"})
}

// TestGateway_UserExportIncludesEveryPage 验证导出超过单页限制的数据且保持租户隔离与 ID 精度。
func TestGateway_UserExportIncludesEveryPage(t *testing.T) {
	g := newRegressionGateway(t)
	for i := 0; i < 501; i++ {
		require.NoError(t, g.db.Exec("INSERT INTO blade_user (id, tenant_id, account, password, name, status, is_deleted) VALUES (?, ?, ?, ?, ?, 1, 0)", 1123598821738675200+int64(i), "100001", fmt.Sprintf("export_%03d", i), "fixture", "导出用户").Error)
	}
	require.NoError(t, g.db.Exec("INSERT INTO blade_user (id, tenant_id, account, password, name, status, is_deleted) VALUES (42, '100002', 'other_tenant', 'fixture', '其他租户', 1, 0)").Error)
	w := g.request(t, "100001", http.MethodGet, "/blade-system/user/export", "", "")
	require.Equal(t, http.StatusOK, w.Code)
	rows, err := csv.NewReader(bytes.NewReader(bytes.TrimPrefix(w.Body.Bytes(), excel.UTF8BOM))).ReadAll()
	require.NoError(t, err)
	require.Equal(t, 503, len(rows), "导出应包含表头、登录管理员和全部 501 条用户")
	require.Equal(t, "1123598821738675200", rows[len(rows)-1][0])
	require.NotContains(t, w.Body.String(), "other_tenant")
}

// 供后续独立导入与隔离场景解码统一响应。
func decodeRegressionResponse(t *testing.T, w *httptest.ResponseRecorder, target any) {
	t.Helper()
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), target), w.Body.String())
}

// TestGateway_UserImportReportsPartialSuccess 验证失败行不覆盖成功记录且结果可供安全重试。
func TestGateway_UserImportReportsPartialSuccess(t *testing.T) {
	g := newRegressionGateway(t)
	ctx := regressionTenant(t, g, "100001")
	_, err := g.system.SaveUser(ctx, &systemv1.SaveUserRequest{Account: "duplicate", Name: "原有用户", Password: "Original#123"})
	require.NoError(t, err)
	body := "登录账号,用户姓名,电子邮箱\nnew_first,第一行,first@example.test\n\nduplicate,重复行,duplicate@example.test\nnew_last,末行,last@example.test\n"
	w := g.request(t, "100001", http.MethodPost, "/blade-system/user/import", "text/csv", body)
	var result response.Response[struct {
		Imported int              `json:"imported"`
		IDs      []string         `json:"ids"`
		Errors   []excel.RowError `json:"errors"`
	}]
	decodeRegressionResponse(t, w, &result)
	require.False(t, result.Success)
	require.Equal(t, 2, result.Data.Imported)
	require.Len(t, result.Data.IDs, 2)
	require.Len(t, result.Data.Errors, 1)
	require.Equal(t, 4, result.Data.Errors[0].Row)
	users, err := g.system.ListUsers(ctx, &systemv1.ListUsersRequest{Size: 20})
	require.NoError(t, err)
	require.EqualValues(t, 4, users.Total)
	// 重复提交应明确报告每行失败，不新增重复账号。
	w = g.request(t, "100001", http.MethodPost, "/blade-system/user/import", "text/csv", body)
	decodeRegressionResponse(t, w, &result)
	require.Zero(t, result.Data.Imported)
	require.Len(t, result.Data.Errors, 3)
	users, err = g.system.ListUsers(ctx, &systemv1.ListUsersRequest{Size: 20})
	require.NoError(t, err)
	require.EqualValues(t, 4, users.Total)
}

// TestGateway_CrossTenantWritesCannotChangeOwnerData 验证跨租户修改、删除、密码重置与对象访问均不能改变所有者数据。
func TestGateway_CrossTenantWritesCannotChangeOwnerData(t *testing.T) {
	t.Run("users", func(t *testing.T) {
		g := newRegressionGateway(t)
		owner := regressionTenant(t, g, "100001")
		created, err := g.system.SaveUser(owner, &systemv1.SaveUserRequest{Account: "owner_user", Name: "原姓名", Password: "OwnerPass#123"})
		require.NoError(t, err)
		idBody := fmt.Sprintf(`{"ids":["%d"]}`, created.Id)
		var result response.Response[map[string]int]
		for _, path := range []string{"/blade-system/user/reset-password", "/blade-system/user/remove"} {
			decodeRegressionResponse(t, g.request(t, "100002", http.MethodPost, path, "application/json", idBody), &result)
			require.Zero(t, result.Data["affected"])
		}
		decodeRegressionResponse(t, g.request(t, "100002", http.MethodPost, "/blade-system/user/submit", "application/json", fmt.Sprintf(`{"id":"%d","account":"stolen","name":"被修改"}`, created.Id)), &result)
		require.False(t, result.Success)
		user, err := g.system.GetUser(owner, &systemv1.GetUserRequest{UserId: created.Id})
		require.NoError(t, err)
		require.Equal(t, "原姓名", user.User.Name)
		userCtx := jwt.WithClaims(owner, &jwt.BladeClaims{TenantID: "100001", UserID: created.Id})
		_, err = g.system.UpdatePassword(userCtx, &systemv1.UpdatePasswordRequest{OldPassword: "OwnerPass#123", NewPassword: "NewOwner#456"})
		require.NoError(t, err, "跨租户重置不得改变所有者原密码")
	})
	t.Run("posts", func(t *testing.T) {
		g := newRegressionGateway(t)
		owner := regressionTenant(t, g, "100001")
		created, err := g.system.SavePost(owner, &systemv1.SavePostRequest{PostCode: "engineer", PostName: "工程师"})
		require.NoError(t, err)
		var result response.Response[map[string]int]
		decodeRegressionResponse(t, g.request(t, "100002", http.MethodPost, "/blade-system/post/submit", "application/json", fmt.Sprintf(`{"id":"%d","post_code":"stolen","post_name":"被修改"}`, created.Id)), &result)
		require.False(t, result.Success)
		decodeRegressionResponse(t, g.request(t, "100002", http.MethodPost, "/blade-system/post/remove", "application/json", fmt.Sprintf(`{"ids":["%d"]}`, created.Id)), &result)
		require.Zero(t, result.Data["affected"])
		posts, err := g.system.ListPosts(owner, &systemv1.ListPostsRequest{Size: 10})
		require.NoError(t, err)
		require.Len(t, posts.Records, 1)
		require.Equal(t, "工程师", posts.Records[0].PostName)
	})
	t.Run("attaches", func(t *testing.T) {
		g := newRegressionGateway(t)
		owner := regressionTenant(t, g, "100001")
		createdAttach := directUploadAttachViaRPC(t, owner, g.resource, "owner.pdf", []byte("%PDF-1.7\nowner content"), "application/pdf")
		var result response.Response[struct {
			Affected int64 `json:"affected"`
			Results  []struct {
				State string `json:"state"`
			} `json:"results"`
		}]
		decodeRegressionResponse(t, g.request(t, "100002", http.MethodPost, "/blade-resource/attach/remove", "application/json", fmt.Sprintf(`{"ids":["%d"]}`, createdAttach.Id)), &result)
		require.Zero(t, result.Data.Affected)
		_, err := g.resource.GetPresignedURL(regressionTenant(t, g, "100002"), &resourcev1.GetPresignedURLRequest{Method: "GET", ObjectKey: createdAttach.Name})
		require.Error(t, err, "其他租户不得取得对象下载链接")
		attaches, err := g.resource.ListAttaches(owner, &resourcev1.ListAttachesRequest{Size: 10})
		require.NoError(t, err)
		require.Len(t, attaches.Records, 1)
		_, err = g.resource.GetPresignedURL(owner, &resourcev1.GetPresignedURLRequest{Method: "GET", ObjectKey: createdAttach.Name})
		require.NoError(t, err)
	})
}

// TestGateway_InvalidIDListsAreRejected 验证非法 ID 不会被静默丢弃后继续执行批量写操作。
func TestGateway_InvalidIDListsAreRejected(t *testing.T) {
	g := newRegressionGateway(t)
	for _, tc := range []struct{ name, query, body string }{
		{"empty", "", `{"ids":[]}`},
		{"malformed_json", "", `{"ids":`},
		{"negative", "", `{"ids":[-1]}`},
		{"overflow", "", `{"ids":["9223372036854775808"]}`},
		{"mixed_query", "?ids=1,nope", ""},
		{"zero_query", "?ids=0", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var result response.Response[any]
			decodeRegressionResponse(t, g.request(t, "100001", http.MethodPost, "/blade-system/user/remove"+tc.query, "application/json", tc.body), &result)
			require.False(t, result.Success)
			require.Equal(t, xerr.RequestParamError, result.Code)
		})
	}
}

// TestGateway_InvalidImportsDoNotCreateUsers 验证空表、缺少必填列与损坏 CSV 不会落下部分用户。
func TestGateway_InvalidImportsDoNotCreateUsers(t *testing.T) {
	g := newRegressionGateway(t)
	for name, body := range map[string]string{
		"empty":                   "",
		"headers_only":            "登录账号,用户姓名\n",
		"missing_required_column": "登录账号\nalice\n",
		"malformed":               "登录账号,用户姓名\nalice,甲\nbob,\"unterminated",
	} {
		t.Run(name, func(t *testing.T) {
			var result response.Response[any]
			decodeRegressionResponse(t, g.request(t, "100001", http.MethodPost, "/blade-system/user/import", "text/csv", body), &result)
			require.False(t, result.Success)
			require.Equal(t, xerr.RequestParamError, result.Code)
			users, err := g.system.ListUsers(regressionTenant(t, g, "100001"), &systemv1.ListUsersRequest{Size: 10})
			require.NoError(t, err)
			require.EqualValues(t, 1, users.Total, "仅保留登录管理员")
		})
	}
}
