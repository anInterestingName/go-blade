package test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/oss"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/response"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	authtestkit "github.com/go-blade/services/auth/testkit"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/go-blade/services/gateway/internal/svc"
	resourcetestkit "github.com/go-blade/services/resource/testkit"
	systestkit "github.com/go-blade/services/system/testkit"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type gwMockS3Store struct {
	mu      sync.RWMutex
	objects map[string][]byte
	server  *httptest.Server
}

func newGWMockS3Store(t *testing.T) *gwMockS3Store {
	t.Helper()
	store := &gwMockS3Store{objects: make(map[string][]byte)}
	store.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			store.mu.Lock()
			store.objects[r.URL.Path] = body
			store.mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case http.MethodHead:
			store.mu.RLock()
			data, ok := store.objects[r.URL.Path]
			store.mu.RUnlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			store.mu.RLock()
			data, ok := store.objects[r.URL.Path]
			store.mu.RUnlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if disp := r.URL.Query().Get("response-content-disposition"); disp != "" {
				w.Header().Set("Content-Disposition", disp)
			}
			if rng := strings.TrimSpace(r.Header.Get("Range")); strings.HasPrefix(rng, "bytes=0-") {
				if len(data) == 0 {
					w.Header().Set("Content-Range", "bytes */0")
					w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
					return
				}
				end, err := strconv.Atoi(strings.TrimPrefix(rng, "bytes=0-"))
				if err == nil && end >= 0 {
					if end >= len(data) {
						end = len(data) - 1
					}
					slice := data[:end+1]
					w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", end, len(data)))
					w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(slice)
					return
				}
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		case http.MethodDelete:
			store.mu.Lock()
			delete(store.objects, r.URL.Path)
			store.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(store.server.Close)
	return store
}

func (s *gwMockS3Store) has(bucket, key string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.objects["/"+bucket+"/"+key]
	return ok
}

type resourcePresignE2EStack struct {
	db         *gorm.DB
	identityDB *gorm.DB
	server     *rest.Server
	jwt        *jwt.JWTHandler
}

func newResourcePresignE2EStack(t *testing.T, db *gorm.DB, ossCfg oss.Config) *resourcePresignE2EStack {
	t.Helper()
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	identityDB := db
	if db.Dialector.Name() == "sqlite" {
		sqlDB, err := db.DB()
		require.NoError(t, err)
		sqlDB.SetMaxOpenConns(1)
		t.Cleanup(func() { _ = sqlDB.Close() })
		require.NoError(t, db.Use(tenant.NewTenantPlugin()))
		require.NoError(t, db.Use(database.NewAuditPlugin()))
		require.NoError(t, db.Use(database.NewDataScopePlugin()))
	} else {
		var err error
		identityDB, err = gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "identity_helper.db")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
		require.NoError(t, err)
		sqlDB, err := identityDB.DB()
		require.NoError(t, err)
		sqlDB.SetMaxOpenConns(1)
		t.Cleanup(func() { _ = sqlDB.Close() })
		require.NoError(t, identityDB.Use(tenant.NewTenantPlugin()))
		require.NoError(t, identityDB.Use(database.NewAuditPlugin()))
		require.NoError(t, identityDB.Use(database.NewDataScopePlugin()))
	}

	broker := mq.NewMemoryBroker(mq.Config{ServiceName: t.Name()})
	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	secret := "resource-presign-e2e-jwt-secret-32b"
	authServer, err := authtestkit.NewEmbeddedEmailAuthServer(identityDB, nil, secret, &registrationInbox{})
	require.NoError(t, err)
	authtestkit.AttachSettingsClient(authServer, &regressionDBSettingsClient{db: identityDB})
	systemServer, err := systestkit.NewEmbeddedSystemServer(identityDB, broker)
	require.NoError(t, err)
	resourceServer, err := resourcetestkit.NewEmbeddedResourceServerWithOSS(db, broker, ossCfg)
	require.NoError(t, err)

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
	go func() { _ = grpcServer.Serve(lis) }()

	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	c := config.Config{
		Auth: config.AuthConfig{
			AccessSecret: secret,
			Whitelist:    []string{"/ping"},
		},
	}
	c.RestConf = rest.RestConf{Host: "127.0.0.1", Port: 0}
	enabled := false
	c.MQ.Enabled = &enabled
	svcCtx := svc.NewServiceContext(c, broker)
	svcCtx.AuthClient = authv1.NewAuthServiceClient(conn)
	svcCtx.SystemClient = systemv1.NewSystemServiceClient(conn)
	svcCtx.SettingsClient = settingsv1.NewSettingsServiceClient(conn)
	svcCtx.ResourceClient = resourcev1.NewResourceServiceClient(conn)
	t.Cleanup(svcCtx.Close)

	server := rest.MustNewServer(c.RestConf)
	t.Cleanup(server.Stop)
	handler.RegisterHandlers(server, svcCtx)

	return &resourcePresignE2EStack{
		db:         db,
		identityDB: identityDB,
		server:     server,
		jwt:        svcCtx.JWTHandler,
	}
}

func (s *resourcePresignE2EStack) seedAdmin(t *testing.T, tenantID string) string {
	t.Helper()
	userID := snowflake.NextID().Int64()
	roleID := snowflake.NextID().Int64()
	now := time.Now().UTC()
	ctx := tenant.WithCrossTenant(context.Background())

	require.NoError(t, s.identityDB.WithContext(ctx).Exec(
		`INSERT INTO blade_role (id, tenant_id, role_name, role_alias, data_scope_type, create_time, update_time, status, is_deleted)
		 VALUES (?, ?, '测试超管', 'administrator', 1, ?, ?, 1, 0)`,
		roleID, tenantID, now, now,
	).Error)
	require.NoError(t, s.identityDB.WithContext(ctx).Exec(
		`INSERT INTO blade_user (id, tenant_id, account, password, name, role_id, create_time, update_time, status, is_deleted)
		 VALUES (?, ?, ?, 'fixture', '测试超管', ?, ?, ?, 1, 0)`,
		userID, tenantID, "admin_"+strconv.FormatInt(userID, 10), strconv.FormatInt(roleID, 10), now, now,
	).Error)

	tok, err := s.jwt.GenerateToken(jwt.TokenPayload{
		TenantID: tenantID,
		UserID:   userID,
		RoleID:   strconv.FormatInt(roleID, 10),
		RoleName: "administrator",
		Account:  "admin",
		UserName: "测试超管",
	})
	require.NoError(t, err)
	return tok.AccessToken
}

func (s *resourcePresignE2EStack) doHTTP(method, path, body, token, tenantID string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.RemoteAddr = "198.51.100.88:12345"
	req.Header.Set(tenant.HeaderTenantID, tenantID)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Blade-Auth", "bearer "+token)
	}
	rec := httptest.NewRecorder()
	s.server.ServeHTTP(rec, req)
	return rec
}

func exerciseResourcePresignGatewayE2E(t *testing.T, db *gorm.DB) {
	t.Helper()
	mockS3 := newGWMockS3Store(t)
	localDir := t.TempDir()
	stack := newResourcePresignE2EStack(t, db, oss.Config{
		Driver:               oss.DriverLocal,
		BaseDir:              localDir,
		SecretKey:            "local-presign-secret-key-for-e2e",
		AllowPrivateEndpoint: true,
	})

	const tenantID = "000000"
	token := stack.seedAdmin(t, tenantID)

	// 1. 新增并激活 MinIO 存储配置（含 PublicEndpoint / UsePathStyle=1 / MaxFileSize=10MiB）
	saveRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/submit", fmt.Sprintf(`{
		"category": "minio",
		"oss_code": "gw-minio-e2e",
		"endpoint": %q,
		"public_endpoint": %q,
		"use_path_style": 1,
		"max_file_size": 10485760,
		"access_key": "minioadmin",
		"secret_key": "minio-secret-e2e",
		"bucket_name": "blade",
		"region": "us-east-1"
	}`, mockS3.server.URL, mockS3.server.URL), token, tenantID)
	require.Equal(t, http.StatusOK, saveRec.Code)
	var saveEnv response.Response[struct {
		ID string `json:"id"`
	}]
	require.NoError(t, json.Unmarshal(saveRec.Body.Bytes(), &saveEnv))
	require.Equal(t, 200, saveEnv.Code)
	ossID := saveEnv.Data.ID
	require.NotEmpty(t, ossID)

	enableRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/enable", fmt.Sprintf(`{"id":%q}`, ossID), token, tenantID)
	require.Equal(t, http.StatusOK, enableRec.Code)

	// 2. Gateway -> Resource -> Mock S3 预签名直传完整闭环
	pngBytes := []byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44, 0x52}
	initRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/init", fmt.Sprintf(`{
		"original_filename": "gw-banner.png",
		"size": %d,
		"content_type": "image/png",
		"remark": "网关直传首图"
	}`, len(pngBytes)), token, tenantID)
	require.Equal(t, http.StatusOK, initRec.Code)
	var initEnv response.Response[struct {
		Mode      string `json:"mode"`
		UploadID  string `json:"upload_id"`
		ObjectKey string `json:"object_key"`
		UploadURL string `json:"upload_url"`
	}]
	require.NoError(t, json.Unmarshal(initRec.Body.Bytes(), &initEnv))
	require.Equal(t, 200, initEnv.Code)
	require.Equal(t, "presigned_put", initEnv.Data.Mode)

	putReq, err := http.NewRequest(http.MethodPut, initEnv.Data.UploadURL, bytes.NewReader(pngBytes))
	require.NoError(t, err)
	putReq.ContentLength = int64(len(pngBytes))
	putResp, err := http.DefaultClient.Do(putReq)
	require.NoError(t, err)
	_ = putResp.Body.Close()
	require.Equal(t, http.StatusOK, putResp.StatusCode)

	compRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/complete",
		fmt.Sprintf(`{"upload_id":%q}`, initEnv.Data.UploadID), token, tenantID)
	require.Equal(t, http.StatusOK, compRec.Code)
	var compEnv response.Response[struct {
		ID           string `json:"id"`
		Name         string `json:"name"`
		OriginalName string `json:"original_name"`
		Remark       string `json:"remark"`
		Status       int32  `json:"status"`
	}]
	require.NoError(t, json.Unmarshal(compRec.Body.Bytes(), &compEnv))
	require.Equal(t, 200, compEnv.Code)
	attachID := compEnv.Data.ID
	require.NotEmpty(t, attachID)
	require.Equal(t, initEnv.Data.ObjectKey, compEnv.Data.Name)
	require.Equal(t, "网关直传首图", compEnv.Data.Remark)

	// 3. 大小不符与魔数伪造补偿删除
	badSizeInitRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/init",
		fmt.Sprintf(`{"original_filename":"bad-size.png","size":%d,"content_type":"image/png"}`, len(pngBytes)), token, tenantID)
	var badSizeEnv response.Response[struct {
		UploadID  string `json:"upload_id"`
		ObjectKey string `json:"object_key"`
		UploadURL string `json:"upload_url"`
	}]
	require.NoError(t, json.Unmarshal(badSizeInitRec.Body.Bytes(), &badSizeEnv))
	badPutReq, _ := http.NewRequest(http.MethodPut, badSizeEnv.Data.UploadURL, bytes.NewReader([]byte{1, 2}))
	badPutResp, err := http.DefaultClient.Do(badPutReq)
	require.NoError(t, err)
	_ = badPutResp.Body.Close()
	badSizeCompRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/complete",
		fmt.Sprintf(`{"upload_id":%q}`, badSizeEnv.Data.UploadID), token, tenantID)
	var badSizeCompEnv response.Response[json.RawMessage]
	require.NoError(t, json.Unmarshal(badSizeCompRec.Body.Bytes(), &badSizeCompEnv))
	require.Equal(t, xerr.ResourceUploadSizeMismatch, badSizeCompEnv.Code)
	require.False(t, mockS3.has("blade", badSizeEnv.Data.ObjectKey))

	elfBytes := append([]byte{0x7f, 'E', 'L', 'F'}, bytes.Repeat([]byte{0}, 12)...)
	badMagicInitRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/init",
		fmt.Sprintf(`{"original_filename":"bad-magic.png","size":%d,"content_type":"image/png"}`, len(elfBytes)), token, tenantID)
	var badMagicEnv response.Response[struct {
		UploadID  string `json:"upload_id"`
		ObjectKey string `json:"object_key"`
		UploadURL string `json:"upload_url"`
	}]
	require.NoError(t, json.Unmarshal(badMagicInitRec.Body.Bytes(), &badMagicEnv))
	magicPutReq, _ := http.NewRequest(http.MethodPut, badMagicEnv.Data.UploadURL, bytes.NewReader(elfBytes))
	magicPutResp, err := http.DefaultClient.Do(magicPutReq)
	require.NoError(t, err)
	_ = magicPutResp.Body.Close()
	badMagicCompRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/complete",
		fmt.Sprintf(`{"upload_id":%q}`, badMagicEnv.Data.UploadID), token, tenantID)
	var badMagicCompEnv response.Response[json.RawMessage]
	require.NoError(t, json.Unmarshal(badMagicCompRec.Body.Bytes(), &badMagicCompEnv))
	require.Equal(t, xerr.ResourceUploadContentInvalid, badMagicCompEnv.Code)
	require.False(t, mockS3.has("blade", badMagicEnv.Data.ObjectKey))

	// 4. AbortDirectUpload 中止清理
	abortInitRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/init",
		fmt.Sprintf(`{"original_filename":"abort.png","size":%d,"content_type":"image/png"}`, len(pngBytes)), token, tenantID)
	var abortInitEnv response.Response[struct {
		UploadID  string `json:"upload_id"`
		ObjectKey string `json:"object_key"`
		UploadURL string `json:"upload_url"`
	}]
	require.NoError(t, json.Unmarshal(abortInitRec.Body.Bytes(), &abortInitEnv))
	abortPutReq, _ := http.NewRequest(http.MethodPut, abortInitEnv.Data.UploadURL, bytes.NewReader(pngBytes))
	abortPutResp, err := http.DefaultClient.Do(abortPutReq)
	require.NoError(t, err)
	_ = abortPutResp.Body.Close()
	abortRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/abort",
		fmt.Sprintf(`{"upload_id":%q}`, abortInitEnv.Data.UploadID), token, tenantID)
	require.Equal(t, http.StatusOK, abortRec.Code)
	require.False(t, mockS3.has("blade", abortInitEnv.Data.ObjectKey))

	// 5. UpdateAttach 改名不改 Key + UpdateOssConfig(public_endpoint/max_file_size) 保持指纹兼容 + GetPresignedURL(attachment) 下载
	updRec := stack.doHTTP(http.MethodPost, "/blade-resource/attach/update", fmt.Sprintf(`{
		"id": %q,
		"original_name": "活动主视觉.png",
		"remark": "已改名备注"
	}`, attachID), token, tenantID)
	require.Equal(t, http.StatusOK, updRec.Code)
	var updEnv response.Response[struct {
		Name         string `json:"name"`
		OriginalName string `json:"original_name"`
		Remark       string `json:"remark"`
	}]
	require.NoError(t, json.Unmarshal(updRec.Body.Bytes(), &updEnv))
	require.Equal(t, initEnv.Data.ObjectKey, updEnv.Data.Name)
	require.Equal(t, "活动主视觉.png", updEnv.Data.OriginalName)

	// 修改 public_endpoint 与 max_file_size，验证不触发位置指纹冲突且预签名下载切换为新域名
	updatedPublic := strings.Replace(mockS3.server.URL, "127.0.0.1", "localhost", 1)
	updateOssRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/submit", fmt.Sprintf(`{
		"id": %q,
		"category": "minio",
		"oss_code": "gw-minio-e2e",
		"endpoint": %q,
		"public_endpoint": %q,
		"use_path_style": 1,
		"max_file_size": 20971520,
		"access_key": "minioadmin",
		"secret_key": "******",
		"bucket_name": "blade",
		"region": "us-east-1"
	}`, ossID, mockS3.server.URL, updatedPublic), token, tenantID)
	require.Equal(t, http.StatusOK, updateOssRec.Code)
	var updateOssEnv response.Response[json.RawMessage]
	require.NoError(t, json.Unmarshal(updateOssRec.Body.Bytes(), &updateOssEnv))
	require.Equal(t, 200, updateOssEnv.Code)

	presignRec := stack.doHTTP(http.MethodGet, fmt.Sprintf("/blade-resource/oss/endpoint/presigned-url?attach_id=%s&disposition=attachment&expires=300", attachID), "", token, tenantID)
	require.Equal(t, http.StatusOK, presignRec.Code)
	var presignEnv response.Response[struct {
		URL           string `json:"url"`
		Direct        bool   `json:"direct"`
		StorageDriver string `json:"storage_driver"`
	}]
	require.NoError(t, json.Unmarshal(presignRec.Body.Bytes(), &presignEnv))
	require.True(t, presignEnv.Data.Direct)
	require.Equal(t, "minio", presignEnv.Data.StorageDriver)
	require.True(t, strings.HasPrefix(presignEnv.Data.URL, updatedPublic))

	dlResp, err := http.Get(presignEnv.Data.URL)
	require.NoError(t, err)
	dlBody, _ := io.ReadAll(dlResp.Body)
	_ = dlResp.Body.Close()
	require.Equal(t, http.StatusOK, dlResp.StatusCode)
	require.Equal(t, pngBytes, dlBody)
	require.Contains(t, dlResp.Header.Get("Content-Disposition"), "attachment")

	// 6. 停用阻断 (48507) 与 commerce_private 隔离 (48508)
	disableRec := stack.doHTTP(http.MethodPost, "/blade-resource/attach/status", fmt.Sprintf(`{"id":%q,"status":2}`, attachID), token, tenantID)
	require.Equal(t, http.StatusOK, disableRec.Code)

	disabledPresignRec := stack.doHTTP(http.MethodGet, fmt.Sprintf("/blade-resource/oss/endpoint/presigned-url?attach_id=%s&disposition=inline", attachID), "", token, tenantID)
	var disabledPresignEnv response.Response[json.RawMessage]
	require.NoError(t, json.Unmarshal(disabledPresignRec.Body.Bytes(), &disabledPresignEnv))
	require.Equal(t, xerr.ResourceAttachDisabled, disabledPresignEnv.Code)

	privID := snowflake.NextID().Int64()
	now := time.Now().UTC()
	require.NoError(t, stack.db.WithContext(tenant.WithCrossTenant(context.Background())).Exec(
		`INSERT INTO blade_attach (id, tenant_id, name, original_name, extension, attach_size, content_type, purpose, resource_version, content_sha256, status, is_deleted, create_time, update_time)
		 VALUES (?, ?, ?, 'private.zip', 'zip', 64, 'application/zip', 'commerce_private', 'v1', ?, 1, 0, ?, ?)`,
		privID, tenantID, "000000/private/"+strings.ToLower(rand.Text())+".zip", strings.Repeat("b", 64), now, now,
	).Error)

	privDetailRec := stack.doHTTP(http.MethodGet, fmt.Sprintf("/blade-resource/attach/detail?id=%d", privID), "", token, tenantID)
	var privDetailEnv response.Response[json.RawMessage]
	require.NoError(t, json.Unmarshal(privDetailRec.Body.Bytes(), &privDetailEnv))
	require.Equal(t, xerr.ResourceAttachPurposeImmutable, privDetailEnv.Code)

	// 7. Gateway E2E 验证 GetUploadChannel 与 GetAttachSummary（排除 commerce_private）
	chRec := stack.doHTTP(http.MethodGet, "/blade-resource/oss/endpoint/upload-channel", "", token, tenantID)
	require.Equal(t, http.StatusOK, chRec.Code)
	var chEnv response.Response[struct {
		Mode          string `json:"mode"`
		StorageDriver string `json:"storage_driver"`
		OssCode       string `json:"oss_code"`
		MaxFileSize   string `json:"max_file_size"`
	}]
	require.NoError(t, json.Unmarshal(chRec.Body.Bytes(), &chEnv))
	require.Equal(t, 200, chEnv.Code)
	require.Equal(t, "presigned_put", chEnv.Data.Mode)
	require.Equal(t, "minio", chEnv.Data.StorageDriver)
	require.Equal(t, "gw-minio-e2e", chEnv.Data.OssCode)
	require.Equal(t, "20971520", chEnv.Data.MaxFileSize)

	sumRec := stack.doHTTP(http.MethodGet, "/blade-resource/attach/summary", "", token, tenantID)
	require.Equal(t, http.StatusOK, sumRec.Code)
	var sumEnv response.Response[struct {
		All      string `json:"all"`
		Enabled  string `json:"enabled"`
		Disabled string `json:"disabled"`
		Unbound  string `json:"unbound"`
	}]
	require.NoError(t, json.Unmarshal(sumRec.Body.Bytes(), &sumEnv))
	require.Equal(t, 200, sumEnv.Code)
	require.Equal(t, "1", sumEnv.Data.All)
	require.Equal(t, "0", sumEnv.Data.Enabled)
	require.Equal(t, "1", sumEnv.Data.Disabled)
	require.Equal(t, "0", sumEnv.Data.Unbound)
}

func TestGateway_ResourcePresignAndAttachCRUD_MockS3(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "resource_presign_e2e.db")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	exerciseResourcePresignGatewayE2E(t, db)
}
