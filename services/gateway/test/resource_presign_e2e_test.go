package test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"image"
	"image/png"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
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
	"github.com/go-blade/pkg/oss/osstest"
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

type resourcePresignE2EStack struct {
	db             *gorm.DB
	identityDB     *gorm.DB
	server         *rest.Server
	jwt            *jwt.JWTHandler
	resourceClient resourcev1.ResourceServiceClient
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
		db:             db,
		identityDB:     identityDB,
		server:         server,
		jwt:            svcCtx.JWTHandler,
		resourceClient: svcCtx.ResourceClient,
	}
}

func (s *resourcePresignE2EStack) seedAdmin(t *testing.T, tenantID string) (string, int64) {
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
	return tok.AccessToken, userID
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
	mockS3 := osstest.NewMockS3Server(osstest.WithCredentials("minioadmin", "minio-secret-e2e"))
	t.Cleanup(mockS3.Close)

	// 无默认 OSS 启动（DefaultProvider == nil），验证租户未启用 S3/MinIO 时拦截且启用后全链路通畅。
	stack := newResourcePresignE2EStack(t, db, oss.Config{
		AllowPrivateEndpoint: true,
	})

	const tenantID = "000000"
	token, adminUserID := stack.seedAdmin(t, tenantID)

	// 0. 网关对已下线的 4 个代理上传/读取端点必须返回 404。
	for _, removed := range []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/blade-resource/oss/endpoint/put-file"},
		{http.MethodGet, "/blade-resource/attach/content?key=000000/test.png"},
		{http.MethodPost, "/blade-commerce/product/cover/upload"},
		{http.MethodGet, "/blade-commerce/shop/cover?id=1"},
	} {
		rec := stack.doHTTP(removed.method, removed.path, "", token, tenantID)
		require.Equal(t, http.StatusNotFound, rec.Code, "removed endpoint %s %s must return 404", removed.method, removed.path)
	}

	// 0.1 拒绝保存已下线的 local / memory 存储驱动。
	for _, badCat := range []string{"local", "memory"} {
		badSaveRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/submit", fmt.Sprintf(`{
			"category": %q,
			"oss_code": "bad-%s",
			"endpoint": %q,
			"access_key": "minioadmin",
			"secret_key": "minio-secret-e2e",
			"bucket_name": "blade"
		}`, badCat, badCat, mockS3.URL()), token, tenantID)
		var badSaveEnv response.Response[json.RawMessage]
		require.NoError(t, json.Unmarshal(badSaveRec.Body.Bytes(), &badSaveEnv))
		require.Equal(t, xerr.RequestParamError, badSaveEnv.Code, "must reject category=%s", badCat)
		require.False(t, badSaveEnv.Success, "must reject category=%s", badCat)
	}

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
	}`, mockS3.URL(), mockS3.URL()), token, tenantID)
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

	// 2. Gateway -> Resource -> osstest Mock S3 预签名直传完整闭环
	var pngBuf bytes.Buffer
	require.NoError(t, png.Encode(&pngBuf, image.NewRGBA(image.Rect(0, 0, 2, 2))))
	pngBytes := pngBuf.Bytes()

	initRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/init", fmt.Sprintf(`{
		"original_filename": "gw-banner.png",
		"size": %d,
		"content_type": "image/png",
		"remark": "网关直传首图"
	}`, len(pngBytes)), token, tenantID)
	require.Equal(t, http.StatusOK, initRec.Code)
	var initEnv response.Response[struct {
		Mode            string            `json:"mode"`
		UploadID        string            `json:"upload_id"`
		ObjectKey       string            `json:"object_key"`
		UploadURL       string            `json:"upload_url"`
		RequiredHeaders map[string]string `json:"required_headers"`
	}]
	require.NoError(t, json.Unmarshal(initRec.Body.Bytes(), &initEnv))
	require.Equal(t, 200, initEnv.Code)
	require.Equal(t, "presigned_put", initEnv.Data.Mode)

	putReq, err := http.NewRequest(http.MethodPut, initEnv.Data.UploadURL, bytes.NewReader(pngBytes))
	require.NoError(t, err)
	putReq.ContentLength = int64(len(pngBytes))
	putReq.Header.Set("If-None-Match", initEnv.Data.RequiredHeaders["if-none-match"])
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

	// 2.1 封面 512B 头探测冻结（0 次全量 GET）-> GetPresignedURL(inline) 浏览器直链读图闭环
	attachIDInt, err := strconv.ParseInt(attachID, 10, 64)
	require.NoError(t, err)
	rpcCtx := jwt.WithClaims(tenant.WithTenant(context.Background(), tenantID), &jwt.BladeClaims{
		TenantID: tenantID,
		UserID:   adminUserID,
		RoleName: "administrator",
	})
	mockS3.ResetCounts()
	valCover, err := stack.resourceClient.ValidateCommerceCover(rpcCtx, &resourcev1.RegisterCommerceAssetRequest{AttachId: attachIDInt})
	require.NoError(t, err)
	require.Equal(t, attachIDInt, valCover.GetAttachId())
	require.Zero(t, mockS3.FullGetCount(), "ValidateCommerceCover 严禁发起全量无 Range GET")
	require.EqualValues(t, 1, mockS3.RangeGetCount())
	require.EqualValues(t, 2, mockS3.HeadCount())

	inlineCoverRec := stack.doHTTP(http.MethodGet, fmt.Sprintf("/blade-resource/oss/endpoint/presigned-url?attach_id=%s&disposition=inline&expires=300", attachID), "", token, tenantID)
	require.Equal(t, http.StatusOK, inlineCoverRec.Code)
	var inlineCoverEnv response.Response[struct {
		URL           string `json:"url"`
		Direct        bool   `json:"direct"`
		StorageDriver string `json:"storage_driver"`
	}]
	require.NoError(t, json.Unmarshal(inlineCoverRec.Body.Bytes(), &inlineCoverEnv))
	require.True(t, inlineCoverEnv.Data.Direct)
	coverResp, err := http.Get(inlineCoverEnv.Data.URL)
	require.NoError(t, err)
	coverGotBody, _ := io.ReadAll(coverResp.Body)
	_ = coverResp.Body.Close()
	require.Equal(t, http.StatusOK, coverResp.StatusCode)
	require.Equal(t, pngBytes, coverGotBody)
	require.Equal(t, "inline", coverResp.Header.Get("Content-Disposition"))

	// 3. 大小不符与魔数伪造补偿删除
	badSizeInitRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/init",
		fmt.Sprintf(`{"original_filename":"bad-size.png","size":%d,"content_type":"image/png"}`, len(pngBytes)), token, tenantID)
	var badSizeEnv response.Response[struct {
		UploadID  string `json:"upload_id"`
		ObjectKey string `json:"object_key"`
		UploadURL string `json:"upload_url"`
	}]
	require.NoError(t, json.Unmarshal(badSizeInitRec.Body.Bytes(), &badSizeEnv))
	mockS3.PutObjectDirect("blade", badSizeEnv.Data.ObjectKey, []byte{1, 2}, "image/png")
	badSizeCompRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/complete",
		fmt.Sprintf(`{"upload_id":%q}`, badSizeEnv.Data.UploadID), token, tenantID)
	var badSizeCompEnv response.Response[json.RawMessage]
	require.NoError(t, json.Unmarshal(badSizeCompRec.Body.Bytes(), &badSizeCompEnv))
	require.Equal(t, xerr.ResourceUploadSizeMismatch, badSizeCompEnv.Code)
	require.False(t, mockS3.HasObject("blade", badSizeEnv.Data.ObjectKey))

	elfBytes := append([]byte{0x7f, 'E', 'L', 'F'}, bytes.Repeat([]byte{0}, 12)...)
	badMagicInitRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/init",
		fmt.Sprintf(`{"original_filename":"bad-magic.png","size":%d,"content_type":"image/png"}`, len(elfBytes)), token, tenantID)
	var badMagicEnv response.Response[struct {
		UploadID        string            `json:"upload_id"`
		ObjectKey       string            `json:"object_key"`
		UploadURL       string            `json:"upload_url"`
		RequiredHeaders map[string]string `json:"required_headers"`
	}]
	require.NoError(t, json.Unmarshal(badMagicInitRec.Body.Bytes(), &badMagicEnv))
	magicPutReq, err := http.NewRequest(http.MethodPut, badMagicEnv.Data.UploadURL, bytes.NewReader(elfBytes))
	require.NoError(t, err)
	magicPutReq.ContentLength = int64(len(elfBytes))
	magicPutReq.Header.Set("If-None-Match", badMagicEnv.Data.RequiredHeaders["if-none-match"])
	magicPutResp, err := http.DefaultClient.Do(magicPutReq)
	require.NoError(t, err)
	_ = magicPutResp.Body.Close()
	require.Equal(t, http.StatusOK, magicPutResp.StatusCode)
	badMagicCompRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/complete",
		fmt.Sprintf(`{"upload_id":%q}`, badMagicEnv.Data.UploadID), token, tenantID)
	var badMagicCompEnv response.Response[json.RawMessage]
	require.NoError(t, json.Unmarshal(badMagicCompRec.Body.Bytes(), &badMagicCompEnv))
	require.Equal(t, xerr.ResourceUploadContentInvalid, badMagicCompEnv.Code)
	require.False(t, mockS3.HasObject("blade", badMagicEnv.Data.ObjectKey))

	// 4. AbortDirectUpload 中止清理
	abortInitRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/init",
		fmt.Sprintf(`{"original_filename":"abort.png","size":%d,"content_type":"image/png"}`, len(pngBytes)), token, tenantID)
	var abortInitEnv response.Response[struct {
		UploadID        string            `json:"upload_id"`
		ObjectKey       string            `json:"object_key"`
		UploadURL       string            `json:"upload_url"`
		RequiredHeaders map[string]string `json:"required_headers"`
	}]
	require.NoError(t, json.Unmarshal(abortInitRec.Body.Bytes(), &abortInitEnv))
	abortPutReq, err := http.NewRequest(http.MethodPut, abortInitEnv.Data.UploadURL, bytes.NewReader(pngBytes))
	require.NoError(t, err)
	abortPutReq.ContentLength = int64(len(pngBytes))
	abortPutReq.Header.Set("If-None-Match", abortInitEnv.Data.RequiredHeaders["if-none-match"])
	abortPutResp, err := http.DefaultClient.Do(abortPutReq)
	require.NoError(t, err)
	_ = abortPutResp.Body.Close()
	require.Equal(t, http.StatusOK, abortPutResp.StatusCode)
	abortRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/abort",
		fmt.Sprintf(`{"upload_id":%q}`, abortInitEnv.Data.UploadID), token, tenantID)
	require.Equal(t, http.StatusOK, abortRec.Code)
	require.False(t, mockS3.HasObject("blade", abortInitEnv.Data.ObjectKey))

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
	updatedPublic := strings.Replace(mockS3.URL(), "127.0.0.1", "localhost", 1)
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
	}`, ossID, mockS3.URL(), updatedPublic), token, tenantID)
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

	// 6. commerce_private ETag 指纹冻结 -> 60s attachment 直链下载 -> 48508 隔离 + 停用阻断 (48507)
	privPDF := []byte("%PDF-1.7\ngateway e2e private course payload")
	privInitRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/init", fmt.Sprintf(`{
		"original_filename": "课程讲义.pdf",
		"size": %d,
		"content_type": "application/pdf"
	}`, len(privPDF)), token, tenantID)
	require.Equal(t, http.StatusOK, privInitRec.Code)
	var privInitEnv response.Response[struct {
		UploadID        string            `json:"upload_id"`
		UploadURL       string            `json:"upload_url"`
		RequiredHeaders map[string]string `json:"required_headers"`
	}]
	require.NoError(t, json.Unmarshal(privInitRec.Body.Bytes(), &privInitEnv))
	privPutReq, err := http.NewRequest(http.MethodPut, privInitEnv.Data.UploadURL, bytes.NewReader(privPDF))
	require.NoError(t, err)
	privPutReq.ContentLength = int64(len(privPDF))
	privPutReq.Header.Set("If-None-Match", privInitEnv.Data.RequiredHeaders["if-none-match"])
	privPutResp, err := http.DefaultClient.Do(privPutReq)
	require.NoError(t, err)
	_ = privPutResp.Body.Close()
	require.Equal(t, http.StatusOK, privPutResp.StatusCode)
	privCompRec := stack.doHTTP(http.MethodPost, "/blade-resource/oss/endpoint/direct-upload/complete",
		fmt.Sprintf(`{"upload_id":%q}`, privInitEnv.Data.UploadID), token, tenantID)
	require.Equal(t, http.StatusOK, privCompRec.Code)
	var privCompEnv response.Response[struct {
		ID string `json:"id"`
	}]
	require.NoError(t, json.Unmarshal(privCompRec.Body.Bytes(), &privCompEnv))
	privID, err := strconv.ParseInt(privCompEnv.Data.ID, 10, 64)
	require.NoError(t, err)

	mockS3.ResetCounts()
	regResp, err := stack.resourceClient.RegisterCommerceAsset(rpcCtx, &resourcev1.RegisterCommerceAssetRequest{AttachId: privID})
	require.NoError(t, err)
	require.NotEmpty(t, regResp.GetResourceVersion())
	require.Len(t, regResp.GetContentSha256(), 64)
	require.Zero(t, mockS3.FullGetCount())

	mockS3.ResetCounts()
	signResp, err := stack.resourceClient.SignCommerceAsset(rpcCtx, &resourcev1.SignCommerceAssetRequest{
		AttachId:        privID,
		ResourceVersion: regResp.GetResourceVersion(),
		EntitlementId:   8801,
		BuyerId:         adminUserID,
		Expires:         60,
	})
	require.NoError(t, err)
	require.EqualValues(t, 60, signResp.GetExpiresIn())
	require.Zero(t, mockS3.HeadCount())
	require.Zero(t, mockS3.GetCount())
	parsedSignURL, err := url.Parse(signResp.GetUrl())
	require.NoError(t, err)
	require.Equal(t, "60", parsedSignURL.Query().Get("X-Amz-Expires"))
	privDLResp, err := http.Get(signResp.GetUrl())
	require.NoError(t, err)
	privDLBody, _ := io.ReadAll(privDLResp.Body)
	_ = privDLResp.Body.Close()
	require.Equal(t, http.StatusOK, privDLResp.StatusCode)
	require.Equal(t, privPDF, privDLBody)
	require.Contains(t, privDLResp.Header.Get("Content-Disposition"), "attachment;")

	// 停用阻断 (48507)
	disableRec := stack.doHTTP(http.MethodPost, "/blade-resource/attach/status", fmt.Sprintf(`{"id":%q,"status":2}`, attachID), token, tenantID)
	require.Equal(t, http.StatusOK, disableRec.Code)
	disabledPresignRec := stack.doHTTP(http.MethodGet, fmt.Sprintf("/blade-resource/oss/endpoint/presigned-url?attach_id=%s&disposition=inline", attachID), "", token, tenantID)
	var disabledPresignEnv response.Response[json.RawMessage]
	require.NoError(t, json.Unmarshal(disabledPresignRec.Body.Bytes(), &disabledPresignEnv))
	require.Equal(t, xerr.ResourceAttachDisabled, disabledPresignEnv.Code)

	// commerce_private 经网关 detail / update / status / presigned-url 全线返回 48508
	for _, isolated := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, fmt.Sprintf("/blade-resource/attach/detail?id=%d", privID), ""},
		{http.MethodPost, "/blade-resource/attach/update", fmt.Sprintf(`{"id":"%d","original_name":"hack.pdf"}`, privID)},
		{http.MethodPost, "/blade-resource/attach/status", fmt.Sprintf(`{"id":"%d","status":2}`, privID)},
		{http.MethodGet, fmt.Sprintf("/blade-resource/oss/endpoint/presigned-url?attach_id=%d&disposition=inline", privID), ""},
	} {
		rec := stack.doHTTP(isolated.method, isolated.path, isolated.body, token, tenantID)
		var env response.Response[json.RawMessage]
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env), isolated.path)
		require.Equal(t, xerr.ResourceAttachPurposeImmutable, env.Code, isolated.path)
	}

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
