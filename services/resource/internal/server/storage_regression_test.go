// Package server 验证 S3/MinIO 附件存储归属、切换兼容及对象删除失败时的元数据保护。
package server

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/url"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/oss/osstest"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/resource/internal/config"
	"github.com/go-blade/services/resource/internal/model"
	"github.com/go-blade/services/resource/internal/svc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func storageFixture(t *testing.T) (*ResourceServer, context.Context, *osstest.MockS3Server) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "storage.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&model.Attach{}, &model.OssConfig{}, &model.AttachUploadSession{}))
	return storageFixtureForDB(t, db)
}

func storageFixtureForDB(t *testing.T, db *gorm.DB) (*ResourceServer, context.Context, *osstest.MockS3Server) {
	t.Helper()
	mockS3 := osstest.NewMockS3Server()
	t.Cleanup(mockS3.Close)

	enabled := false
	c := config.Config{
		CryptoMasterKey: "test-resource-crypto-master-key",
		OSS:             mockS3.Config("blade"),
	}
	c.MQ.Enabled = &enabled
	sc := svc.NewServiceContext(c)
	sc.DB = db
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 1})
	return NewResourceServer(sc), ctx, mockS3
}

type failingDeleteProvider struct{ oss.Provider }

func (p failingDeleteProvider) DeleteObject(context.Context, string) error {
	return errors.New("synthetic object delete failure")
}

type selectiveDeleteProvider struct {
	oss.Provider
	key string
}

func (p selectiveDeleteProvider) DeleteObject(ctx context.Context, key string) error {
	if key == p.key {
		return errors.New("synthetic selected object failure")
	}
	return p.Provider.DeleteObject(ctx, key)
}

// TestStorage_DeleteFailureKeepsMetadata 验证对象删除失败不能隐藏仍可重试的附件。
func TestStorage_DeleteFailureKeepsMetadata(t *testing.T) {
	s, ctx, _ := storageFixture(t)
	upload := directUploadTestFile(t, s, ctx, "", "failure.txt", []byte("retain"), "text/plain", "")
	s.svcCtx.DefaultProvider = failingDeleteProvider{s.svcCtx.DefaultProvider}
	_, _ = s.DeleteAttaches(ctx, &resourcev1.DeleteAttachesRequest{Ids: []int64{upload.Id}})
	var row model.Attach
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).First(&row, upload.Id).Error)
	require.Zero(t, row.IsDeleted, "对象删除失败时必须保留元数据，不能返回虚假删除成功")
}

// TestStorage_SwitchKeepsOriginalReadAndDelete 验证切换 S3/MinIO 配置后旧附件仍从原存储桶读取和删除。
func TestStorage_SwitchKeepsOriginalReadAndDelete(t *testing.T) {
	s, ctx, mockS3 := storageFixture(t)
	exerciseStorageSwitch(t, s, ctx, mockS3)
}

func exerciseStorageSwitch(t *testing.T, s *ResourceServer, ctx context.Context, mockS3 *osstest.MockS3Server) {
	t.Helper()
	create := func(code string) int64 {
		r, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
			Category:   "minio",
			OssCode:    code,
			Endpoint:   mockS3.URL(),
			AccessKey:  osstest.DefaultAccessKey,
			SecretKey:  osstest.DefaultSecretKey,
			BucketName: "switch-" + code,
		})
		require.NoError(t, err)
		return r.Id
	}
	first, second := create("first"), create("second")
	_, err := s.EnableOssConfig(ctx, &resourcev1.EnableOssConfigRequest{Id: first})
	require.NoError(t, err)
	upload := directUploadTestFile(t, s, ctx, "", "history.txt", []byte("original storage"), "text/plain", "")

	_, err = s.EnableOssConfig(ctx, &resourcev1.EnableOssConfigRequest{Id: second})
	require.NoError(t, err)

	// 在新存储桶放入同名哨兵对象，验证旧附件读取与删除绝不误操作当前启用桶。
	mockS3.PutObjectDirect("switch-second", upload.Name, []byte("different store sentinel"), "text/plain")

	link, err := s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{Method: "GET", ObjectKey: upload.Name})
	require.NoError(t, err)
	require.True(t, link.GetDirect())
	resp, body := httpGetTestURL(t, link.GetUrl())
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "original storage", string(body), "历史附件必须按上传时原桶签发并读取")

	_, err = s.DeleteOssConfigs(ctx, &resourcev1.DeleteOssConfigsRequest{Ids: []int64{first}})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	_, err = s.DeleteAttaches(ctx, &resourcev1.DeleteAttachesRequest{Ids: []int64{upload.Id}})
	require.NoError(t, err)
	require.False(t, mockS3.HasObject("switch-first", upload.Name), "原存储的对象必须物理删除")
	sentinel, _, _, ok := mockS3.GetObjectDirect("switch-second", upload.Name)
	require.True(t, ok)
	require.Equal(t, "different store sentinel", string(sentinel), "不能误删当前存储的同名对象")

	_, err = s.DeleteOssConfigs(ctx, &resourcev1.DeleteOssConfigsRequest{Ids: []int64{first}})
	require.NoError(t, err)
}

// TestStorage_SecretRetentionLocationProtectionAndReplica 验证空值与掩码保留、密钥替换、引用保护与其他副本切换读取。
func TestStorage_SecretRetentionLocationProtectionAndReplica(t *testing.T) {
	s, ctx, mockS3 := storageFixture(t)
	mockS3.AddCredentials("ak-bound", "first-key")
	mockS3.AddCredentials("ak-bound", "replacement-key")
	mockS3.AddCredentials("ak-other", "other-key")

	req := &resourcev1.SaveOssConfigRequest{
		Category:   "minio",
		OssCode:    "bound",
		Endpoint:   mockS3.URL(),
		AccessKey:  "ak-bound",
		SecretKey:  "first-key",
		BucketName: "bound-bucket",
	}
	saved, err := s.SaveOssConfig(ctx, req)
	require.NoError(t, err)
	req.Id = saved.Id
	for _, value := range []string{"", "******", "replacement-key"} {
		req.SecretKey = value
		_, err = s.SaveOssConfig(ctx, req)
		require.NoError(t, err)
		var row model.OssConfig
		require.NoError(t, s.svcCtx.DB.WithContext(ctx).First(&row, saved.Id).Error)
		expected := "first-key"
		if value == "replacement-key" {
			expected = value
		}
		require.Equal(t, expected, row.SecretKey.String())
		list, err := s.ListOssConfigs(ctx, &resourcev1.ListOssConfigsRequest{})
		require.NoError(t, err)
		require.Equal(t, "******", list.Records[0].SecretKey)
	}
	_, err = s.EnableOssConfig(ctx, &resourcev1.EnableOssConfigRequest{Id: saved.Id})
	require.NoError(t, err)
	upload := directUploadTestFile(t, s, ctx, "", "protected.txt", []byte("original"), "text/plain", "")

	// 已引用配置禁止修改原存储位置（bucket_name）。
	req.BucketName = "bound-moved"
	_, err = s.SaveOssConfig(ctx, req)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	_, err = s.DeleteOssConfigs(ctx, &resourcev1.DeleteOssConfigsRequest{Ids: []int64{saved.Id}})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	other, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category:   "s3",
		OssCode:    "other",
		Endpoint:   mockS3.URL(),
		AccessKey:  "ak-other",
		SecretKey:  "other-key",
		BucketName: "other-bucket",
	})
	require.NoError(t, err)

	// 独立服务上下文模拟第二个副本，无需进程内缓存失效广播。
	c := s.svcCtx.Config
	replica := svc.NewServiceContext(c)
	replica.DB = s.svcCtx.DB
	second := NewResourceServer(replica)
	_ = directUploadTestFile(t, second, ctx, "", "before.txt", []byte("before"), "text/plain", "")
	_, err = s.EnableOssConfig(ctx, &resourcev1.EnableOssConfigRequest{Id: other.Id})
	require.NoError(t, err)
	newFile := directUploadTestFile(t, second, ctx, "", "after.txt", []byte("after"), "text/plain", "")
	require.Equal(t, other.Id, newFile.StorageConfigId)

	// 第二副本仍可为旧附件签发有效下载链接。
	oldLink, err := second.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{Method: "GET", ObjectKey: upload.Name})
	require.NoError(t, err)
	resp, body := httpGetTestURL(t, oldLink.GetUrl())
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "original", string(body))

	_, err = s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{Category: "unsupported", OssCode: "invalid"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = s.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{OssCode: "missing", OriginalFilename: "no.txt", Size: 2})
	require.Equal(t, codes.NotFound, status.Code(err))
}

// TestStorage_PartialFailuresRetryAndMetadataFailure 验证逐项失败、租户不可见、重复删除及元数据失败后的可重试清理。
func TestStorage_PartialFailuresRetryAndMetadataFailure(t *testing.T) {
	s, ctx, _ := storageFixture(t)
	first := directUploadTestFile(t, s, ctx, "", "one.txt", []byte("one"), "text/plain", "")
	second := directUploadTestFile(t, s, ctx, "", "two.txt", []byte("two"), "text/plain", "")

	other := tenant.WithTenant(ctx, "100002")
	result, err := s.DeleteAttaches(other, &resourcev1.DeleteAttachesRequest{Ids: []int64{first.Id}})
	require.NoError(t, err)
	require.Equal(t, "not_found", result.Results[0].State)

	base := s.svcCtx.DefaultProvider
	s.svcCtx.DefaultProvider = selectiveDeleteProvider{base, first.Name}
	result, err = s.DeleteAttaches(ctx, &resourcev1.DeleteAttachesRequest{Ids: []int64{first.Id, second.Id}})
	require.NoError(t, err)
	require.EqualValues(t, 1, result.Affected)
	require.Equal(t, "object_failed", result.Results[0].State)
	require.Equal(t, "deleted", result.Results[1].State)

	s.svcCtx.DefaultProvider = base
	require.NoError(t, s.svcCtx.DB.Callback().Update().Before("gorm:update").Register("fixture_metadata_failure", func(tx *gorm.DB) {
		if tx.Statement.Table == "blade_attach" {
			tx.AddError(errors.New("synthetic metadata update failure"))
		}
	}))
	result, err = s.DeleteAttaches(ctx, &resourcev1.DeleteAttachesRequest{Ids: []int64{first.Id}})
	require.NoError(t, err)
	require.Equal(t, "metadata_failed", result.Results[0].State)
	require.NoError(t, s.svcCtx.DB.Callback().Update().Remove("fixture_metadata_failure"))

	result, err = s.DeleteAttaches(ctx, &resourcev1.DeleteAttachesRequest{Ids: []int64{first.Id, second.Id, 12345}})
	require.NoError(t, err)
	require.EqualValues(t, 1, result.Affected)
	require.Equal(t, "not_found", result.Results[2].State)

	result, err = s.DeleteAttaches(ctx, &resourcev1.DeleteAttachesRequest{Ids: []int64{first.Id, first.Id}})
	require.NoError(t, err)
	require.Zero(t, result.Affected)
	require.Len(t, result.Results, 1)
	require.Equal(t, "already_deleted", result.Results[0].State)

	// 无原始归属的记录不得被当前启用存储接管。
	legacy := model.Attach{ID: 98765, TenantID: "100001", Name: "100001/20261109/legacy.txt", Status: 1}
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Create(&legacy).Error)
	_, err = s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{Method: "GET", ObjectKey: legacy.Name})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	result, err = s.DeleteAttaches(ctx, &resourcev1.DeleteAttachesRequest{Ids: []int64{legacy.ID.Int64()}})
	require.NoError(t, err)
	require.Equal(t, "storage_unavailable", result.Results[0].State)
}

// TestStorage_LegacyBindingIsExplicitAndOneTime 验证存量只能经人工指定原存储且校验对象后绑定一次。
func TestStorage_LegacyBindingIsExplicitAndOneTime(t *testing.T) {
	s, ctx, mockS3 := storageFixture(t)
	upload := directUploadTestFile(t, s, ctx, "", "legacy.txt", []byte("legacy bytes"), "text/plain", "")
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.Attach{}).Where("id = ?", upload.Id).Update("storage_fingerprint", "").Error)
	_, err := s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{Method: "GET", ObjectKey: upload.Name})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	_, err = s.BindAttachmentStorage(tenant.WithTenant(ctx, "100002"), &resourcev1.BindAttachmentStorageRequest{Id: upload.Id})
	require.Equal(t, codes.NotFound, status.Code(err))

	mockS3.ResetCounts()
	bound, err := s.BindAttachmentStorage(ctx, &resourcev1.BindAttachmentStorageRequest{Id: upload.Id})
	require.NoError(t, err)
	require.Equal(t, "default", bound.Attach.StorageState)
	require.Zero(t, mockS3.FullGetCount(), "BindAttachmentStorage 应通过 HEAD 校验对象大小")

	link, err := s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{Method: "GET", ObjectKey: upload.Name})
	require.NoError(t, err)
	resp, body := httpGetTestURL(t, link.GetUrl())
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "legacy bytes", string(body))

	_, err = s.BindAttachmentStorage(ctx, &resourcev1.BindAttachmentStorageRequest{Id: upload.Id})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	missing := model.Attach{ID: 98766, TenantID: "100001", Name: "100001/20261109/missing.txt", AttachSize: 1, Status: 1}
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Create(&missing).Error)
	_, err = s.BindAttachmentStorage(ctx, &resourcev1.BindAttachmentStorageRequest{Id: missing.ID.Int64()})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	unused, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category:   "minio",
		OssCode:    "possibly-legacy",
		Endpoint:   mockS3.URL(),
		AccessKey:  osstest.DefaultAccessKey,
		SecretKey:  osstest.DefaultSecretKey,
		BucketName: "unused-bucket",
	})
	require.NoError(t, err)
	_, err = s.DeleteOssConfigs(ctx, &resourcev1.DeleteOssConfigsRequest{Ids: []int64{unused.Id}})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "待核对附件可能引用任一历史配置，不能提前删除")
}

// TestStorage_SaveOssConfigRefreshesUpdateUser 验证先查后 Save(&existing) 必须刷新 update_user 并保护创建期审计字段。
func TestStorage_SaveOssConfigRefreshesUpdateUser(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "audit.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.AutoMigrate(&model.Attach{}, &model.OssConfig{}, &model.AttachUploadSession{}))
	s, _, mockS3 := storageFixtureForDB(t, db)

	creatorCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 101, DeptID: 201})
	editorCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 303, DeptID: 404})

	created, err := s.SaveOssConfig(creatorCtx, &resourcev1.SaveOssConfigRequest{
		Category:   "minio",
		OssCode:    "audit-save",
		Endpoint:   mockS3.URL(),
		AccessKey:  osstest.DefaultAccessKey,
		SecretKey:  "first-key",
		BucketName: "audit-bucket",
	})
	require.NoError(t, err)

	var before model.OssConfig
	require.NoError(t, db.WithContext(creatorCtx).First(&before, created.Id).Error)
	require.Equal(t, snowflake.ID(101), before.CreateUser)
	require.Equal(t, snowflake.ID(201), before.CreateDept)
	require.Equal(t, snowflake.ID(101), before.UpdateUser)

	time.Sleep(5 * time.Millisecond)
	_, err = s.SaveOssConfig(editorCtx, &resourcev1.SaveOssConfigRequest{
		Id:         created.Id,
		Category:   "minio",
		OssCode:    "audit-save",
		Endpoint:   mockS3.URL(),
		AccessKey:  osstest.DefaultAccessKey,
		BucketName: "audit-bucket",
		Remark:     "updated-by-editor",
	})
	require.NoError(t, err)

	var after model.OssConfig
	require.NoError(t, db.WithContext(editorCtx).First(&after, created.Id).Error)
	require.Equal(t, snowflake.ID(303), after.UpdateUser)
	require.True(t, after.UpdateTime.After(before.UpdateTime))
	require.Equal(t, before.CreateUser, after.CreateUser)
	require.Equal(t, before.CreateDept, after.CreateDept)
	require.True(t, before.CreateTime.Equal(after.CreateTime))
}

// TestStorage_H7_RemovedDriversRejected 验证 SaveOssConfig 严格拒绝已退出的 local/memory 驱动。
func TestStorage_H7_RemovedDriversRejected(t *testing.T) {
	s, ctx, mockS3 := storageFixture(t)
	for _, badCategory := range []string{"local", "memory", "3", "4"} {
		_, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
			Category:   badCategory,
			OssCode:    "removed-" + badCategory,
			Endpoint:   mockS3.URL(),
			AccessKey:  osstest.DefaultAccessKey,
			SecretKey:  osstest.DefaultSecretKey,
			BucketName: "blade",
			BaseDir:    t.TempDir(),
		})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "must reject category=%s", badCategory)
	}
}

// TestStorage_H6_S3EndpointValidationAndAllowlist 验证 S3/MinIO 保存期 SSRF 拦截与静态 Allowlist 放行。
func TestStorage_H6_S3EndpointValidationAndAllowlist(t *testing.T) {
	s, ctx, mockS3 := storageFixture(t)
	// 关闭 AllowPrivateEndpoint 以验证真实 SSRF 阻断。
	s.svcCtx.Config.OSS.AllowPrivateEndpoint = false

	for _, badEndpoint := range []string{
		mockS3.URL(),
		"http://127.0.0.1:9000",
		"http://169.254.169.254",
		"http://[fe80::1]:9000",
	} {
		_, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
			Category:   "minio",
			OssCode:    "ssrf",
			Endpoint:   badEndpoint,
			AccessKey:  "ak",
			SecretKey:  "sk",
			BucketName: "bucket",
		})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "must block %s", badEndpoint)
	}

	// 仅在服务端静态配置 AllowedEndpointHosts 放行指定内网/回环主机时允许保存
	u, err := url.Parse(mockS3.URL())
	require.NoError(t, err)
	s.svcCtx.Config.OSS.AllowedEndpointHosts = []string{u.Host}
	saved, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category:   "minio",
		OssCode:    "allowlisted",
		Endpoint:   mockS3.URL(),
		AccessKey:  "ak",
		SecretKey:  "sk",
		BucketName: "bucket",
	})
	require.NoError(t, err)
	require.Greater(t, saved.Id, int64(0))
}

// TestStorage_M9_PresignExpiresBounds 验证 GetPresignedURL 对 expires 上下限与溢出保护。
func TestStorage_M9_PresignExpiresBounds(t *testing.T) {
	s, ctx, _ := storageFixture(t)
	up := directUploadTestFile(t, s, ctx, "", "doc.txt", []byte("hello"), "text/plain", "")

	for _, badExp := range []int64{-1, -60, oss.MaxPresignExpiresSeconds + 1, math.MaxInt64} {
		_, err := s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{
			Method:    "GET",
			ObjectKey: up.Name,
			Expires:   badExp,
		})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "must reject expires=%d", badExp)
	}

	okResp, err := s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{
		Method:    "GET",
		ObjectKey: up.Name,
		Expires:   oss.MaxPresignExpiresSeconds,
	})
	require.NoError(t, err)
	require.Equal(t, oss.MaxPresignExpiresSeconds, okResp.Expires)
	require.True(t, okResp.Direct)
}

// TestStorage_PreReadDriftRejected 验证 SaveOssConfig 与 EnableOssConfig 在事务外校验期间发生并发配置漂移时拒绝落库。
func TestStorage_PreReadDriftRejected(t *testing.T) {
	s, ctx, mockS3 := storageFixture(t)
	saved, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category:   "minio",
		OssCode:    "drift-test",
		Endpoint:   mockS3.URL(),
		AccessKey:  osstest.DefaultAccessKey,
		SecretKey:  osstest.DefaultSecretKey,
		BucketName: "drift-1",
	})
	require.NoError(t, err)

	var injected atomic.Bool
	require.NoError(t, s.svcCtx.DB.Callback().Query().Before("gorm:query").Register("inject_oss_drift", func(tx *gorm.DB) {
		if tx.Statement.Table != "blade_oss" || injected.Load() {
			return
		}
		if _, hasLock := tx.Statement.Clauses["FOR"]; hasLock && injected.CompareAndSwap(false, true) {
			_ = tx.Session(&gorm.Session{NewDB: true}).WithContext(ctx).
				Model(&model.OssConfig{}).Where("id = ?", saved.Id).
				Update("bucket_name", "drift-2").Error
		}
	}))
	defer func() { _ = s.svcCtx.DB.Callback().Query().Remove("inject_oss_drift") }()

	_, err = s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Id:         saved.Id,
		Category:   "minio",
		OssCode:    "drift-test",
		Endpoint:   mockS3.URL(),
		AccessKey:  osstest.DefaultAccessKey,
		BucketName: "drift-1",
		Remark:     "concurrent-edit",
	})
	require.Equal(t, codes.Aborted, status.Code(err))

	injected.Store(false)
	_, err = s.EnableOssConfig(ctx, &resourcev1.EnableOssConfigRequest{Id: saved.Id})
	require.Equal(t, codes.Aborted, status.Code(err))
}
