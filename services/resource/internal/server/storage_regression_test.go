// Package server 验证附件存储归属及对象删除失败时的元数据保护。
package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/oss"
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

func storageFixture(t *testing.T) (*ResourceServer, context.Context) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "storage.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&model.Attach{}, &model.OssConfig{}))
	return storageFixtureForDB(t, db)
}

func storageFixtureForDB(t *testing.T, db *gorm.DB) (*ResourceServer, context.Context) {
	t.Helper()
	enabled := false
	c := config.Config{
		CryptoMasterKey: "test-resource-crypto-master-key",
		OSS:             oss.Config{Driver: oss.DriverLocal, BaseDir: t.TempDir(), SecretKey: "fixture-signing-key"},
	}
	c.MQ.Enabled = &enabled
	sc := svc.NewServiceContext(c)
	sc.DB = db
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 1})
	return NewResourceServer(sc), ctx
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
	s, ctx := storageFixture(t)
	upload, err := s.PutFile(ctx, &resourcev1.PutFileRequest{OriginalFilename: "failure.txt", Content: []byte("retain")})
	require.NoError(t, err)
	s.svcCtx.DefaultProvider = failingDeleteProvider{s.svcCtx.DefaultProvider}
	_, _ = s.DeleteAttaches(ctx, &resourcev1.DeleteAttachesRequest{Ids: []int64{upload.Attach.Id}})
	var row model.Attach
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).First(&row, upload.Attach.Id).Error)
	require.Zero(t, row.IsDeleted, "对象删除失败时必须保留元数据，不能返回虚假删除成功")
}

// TestStorage_SwitchKeepsOriginalReadAndDelete 验证切换 OSS 后旧附件仍从原目录读取和删除。
func TestStorage_SwitchKeepsOriginalReadAndDelete(t *testing.T) {
	s, ctx := storageFixture(t)
	exerciseStorageSwitch(t, s, ctx)
}

func exerciseStorageSwitch(t *testing.T, s *ResourceServer, ctx context.Context) {
	t.Helper()
	create := func(code string) int64 {
		r, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{Category: "local", OssCode: code, BaseDir: filepath.Join(s.svcCtx.Config.OSS.BaseDir, "switch-"+code), SecretKey: "fixture-signing-key"})
		require.NoError(t, err)
		return r.Id
	}
	first, second := create("first"), create("second")
	_, err := s.EnableOssConfig(ctx, &resourcev1.EnableOssConfigRequest{Id: first})
	require.NoError(t, err)
	upload, err := s.PutFile(ctx, &resourcev1.PutFileRequest{OriginalFilename: "history.txt", Content: []byte("original storage")})
	require.NoError(t, err)
	_, err = s.EnableOssConfig(ctx, &resourcev1.EnableOssConfigRequest{Id: second})
	require.NoError(t, err)
	read, err := s.GetFile(ctx, &resourcev1.GetFileRequest{ObjectKey: upload.Attach.Name})
	require.NoError(t, err, "历史附件必须按上传时配置读取")
	require.Equal(t, "original storage", string(read.Content))
	var originalConfig, activeConfig model.OssConfig
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).First(&originalConfig, first).Error)
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).First(&activeConfig, second).Error)
	originalPath := filepath.Join(originalConfig.BaseDir, filepath.FromSlash(upload.Attach.Name))
	otherPath := filepath.Join(activeConfig.BaseDir, filepath.FromSlash(upload.Attach.Name))
	require.NoError(t, os.MkdirAll(filepath.Dir(otherPath), 0700))
	require.NoError(t, os.WriteFile(otherPath, []byte("different store sentinel"), 0600))
	link, err := s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{Method: "GET", ObjectKey: upload.Attach.Name})
	require.NoError(t, err)
	u, err := url.Parse(link.Url)
	require.NoError(t, err)
	expires, err := strconv.ParseInt(u.Query().Get("expires"), 10, 64)
	require.NoError(t, err)
	_, err = s.GetFile(t.Context(), &resourcev1.GetFileRequest{ObjectKey: upload.Attach.Name, Expires: expires, Signature: u.Query().Get("signature")})
	require.NoError(t, err, "历史签名必须由原存储签发并验证")
	_, err = s.DeleteOssConfigs(ctx, &resourcev1.DeleteOssConfigsRequest{Ids: []int64{first}})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	_, err = s.DeleteAttaches(ctx, &resourcev1.DeleteAttachesRequest{Ids: []int64{upload.Attach.Id}})
	require.NoError(t, err)
	_, err = os.Stat(originalPath)
	require.True(t, os.IsNotExist(err), "原存储的对象必须物理删除")
	sentinel, err := os.ReadFile(otherPath)
	require.NoError(t, err)
	require.Equal(t, "different store sentinel", string(sentinel), "不能误删当前存储的同名对象")
	_, err = s.DeleteOssConfigs(ctx, &resourcev1.DeleteOssConfigsRequest{Ids: []int64{first}})
	require.NoError(t, err)
}

// TestStorage_SecretRetentionLocationProtectionAndReplica 验证空值与掩码保留、密钥替换、引用保护与其他副本切换读取。
func TestStorage_SecretRetentionLocationProtectionAndReplica(t *testing.T) {
	s, ctx := storageFixture(t)
	req := &resourcev1.SaveOssConfigRequest{Category: "local", OssCode: "bound", BaseDir: filepath.Join(s.svcCtx.Config.OSS.BaseDir, "bound"), SecretKey: "first-key"}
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
	upload, err := s.PutFile(ctx, &resourcev1.PutFileRequest{OriginalFilename: "protected.txt", Content: []byte("original")})
	require.NoError(t, err)
	req.BaseDir = filepath.Join(s.svcCtx.Config.OSS.BaseDir, "bound-moved")
	_, err = s.SaveOssConfig(ctx, req)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	_, err = s.DeleteOssConfigs(ctx, &resourcev1.DeleteOssConfigsRequest{Ids: []int64{saved.Id}})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	other, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{Category: "local", OssCode: "other", BaseDir: filepath.Join(s.svcCtx.Config.OSS.BaseDir, "other"), SecretKey: "other-key"})
	require.NoError(t, err)
	// 独立服务上下文模拟第二个副本，无需进程内缓存失效广播。
	c := s.svcCtx.Config
	replica := svc.NewServiceContext(c)
	replica.DB = s.svcCtx.DB
	second := NewResourceServer(replica)
	_, err = second.PutFile(ctx, &resourcev1.PutFileRequest{OriginalFilename: "before.txt", Content: []byte("before")})
	require.NoError(t, err)
	_, err = s.EnableOssConfig(ctx, &resourcev1.EnableOssConfigRequest{Id: other.Id})
	require.NoError(t, err)
	newFile, err := second.PutFile(ctx, &resourcev1.PutFileRequest{OriginalFilename: "after.txt", Content: []byte("after")})
	require.NoError(t, err)
	require.Equal(t, other.Id, newFile.Attach.StorageConfigId)
	_, err = second.GetFile(ctx, &resourcev1.GetFileRequest{ObjectKey: upload.Attach.Name})
	require.NoError(t, err)
	_, err = s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{Category: "unsupported", OssCode: "invalid"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = s.PutFile(ctx, &resourcev1.PutFileRequest{OssCode: "missing", OriginalFilename: "no.txt", Content: []byte("no")})
	require.Equal(t, codes.NotFound, status.Code(err))
}

// TestStorage_PartialFailuresRetryAndMetadataFailure 验证逐项失败、租户不可见、重复删除及元数据失败后的可重试清理。
func TestStorage_PartialFailuresRetryAndMetadataFailure(t *testing.T) {
	s, ctx := storageFixture(t)
	first, err := s.PutFile(ctx, &resourcev1.PutFileRequest{OriginalFilename: "one.txt", Content: []byte("one")})
	require.NoError(t, err)
	second, err := s.PutFile(ctx, &resourcev1.PutFileRequest{OriginalFilename: "two.txt", Content: []byte("two")})
	require.NoError(t, err)
	other := tenant.WithTenant(ctx, "100002")
	result, err := s.DeleteAttaches(other, &resourcev1.DeleteAttachesRequest{Ids: []int64{first.Attach.Id}})
	require.NoError(t, err)
	require.Equal(t, "not_found", result.Results[0].State)
	base := s.svcCtx.DefaultProvider
	s.svcCtx.DefaultProvider = selectiveDeleteProvider{base, first.Attach.Name}
	result, err = s.DeleteAttaches(ctx, &resourcev1.DeleteAttachesRequest{Ids: []int64{first.Attach.Id, second.Attach.Id}})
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
	result, err = s.DeleteAttaches(ctx, &resourcev1.DeleteAttachesRequest{Ids: []int64{first.Attach.Id}})
	require.NoError(t, err)
	require.Equal(t, "metadata_failed", result.Results[0].State)
	require.NoError(t, s.svcCtx.DB.Callback().Update().Remove("fixture_metadata_failure"))
	result, err = s.DeleteAttaches(ctx, &resourcev1.DeleteAttachesRequest{Ids: []int64{first.Attach.Id, second.Attach.Id, 12345}})
	require.NoError(t, err)
	require.EqualValues(t, 1, result.Affected)
	require.Equal(t, "not_found", result.Results[2].State)
	result, err = s.DeleteAttaches(ctx, &resourcev1.DeleteAttachesRequest{Ids: []int64{first.Attach.Id, first.Attach.Id}})
	require.NoError(t, err)
	require.Zero(t, result.Affected)
	require.Len(t, result.Results, 1)
	require.Equal(t, "already_deleted", result.Results[0].State)
	// 无原始归属的记录不得被当前启用存储接管。
	legacy := model.Attach{ID: 98765, TenantID: "100001", Name: "100001/20261109/legacy.txt", Status: 1}
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Create(&legacy).Error)
	_, err = s.GetFile(ctx, &resourcev1.GetFileRequest{ObjectKey: legacy.Name})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	result, err = s.DeleteAttaches(ctx, &resourcev1.DeleteAttachesRequest{Ids: []int64{legacy.ID.Int64()}})
	require.NoError(t, err)
	require.Equal(t, "storage_unavailable", result.Results[0].State)
}

// TestStorage_LegacyBindingIsExplicitAndOneTime 验证存量只能经人工指定原存储且校验对象后绑定一次。
func TestStorage_LegacyBindingIsExplicitAndOneTime(t *testing.T) {
	s, ctx := storageFixture(t)
	upload, err := s.PutFile(ctx, &resourcev1.PutFileRequest{OriginalFilename: "legacy.txt", Content: []byte("legacy bytes")})
	require.NoError(t, err)
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.Attach{}).Where("id = ?", upload.Attach.Id).Update("storage_fingerprint", "").Error)
	_, err = s.GetFile(ctx, &resourcev1.GetFileRequest{ObjectKey: upload.Attach.Name})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	_, err = s.BindAttachmentStorage(tenant.WithTenant(ctx, "100002"), &resourcev1.BindAttachmentStorageRequest{Id: upload.Attach.Id})
	require.Equal(t, codes.NotFound, status.Code(err))
	bound, err := s.BindAttachmentStorage(ctx, &resourcev1.BindAttachmentStorageRequest{Id: upload.Attach.Id})
	require.NoError(t, err)
	require.Equal(t, "default", bound.Attach.StorageState)
	_, err = s.GetFile(ctx, &resourcev1.GetFileRequest{ObjectKey: upload.Attach.Name})
	require.NoError(t, err)
	_, err = s.BindAttachmentStorage(ctx, &resourcev1.BindAttachmentStorageRequest{Id: upload.Attach.Id})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	missing := model.Attach{ID: 98766, TenantID: "100001", Name: "100001/20261109/missing.txt", AttachSize: 1, Status: 1}
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Create(&missing).Error)
	_, err = s.BindAttachmentStorage(ctx, &resourcev1.BindAttachmentStorageRequest{Id: missing.ID.Int64()})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	unused, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{Category: "memory", OssCode: "possibly-legacy"})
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
	require.NoError(t, db.AutoMigrate(&model.Attach{}, &model.OssConfig{}))
	s, _ := storageFixtureForDB(t, db)

	creatorCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 101, DeptID: 201})
	editorCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 303, DeptID: 404})

	created, err := s.SaveOssConfig(creatorCtx, &resourcev1.SaveOssConfigRequest{
		Category:  "local",
		OssCode:   "audit-save",
		BaseDir:   filepath.Join(s.svcCtx.Config.OSS.BaseDir, "audit-save"),
		SecretKey: "first-key",
	})
	require.NoError(t, err)

	var before model.OssConfig
	require.NoError(t, db.WithContext(creatorCtx).First(&before, created.Id).Error)
	require.Equal(t, snowflake.ID(101), before.CreateUser)
	require.Equal(t, snowflake.ID(201), before.CreateDept)
	require.Equal(t, snowflake.ID(101), before.UpdateUser)

	time.Sleep(5 * time.Millisecond)
	_, err = s.SaveOssConfig(editorCtx, &resourcev1.SaveOssConfigRequest{
		Id:       created.Id,
		Category: "local",
		OssCode:  "audit-save",
		BaseDir:  before.BaseDir,
		Remark:   "updated-by-editor",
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

// TestStorage_H7_LocalSandboxAndEmptyRootRejected 验证动态 local 存储根目录沙箱拦截路径穿越、符号链接逃逸与未配置根目录场景。
func TestStorage_H7_LocalSandboxAndEmptyRootRejected(t *testing.T) {
	s, ctx := storageFixture(t)
	outside := t.TempDir()
	for _, bad := range []string{
		outside,
		s.svcCtx.Config.OSS.BaseDir,
		filepath.Join(s.svcCtx.Config.OSS.BaseDir, "..", filepath.Base(outside)),
	} {
		_, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
			Category:  "local",
			OssCode:   "escape",
			BaseDir:   bad,
			SecretKey: "k",
		})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "must reject base_dir=%s", bad)
	}

	// 符号链接逃逸拦截
	link := filepath.Join(s.svcCtx.Config.OSS.BaseDir, "sym-escape")
	if symErr := os.Symlink(outside, link); symErr == nil {
		_, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
			Category:  "local",
			OssCode:   "sym-escape",
			BaseDir:   filepath.Join(link, "sub"),
			SecretKey: "k",
		})
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	}

	// 服务端未配置 BaseDir 时拒绝动态 local 配置
	s.svcCtx.Config.OSS.BaseDir = ""
	_, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category:  "local",
		OssCode:   "no-root",
		BaseDir:   filepath.Join(outside, "sub"),
		SecretKey: "k",
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

// TestStorage_H6_S3EndpointValidationAndAllowlist 验证 S3/MinIO 保存期 SSRF 拦截与静态 Allowlist 放行。
func TestStorage_H6_S3EndpointValidationAndAllowlist(t *testing.T) {
	s, ctx := storageFixture(t)
	mockS3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer mockS3.Close()

	for _, badEndpoint := range []string{
		mockS3.URL,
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
	u, err := url.Parse(mockS3.URL)
	require.NoError(t, err)
	s.svcCtx.Config.OSS.AllowedEndpointHosts = []string{u.Host}
	saved, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category:   "minio",
		OssCode:    "allowlisted",
		Endpoint:   mockS3.URL,
		AccessKey:  "ak",
		SecretKey:  "sk",
		BucketName: "bucket",
	})
	require.NoError(t, err)
	require.Greater(t, saved.Id, int64(0))
}

// TestStorage_M8_PutFileNoTxDuringIOAndCompensation 验证 PutFile 外部 I/O 在事务外执行且配置并发切换/入库失败时补偿清理对象。
func TestStorage_M8_PutFileNoTxDuringIOAndCompensation(t *testing.T) {
	s, ctx := storageFixture(t)
	cfg1, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category: "local", OssCode: "c1", BaseDir: filepath.Join(s.svcCtx.Config.OSS.BaseDir, "m8-1"), SecretKey: "k1",
	})
	require.NoError(t, err)
	cfg2, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category: "local", OssCode: "c2", BaseDir: filepath.Join(s.svcCtx.Config.OSS.BaseDir, "m8-2"), SecretKey: "k2",
	})
	require.NoError(t, err)
	_, err = s.EnableOssConfig(ctx, &resourcev1.EnableOssConfigRequest{Id: cfg1.Id})
	require.NoError(t, err)

	var row1 model.OssConfig
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).First(&row1, cfg1.Id).Error)
	realP, err := s.providerForConfig(ctx, row1)
	require.NoError(t, err)
	s.svcCtx.InvalidateTenantProvider("100001")

	rawCfg, _ := json.Marshal(modelStorageConfig(row1, s.svcCtx.Config.OSS))
	h := sha256.Sum256(rawCfg)
	cacheKey := "100001:" + row1.ID.String() + ":" + hex.EncodeToString(h[:])

	var uploadedKey string
	switchProbe := &m8ProbeProvider{
		Provider: realP,
		afterPut: func(f *oss.OssFile) {
			uploadedKey = f.Name
			// SQLite 单连接下若 PutObject 仍在 DB 事务内，此处的 EnableOssConfig 会直接死锁或超时失败
			_, switchErr := s.EnableOssConfig(ctx, &resourcev1.EnableOssConfigRequest{Id: cfg2.Id})
			require.NoError(t, switchErr)
		},
	}
	_, err = s.svcCtx.LoadStorageProvider(cacheKey, func() (oss.Provider, error) { return switchProbe, nil })
	require.NoError(t, err)

	_, err = s.PutFile(ctx, &resourcev1.PutFileRequest{OriginalFilename: "switched.txt", Content: []byte("body")})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.NotEmpty(t, uploadedKey)
	_, statErr := os.Stat(filepath.Join(row1.BaseDir, filepath.FromSlash(uploadedKey)))
	require.True(t, os.IsNotExist(statErr), "配置并发切换导致入库校验失败后必须补偿删除对象")

	// 验证普通入库失败时也通过事务外补偿删除清理对象
	require.NoError(t, s.svcCtx.DB.Callback().Create().Before("gorm:create").Register("m8_fail_attach_create", func(tx *gorm.DB) {
		if tx.Statement.Table == "blade_attach" {
			tx.AddError(errors.New("synthetic insert attach failure"))
		}
	}))
	_, err = s.PutFile(ctx, &resourcev1.PutFileRequest{OriginalFilename: "comp.txt", Content: []byte("body")})
	require.Equal(t, codes.Internal, status.Code(err))
	require.NoError(t, s.svcCtx.DB.Callback().Create().Remove("m8_fail_attach_create"))

	entries, err := filepath.Glob(filepath.Join(row1.BaseDir, "*", "*", "*_comp.txt"))
	require.NoError(t, err)
	require.Empty(t, entries, "入库失败后必须通过事务外补偿删除清理对象")
}

type m8ProbeProvider struct {
	oss.Provider
	afterPut func(*oss.OssFile)
}

func (p *m8ProbeProvider) PutObject(ctx context.Context, originalFilename string, reader io.Reader, size int64, contentType string) (*oss.OssFile, error) {
	out, err := p.Provider.PutObject(ctx, originalFilename, reader, size, contentType)
	if err == nil && p.afterPut != nil {
		p.afterPut(out)
	}
	return out, err
}

// TestStorage_M9_PresignExpiresBounds 验证 GetPresignedURL 对 expires 上下限与溢出保护。
func TestStorage_M9_PresignExpiresBounds(t *testing.T) {
	s, ctx := storageFixture(t)
	up, err := s.PutFile(ctx, &resourcev1.PutFileRequest{OriginalFilename: "doc.txt", Content: []byte("hello")})
	require.NoError(t, err)

	for _, badExp := range []int64{-1, -60, oss.MaxPresignExpiresSeconds + 1, math.MaxInt64} {
		_, err := s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{
			Method:    "GET",
			ObjectKey: up.Attach.Name,
			Expires:   badExp,
		})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "must reject expires=%d", badExp)
	}

	okResp, err := s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{
		Method:    "GET",
		ObjectKey: up.Attach.Name,
		Expires:   oss.MaxPresignExpiresSeconds,
	})
	require.NoError(t, err)
	require.Equal(t, oss.MaxPresignExpiresSeconds, okResp.Expires)
}

// TestStorage_PreReadDriftRejected 验证 SaveOssConfig 与 EnableOssConfig 在事务外校验期间发生并发配置漂移时拒绝落库。
func TestStorage_PreReadDriftRejected(t *testing.T) {
	s, ctx := storageFixture(t)
	saved, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category:  "local",
		OssCode:   "drift-test",
		BaseDir:   filepath.Join(s.svcCtx.Config.OSS.BaseDir, "drift-1"),
		SecretKey: "secret-1",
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
				Update("base_dir", filepath.Join(s.svcCtx.Config.OSS.BaseDir, "drift-2")).Error
		}
	}))
	defer func() { _ = s.svcCtx.DB.Callback().Query().Remove("inject_oss_drift") }()

	_, err = s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Id:       saved.Id,
		Category: "local",
		OssCode:  "drift-test",
		BaseDir:  filepath.Join(s.svcCtx.Config.OSS.BaseDir, "drift-1"),
		Remark:   "concurrent-edit",
	})
	require.Equal(t, codes.Aborted, status.Code(err))

	injected.Store(false)
	_, err = s.EnableOssConfig(ctx, &resourcev1.EnableOssConfigRequest{Id: saved.Id})
	require.Equal(t, codes.Aborted, status.Code(err))
}
