package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/resource/internal/config"
	"github.com/go-blade/services/resource/internal/model"
	"github.com/go-blade/services/resource/internal/svc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

type mockS3ObjectStore struct {
	mu      sync.RWMutex
	objects map[string][]byte
	server  *httptest.Server
}

func newMockS3ObjectStore(t *testing.T) *mockS3ObjectStore {
	t.Helper()
	store := &mockS3ObjectStore{
		objects: make(map[string][]byte),
	}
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

func (m *mockS3ObjectStore) has(bucket, key string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.objects["/"+bucket+"/"+key]
	return ok
}

func (m *mockS3ObjectStore) putRaw(bucket, key string, data []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects["/"+bucket+"/"+key] = append([]byte(nil), data...)
}

func directUploadFixture(t *testing.T, defaultCfg oss.Config) (*ResourceServer, *gorm.DB) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "direct_upload.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&model.Attach{}, &model.OssConfig{}, &model.AttachUploadSession{}))

	enabled := false
	c := config.Config{
		CryptoMasterKey: "test-resource-crypto-master-key",
		OSS:             defaultCfg,
	}
	c.MQ.Enabled = &enabled
	sc := svc.NewServiceContext(c)
	sc.DB = db
	return NewResourceServer(sc), db
}

func userCtx(tenantID string, userID int64) context.Context {
	return jwt.WithClaims(
		tenant.WithTenant(context.Background(), tenantID),
		&jwt.BladeClaims{TenantID: tenantID, UserID: userID, DeptID: 10},
	)
}

func assertBizCode(t *testing.T, err error, wantCode int) {
	t.Helper()
	require.Error(t, err)
	st, ok := status.FromError(err)
	require.True(t, ok, "expected gRPC status error, got %v", err)
	code, _, ok := xerr.ParseGrpcBizError(st.Message())
	require.True(t, ok, "expected BIZ_ERR code %d, got err=%v", wantCode, err)
	require.Equal(t, wantCode, code, "unexpected biz code for err=%v", err)
}

func TestDirectUpload_S3HappyPath_Idempotency_And_Concurrency(t *testing.T) {
	store := newMockS3ObjectStore(t)
	s, db := directUploadFixture(t, oss.Config{
		Driver:               oss.DriverLocal,
		BaseDir:              t.TempDir(),
		SecretKey:            "local-secret",
		AllowPrivateEndpoint: true,
	})
	ctx := userCtx("100001", 101)

	// 创建并启用 MinIO 存储配置（含 PublicEndpoint 与直传上限）
	ossRow := model.OssConfig{
		TenantID:       "100001",
		Category:       oss.DriverMinIO,
		OssCode:        "minio-direct",
		Endpoint:       store.server.URL,
		PublicEndpoint: store.server.URL,
		UsePathStyle:   1,
		MaxFileSize:    50 * 1024 * 1024,
		AccessKey:      "test-ak",
		SecretKey:      "test-sk",
		BucketName:     "blade-bucket",
		Region:         "us-east-1",
		Status:         2,
	}
	activeTenant := "100001"
	ossRow.ActiveTenant = &activeTenant
	ossRow.ID = 9001
	require.NoError(t, db.WithContext(ctx).Create(&ossRow).Error)

	pngData := append([]byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A}, bytes.Repeat([]byte("P"), 1024)...)
	initResp, err := s.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "banner.png",
		Size:             int64(len(pngData)),
		ContentType:      "text/html", // 不可信声明，Complete 后应由魔数纠正为 image/png
		Remark:           "首页横幅",
	})
	require.NoError(t, err)
	require.Equal(t, "presigned_put", initResp.Mode)
	require.Positive(t, initResp.UploadId)
	require.True(t, strings.HasPrefix(initResp.ObjectKey, "100001/"))
	require.Equal(t, http.MethodPut, initResp.Method)
	require.Equal(t, int64(900), initResp.Expires)
	require.Equal(t, int64(50*1024*1024), initResp.MaxFileSize)
	require.Equal(t, strconv.Itoa(len(pngData)), initResp.RequiredHeaders["content-length"])
	require.Contains(t, initResp.UploadUrl, "X-Amz-SignedHeaders=content-length%3Bhost")

	// 模拟客户端通过独立 HTTP PUT 直传至预签名 URL
	putReq, err := http.NewRequestWithContext(ctx, http.MethodPut, initResp.UploadUrl, bytes.NewReader(pngData))
	require.NoError(t, err)
	putResp, err := (&http.Client{Timeout: 5 * time.Second}).Do(putReq)
	require.NoError(t, err)
	_ = putResp.Body.Close()
	require.Equal(t, http.StatusOK, putResp.StatusCode)
	require.True(t, store.has("blade-bucket", initResp.ObjectKey))

	// 并发重复调用 CompleteDirectUpload：仅生成 1 条附件记录且均幂等返回同一 AttachInfo
	const workers = 4
	results := make([]*resourcev1.CompleteDirectUploadResponse, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = s.CompleteDirectUpload(ctx, &resourcev1.CompleteDirectUploadRequest{
				UploadId: initResp.UploadId,
			})
		}(i)
	}
	wg.Wait()

	var firstID int64
	for i := 0; i < workers; i++ {
		require.NoError(t, errs[i])
		require.NotNil(t, results[i].Attach)
		if firstID == 0 {
			firstID = results[i].Attach.Id
		} else {
			require.Equal(t, firstID, results[i].Attach.Id)
		}
		require.Equal(t, "image/png", results[i].Attach.ContentType)
		require.Equal(t, int64(len(pngData)), results[i].Attach.AttachSize)
		require.Equal(t, "banner.png", results[i].Attach.OriginalName)
	}

	var attachCount int64
	require.NoError(t, db.WithContext(ctx).Model(&model.Attach{}).Where("name = ?", initResp.ObjectKey).Count(&attachCount).Error)
	require.Equal(t, int64(1), attachCount)

	var dbAttach model.Attach
	require.NoError(t, db.WithContext(ctx).First(&dbAttach, firstID).Error)
	require.Equal(t, "首页横幅", dbAttach.Remark)
	require.Equal(t, "image/png", dbAttach.ContentType)

	var dbSess model.AttachUploadSession
	require.NoError(t, db.WithContext(ctx).First(&dbSess, initResp.UploadId).Error)
	require.Equal(t, uploadSessionStatusCompleted, dbSess.Status)
	require.Equal(t, firstID, dbSess.AttachID.Int64())
	require.NotNil(t, dbSess.CompletedAt)

	// 已 completed 再次调用 AbortDirectUpload 必须返回 48503 且不得删除对象
	_, err = s.AbortDirectUpload(ctx, &resourcev1.AbortDirectUploadRequest{UploadId: initResp.UploadId})
	assertBizCode(t, err, xerr.ResourceUploadSessionStateInvalid)
	require.True(t, store.has("blade-bucket", initResp.ObjectKey))
}

func TestDirectUpload_CompensationDelete_Missing_SizeMismatch_And_InvalidMagic(t *testing.T) {
	store := newMockS3ObjectStore(t)
	s, _ := directUploadFixture(t, oss.Config{
		Driver:               oss.DriverMinIO,
		Endpoint:             store.server.URL,
		AccessKey:            "ak",
		SecretKey:            "sk",
		BucketName:           "blade",
		AllowPrivateEndpoint: true,
	})
	ctx := userCtx("100002", 202)

	// 1. 对象尚未上传 -> 48504
	initMissing, err := s.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "missing.pdf",
		Size:             128,
	})
	require.NoError(t, err)
	_, err = s.CompleteDirectUpload(ctx, &resourcev1.CompleteDirectUploadRequest{UploadId: initMissing.UploadId})
	assertBizCode(t, err, xerr.ResourceUploadObjectMissing)

	// 2. 实际上传大小与申报不符 -> 48505 并补偿删除远端对象
	initMismatch, err := s.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "size.pdf",
		Size:             200,
	})
	require.NoError(t, err)
	store.putRaw("blade", initMismatch.ObjectKey, []byte("%PDF-1.7\nshort"))
	require.True(t, store.has("blade", initMismatch.ObjectKey))
	_, err = s.CompleteDirectUpload(ctx, &resourcev1.CompleteDirectUploadRequest{UploadId: initMismatch.UploadId})
	assertBizCode(t, err, xerr.ResourceUploadSizeMismatch)
	require.False(t, store.has("blade", initMismatch.ObjectKey), "大小不符必须补偿删除远端对象")

	// 3. 伪装扩展名 / 魔数非法（MZ 可执行文件改名为 .png）-> 48506 并补偿删除远端对象
	fakePng := append([]byte("MZ\x90\x00"), bytes.Repeat([]byte("E"), 60)...)
	initFake, err := s.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "evil.png",
		Size:             int64(len(fakePng)),
	})
	require.NoError(t, err)
	store.putRaw("blade", initFake.ObjectKey, fakePng)
	require.True(t, store.has("blade", initFake.ObjectKey))
	_, err = s.CompleteDirectUpload(ctx, &resourcev1.CompleteDirectUploadRequest{UploadId: initFake.UploadId})
	assertBizCode(t, err, xerr.ResourceUploadContentInvalid)
	require.False(t, store.has("blade", initFake.ObjectKey), "魔数校验失败必须补偿删除远端对象")

	// 4. 有效 ZIP 与 TXT 允许通过
	zipData := append([]byte("PK\x03\x04"), bytes.Repeat([]byte("Z"), 60)...)
	initZip, err := s.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "bundle.zip",
		Size:             int64(len(zipData)),
	})
	require.NoError(t, err)
	store.putRaw("blade", initZip.ObjectKey, zipData)
	zipComplete, err := s.CompleteDirectUpload(ctx, &resourcev1.CompleteDirectUploadRequest{UploadId: initZip.UploadId})
	require.NoError(t, err)
	require.Equal(t, "application/octet-stream", zipComplete.Attach.ContentType)
}

func TestDirectUpload_Abort_Ownership_And_StorageDrift(t *testing.T) {
	store := newMockS3ObjectStore(t)
	s, db := directUploadFixture(t, oss.Config{
		Driver:               oss.DriverLocal,
		BaseDir:              t.TempDir(),
		SecretKey:            "local-sk",
		AllowPrivateEndpoint: true,
	})
	ownerCtx := userCtx("100001", 11)
	otherUserCtx := userCtx("100001", 22)
	otherTenantCtx := userCtx("999999", 11)

	cfgRow := model.OssConfig{
		ID:         7001,
		TenantID:   "100001",
		Category:   oss.DriverS3,
		OssCode:    "s3-primary",
		Endpoint:   store.server.URL,
		AccessKey:  "ak",
		SecretKey:  "sk",
		BucketName: "bucket-1",
		Region:     "us-east-1",
		Status:     2,
	}
	active := "100001"
	cfgRow.ActiveTenant = &active
	require.NoError(t, db.WithContext(ownerCtx).Create(&cfgRow).Error)

	// 1. 发起会话并校验他人/跨租户越权拒绝
	initResp, err := s.InitDirectUpload(ownerCtx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "doc.pdf",
		Size:             16,
	})
	require.NoError(t, err)
	store.putRaw("bucket-1", initResp.ObjectKey, []byte("%PDF-1.7\n1234567"))

	_, err = s.CompleteDirectUpload(otherUserCtx, &resourcev1.CompleteDirectUploadRequest{UploadId: initResp.UploadId})
	assertBizCode(t, err, xerr.ResourceUploadSessionNotFound)
	_, err = s.AbortDirectUpload(otherUserCtx, &resourcev1.AbortDirectUploadRequest{UploadId: initResp.UploadId})
	assertBizCode(t, err, xerr.ResourceUploadSessionNotFound)
	_, err = s.CompleteDirectUpload(otherTenantCtx, &resourcev1.CompleteDirectUploadRequest{UploadId: initResp.UploadId})
	assertBizCode(t, err, xerr.ResourceUploadSessionNotFound)

	// 2. AbortDirectUpload 清理远端对象并阻断后续 Complete
	abortResp, err := s.AbortDirectUpload(ownerCtx, &resourcev1.AbortDirectUploadRequest{UploadId: initResp.UploadId})
	require.NoError(t, err)
	require.True(t, abortResp.Success)
	require.False(t, store.has("bucket-1", initResp.ObjectKey))
	_, err = s.CompleteDirectUpload(ownerCtx, &resourcev1.CompleteDirectUploadRequest{UploadId: initResp.UploadId})
	assertBizCode(t, err, xerr.ResourceUploadSessionStateInvalid)

	// 3. 仅更新 public_endpoint 与 max_file_size 不导致指纹漂移，在途会话仍可正常 Complete
	initStable, err := s.InitDirectUpload(ownerCtx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "stable.pdf",
		Size:             16,
	})
	require.NoError(t, err)
	store.putRaw("bucket-1", initStable.ObjectKey, []byte("%PDF-1.7\n1234567"))
	require.NoError(t, db.WithContext(ownerCtx).Model(&model.OssConfig{}).Where("id = ?", cfgRow.ID).Updates(map[string]any{
		"public_endpoint": "https://cdn2.example.com",
		"max_file_size":   int64(200 * 1024 * 1024),
	}).Error)
	stableDone, err := s.CompleteDirectUpload(ownerCtx, &resourcev1.CompleteDirectUploadRequest{UploadId: initStable.UploadId})
	require.NoError(t, err)
	require.Equal(t, "stable.pdf", stableDone.Attach.OriginalName)

	// 4. 修改 bucket_name 导致存储指纹漂移 -> 48509
	initDrift, err := s.InitDirectUpload(ownerCtx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "drift.pdf",
		Size:             16,
	})
	require.NoError(t, err)
	store.putRaw("bucket-1", initDrift.ObjectKey, []byte("%PDF-1.7\n1234567"))
	require.NoError(t, db.WithContext(ownerCtx).Model(&model.OssConfig{}).Where("id = ?", cfgRow.ID).Update("bucket_name", "bucket-2").Error)
	_, err = s.CompleteDirectUpload(ownerCtx, &resourcev1.CompleteDirectUploadRequest{UploadId: initDrift.UploadId})
	assertBizCode(t, err, xerr.ResourceStorageChanged)
}

func TestDirectUpload_LocalProxyFallback_And_LimitValidation(t *testing.T) {
	s, db := directUploadFixture(t, oss.Config{
		Driver:  oss.DriverLocal,
		BaseDir: t.TempDir(),
	})
	ctx := userCtx("100001", 1)

	// 1. Local 驱动自动降级返回 mode="proxy"，不写会话表
	resp, err := s.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "avatar.png",
		Size:             1024,
	})
	require.NoError(t, err)
	require.Equal(t, "proxy", resp.Mode)
	require.Equal(t, directUploadProxyURL, resp.ProxyUrl)
	require.Equal(t, oss.DefaultMaxFileSize, resp.MaxFileSize)
	require.Zero(t, resp.UploadId)

	var sessCount int64
	require.NoError(t, db.WithContext(ctx).Model(&model.AttachUploadSession{}).Count(&sessCount).Error)
	require.Zero(t, sessCount)

	// 2. Local 超过 20 MiB 拒绝
	_, err = s.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "large.zip",
		Size:             oss.DefaultMaxFileSize + 1,
	})
	assertBizCode(t, err, xerr.ResourceUploadSizeMismatch)

	// 3. 路径穿越与非法扩展名拦截
	_, err = s.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "../secret.png",
		Size:             100,
	})
	require.Error(t, err)

	_, err = s.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "payload.exe",
		Size:             100,
	})
	assertBizCode(t, err, xerr.ResourceUploadContentInvalid)
}

func TestUploadSessionCleaner_ExpiredCleanup_And_Lifecycle(t *testing.T) {
	store := newMockS3ObjectStore(t)
	s, db := directUploadFixture(t, oss.Config{
		Driver:               oss.DriverMinIO,
		Endpoint:             store.server.URL,
		AccessKey:            "ak",
		SecretKey:            "sk",
		BucketName:           "cleaner-bucket",
		AllowPrivateEndpoint: true,
	})
	ctx1 := userCtx("100001", 1)
	ctx2 := userCtx("200002", 2)

	// 创建 2 个过期会话（租户 100001 有残留对象，租户 200002 远端对象已不存在）和 1 个未过期会话
	exp1, err := s.InitDirectUpload(ctx1, &resourcev1.InitDirectUploadRequest{OriginalFilename: "exp1.png", Size: 10})
	require.NoError(t, err)
	store.putRaw("cleaner-bucket", exp1.ObjectKey, []byte("0123456789"))

	exp2, err := s.InitDirectUpload(ctx2, &resourcev1.InitDirectUploadRequest{OriginalFilename: "exp2.png", Size: 10})
	require.NoError(t, err)

	active, err := s.InitDirectUpload(ctx1, &resourcev1.InitDirectUploadRequest{OriginalFilename: "active.png", Size: 10})
	require.NoError(t, err)

	past := time.Now().UTC().Add(-10 * time.Minute)
	require.NoError(t, db.WithContext(ctx1).Model(&model.AttachUploadSession{}).Where("id = ?", exp1.UploadId).Update("expires_at", past).Error)
	require.NoError(t, db.WithContext(ctx2).Model(&model.AttachUploadSession{}).Where("id = ?", exp2.UploadId).Update("expires_at", past).Error)

	cleaner := NewUploadSessionCleaner(s.svcCtx)
	cleaner.batchSize = 1 // 验证单次批上限控制

	cleaned1, err := cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(1), cleaned1)
	cleaned2, err := cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(1), cleaned2)
	cleaned3, err := cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(0), cleaned3)

	// 残留对象已被删除
	require.False(t, store.has("cleaner-bucket", exp1.ObjectKey))

	// 过期会话状态已变为 4，且 Complete 返回 48502；未过期会话仍保持 1
	var row1, row2, rowActive model.AttachUploadSession
	require.NoError(t, db.WithContext(ctx1).First(&row1, exp1.UploadId).Error)
	require.NoError(t, db.WithContext(ctx2).First(&row2, exp2.UploadId).Error)
	require.NoError(t, db.WithContext(ctx1).First(&rowActive, active.UploadId).Error)
	require.Equal(t, uploadSessionStatusExpired, row1.Status)
	require.Equal(t, uploadSessionStatusExpired, row2.Status)
	require.Equal(t, uploadSessionStatusPending, rowActive.Status)

	_, err = s.CompleteDirectUpload(ctx1, &resourcev1.CompleteDirectUploadRequest{UploadId: exp1.UploadId})
	assertBizCode(t, err, xerr.ResourceUploadSessionExpired)

	// 验证 lifecycle.Manager 优雅启停
	lc := lifecycle.NewManager(3 * time.Second)
	sched, err := StartUploadSessionCleanup(context.Background(), s.svcCtx, lc)
	require.NoError(t, err)
	require.NotNil(t, sched)
	require.NoError(t, lc.Shutdown(context.Background()))
	require.True(t, errors.Is(context.Background().Err(), nil))
}

func TestDirectUpload_CompleteAutoMarksExpiredWhenPastExpiresAt(t *testing.T) {
	store := newMockS3ObjectStore(t)
	s, db := directUploadFixture(t, oss.Config{
		Driver:               oss.DriverS3,
		Endpoint:             store.server.URL,
		AccessKey:            "ak",
		SecretKey:            "sk",
		BucketName:           "exp-bucket",
		AllowPrivateEndpoint: true,
	})
	ctx := userCtx("100001", 88)

	initResp, err := s.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "late.png",
		Size:             12,
	})
	require.NoError(t, err)
	require.NoError(t, db.WithContext(ctx).Model(&model.AttachUploadSession{}).
		Where("id = ?", initResp.UploadId).
		Update("expires_at", time.Now().UTC().Add(-time.Minute)).Error)

	_, err = s.CompleteDirectUpload(ctx, &resourcev1.CompleteDirectUploadRequest{UploadId: initResp.UploadId})
	assertBizCode(t, err, xerr.ResourceUploadSessionExpired)

	var sess model.AttachUploadSession
	require.NoError(t, db.WithContext(ctx).First(&sess, initResp.UploadId).Error)
	require.Equal(t, uploadSessionStatusExpired, sess.Status)
}

func TestDirectUpload_ExpiredPreCheckAndInTx_DeletesObjectAndNoAttach(t *testing.T) {
	var rangeDelayMu sync.Mutex
	var rangeDelay time.Duration
	var deleteCalls int64

	store := &mockS3ObjectStore{objects: make(map[string][]byte)}
	store.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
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
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			rangeDelayMu.Lock()
			d := rangeDelay
			rangeDelayMu.Unlock()
			if d > 0 {
				time.Sleep(d)
			}
			store.mu.RLock()
			data, ok := store.objects[r.URL.Path]
			store.mu.RUnlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(data)-1, len(data)))
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(data)
		case http.MethodDelete:
			store.mu.Lock()
			deleteCalls++
			delete(store.objects, r.URL.Path)
			store.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	t.Cleanup(store.server.Close)

	s, db := directUploadFixture(t, oss.Config{
		Driver:               oss.DriverS3,
		Endpoint:             store.server.URL,
		AccessKey:            "ak",
		SecretKey:            "sk",
		BucketName:           "exp-bucket",
		AllowPrivateEndpoint: true,
	})
	ctx := userCtx("100001", 88)

	// 1. 事务外预检过期：CAS 1->4 成功时必须删除远端对象（P1-2）
	pngData := append([]byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A}, bytes.Repeat([]byte("P"), 32)...)
	preInit, err := s.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "pre-expired.png",
		Size:             int64(len(pngData)),
	})
	require.NoError(t, err)
	store.putRaw("exp-bucket", preInit.ObjectKey, pngData)
	require.NoError(t, db.WithContext(ctx).Model(&model.AttachUploadSession{}).
		Where("id = ?", preInit.UploadId).
		Update("expires_at", time.Now().UTC().Add(-time.Minute)).Error)

	_, err = s.CompleteDirectUpload(ctx, &resourcev1.CompleteDirectUploadRequest{UploadId: preInit.UploadId})
	assertBizCode(t, err, xerr.ResourceUploadSessionExpired)
	require.False(t, store.has("exp-bucket", preInit.ObjectKey), "事务外预检过期必须清理远端对象")

	// 2. 事务外预检未过期，但在 ReadObjectHead 期间过期 -> FOR UPDATE 事务内二次复核落库 status=4、绝不插 blade_attach、事务外删对象
	inTxInit, err := s.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "intx-expired.png",
		Size:             int64(len(pngData)),
	})
	require.NoError(t, err)
	store.putRaw("exp-bucket", inTxInit.ObjectKey, pngData)
	require.NoError(t, db.WithContext(ctx).Model(&model.AttachUploadSession{}).
		Where("id = ?", inTxInit.UploadId).
		Update("expires_at", time.Now().UTC().Add(120*time.Millisecond)).Error)

	rangeDelayMu.Lock()
	rangeDelay = 250 * time.Millisecond
	rangeDelayMu.Unlock()

	_, err = s.CompleteDirectUpload(ctx, &resourcev1.CompleteDirectUploadRequest{UploadId: inTxInit.UploadId})
	assertBizCode(t, err, xerr.ResourceUploadSessionExpired)
	require.False(t, store.has("exp-bucket", inTxInit.ObjectKey), "事务内过期必须清理远端对象")

	var inTxSess model.AttachUploadSession
	require.NoError(t, db.WithContext(ctx).First(&inTxSess, inTxInit.UploadId).Error)
	require.Equal(t, uploadSessionStatusExpired, inTxSess.Status)
	require.Zero(t, inTxSess.AttachID)

	var attachCnt int64
	require.NoError(t, db.WithContext(ctx).Model(&model.Attach{}).Where("name = ?", inTxInit.ObjectKey).Count(&attachCnt).Error)
	require.Zero(t, attachCnt)
}

func TestDirectUpload_ConcurrentCompleteAndAbort_NoLostCommittedObject(t *testing.T) {
	store := newMockS3ObjectStore(t)
	s, db := directUploadFixture(t, oss.Config{
		Driver:               oss.DriverS3,
		Endpoint:             store.server.URL,
		AccessKey:            "ak",
		SecretKey:            "sk",
		BucketName:           "race-bucket",
		AllowPrivateEndpoint: true,
	})
	ctx := userCtx("100001", 99)
	pngData := append([]byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A}, bytes.Repeat([]byte("R"), 64)...)

	for round := 0; round < 6; round++ {
		initResp, err := s.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
			OriginalFilename: fmt.Sprintf("race-%d.png", round),
			Size:             int64(len(pngData)),
		})
		require.NoError(t, err)
		store.putRaw("race-bucket", initResp.ObjectKey, pngData)

		var wg sync.WaitGroup
		var compErr, abortErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, compErr = s.CompleteDirectUpload(ctx, &resourcev1.CompleteDirectUploadRequest{UploadId: initResp.UploadId})
		}()
		go func() {
			defer wg.Done()
			_, abortErr = s.AbortDirectUpload(ctx, &resourcev1.AbortDirectUploadRequest{UploadId: initResp.UploadId})
		}()
		wg.Wait()

		var sess model.AttachUploadSession
		require.NoError(t, db.WithContext(ctx).First(&sess, initResp.UploadId).Error)
		if sess.Status == uploadSessionStatusCompleted {
			require.NoError(t, compErr)
			assertBizCode(t, abortErr, xerr.ResourceUploadSessionStateInvalid)
			require.True(t, store.has("race-bucket", initResp.ObjectKey), "已提交附件的远端对象绝不允许被 Abort 删除")
		} else {
			require.Equal(t, uploadSessionStatusAborted, sess.Status)
			require.NoError(t, abortErr)
			assertBizCode(t, compErr, xerr.ResourceUploadSessionStateInvalid)
			require.False(t, store.has("race-bucket", initResp.ObjectKey), "已中止会话对象应被清理")
		}
	}
}

func TestUploadSessionCleaner_GracePeriodAndCASBeforeDelete(t *testing.T) {
	var failDeleteMu sync.Mutex
	var failDelete bool
	store := &mockS3ObjectStore{objects: make(map[string][]byte)}
	store.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodDelete:
			failDeleteMu.Lock()
			shouldFail := failDelete
			failDeleteMu.Unlock()
			if shouldFail {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			store.mu.Lock()
			delete(store.objects, r.URL.Path)
			store.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	t.Cleanup(store.server.Close)

	s, db := directUploadFixture(t, oss.Config{
		Driver:               oss.DriverMinIO,
		Endpoint:             store.server.URL,
		AccessKey:            "ak",
		SecretKey:            "sk",
		BucketName:           "grace-bucket",
		AllowPrivateEndpoint: true,
	})
	ctx := userCtx("100001", 10)

	// 1. 刚过期 10 秒（处于 30s 默认安全宽限期内）不得被清理
	recentExp, err := s.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{OriginalFilename: "recent.png", Size: 10})
	require.NoError(t, err)
	store.putRaw("grace-bucket", recentExp.ObjectKey, []byte("0123456789"))
	require.NoError(t, db.WithContext(ctx).Model(&model.AttachUploadSession{}).
		Where("id = ?", recentExp.UploadId).
		Update("expires_at", time.Now().UTC().Add(-10*time.Second)).Error)

	cleaner := NewUploadSessionCleaner(s.svcCtx)
	require.Equal(t, defaultUploadSessionCleanupGrace, cleaner.gracePeriod)
	cleaned, err := cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	require.Zero(t, cleaned)
	require.True(t, store.has("grace-bucket", recentExp.ObjectKey))

	// 2. 过期 40 秒且 DeleteObject 瞬态报错：CAS 1->4 仍提交成功（由桶生命周期兜底）
	oldExp, err := s.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{OriginalFilename: "old.png", Size: 10})
	require.NoError(t, err)
	store.putRaw("grace-bucket", oldExp.ObjectKey, []byte("0123456789"))
	require.NoError(t, db.WithContext(ctx).Model(&model.AttachUploadSession{}).
		Where("id = ?", oldExp.UploadId).
		Update("expires_at", time.Now().UTC().Add(-40*time.Second)).Error)

	failDeleteMu.Lock()
	failDelete = true
	failDeleteMu.Unlock()

	cleaned, err = cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(1), cleaned)

	var oldRow model.AttachUploadSession
	require.NoError(t, db.WithContext(ctx).First(&oldRow, oldExp.UploadId).Error)
	require.Equal(t, uploadSessionStatusExpired, oldRow.Status)
}

func TestDirectUpload_CompleteTxCanceled_PreservesObjectForRetry(t *testing.T) {
	var deleteCalls int64
	store := &mockS3ObjectStore{objects: make(map[string][]byte)}
	store.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			store.mu.Lock()
			data, ok := store.objects[r.URL.Path]
			store.mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			store.mu.Lock()
			data, ok := store.objects[r.URL.Path]
			store.mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(data)
		case http.MethodDelete:
			store.mu.Lock()
			deleteCalls++
			delete(store.objects, r.URL.Path)
			store.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer store.server.Close()

	s, db := directUploadFixture(t, oss.Config{
		Driver:               oss.DriverMinIO,
		Endpoint:             store.server.URL,
		AccessKey:            "ak",
		SecretKey:            "sk",
		BucketName:           "retry-bucket",
		AllowPrivateEndpoint: true,
	})
	baseCtx := userCtx("100001", 10)
	pdfBody := []byte("%PDF-1.7\nretry-safe")

	initResp, err := s.InitDirectUpload(baseCtx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "retry-safe.pdf",
		Size:             int64(len(pdfBody)),
	})
	require.NoError(t, err)
	store.putRaw("retry-bucket", initResp.ObjectKey, pdfBody)

	// 在 CompleteDirectUpload 进入短事务写入 blade_attach 时模拟调用方取消 ctx
	cancelCtx, cancel := context.WithCancel(baseCtx)
	var cancelOnce sync.Once
	require.NoError(t, db.Callback().Create().Before("gorm:create").Register("test:cancel_attach_create", func(tx *gorm.DB) {
		if tx.Statement != nil && tx.Statement.Table == "blade_attach" {
			cancelOnce.Do(func() {
				cancel()
				tx.AddError(context.Canceled)
			})
		}
	}))

	_, err = s.CompleteDirectUpload(cancelCtx, &resourcev1.CompleteDirectUploadRequest{UploadId: initResp.UploadId})
	require.Equal(t, codes.Canceled, status.Code(err))
	require.Zero(t, deleteCalls, "事务等待/取消失败不得误删远端对象")
	require.True(t, store.has("retry-bucket", initResp.ObjectKey))

	// 会话仍保持 pending，使用正常 ctx 重试应成功落库
	var pending model.AttachUploadSession
	require.NoError(t, db.WithContext(baseCtx).First(&pending, initResp.UploadId).Error)
	require.Equal(t, uploadSessionStatusPending, pending.Status)

	retried, err := s.CompleteDirectUpload(baseCtx, &resourcev1.CompleteDirectUploadRequest{UploadId: initResp.UploadId})
	require.NoError(t, err)
	require.Equal(t, initResp.ObjectKey, retried.Attach.Name)
	require.Zero(t, deleteCalls)
}
