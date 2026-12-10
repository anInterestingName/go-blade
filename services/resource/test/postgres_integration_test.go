//go:build integration

// Package test 验证 PostgreSQL 上的附件与存储配置流程。
package test

import (
	"bytes"
	"context"
	"crypto/rand"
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

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/oss"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/resource/internal/config"
	"github.com/go-blade/services/resource/internal/model"
	"github.com/go-blade/services/resource/internal/server"
	"github.com/go-blade/services/resource/internal/svc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// TestPostgreSQLResourceWorkflow 验证真实 gRPC 访问、租户隔离和逻辑删除。
func TestPostgreSQLResourceWorkflow(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	exerciseResourceWorkflow(t, testkit.PostgreSQLDatabase(t, dir))
}

type pgMockS3Store struct {
	mu      sync.RWMutex
	objects map[string][]byte
	server  *httptest.Server
}

func newPGMockS3Store(t *testing.T) *pgMockS3Store {
	t.Helper()
	store := &pgMockS3Store{objects: make(map[string][]byte)}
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

func (s *pgMockS3Store) has(bucket, key string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.objects["/"+bucket+"/"+key]
	return ok
}

func pgExtractBizCode(err error) int {
	if err == nil {
		return 0
	}
	code, _, ok := xerr.ParseGrpcBizError(status.Convert(err).Message())
	if !ok {
		return 0
	}
	return code
}

// TestPostgreSQLDirectUploadAndAttachCRUD 在真实 PostgreSQL 18 + Mock S3 上验证：
// 1. 预签名直传 Init -> PUT -> 并发 4 副本幂等 Complete（FOR SHARE + FOR UPDATE CAS）；
// 2. 大小篡改/魔数伪造补偿删对象、AbortDirectUpload 与 UploadSessionCleaner 过期清理；
// 3. UpdateAttach 改名不改 Key、更新 public_endpoint/max_file_size 保持指纹兼容与 GetPresignedURL 下载；
// 4. 停用拦截 (48507) 与 commerce_private 隔离 (48508)。
func TestPostgreSQLDirectUploadAndAttachCRUD(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	db := testkit.PostgreSQLDatabase(t, dir)
	mockS3 := newPGMockS3Store(t)

	svcCtx := svc.NewServiceContext(config.Config{
		CryptoMasterKey: "pg-resource-presign-master-key-32b",
		OSS: oss.Config{
			Driver:               oss.DriverMemory,
			AllowPrivateEndpoint: true,
		},
	})
	svcCtx.DB = db

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	grpcServer := pkgrpc.NewServer()
	resServer := server.NewResourceServer(svcCtx)
	resourcev1.RegisterResourceServiceServer(grpcServer, resServer)
	go func() { _ = grpcServer.Serve(lis) }()
	defer grpcServer.Stop()

	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	client := resourcev1.NewResourceServiceClient(conn)
	ctx := tenant.WithTenant(context.Background(), "000000")
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{
		TenantID: "000000",
		UserID:   1001,
		DeptID:   2001,
		RoleID:   "1",
		RoleName: "administrator",
		Account:  "admin",
		UserName: "管理员",
	})

	// 1. 新增并激活 MinIO 配置（含 PublicEndpoint / UsePathStyle=1 / MaxFileSize=10MiB）
	pathStyle := int32(1)
	saveResp, err := client.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category:       "minio",
		OssCode:        "pg-minio-primary",
		Endpoint:       mockS3.server.URL,
		PublicEndpoint: mockS3.server.URL,
		UsePathStyle:   &pathStyle,
		MaxFileSize:    10 * 1024 * 1024,
		AccessKey:      "minioadmin",
		SecretKey:      "minioadmin-secret",
		BucketName:     "blade",
		Region:         "us-east-1",
	})
	require.NoError(t, err)
	ossID := saveResp.GetId()
	_, err = client.EnableOssConfig(ctx, &resourcev1.EnableOssConfigRequest{Id: ossID})
	require.NoError(t, err)

	// P1-4: PG 实库验证 GetUploadChannel 返回启用 MinIO 通道且不泄露密钥/端点/桶名
	chResp, err := client.GetUploadChannel(ctx, &resourcev1.GetUploadChannelRequest{})
	require.NoError(t, err)
	require.Equal(t, "presigned_put", chResp.GetMode())
	require.Equal(t, "minio", chResp.GetStorageDriver())
	require.Equal(t, "pg-minio-primary", chResp.GetOssCode())
	require.Equal(t, int64(10*1024*1024), chResp.GetMaxFileSize())

	// 2. 完整直传 + 4 协程并发幂等 CompleteDirectUpload（验证 PG FOR SHARE -> FOR UPDATE 锁序）
	pngBytes := []byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44, 0x52}
	initResp, err := client.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "pg-hero.png",
		Size:             int64(len(pngBytes)),
		ContentType:      "image/png",
		Remark:           "PG集成测试首图",
	})
	require.NoError(t, err)
	require.Equal(t, "presigned_put", initResp.GetMode())
	require.Greater(t, initResp.GetUploadId(), int64(0))

	putReq, err := http.NewRequest(http.MethodPut, initResp.GetUploadUrl(), bytes.NewReader(pngBytes))
	require.NoError(t, err)
	putReq.ContentLength = int64(len(pngBytes))
	putResp, err := http.DefaultClient.Do(putReq)
	require.NoError(t, err)
	_ = putResp.Body.Close()
	require.Equal(t, http.StatusOK, putResp.StatusCode)

	const workers = 4
	var wg sync.WaitGroup
	attachIDs := make([]int64, workers)
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			res, compErr := client.CompleteDirectUpload(ctx, &resourcev1.CompleteDirectUploadRequest{
				UploadId: initResp.GetUploadId(),
			})
			errs[idx] = compErr
			if res != nil && res.GetAttach() != nil {
				attachIDs[idx] = res.GetAttach().GetId()
			}
		}(i)
	}
	wg.Wait()
	for i := 0; i < workers; i++ {
		require.NoError(t, errs[i])
		require.Equal(t, attachIDs[0], attachIDs[i])
	}
	attachID := attachIDs[0]
	var attachCount int64
	require.NoError(t, db.WithContext(ctx).Model(&model.Attach{}).Where("id = ? AND is_deleted = 0", attachID).Count(&attachCount).Error)
	require.Equal(t, int64(1), attachCount)

	// 3. 大小篡改与魔数伪造补偿删除
	sizeMismatchInit, err := client.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "size-bad.png",
		Size:             int64(len(pngBytes)),
		ContentType:      "image/png",
	})
	require.NoError(t, err)
	badPutReq, _ := http.NewRequest(http.MethodPut, sizeMismatchInit.GetUploadUrl(), bytes.NewReader([]byte{1, 2, 3}))
	badPutResp, err := http.DefaultClient.Do(badPutReq)
	require.NoError(t, err)
	_ = badPutResp.Body.Close()
	_, err = client.CompleteDirectUpload(ctx, &resourcev1.CompleteDirectUploadRequest{UploadId: sizeMismatchInit.GetUploadId()})
	require.Equal(t, xerr.ResourceUploadSizeMismatch, pgExtractBizCode(err))
	require.False(t, mockS3.has("blade", sizeMismatchInit.GetObjectKey()), "大小不符必须补偿删除远端对象")

	elfBytes := append([]byte{0x7f, 'E', 'L', 'F'}, bytes.Repeat([]byte{0}, 16)...)
	magicInit, err := client.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "fake.png",
		Size:             int64(len(elfBytes)),
		ContentType:      "image/png",
	})
	require.NoError(t, err)
	magicPutReq, _ := http.NewRequest(http.MethodPut, magicInit.GetUploadUrl(), bytes.NewReader(elfBytes))
	magicPutResp, err := http.DefaultClient.Do(magicPutReq)
	require.NoError(t, err)
	_ = magicPutResp.Body.Close()
	_, err = client.CompleteDirectUpload(ctx, &resourcev1.CompleteDirectUploadRequest{UploadId: magicInit.GetUploadId()})
	require.Equal(t, xerr.ResourceUploadContentInvalid, pgExtractBizCode(err))
	require.False(t, mockS3.has("blade", magicInit.GetObjectKey()), "魔数异常必须补偿删除远端对象")

	// 4. AbortDirectUpload 中止清理
	abortInit, err := client.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "abort.png",
		Size:             int64(len(pngBytes)),
		ContentType:      "image/png",
	})
	require.NoError(t, err)
	abortPutReq, _ := http.NewRequest(http.MethodPut, abortInit.GetUploadUrl(), bytes.NewReader(pngBytes))
	abortPutResp, err := http.DefaultClient.Do(abortPutReq)
	require.NoError(t, err)
	_ = abortPutResp.Body.Close()
	abortRes, err := client.AbortDirectUpload(ctx, &resourcev1.AbortDirectUploadRequest{UploadId: abortInit.GetUploadId()})
	require.NoError(t, err)
	require.True(t, abortRes.GetSuccess())
	require.False(t, mockS3.has("blade", abortInit.GetObjectKey()))
	_, err = client.CompleteDirectUpload(ctx, &resourcev1.CompleteDirectUploadRequest{UploadId: abortInit.GetUploadId()})
	require.Equal(t, xerr.ResourceUploadSessionStateInvalid, pgExtractBizCode(err))

	// 5. UploadSessionCleaner 过期清理
	expInit, err := client.InitDirectUpload(ctx, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "expired.png",
		Size:             int64(len(pngBytes)),
		ContentType:      "image/png",
	})
	require.NoError(t, err)
	expPutReq, _ := http.NewRequest(http.MethodPut, expInit.GetUploadUrl(), bytes.NewReader(pngBytes))
	expPutResp, err := http.DefaultClient.Do(expPutReq)
	require.NoError(t, err)
	_ = expPutResp.Body.Close()
	require.NoError(t, db.WithContext(ctx).Model(&model.AttachUploadSession{}).
		Where("id = ?", expInit.GetUploadId()).
		Update("expires_at", time.Now().UTC().Add(-time.Minute)).Error)

	cleaned, err := server.NewUploadSessionCleaner(svcCtx).RunOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(1), cleaned)
	require.False(t, mockS3.has("blade", expInit.GetObjectKey()))
	_, err = client.CompleteDirectUpload(ctx, &resourcev1.CompleteDirectUploadRequest{UploadId: expInit.GetUploadId()})
	require.Equal(t, xerr.ResourceUploadSessionExpired, pgExtractBizCode(err))

	// 6. UpdateAttach 改名不改 Key + 修改 PublicEndpoint/MaxFileSize 保持指纹兼容 + GetPresignedURL 下载
	updResp, err := client.UpdateAttach(ctx, &resourcev1.UpdateAttachRequest{
		Id:           attachID,
		OriginalName: "产品新版主图.png",
		Remark:       "PG修改后备注",
	})
	require.NoError(t, err)
	require.Equal(t, initResp.GetObjectKey(), updResp.GetAttach().GetName())
	require.Equal(t, "产品新版主图.png", updResp.GetAttach().GetOriginalName())
	require.Equal(t, "PG修改后备注", updResp.GetAttach().GetRemark())

	// P1-5: UpdateAttach 禁止跨类型更改扩展名 (.png -> .pdf)
	_, err = client.UpdateAttach(ctx, &resourcev1.UpdateAttachRequest{
		Id:           attachID,
		OriginalName: "产品新版主图.pdf",
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// P2-1: PG 实库验证 GetAttachSummary 单 SQL 聚合计数（含启用/停用/未绑定）
	sumResp, err := client.GetAttachSummary(ctx, &resourcev1.GetAttachSummaryRequest{})
	require.NoError(t, err)
	require.GreaterOrEqual(t, sumResp.GetAll(), int64(1))
	require.Equal(t, sumResp.GetAll(), sumResp.GetEnabled()+sumResp.GetDisabled())

	// P2-2: SaveOssConfig 省略 use_path_style 保留原值 1
	updatedPublicEndpoint := strings.Replace(mockS3.server.URL, "127.0.0.1", "localhost", 1)
	_, err = client.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Id:             ossID,
		Category:       "minio",
		OssCode:        "pg-minio-primary",
		Endpoint:       mockS3.server.URL,
		PublicEndpoint: updatedPublicEndpoint,
		MaxFileSize:    20 * 1024 * 1024,
		AccessKey:      "minioadmin",
		SecretKey:      "******",
		BucketName:     "blade",
		Region:         "us-east-1",
	})
	require.NoError(t, err)

	dlPresign, err := client.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{
		Method:      http.MethodGet,
		AttachId:    attachID,
		Disposition: "attachment",
		Expires:     300,
	})
	require.NoError(t, err)
	require.True(t, dlPresign.GetDirect())
	require.Equal(t, "minio", dlPresign.GetStorageDriver())
	require.True(t, strings.HasPrefix(dlPresign.GetUrl(), updatedPublicEndpoint))
	dlResp, err := http.Get(dlPresign.GetUrl())
	require.NoError(t, err)
	dlBody, _ := io.ReadAll(dlResp.Body)
	_ = dlResp.Body.Close()
	require.Equal(t, http.StatusOK, dlResp.StatusCode)
	require.Equal(t, pngBytes, dlBody)
	require.Contains(t, dlResp.Header.Get("Content-Disposition"), "attachment")

	// 7. 停用阻断 (48507) 与 commerce_private 隔离 (48508)
	_, err = client.UpdateAttachStatus(ctx, &resourcev1.UpdateAttachStatusRequest{Id: attachID, Status: 2})
	require.NoError(t, err)
	_, err = client.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{Method: http.MethodGet, AttachId: attachID})
	require.Equal(t, xerr.ResourceAttachDisabled, pgExtractBizCode(err))

	privID := snowflake.NextID()
	now := time.Now().UTC()
	require.NoError(t, db.WithContext(ctx).Create(&model.Attach{
		ID:                 privID,
		TenantID:           "000000",
		Name:               "000000/private/" + strings.ToLower(rand.Text()) + ".zip",
		OriginalName:       "secret-pkg.zip",
		Extension:          "zip",
		AttachSize:         64,
		ContentType:        "application/zip",
		Purpose:            "commerce_private",
		ResourceVersion:    "v1",
		ContentSHA256:      strings.Repeat("a", 64),
		Status:             1,
		IsDeleted:          0,
		StorageConfigID:    snowflake.ID(ossID),
		StorageFingerprint: "fp",
		CreateTime:         now,
		UpdateTime:         now,
	}).Error)
	_, err = client.GetAttachDetail(ctx, &resourcev1.GetAttachDetailRequest{Id: privID.Int64()})
	require.Equal(t, xerr.ResourceAttachPurposeImmutable, pgExtractBizCode(err))
	_, err = client.UpdateAttach(ctx, &resourcev1.UpdateAttachRequest{Id: privID.Int64(), OriginalName: "hack.zip"})
	require.Equal(t, xerr.ResourceAttachPurposeImmutable, pgExtractBizCode(err))
	_, err = client.UpdateAttachStatus(ctx, &resourcev1.UpdateAttachStatusRequest{Id: privID.Int64(), Status: 2})
	require.Equal(t, xerr.ResourceAttachPurposeImmutable, pgExtractBizCode(err))
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}
