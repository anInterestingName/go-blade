// Package test 提供资源与附件管理微服务 ResourceService 的端到端集成测试。
package test

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/oss/osstest"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/resource/internal/config"
	"github.com/go-blade/services/resource/internal/model"
	"github.com/go-blade/services/resource/internal/server"
	"github.com/go-blade/services/resource/internal/svc"
)

// TestResourceService_E2E_Workflow 验证预签名直传落盘、多租户隔离、OSS 配置加密存储与排他启用。
func TestResourceService_E2E_Workflow(t *testing.T) {
	db, err := gorm.Open(sqlite.Open("file:resource_e2e_test?mode=memory&cache=shared"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))

	err = db.AutoMigrate(&model.Attach{}, &model.OssConfig{}, &model.AttachUploadSession{})
	require.NoError(t, err)
	exerciseResourceWorkflow(t, db)
}

func exerciseResourceWorkflow(t *testing.T, db *gorm.DB) {
	t.Helper()
	mockS3 := osstest.NewMockS3Server()
	t.Cleanup(mockS3.Close)

	enabled := false
	c := config.Config{
		CryptoMasterKey: "test-resource-crypto-master-key",
		OSS:             mockS3.Config("blade"),
	}
	c.MQ.Enabled = &enabled
	svcCtx := svc.NewServiceContext(c)
	svcCtx.DB = db

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	grpcServer := pkgrpc.NewServer()
	resServer := server.NewResourceServer(svcCtx)
	resourcev1.RegisterResourceServiceServer(grpcServer, resServer)

	go func() {
		_ = grpcServer.Serve(lis)
	}()
	defer grpcServer.Stop()

	conn, err := pkgrpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	client := resourcev1.NewResourceServiceClient(conn)

	ctx000000 := tenant.WithTenant(context.Background(), "000000")
	ctx000000 = jwt.WithClaims(ctx000000, &jwt.BladeClaims{
		TenantID: "000000",
		UserID:   1001,
		DeptID:   2001,
		RoleID:   "1",
		RoleName: "administrator",
		Account:  "admin",
		UserName: "管理员",
	})

	ctx100001 := tenant.WithTenant(context.Background(), "100001")
	ctx100001 = jwt.WithClaims(ctx100001, &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   3001,
		DeptID:   4001,
		RoleID:   "2",
		RoleName: "user",
		Account:  "tenant_a",
		UserName: "租户A用户",
	})

	// 1. 验证预签名直传闭环（Init -> HTTP PUT -> Complete）并自动注入审计字段
	content := []byte("%PDF-1.7\nhello go-blade resource microservice")
	initResp, err := client.InitDirectUpload(ctx000000, &resourcev1.InitDirectUploadRequest{
		OriginalFilename: "manual.pdf",
		Size:             int64(len(content)),
		ContentType:      "application/pdf",
	})
	require.NoError(t, err)
	require.Equal(t, "presigned_put", initResp.GetMode())

	putReq, err := http.NewRequestWithContext(ctx000000, http.MethodPut, initResp.GetUploadUrl(), bytes.NewReader(content))
	require.NoError(t, err)
	putReq.ContentLength = int64(len(content))
	putReq.Header.Set("If-None-Match", initResp.GetRequiredHeaders()["if-none-match"])
	putHTTPResp, err := (&http.Client{Timeout: 5 * time.Second}).Do(putReq)
	require.NoError(t, err)
	_ = putHTTPResp.Body.Close()
	require.Equal(t, http.StatusOK, putHTTPResp.StatusCode)

	completeResp, err := client.CompleteDirectUpload(ctx000000, &resourcev1.CompleteDirectUploadRequest{
		UploadId: initResp.GetUploadId(),
	})
	require.NoError(t, err)
	require.NotNil(t, completeResp.GetAttach())
	assert.Greater(t, completeResp.GetAttach().GetId(), int64(0))
	assert.Equal(t, "000000", completeResp.GetAttach().GetTenantId())
	assert.Equal(t, "manual.pdf", completeResp.GetAttach().GetOriginalName())
	assert.Equal(t, "pdf", completeResp.GetAttach().GetExtension())
	assert.Equal(t, int64(len(content)), completeResp.GetAttach().GetAttachSize())
	assert.Equal(t, int64(1001), completeResp.GetAttach().GetCreateUser())
	assert.Equal(t, int64(2001), completeResp.GetAttach().GetCreateDept())
	assert.True(t, strings.HasPrefix(completeResp.GetAttach().GetName(), "000000/"))

	// 2. 验证 GetPresignedURL 获取预签名下载直链并真实下载内容
	presignResp, err := client.GetPresignedURL(ctx000000, &resourcev1.GetPresignedURLRequest{
		Method:    "GET",
		ObjectKey: completeResp.GetAttach().GetName(),
		Expires:   600,
	})
	require.NoError(t, err)
	assert.Equal(t, "GET", presignResp.GetMethod())
	assert.Equal(t, int64(600), presignResp.GetExpires())
	assert.True(t, presignResp.GetDirect())
	assert.NotEmpty(t, presignResp.GetUrl())

	dlResp, err := (&http.Client{Timeout: 5 * time.Second}).Get(presignResp.GetUrl())
	require.NoError(t, err)
	dlBody, err := io.ReadAll(dlResp.Body)
	_ = dlResp.Body.Close()
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, dlResp.StatusCode)
	assert.Equal(t, content, dlBody)

	// 3. 验证 ListAttaches 分页查询与跨租户隔离
	list000000, err := client.ListAttaches(ctx000000, &resourcev1.ListAttachesRequest{
		Current:      1,
		Size:         10,
		OriginalName: "manual",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), list000000.GetTotal())
	require.Len(t, list000000.GetRecords(), 1)

	list100001, err := client.ListAttaches(ctx100001, &resourcev1.ListAttachesRequest{
		Current: 1,
		Size:    10,
	})
	require.NoError(t, err)
	assert.Equal(t, int64(0), list100001.GetTotal())

	// 4. 验证 OSS 配置 CRUD、SecretKey AES-256-GCM 透明加密落盘与排他启用（仅允许 s3/minio）
	oss1, err := client.SaveOssConfig(ctx000000, &resourcev1.SaveOssConfigRequest{
		Category:   "minio",
		OssCode:    "minio-primary",
		Endpoint:   mockS3.URL(),
		AccessKey:  "ak-001",
		SecretKey:  "sk-super-secret-value-001",
		BucketName: "blade-bucket-1",
		Remark:     "MinIO 主存储",
	})
	require.NoError(t, err)
	require.Greater(t, oss1.GetId(), int64(0))

	// 直接读取底层表列，验证 secret_key 在数据库中以 "enc:v1:" 密文存储
	var rawSecret string
	err = db.Raw("SELECT secret_key FROM blade_oss WHERE id = ?", oss1.GetId()).Scan(&rawSecret).Error
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(rawSecret, crypto.CipherPrefix), "secret_key in DB must be AES-GCM encrypted, got: %s", rawSecret)
	assert.NotEqual(t, "sk-super-secret-value-001", rawSecret)

	// 同租户重复 oss_code 应拦截报错
	_, err = client.SaveOssConfig(ctx000000, &resourcev1.SaveOssConfigRequest{
		Category:   "minio",
		OssCode:    "minio-primary",
		Endpoint:   mockS3.URL(),
		AccessKey:  "ak-001",
		SecretKey:  "sk-super-secret-value-001",
		BucketName: "blade-bucket-1",
	})
	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	oss2, err := client.SaveOssConfig(ctx000000, &resourcev1.SaveOssConfigRequest{
		Category:   "s3",
		OssCode:    "s3-backup",
		Endpoint:   mockS3.URL(),
		AccessKey:  "ak-002",
		SecretKey:  "sk-super-secret-value-002",
		BucketName: "blade-bucket-2",
	})
	require.NoError(t, err)

	// 启用 oss2，验证排他激活
	_, err = client.EnableOssConfig(ctx000000, &resourcev1.EnableOssConfigRequest{Id: oss2.GetId()})
	require.NoError(t, err)

	ossList, err := client.ListOssConfigs(ctx000000, &resourcev1.ListOssConfigsRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	assert.Equal(t, int64(2), ossList.GetTotal())
	for _, item := range ossList.GetRecords() {
		if item.GetId() == oss2.GetId() {
			assert.Equal(t, int32(2), item.GetStatus())
			assert.Equal(t, "******", item.GetSecretKey())
		} else {
			assert.Equal(t, int32(1), item.GetStatus())
		}
	}

	// 5. 验证删除附件与 OSS 配置
	delAttach, err := client.DeleteAttaches(ctx000000, &resourcev1.DeleteAttachesRequest{
		Ids: []int64{completeResp.GetAttach().GetId()},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), delAttach.GetAffected())

	delOss, err := client.DeleteOssConfigs(ctx000000, &resourcev1.DeleteOssConfigsRequest{
		Ids: []int64{oss1.GetId()},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), delOss.GetAffected())
}
