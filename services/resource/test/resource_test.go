// Package test 提供资源与附件管理微服务 ResourceService 的端到端集成测试。
package test

import (
	"context"
	"net"
	"strings"
	"testing"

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
	"github.com/go-blade/pkg/oss"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/resource/internal/config"
	"github.com/go-blade/services/resource/internal/model"
	"github.com/go-blade/services/resource/internal/server"
	"github.com/go-blade/services/resource/internal/svc"
)

// TestResourceService_E2E_Workflow 验证附件上传元数据落盘、多租户隔离、OSS 配置加密存储与排他启用。
func TestResourceService_E2E_Workflow(t *testing.T) {
	db, err := gorm.Open(sqlite.Open("file:resource_e2e_test?mode=memory&cache=shared"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))

	err = db.AutoMigrate(&model.Attach{}, &model.OssConfig{})
	require.NoError(t, err)
	exerciseResourceWorkflow(t, db)
}

func exerciseResourceWorkflow(t *testing.T, db *gorm.DB) {
	t.Helper()
	svcCtx := svc.NewServiceContext(config.Config{
		CryptoMasterKey: "test-resource-crypto-master-key",
		OSS: oss.Config{
			Driver: oss.DriverMemory,
		},
	})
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

	// 1. 验证 PutFile 上传文件并落盘 blade_attach 表，且自动注入审计字段
	content := []byte("hello go-blade resource microservice")
	putResp, err := client.PutFile(ctx000000, &resourcev1.PutFileRequest{
		OriginalFilename: "manual.pdf",
		Content:          content,
		Size:             int64(len(content)),
		ContentType:      "application/pdf",
	})
	require.NoError(t, err)
	require.NotNil(t, putResp.GetAttach())
	assert.Greater(t, putResp.GetAttach().GetId(), int64(0))
	assert.Equal(t, "000000", putResp.GetAttach().GetTenantId())
	assert.Equal(t, "manual.pdf", putResp.GetAttach().GetOriginalName())
	assert.Equal(t, "pdf", putResp.GetAttach().GetExtension())
	assert.Equal(t, int64(len(content)), putResp.GetAttach().GetAttachSize())
	assert.Equal(t, int64(1001), putResp.GetAttach().GetCreateUser())
	assert.Equal(t, int64(2001), putResp.GetAttach().GetCreateDept())
	assert.True(t, strings.HasPrefix(putResp.GetAttach().GetName(), "000000/"))

	// 2. 验证 GetPresignedURL 获取预签名下载链接
	presignResp, err := client.GetPresignedURL(ctx000000, &resourcev1.GetPresignedURLRequest{
		Method:    "GET",
		ObjectKey: putResp.GetAttach().GetName(),
		Expires:   600,
	})
	require.NoError(t, err)
	assert.Equal(t, "GET", presignResp.GetMethod())
	assert.Equal(t, int64(600), presignResp.GetExpires())
	assert.NotEmpty(t, presignResp.GetUrl())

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

	// 4. 验证 OSS 配置 CRUD、SecretKey AES-256-GCM 透明加密落盘与排他启用
	oss1, err := client.SaveOssConfig(ctx000000, &resourcev1.SaveOssConfigRequest{
		Category:   "memory",
		OssCode:    "mem-primary",
		Endpoint:   "http://memory.local",
		AccessKey:  "ak-001",
		SecretKey:  "sk-super-secret-value-001",
		BucketName: "blade-bucket-1",
		Remark:     "内存主存储",
	})
	require.NoError(t, err)
	require.Greater(t, oss1.GetId(), int64(0))

	// 直接读取底层 SQLite 表列，验证 secret_key 在数据库中以 "enc:v1:" 密文存储
	var rawSecret string
	err = db.Raw("SELECT secret_key FROM blade_oss WHERE id = ?", oss1.GetId()).Scan(&rawSecret).Error
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(rawSecret, crypto.CipherPrefix), "secret_key in DB must be AES-GCM encrypted, got: %s", rawSecret)
	assert.NotEqual(t, "sk-super-secret-value-001", rawSecret)

	// 同租户重复 oss_code 应拦截报错
	_, err = client.SaveOssConfig(ctx000000, &resourcev1.SaveOssConfigRequest{
		Category: "memory",
		OssCode:  "mem-primary",
	})
	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	oss2, err := client.SaveOssConfig(ctx000000, &resourcev1.SaveOssConfigRequest{
		Category:   "memory",
		OssCode:    "mem-backup",
		Endpoint:   "http://backup.local",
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
		Ids: []int64{putResp.GetAttach().GetId()},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), delAttach.GetAffected())

	delOss, err := client.DeleteOssConfigs(ctx000000, &resourcev1.DeleteOssConfigsRequest{
		Ids: []int64{oss1.GetId()},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), delOss.GetAffected())
}
