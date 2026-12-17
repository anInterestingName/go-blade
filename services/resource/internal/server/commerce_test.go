// Package server 验证商城 S3/MinIO 私有资料（commerce_private）ETag 指纹冻结、60 秒预签名直链下载与 48508 隔离。
package server

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	v1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/oss/osstest"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/resource/internal/config"
	"github.com/go-blade/services/resource/internal/model"
	"github.com/go-blade/services/resource/internal/svc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

func resourceActor() context.Context {
	return jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 8, DeptID: 81})
}

func commerceIdentity(ctx context.Context) context.Context {
	return metadata.NewIncomingContext(ctx, metadata.Pairs(rpc.MetadataTenantID, "shop", rpc.MetadataUserID, "8"))
}

func privateResource(t *testing.T) (*ResourceServer, config.Config, *osstest.MockS3Server) {
	t.Helper()
	db, e := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "private.db")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, e)
	pool, _ := db.DB()
	t.Cleanup(func() { _ = pool.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&model.Attach{}, &model.OssConfig{}, &model.AttachUploadSession{}))
	return privateResourceForDB(t, db)
}

func privateResourceForDB(t *testing.T, db *gorm.DB) (*ResourceServer, config.Config, *osstest.MockS3Server) {
	t.Helper()
	mockS3 := osstest.NewMockS3Server()
	t.Cleanup(mockS3.Close)

	disabled := false
	// 显式置空 CommerceDownloadKey，验证 S3/MinIO 私有资料全链路不依赖旧本地签名密钥。
	cfg := config.Config{
		CryptoMasterKey:     "test-resource-crypto-master-key",
		CommerceDownloadKey: "",
		OSS:                 mockS3.Config("blade"),
	}
	cfg.MQ.Enabled = &disabled
	service := svc.NewServiceContext(cfg)
	service.DB = db
	return NewResourceServer(service), cfg, mockS3
}

// TestCommercePrivateResourceBypassAndExpiry 验证 S3 ETag 指纹冻结、重复注册幂等、48508 全线隔离与 60 秒预签名直链下载及过期拦截。
func TestCommercePrivateResourceBypassAndExpiry(t *testing.T) {
	s, cfg, mockS3 := privateResource(t)
	exerciseCommercePrivateResource(t, s, cfg, mockS3)
}

func exerciseCommercePrivateResource(t *testing.T, s *ResourceServer, cfg config.Config, mockS3 *osstest.MockS3Server) {
	t.Helper()
	ctx := resourceActor()
	trusted := commerceIdentity(ctx)
	payload := []byte("%PDF-1.7\nsynthetic private contents")

	up := directUploadTestFile(t, s, ctx, "", "中文资料指南.pdf", payload, "application/pdf", "private asset")
	id, key := up.GetId(), up.GetName()

	// 未携带 incoming RPC 身份元数据时拒绝。
	_, e := s.RegisterCommerceAsset(ctx, &v1.RegisterCommerceAssetRequest{AttachId: id})
	require.Equal(t, codes.Unauthenticated, status.Code(e))

	// 注册冻结：0 次全量 GET，1 次 512B Range GET，2 次 HEAD（事务外 + 事务内）。
	mockS3.ResetCounts()
	bound, e := s.RegisterCommerceAsset(trusted, &v1.RegisterCommerceAssetRequest{AttachId: id})
	require.NoError(t, e)
	require.NotEmpty(t, bound.GetResourceVersion())
	require.True(t, isValidSHA256Hex(bound.GetContentSha256()))
	require.Zero(t, mockS3.FullGetCount(), "RegisterCommerceAsset 严禁发起全量无 Range GET")
	require.EqualValues(t, 1, mockS3.RangeGetCount())
	require.EqualValues(t, 2, mockS3.HeadCount())

	// 精确核验确定性 S3 ETag 指纹派生公式。
	var stored model.Attach
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Where("id = ? AND tenant_id = ?", id, "shop").Take(&stored).Error)
	statter := s.svcCtx.DefaultProvider.(oss.ObjectStatter)
	statInfo, err := statter.StatObject(ctx, key)
	require.NoError(t, err)
	require.NotEmpty(t, statInfo.ETag)
	expectedDigest := s3ObjectDigest(stored.StorageFingerprint, key, statInfo.Size, statInfo.ETag)
	require.Equal(t, expectedDigest, bound.GetContentSha256())
	require.Equal(t, expectedDigest, strings.TrimSpace(stored.ContentSHA256))
	require.Empty(t, stored.Link)
	require.Empty(t, stored.Domain)

	// 幂等重复注册保持原 ResourceVersion 与 ContentSha256。
	mockS3.ResetCounts()
	again, e := s.RegisterCommerceAsset(trusted, &v1.RegisterCommerceAssetRequest{AttachId: id})
	require.NoError(t, e)
	require.Equal(t, bound.GetResourceVersion(), again.GetResourceVersion())
	require.Equal(t, bound.GetContentSha256(), again.GetContentSha256())
	require.Zero(t, mockS3.FullGetCount())

	// 48508 全线隔离：GetPresignedURL / GetAttachDetail / UpdateAttach / UpdateAttachStatus / ListAttaches / GetAttachSummary / DeleteAttaches / ValidateCommerceCover。
	_, e = s.GetPresignedURL(ctx, &v1.GetPresignedURLRequest{Method: "GET", ObjectKey: key})
	require.Equal(t, codes.PermissionDenied, status.Code(e))
	requireGrpcBizCode(t, e, xerr.ResourceAttachPurposeImmutable)

	_, e = s.GetPresignedURL(ctx, &v1.GetPresignedURLRequest{Method: "GET", AttachId: id})
	require.Equal(t, codes.PermissionDenied, status.Code(e))
	requireGrpcBizCode(t, e, xerr.ResourceAttachPurposeImmutable)

	_, e = s.GetPresignedURL(ctx, &v1.GetPresignedURLRequest{Method: "PUT", ObjectKey: key, Filename: "overwrite.pdf"})
	require.Equal(t, codes.InvalidArgument, status.Code(e))

	_, e = s.GetAttachDetail(ctx, &v1.GetAttachDetailRequest{Id: id})
	requireGrpcBizCode(t, e, xerr.ResourceAttachPurposeImmutable)

	_, e = s.UpdateAttach(ctx, &v1.UpdateAttachRequest{Id: id, OriginalName: "hack.pdf"})
	requireGrpcBizCode(t, e, xerr.ResourceAttachPurposeImmutable)

	_, e = s.UpdateAttachStatus(ctx, &v1.UpdateAttachStatusRequest{Id: id, Status: 2})
	requireGrpcBizCode(t, e, xerr.ResourceAttachPurposeImmutable)

	_, e = s.ValidateCommerceCover(trusted, &v1.RegisterCommerceAssetRequest{AttachId: id})
	require.Equal(t, codes.PermissionDenied, status.Code(e))

	list, e := s.ListAttaches(ctx, &v1.ListAttachesRequest{})
	require.NoError(t, e)
	require.Zero(t, list.GetTotal())

	summary, e := s.GetAttachSummary(ctx, &v1.GetAttachSummaryRequest{})
	require.NoError(t, e)
	require.Zero(t, summary.GetAll())

	deleted, e := s.DeleteAttaches(ctx, &v1.DeleteAttachesRequest{Ids: []int64{id}})
	require.NoError(t, e)
	require.Zero(t, deleted.GetAffected())
	require.Equal(t, "retained", deleted.GetResults()[0].GetState())

	// SignCommerceAsset：0 次网络 I/O 签发 60 秒 S3/MinIO attachment 直链。
	mockS3.ResetCounts()
	signed, e := s.SignCommerceAsset(trusted, &v1.SignCommerceAssetRequest{
		AttachId:        id,
		ResourceVersion: bound.GetResourceVersion(),
		EntitlementId:   99,
		BuyerId:         8,
		Expires:         60,
	})
	require.NoError(t, e)
	require.EqualValues(t, 60, signed.GetExpiresIn())
	require.Zero(t, mockS3.HeadCount(), "SignCommerceAsset 不得发起 HEAD")
	require.Zero(t, mockS3.GetCount(), "SignCommerceAsset 不得发起 GET")

	parsedURL, err := url.Parse(signed.GetUrl())
	require.NoError(t, err)
	require.Equal(t, "60", parsedURL.Query().Get("X-Amz-Expires"))
	require.Contains(t, parsedURL.Query().Get("response-content-disposition"), "attachment;")
	require.Contains(t, parsedURL.Query().Get("response-content-disposition"), "filename*=UTF-8''")
	require.Equal(t, "application/pdf", parsedURL.Query().Get("response-content-type"))

	// 买家直接访问 S3/MinIO 预签名直链下载完整内容。
	dlResp, dlBody := httpGetTestURL(t, signed.GetUrl())
	require.Equal(t, http.StatusOK, dlResp.StatusCode)
	require.Equal(t, payload, dlBody)
	require.Contains(t, dlResp.Header.Get("Content-Disposition"), "attachment;")
	require.Equal(t, "application/pdf", dlResp.Header.Get("Content-Type"))

	// 超过 60 秒 TTL 后直链被 S3 拒绝（403 Forbidden）。
	mockS3.SetNowFunc(func() time.Time { return time.Now().UTC().Add(61 * time.Second) })
	expiredResp, _ := httpGetTestURL(t, signed.GetUrl())
	require.Equal(t, http.StatusForbidden, expiredResp.StatusCode)
	mockS3.SetNowFunc(nil)

	// 重启服务实例后无需 CommerceDownloadKey 仍可签发有效直链。
	restarted := svc.NewServiceContext(cfg)
	restarted.DB = s.svcCtx.DB
	reSigned, e := NewResourceServer(restarted).SignCommerceAsset(trusted, &v1.SignCommerceAssetRequest{
		AttachId:        id,
		ResourceVersion: bound.GetResourceVersion(),
		EntitlementId:   99,
		BuyerId:         8,
		Expires:         60,
	})
	require.NoError(t, e)
	reResp, reBody := httpGetTestURL(t, reSigned.GetUrl())
	require.Equal(t, http.StatusOK, reResp.StatusCode)
	require.Equal(t, payload, reBody)

	// 远端对象内容被篡改（相同长度不同 ETag）后，再次 RegisterCommerceAsset 必须识别版本校验失败。
	tampered := []byte("%PDF-1.7\nsynthetic MUTATED contents")
	require.Equal(t, len(payload), len(tampered))
	mockS3.PutObjectDirect("blade", key, tampered, "application/pdf")
	_, e = s.RegisterCommerceAsset(trusted, &v1.RegisterCommerceAssetRequest{AttachId: id})
	require.Equal(t, codes.FailedPrecondition, status.Code(e))
}

// TestRegisterCommerceAsset_LargeFileOver20MiBZeroFullGet 验证超过 20 MiB 的合法 ZIP 私有资料可零全量 GET 冻结并签发 60 秒直链。
func TestRegisterCommerceAsset_LargeFileOver20MiBZeroFullGet(t *testing.T) {
	s, cfg, mockS3 := privateResource(t)
	actor := resourceActor()
	ctx := commerceIdentity(actor)

	const largeSize = 22 * 1024 * 1024
	largeZip := make([]byte, largeSize)
	copy(largeZip, []byte("PK\x03\x04large-course-bundle"))
	objectKey := "shop/20261211/large-course.zip"
	mockS3.PutObjectDirect("blade", objectKey, largeZip, "application/zip")

	row := model.Attach{
		ID:                 snowflake.NextID(),
		TenantID:           "shop",
		Name:               objectKey,
		OriginalName:       "大模型实战资料包.zip",
		Extension:          "zip",
		AttachSize:         largeSize,
		ContentType:        "application/zip",
		StorageFingerprint: storageFingerprint(cfg.OSS),
		Status:             1,
	}
	require.NoError(t, s.svcCtx.DB.WithContext(actor).Create(&row).Error)

	mockS3.ResetCounts()
	bound, err := s.RegisterCommerceAsset(ctx, &v1.RegisterCommerceAssetRequest{AttachId: row.ID.Int64()})
	require.NoError(t, err)
	require.True(t, isValidSHA256Hex(bound.GetContentSha256()))
	require.Zero(t, mockS3.FullGetCount(), "大文件冻结严禁发起全量 GET")
	require.EqualValues(t, 1, mockS3.RangeGetCount())
	require.EqualValues(t, 2, mockS3.HeadCount())

	signed, err := s.SignCommerceAsset(ctx, &v1.SignCommerceAssetRequest{
		AttachId:        row.ID.Int64(),
		ResourceVersion: bound.GetResourceVersion(),
		EntitlementId:   777,
		BuyerId:         8,
		Expires:         60,
	})
	require.NoError(t, err)
	parsed, err := url.Parse(signed.GetUrl())
	require.NoError(t, err)
	require.Equal(t, "60", parsed.Query().Get("X-Amz-Expires"))
	require.Equal(t, "application/octet-stream", parsed.Query().Get("response-content-type"))
	require.Contains(t, parsed.Query().Get("response-content-disposition"), "attachment;")
}

// TestPublicCoverCannotBecomePrivate 验证公开封面用途冻结后不可转为私有资料。
func TestPublicCoverCannotBecomePrivate(t *testing.T) {
	s, _, _ := privateResource(t)
	ctx := resourceActor()
	trusted := commerceIdentity(ctx)

	up := directUploadTestFile(t, s, ctx, "", "cover.png", sampleCover(t), "image/png", "")
	_, e := s.ValidateCommerceCover(trusted, &v1.RegisterCommerceAssetRequest{AttachId: up.GetId()})
	require.NoError(t, e)
	_, e = s.RegisterCommerceAsset(trusted, &v1.RegisterCommerceAssetRequest{AttachId: up.GetId()})
	require.Equal(t, codes.FailedPrecondition, status.Code(e))
}

// TestCommerceResourcePlainRPC 验证资料与封面内部接口通过普通 gRPC 接收身份并保持私有文件保护。
func TestCommerceResourcePlainRPC(t *testing.T) {
	s, _, _ := privateResource(t)
	ctx, cancel := context.WithTimeout(resourceActor(), 5*time.Second)
	defer cancel()

	privateUp := directUploadTestFile(t, s, ctx, "", "private.pdf", []byte("%PDF-1.7\nprivate rpc"), "application/pdf", "")
	coverUp := directUploadTestFile(t, s, ctx, "", "cover.png", sampleCover(t), "image/png", "")

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := rpc.NewServer()
	v1.RegisterResourceServiceServer(grpcServer, s)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)

	conn, err := rpc.Dial(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := v1.NewResourceServiceClient(conn)

	bound, err := client.RegisterCommerceAsset(ctx, &v1.RegisterCommerceAssetRequest{AttachId: privateUp.GetId()})
	require.NoError(t, err)
	require.NotEmpty(t, bound.GetResourceVersion())

	signed, err := client.SignCommerceAsset(ctx, &v1.SignCommerceAssetRequest{
		AttachId:        privateUp.GetId(),
		ResourceVersion: bound.GetResourceVersion(),
		EntitlementId:   501,
		BuyerId:         8,
		Expires:         60,
	})
	require.NoError(t, err)
	require.EqualValues(t, 60, signed.GetExpiresIn())

	// 私有资料禁止通过通用预签名或封面校验接口绕过。
	_, err = client.GetPresignedURL(ctx, &v1.GetPresignedURLRequest{Method: "GET", ObjectKey: privateUp.GetName()})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = client.ValidateCommerceCover(ctx, &v1.RegisterCommerceAssetRequest{AttachId: privateUp.GetId()})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 公开封面校验通过。
	coverResp, err := client.ValidateCommerceCover(ctx, &v1.RegisterCommerceAssetRequest{AttachId: coverUp.GetId()})
	require.NoError(t, err)
	require.Equal(t, coverUp.GetId(), coverResp.GetAttachId())
}

// TestSignCommerceAsset_ZeroObjectReadsAndLegacyEmptySHA256 验证 SignCommerceAsset 零远端请求，并安全拦截非法参数或坏摘要。
func TestSignCommerceAsset_ZeroObjectReadsAndLegacyEmptySHA256(t *testing.T) {
	s, _, mockS3 := privateResource(t)
	actor := resourceActor()
	ctx := commerceIdentity(actor)

	up := directUploadTestFile(t, s, actor, "", "asset.txt", []byte("private text payload"), "text/plain", "")
	bound, err := s.RegisterCommerceAsset(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up.GetId()})
	require.NoError(t, err)

	// 删除远端对象后 SignCommerceAsset 仍本地纯算签发（0 次 HEAD/GET），访问直链时 S3 返回 404。
	mockS3.DeleteObjectDirect("blade", up.GetName())
	mockS3.ResetCounts()
	signed, err := s.SignCommerceAsset(ctx, &v1.SignCommerceAssetRequest{
		AttachId:        up.GetId(),
		ResourceVersion: bound.GetResourceVersion(),
		EntitlementId:   1001,
		BuyerId:         8,
		Expires:         60,
	})
	require.NoError(t, err)
	require.Zero(t, mockS3.HeadCount())
	require.Zero(t, mockS3.GetCount())

	resp, _ := httpGetTestURL(t, signed.GetUrl())
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	// 非法参数（TTL != 60、越权买家、缺权益）拒绝。
	for _, badReq := range []*v1.SignCommerceAssetRequest{
		{AttachId: up.GetId(), ResourceVersion: bound.GetResourceVersion(), EntitlementId: 1001, BuyerId: 8, Expires: 120},
		{AttachId: up.GetId(), ResourceVersion: bound.GetResourceVersion(), EntitlementId: 1001, BuyerId: 999, Expires: 60},
		{AttachId: up.GetId(), ResourceVersion: bound.GetResourceVersion(), EntitlementId: 0, BuyerId: 8, Expires: 60},
	} {
		_, err = s.SignCommerceAsset(ctx, badReq)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	}

	// 存量空 content_sha256（含 CHAR(64) 空格填充）与非法哈希必须被 SignCommerceAsset 安全拒绝。
	for _, legacySHA := range []string{"", strings.Repeat(" ", 64), "not-a-valid-sha256"} {
		require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.Attach{}).
			Where("tenant_id = ? AND id = ?", "shop", up.GetId()).
			Update("content_sha256", legacySHA).Error)
		_, err = s.SignCommerceAsset(ctx, &v1.SignCommerceAssetRequest{
			AttachId:        up.GetId(),
			ResourceVersion: bound.GetResourceVersion(),
			EntitlementId:   1001,
			BuyerId:         8,
			Expires:         60,
		})
		require.Equal(t, codes.FailedPrecondition, status.Code(err), "must reject legacy/invalid content_sha256=%q", legacySHA)
	}
}

// TestRegisterCommerceAsset_ValidateOutsideForUpdateAndTOCTOU 验证 RegisterCommerceAsset 在 FOR UPDATE 锁外校验并在锁内防删除、ETag 篡改与元数据漂移。
func TestRegisterCommerceAsset_ValidateOutsideForUpdateAndTOCTOU(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "register-toctou.db")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&model.Attach{}, &model.OssConfig{}, &model.AttachUploadSession{}))

	s, _, mockS3 := privateResourceForDB(t, db)
	actor := resourceActor()
	ctx := commerceIdentity(actor)

	// 1. 验证 StatObject/ReadObjectHead 在 FOR UPDATE 锁与数据库事务之外执行（单连接下可在钩子中并发执行 DB 查询不死锁）。
	up1 := directUploadTestFile(t, s, actor, "", "outside-lock.txt", []byte("outside lock payload"), "text/plain", "")

	var forUpdateSeen atomic.Bool
	var digestCheckedOutsideLock atomic.Bool
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:register_for_update_order", func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != "blade_attach" {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok && lk.Strength == "UPDATE" {
				forUpdateSeen.Store(true)
			}
		}
	}))
	s.testOnObjectDigest = func() {
		require.False(t, forUpdateSeen.Load(), "S3 stat/head must run before FOR UPDATE lock")
		var count int64
		require.NoError(t, db.Session(&gorm.Session{NewDB: true}).WithContext(ctx).Model(&model.Attach{}).Where("id = ?", up1.GetId()).Count(&count).Error)
		require.EqualValues(t, 1, count)
		digestCheckedOutsideLock.Store(true)
	}
	bound, err := s.RegisterCommerceAsset(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up1.GetId()})
	require.NoError(t, err)
	require.NotEmpty(t, bound.GetResourceVersion())
	require.True(t, digestCheckedOutsideLock.Load())
	s.testOnObjectDigest = nil
	require.NoError(t, db.Callback().Query().Remove("test:register_for_update_order"))

	// 2. 验证 TOCTOU 删除防护：事务外校验通过后，若对象在进入 FOR UPDATE 前被删去，锁内 StatObject 必须拦截且不冻结用途。
	up2 := directUploadTestFile(t, s, actor, "", "toctou-delete.txt", []byte("delete race payload"), "text/plain", "")
	var deletedBeforeLock atomic.Bool
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:register_toctou_delete", func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != "blade_attach" {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok && lk.Strength == "UPDATE" && deletedBeforeLock.CompareAndSwap(false, true) {
				mockS3.DeleteObjectDirect("blade", up2.GetName())
			}
		}
	}))
	_, err = s.RegisterCommerceAsset(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up2.GetId()})
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.NoError(t, db.Callback().Query().Remove("test:register_toctou_delete"))
	var row2 model.Attach
	require.NoError(t, db.WithContext(ctx).Where("id = ?", up2.GetId()).Take(&row2).Error)
	require.Equal(t, "general", row2.Purpose, "deleted object must not be promoted to commerce_private")

	// 3. 验证 TOCTOU ETag 篡改防护：事务外校验后进入 FOR UPDATE 前远端对象被替换为同长度不同内容（新 ETag），锁内复核必须拒绝。
	upETag := directUploadTestFile(t, s, actor, "", "toctou-etag.txt", []byte("original payload 123"), "text/plain", "")
	var etagMutated atomic.Bool
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:register_toctou_etag", func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != "blade_attach" {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok && lk.Strength == "UPDATE" && etagMutated.CompareAndSwap(false, true) {
				mockS3.PutObjectDirect("blade", upETag.GetName(), []byte("TAMPERED payload 123"), "text/plain")
			}
		}
	}))
	_, err = s.RegisterCommerceAsset(ctx, &v1.RegisterCommerceAssetRequest{AttachId: upETag.GetId()})
	require.Equal(t, codes.Aborted, status.Code(err))
	require.NoError(t, db.Callback().Query().Remove("test:register_toctou_etag"))
	var rowETag model.Attach
	require.NoError(t, db.WithContext(ctx).Where("id = ?", upETag.GetId()).Take(&rowETag).Error)
	require.Equal(t, "general", rowETag.Purpose, "ETag mutated object must not be promoted to commerce_private")

	// 4. 验证元数据漂移防护：事务外校验期间若 original_name 发生并发变更，锁内复核必须拒绝。
	up3 := directUploadTestFile(t, s, actor, "", "drift.txt", []byte("drift payload"), "text/plain", "")
	var drifted atomic.Bool
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:register_drift", func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != "blade_attach" {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok && lk.Strength == "UPDATE" && drifted.CompareAndSwap(false, true) {
				_ = tx.Session(&gorm.Session{NewDB: true}).WithContext(ctx).Model(&model.Attach{}).
					Where("id = ?", up3.GetId()).Update("original_name", "mutated.txt").Error
			}
		}
	}))
	_, err = s.RegisterCommerceAsset(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up3.GetId()})
	require.Equal(t, codes.Aborted, status.Code(err))
	require.NoError(t, db.Callback().Query().Remove("test:register_drift"))
}

// TestValidateCommerceCover_ValidateOutsideForUpdateAndTOCTOU 验证 ValidateCommerceCover 在 FOR UPDATE 锁外做 Stat+512B Range 探测（0 次全量 GET），并在锁内防删除 TOCTOU 与漂移。
func TestValidateCommerceCover_ValidateOutsideForUpdateAndTOCTOU(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "cover-toctou.db")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&model.Attach{}, &model.OssConfig{}, &model.AttachUploadSession{}))

	s, _, mockS3 := privateResourceForDB(t, db)
	actor := resourceActor()
	ctx := commerceIdentity(actor)

	savedCfg, err := s.SaveOssConfig(actor, &v1.SaveOssConfigRequest{
		Category:   "s3",
		OssCode:    "cover-s3",
		Endpoint:   mockS3.URL(),
		BucketName: "covers",
		AccessKey:  osstest.DefaultAccessKey,
		SecretKey:  osstest.DefaultSecretKey,
	})
	require.NoError(t, err)
	_, err = s.EnableOssConfig(actor, &v1.EnableOssConfigRequest{Id: savedCfg.GetId()})
	require.NoError(t, err)

	up1 := directUploadTestFile(t, s, actor, "", "s3-cover1.png", sampleCover(t), "image/png", "")

	var forUpdateSeen atomic.Bool
	var rangeSeenOutsideLock atomic.Bool
	mockS3.SetBeforeHandle(func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodGet && r.Header.Get("Range") != "" {
			require.False(t, forUpdateSeen.Load(), "ReadObjectHead(512B) must execute before FOR UPDATE lock")
			rangeSeenOutsideLock.Store(true)
		}
		return false
	})
	defer mockS3.SetBeforeHandle(nil)

	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:cover_for_update_order", func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != "blade_attach" {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok && lk.Strength == "UPDATE" {
				forUpdateSeen.Store(true)
			}
		}
	}))
	defer func() { _ = db.Callback().Query().Remove("test:cover_for_update_order") }()

	mockS3.ResetCounts()
	resp, err := s.ValidateCommerceCover(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up1.GetId()})
	require.NoError(t, err)
	require.Equal(t, up1.GetId(), resp.GetAttachId())
	require.True(t, rangeSeenOutsideLock.Load())
	require.Zero(t, mockS3.FullGetCount(), "ValidateCommerceCover 严禁发起全量无 Range GET")
	require.EqualValues(t, 1, mockS3.RangeGetCount(), "ValidateCommerceCover 仅允许锁外发起 1 次 512B Range GET")
	require.EqualValues(t, 2, mockS3.HeadCount(), "ValidateCommerceCover 应在事务外与 FOR UPDATE 锁内各发起 1 次 HEAD")

	// 验证 S3 TOCTOU：锁外头探测成功后远端对象被删除，锁内 HEAD 返回 404 时必须拒绝标为 public_cover。
	mockS3.SetBeforeHandle(nil)
	up2 := directUploadTestFile(t, s, actor, "", "s3-cover2.png", sampleCover(t), "image/png", "")
	var deleted atomic.Bool
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:s3_cover_toctou_delete", func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != "blade_attach" {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok && lk.Strength == "UPDATE" && deleted.CompareAndSwap(false, true) {
				mockS3.DeleteObjectDirect("covers", up2.GetName())
			}
		}
	}))
	defer func() { _ = db.Callback().Query().Remove("test:s3_cover_toctou_delete") }()

	_, err = s.ValidateCommerceCover(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up2.GetId()})
	require.Equal(t, codes.Unavailable, status.Code(err))
	var row2 model.Attach
	require.NoError(t, db.WithContext(ctx).Where("id = ?", up2.GetId()).Take(&row2).Error)
	require.Equal(t, "general", row2.Purpose)

	// 验证并发转私有拒绝。
	up3 := directUploadTestFile(t, s, actor, "", "s3-cover3.png", sampleCover(t), "image/png", "")
	var drifted atomic.Bool
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:s3_cover_drift", func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != "blade_attach" {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok && lk.Strength == "UPDATE" && drifted.CompareAndSwap(false, true) {
				_ = tx.Session(&gorm.Session{NewDB: true}).WithContext(ctx).Model(&model.Attach{}).
					Where("id = ?", up3.GetId()).Update("purpose", commercePrivate).Error
			}
		}
	}))
	defer func() { _ = db.Callback().Query().Remove("test:s3_cover_drift") }()

	_, err = s.ValidateCommerceCover(ctx, &v1.RegisterCommerceAssetRequest{AttachId: up3.GetId()})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}
