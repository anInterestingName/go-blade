// Package server 验证附件 CRUD、启停状态拦截、预签名增强下载及 OSS 配置扩展校验。
package server

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/snowflake"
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

func attachCrudAuditFixture(t *testing.T) (*ResourceServer, *gorm.DB) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "attach_crud.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.AutoMigrate(&model.Attach{}, &model.OssConfig{}))

	disabled := false
	c := config.Config{
		CryptoMasterKey: "test-resource-crypto-master-key",
		OSS: oss.Config{
			Driver:               oss.DriverLocal,
			BaseDir:              t.TempDir(),
			SecretKey:            "crud-fixture-signing-key",
			AllowPrivateEndpoint: true,
		},
	}
	c.MQ.Enabled = &disabled
	sc := svc.NewServiceContext(c)
	sc.DB = db
	return NewResourceServer(sc), db
}

func requireGrpcBizCode(t *testing.T, err error, expectedCode int) {
	t.Helper()
	require.Error(t, err)
	bizCode, bizMsg, ok := xerr.ParseGrpcBizError(status.Convert(err).Message())
	require.True(t, ok, "expected BIZ_ERR prefix in %v", err)
	require.Equal(t, expectedCode, bizCode)
	require.NotEmpty(t, bizMsg)
}

func TestAttachCRUD_ListDetailUpdateStatusAndCommerceIsolation(t *testing.T) {
	s, db := attachCrudAuditFixture(t)
	creatorCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 11, DeptID: 101})
	editorCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 22, DeptID: 102})
	otherTenantCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100002"), &jwt.BladeClaims{TenantID: "100002", UserID: 33, DeptID: 201})

	// 创建一条自定义 OSS 配置用于区分 storage_state=config 与 default
	ossResp, err := s.SaveOssConfig(creatorCtx, &resourcev1.SaveOssConfigRequest{
		Category:  "local",
		OssCode:   "crud-store",
		BaseDir:   filepath.Join(s.svcCtx.Config.OSS.BaseDir, "crud-store"),
		SecretKey: "crud-store-secret",
	})
	require.NoError(t, err)

	// 1. 插入 default 上传附件、config 上传附件、unbound 附件与 commerce_private 附件（含 PutFile remark 保留）
	defaultUp, err := s.PutFile(creatorCtx, &resourcev1.PutFileRequest{
		OriginalFilename: "alpha.txt",
		Content:          []byte("alpha-body"),
		Remark:           "  本地直传备注  ",
	})
	require.NoError(t, err)
	require.Equal(t, "本地直传备注", defaultUp.Attach.Remark)

	_, err = s.PutFile(creatorCtx, &resourcev1.PutFileRequest{
		OriginalFilename: "too-long-remark.txt",
		Content:          []byte("alpha-body"),
		Remark:           strings.Repeat("超", 501),
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	_, err = s.EnableOssConfig(creatorCtx, &resourcev1.EnableOssConfigRequest{Id: ossResp.Id})
	require.NoError(t, err)
	configUp, err := s.PutFile(creatorCtx, &resourcev1.PutFileRequest{
		OriginalFilename: "report.pdf",
		Content:          []byte("%PDF-1.7\nbody"),
	})
	require.NoError(t, err)

	unboundRow := model.Attach{
		ID:           snowflake.NextID(),
		TenantID:     "100001",
		Name:         "100001/20261210/unbound.png",
		OriginalName: "legacy-avatar.png",
		Extension:    "png",
		AttachSize:   12,
		ContentType:  "image/png",
		Remark:       "历史待关联图片",
		Status:       1,
	}
	require.NoError(t, db.WithContext(creatorCtx).Create(&unboundRow).Error)

	privateRow := model.Attach{
		ID:                 snowflake.NextID(),
		TenantID:           "100001",
		Name:               "100001/20261210/private.pdf",
		OriginalName:       "secret-course.pdf",
		Extension:          "pdf",
		AttachSize:         64,
		Purpose:            commercePrivate,
		StorageFingerprint: "fp-private",
		Remark:             "alpha private",
		Status:             1,
	}
	require.NoError(t, db.WithContext(creatorCtx).Create(&privateRow).Error)

	// 2. GetAttachDetail 验证：正常查询填充完整字段，跨租户 NotFound，commerce_private 返回 48508
	detail, err := s.GetAttachDetail(creatorCtx, &resourcev1.GetAttachDetailRequest{Id: configUp.Attach.Id})
	require.NoError(t, err)
	require.Equal(t, configUp.Attach.Id, detail.Attach.Id)
	require.Equal(t, "config", detail.Attach.StorageState)
	require.NotEmpty(t, detail.Attach.UpdateTime)

	_, err = s.GetAttachDetail(otherTenantCtx, &resourcev1.GetAttachDetailRequest{Id: configUp.Attach.Id})
	require.Equal(t, codes.NotFound, status.Code(err))

	_, err = s.GetAttachDetail(creatorCtx, &resourcev1.GetAttachDetailRequest{Id: privateRow.ID.Int64()})
	requireGrpcBizCode(t, err, xerr.ResourceAttachPurposeImmutable)

	// 3. UpdateAttach 验证：改名重新提取小写扩展名、更新备注与审计字段，严禁改底层 name 与存储归属
	origKey := configUp.Attach.Name
	origStorageID := configUp.Attach.StorageConfigId
	var beforeRow model.Attach
	require.NoError(t, db.WithContext(creatorCtx).First(&beforeRow, configUp.Attach.Id).Error)

	time.Sleep(5 * time.Millisecond)
	updated, err := s.UpdateAttach(editorCtx, &resourcev1.UpdateAttachRequest{
		Id:           configUp.Attach.Id,
		OriginalName: "  2026 年度报告.PDF  ",
		Remark:       "  财务归档关键字  ",
	})
	require.NoError(t, err)
	require.Equal(t, "2026 年度报告.PDF", updated.Attach.OriginalName)
	require.Equal(t, "pdf", updated.Attach.Extension)
	require.Equal(t, "财务归档关键字", updated.Attach.Remark)
	require.Equal(t, origKey, updated.Attach.Name, "展示改名严禁修改底层对象 Key")
	require.Equal(t, origStorageID, updated.Attach.StorageConfigId)
	require.NotEmpty(t, updated.Attach.UpdateTime)

	var afterRow model.Attach
	require.NoError(t, db.WithContext(editorCtx).First(&afterRow, configUp.Attach.Id).Error)
	require.Equal(t, beforeRow.StorageFingerprint, afterRow.StorageFingerprint)
	require.Equal(t, snowflake.ID(22), afterRow.UpdateUser)
	require.True(t, afterRow.UpdateTime.After(beforeRow.UpdateTime))
	require.Equal(t, beforeRow.CreateUser, afterRow.CreateUser)

	// 非法文件名/扩展名/备注校验
	badNames := []string{
		"",
		"   ",
		"../secret.pdf",
		"sub/dir.pdf",
		`win\path.pdf`,
		".hidden.pdf",
		"bad..name.pdf",
		"bad:name.pdf",
		"noext",
		"malware.exe",
		"cross-ext.png",
		strings.Repeat("a", 252) + ".pdf",
		"file." + strings.Repeat("p", 33),
	}
	for _, bad := range badNames {
		_, err = s.UpdateAttach(editorCtx, &resourcev1.UpdateAttachRequest{
			Id:           configUp.Attach.Id,
			OriginalName: bad,
		})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "must reject original_name=%q", bad)
	}
	_, err = s.UpdateAttach(editorCtx, &resourcev1.UpdateAttachRequest{
		Id:           configUp.Attach.Id,
		OriginalName: "ok.pdf",
		Remark:       strings.Repeat("备", 501),
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// 拒绝修改 commerce_private 与跨租户记录
	_, err = s.UpdateAttach(editorCtx, &resourcev1.UpdateAttachRequest{
		Id:           privateRow.ID.Int64(),
		OriginalName: "hack.pdf",
	})
	requireGrpcBizCode(t, err, xerr.ResourceAttachPurposeImmutable)
	_, err = s.UpdateAttach(otherTenantCtx, &resourcev1.UpdateAttachRequest{
		Id:           configUp.Attach.Id,
		OriginalName: "hack.pdf",
	})
	require.Equal(t, codes.NotFound, status.Code(err))

	// 4. UpdateAttachStatus 验证：1/2 切换，拒绝非法状态与 commerce_private
	_, err = s.UpdateAttachStatus(editorCtx, &resourcev1.UpdateAttachStatusRequest{Id: defaultUp.Attach.Id, Status: 3})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = s.UpdateAttachStatus(editorCtx, &resourcev1.UpdateAttachStatusRequest{Id: privateRow.ID.Int64(), Status: 2})
	requireGrpcBizCode(t, err, xerr.ResourceAttachPurposeImmutable)

	stResp, err := s.UpdateAttachStatus(editorCtx, &resourcev1.UpdateAttachStatusRequest{Id: defaultUp.Attach.Id, Status: 2})
	require.NoError(t, err)
	require.EqualValues(t, 2, stResp.Attach.Status)

	// 5. ListAttaches 多维过滤验证：排除 commerce_private，支持 original_name|remark、extension、status、storage_state
	allList, err := s.ListAttaches(creatorCtx, &resourcev1.ListAttachesRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.EqualValues(t, 3, allList.Total)
	for _, r := range allList.Records {
		require.NotEqual(t, privateRow.ID.Int64(), r.Id)
	}

	remarkMatch, err := s.ListAttaches(creatorCtx, &resourcev1.ListAttachesRequest{OriginalName: "财务归档"})
	require.NoError(t, err)
	require.EqualValues(t, 1, remarkMatch.Total)
	require.Equal(t, configUp.Attach.Id, remarkMatch.Records[0].Id)
	require.Equal(t, "财务归档关键字", remarkMatch.Records[0].Remark)
	require.NotEmpty(t, remarkMatch.Records[0].UpdateTime)

	disabledList, err := s.ListAttaches(creatorCtx, &resourcev1.ListAttachesRequest{Status: 2})
	require.NoError(t, err)
	require.EqualValues(t, 1, disabledList.Total)
	require.Equal(t, defaultUp.Attach.Id, disabledList.Records[0].Id)

	unboundList, err := s.ListAttaches(creatorCtx, &resourcev1.ListAttachesRequest{StorageState: "unbound"})
	require.NoError(t, err)
	require.EqualValues(t, 1, unboundList.Total)
	require.Equal(t, unboundRow.ID.Int64(), unboundList.Records[0].Id)

	configList, err := s.ListAttaches(creatorCtx, &resourcev1.ListAttachesRequest{StorageState: "config", Extension: ".PDF", Status: 1})
	require.NoError(t, err)
	require.EqualValues(t, 1, configList.Total)
	require.Equal(t, configUp.Attach.Id, configList.Records[0].Id)

	_, err = s.ListAttaches(creatorCtx, &resourcev1.ListAttachesRequest{Status: 9})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = s.ListAttaches(creatorCtx, &resourcev1.ListAttachesRequest{StorageState: "unknown"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestGetPresignedURL_DisabledUnboundLocalDispositionAndS3PublicEndpoint(t *testing.T) {
	s, db := attachCrudAuditFixture(t)
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 55, DeptID: 505})

	// 1. LocalProvider：支持 attach_id 优先检索、disposition=attachment 带 download=1 验签、停用拦截 48507
	payload := []byte("local-presign-payload")
	up, err := s.PutFile(ctx, &resourcev1.PutFileRequest{
		OriginalFilename: "local-doc.txt",
		Content:          payload,
	})
	require.NoError(t, err)

	// inline 签发不带 download=1
	inlineResp, err := s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{
		AttachId:    up.Attach.Id,
		Disposition: "inline",
		Expires:     300,
	})
	require.NoError(t, err)
	require.False(t, inlineResp.Direct)
	require.Equal(t, oss.DriverLocal, inlineResp.StorageDriver)
	require.Equal(t, up.Attach.Name, inlineResp.ObjectKey)
	inlineURL, err := url.Parse(inlineResp.Url)
	require.NoError(t, err)
	require.Empty(t, inlineURL.Query().Get("download"))

	expInline, err := strconv.ParseInt(inlineURL.Query().Get("expires"), 10, 64)
	require.NoError(t, err)
	gotInline, err := s.GetFile(t.Context(), &resourcev1.GetFileRequest{
		ObjectKey: up.Attach.Name,
		Expires:   expInline,
		Signature: inlineURL.Query().Get("signature"),
	})
	require.NoError(t, err)
	require.Equal(t, payload, gotInline.Content)

	// 篡改 inline 链接强加 attachment 验签必须失败
	_, err = s.GetFile(t.Context(), &resourcev1.GetFileRequest{
		ObjectKey:   up.Attach.Name,
		Expires:     expInline,
		Signature:   inlineURL.Query().Get("signature"),
		Disposition: "attachment",
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// attachment 签发附带 download=1，必须匹配 Disposition="attachment"
	dlResp, err := s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{
		AttachId:    up.Attach.Id,
		Disposition: "attachment",
		Expires:     300,
	})
	require.NoError(t, err)
	require.False(t, dlResp.Direct)
	require.Equal(t, oss.DriverLocal, dlResp.StorageDriver)
	dlURL, err := url.Parse(dlResp.Url)
	require.NoError(t, err)
	require.Equal(t, "1", dlURL.Query().Get("download"))

	expDL, err := strconv.ParseInt(dlURL.Query().Get("expires"), 10, 64)
	require.NoError(t, err)
	gotDL, err := s.GetFile(t.Context(), &resourcev1.GetFileRequest{
		ObjectKey:   up.Attach.Name,
		Expires:     expDL,
		Signature:   dlURL.Query().Get("signature"),
		Disposition: "attachment",
	})
	require.NoError(t, err)
	require.Equal(t, payload, gotDL.Content)

	// 去掉 download=1（Disposition=""）验签必须失败
	_, err = s.GetFile(t.Context(), &resourcev1.GetFileRequest{
		ObjectKey: up.Attach.Name,
		Expires:   expDL,
		Signature: dlURL.Query().Get("signature"),
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 停用附件后 GetPresignedURL 返回 48507，GetFile 一律拒绝读取
	_, err = s.UpdateAttachStatus(ctx, &resourcev1.UpdateAttachStatusRequest{Id: up.Attach.Id, Status: 2})
	require.NoError(t, err)
	_, err = s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{AttachId: up.Attach.Id, Disposition: "attachment"})
	requireGrpcBizCode(t, err, xerr.ResourceAttachDisabled)
	_, err = s.GetFile(ctx, &resourcev1.GetFileRequest{ObjectKey: up.Attach.Name})
	require.Equal(t, codes.NotFound, status.Code(err))
	_, err = s.GetFile(t.Context(), &resourcev1.GetFileRequest{
		ObjectKey:   up.Attach.Name,
		Expires:     expDL,
		Signature:   dlURL.Query().Get("signature"),
		Disposition: "attachment",
	})
	require.Equal(t, codes.NotFound, status.Code(err))

	// 重新启用后恢复
	_, err = s.UpdateAttachStatus(ctx, &resourcev1.UpdateAttachStatusRequest{Id: up.Attach.Id, Status: 1})
	require.NoError(t, err)
	_, err = s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{AttachId: up.Attach.Id})
	require.NoError(t, err)

	// 非法 disposition 拒绝
	_, err = s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{AttachId: up.Attach.Id, Disposition: "form-data"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// unbound 附件禁止签发
	unbound := model.Attach{
		ID:           snowflake.NextID(),
		TenantID:     "100001",
		Name:         "100001/20261210/unbound.txt",
		OriginalName: "unbound.txt",
		Extension:    "txt",
		Status:       1,
	}
	require.NoError(t, db.WithContext(ctx).Create(&unbound).Error)
	_, err = s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{AttachId: unbound.ID.Int64()})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	// 2. S3/MinIO DirectPresigner：使用 PublicEndpoint + RFC 5987 最新展示名，且更新外网端点与上限不破坏存量附件指纹
	mockMinIO := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			w.Header().Set("Content-Type", "application/pdf")
			_, _ = w.Write([]byte("%PDF-1.7\nhello"))
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer mockMinIO.Close()

	pathStyle := int32(1)
	savedS3, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category:       "minio",
		OssCode:        "minio-direct",
		Endpoint:       mockMinIO.URL,
		PublicEndpoint: "https://cdn-1.example.com/minio",
		UsePathStyle:   &pathStyle,
		MaxFileSize:    150 * 1024 * 1024,
		AccessKey:      "ak-minio",
		SecretKey:      "sk-minio",
		BucketName:     "blade-files",
	})
	require.NoError(t, err)
	_, err = s.EnableOssConfig(ctx, &resourcev1.EnableOssConfigRequest{Id: savedS3.Id})
	require.NoError(t, err)

	s3Up, err := s.PutFile(ctx, &resourcev1.PutFileRequest{
		OriginalFilename: "initial.pdf",
		Content:          []byte("%PDF-1.7\nhello"),
	})
	require.NoError(t, err)

	// 改名后预签名下载应使用最新展示名编码 RFC 5987
	_, err = s.UpdateAttach(ctx, &resourcev1.UpdateAttachRequest{
		Id:           s3Up.Attach.Id,
		OriginalName: "产品手册 (正式版).pdf",
		Remark:       "s3 direct",
	})
	require.NoError(t, err)

	s3Presign, err := s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{
		AttachId:    s3Up.Attach.Id,
		Disposition: "attachment",
		Expires:     600,
	})
	require.NoError(t, err)
	require.True(t, s3Presign.Direct)
	require.Equal(t, oss.DriverMinIO, s3Presign.StorageDriver)
	parsedS3URL, err := url.Parse(s3Presign.Url)
	require.NoError(t, err)
	require.Equal(t, "https", parsedS3URL.Scheme)
	require.Equal(t, "cdn-1.example.com", parsedS3URL.Host)
	require.True(t, strings.HasPrefix(parsedS3URL.Path, "/minio/blade-files/"+s3Up.Attach.Name))
	dispQuery := parsedS3URL.Query().Get("response-content-disposition")
	require.Contains(t, dispQuery, "attachment;")
	require.Contains(t, dispQuery, "filename*=UTF-8''")
	require.Contains(t, dispQuery, "%E4%BA%A7%E5%93%81%E6%89%8B%E5%86%8C%20%28%E6%AD%A3%E5%BC%8F%E7%89%88%29.pdf")

	s3Inline, err := s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{
		AttachId:    s3Up.Attach.Id,
		Disposition: "inline",
		Expires:     600,
	})
	require.NoError(t, err)
	require.True(t, s3Inline.Direct)
	parsedInlineS3, err := url.Parse(s3Inline.Url)
	require.NoError(t, err)
	require.Equal(t, "inline", parsedInlineS3.Query().Get("response-content-disposition"))
	require.Equal(t, "application/pdf", parsedInlineS3.Query().Get("response-content-type"))

	// P0-2 & 纵深防御: S3/MinIO 非安全内联白名单类型（text/html、image/svg+xml、text/plain、空 ContentType）一律收敛为 application/octet-stream 并强制降级 attachment
	var refRow model.Attach
	require.NoError(t, db.WithContext(ctx).First(&refRow, s3Up.Attach.Id).Error)
	for _, tc := range []struct {
		name       string
		ct         string
		wantCT     string
		wantInline bool
	}{
		{name: "photo.png", ct: "image/png", wantCT: "image/png", wantInline: true},
		{name: "page.txt", ct: "text/html", wantCT: "application/octet-stream", wantInline: false},
		{name: "vector.txt", ct: "image/svg+xml", wantCT: "application/octet-stream", wantInline: false},
		{name: "readme.txt", ct: "text/plain; charset=utf-8", wantCT: "application/octet-stream", wantInline: false},
		{name: "empty-ct.txt", ct: "", wantCT: "application/octet-stream", wantInline: false},
	} {
		row := model.Attach{
			ID:                 snowflake.NextID(),
			TenantID:           "100001",
			StorageConfigID:    snowflake.ID(savedS3.Id),
			StorageFingerprint: refRow.StorageFingerprint,
			Name:               "100001/20261210/" + tc.name,
			OriginalName:       tc.name,
			Extension:          strings.TrimPrefix(strings.ToLower(tc.name[strings.LastIndex(tc.name, "."):]), "."),
			AttachSize:         16,
			ContentType:        tc.ct,
			Status:             1,
		}
		require.NoError(t, db.WithContext(ctx).Create(&row).Error)

		resp, pErr := s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{
			AttachId:    row.ID.Int64(),
			Disposition: "inline",
			Expires:     300,
		})
		require.NoError(t, pErr)
		u, uErr := url.Parse(resp.Url)
		require.NoError(t, uErr)
		require.Equal(t, tc.wantCT, u.Query().Get("response-content-type"))
		if tc.wantInline {
			require.Equal(t, "inline", u.Query().Get("response-content-disposition"))
		} else {
			require.Contains(t, u.Query().Get("response-content-disposition"), "attachment;")
		}
	}

	// 编辑已引用配置的 public_endpoint / max_file_size 绝不触发位置已引用拦截
	_, err = s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Id:             savedS3.Id,
		Category:       "minio",
		OssCode:        "minio-direct",
		Endpoint:       mockMinIO.URL,
		PublicEndpoint: "https://cdn-2.example.com",
		UsePathStyle:   &pathStyle,
		MaxFileSize:    300 * 1024 * 1024,
		AccessKey:      "ak-minio",
		BucketName:     "blade-files",
	})
	require.NoError(t, err)

	// 存量附件仍可正常签发且立即生效新的 PublicEndpoint，同时仍通过内网 Endpoint 正常读取
	s3AfterUpdate, err := s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{
		AttachId:    s3Up.Attach.Id,
		Disposition: "attachment",
	})
	require.NoError(t, err)
	parsedAfterUpdate, err := url.Parse(s3AfterUpdate.Url)
	require.NoError(t, err)
	require.Equal(t, "cdn-2.example.com", parsedAfterUpdate.Host)

	readBack, err := s.GetFile(ctx, &resourcev1.GetFileRequest{ObjectKey: s3Up.Attach.Name})
	require.NoError(t, err)
	require.Equal(t, []byte("%PDF-1.7\nhello"), readBack.Content)

	// 切换 use_path_style=0 (Virtual-Hosted-Style) 亦不触发位置已引用拦截，并生成 bucket.host 预签名 URL
	virtualHosted := int32(0)
	_, err = s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Id:             savedS3.Id,
		Category:       "minio",
		OssCode:        "minio-direct",
		Endpoint:       mockMinIO.URL,
		PublicEndpoint: "https://cdn-2.example.com",
		UsePathStyle:   &virtualHosted,
		MaxFileSize:    300 * 1024 * 1024,
		AccessKey:      "ak-minio",
		BucketName:     "blade-files",
	})
	require.NoError(t, err)
	s3VirtualResp, err := s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{
		AttachId:    s3Up.Attach.Id,
		Disposition: "attachment",
	})
	require.NoError(t, err)
	parsedVirtual, err := url.Parse(s3VirtualResp.Url)
	require.NoError(t, err)
	require.Equal(t, "blade-files.cdn-2.example.com", parsedVirtual.Host)
}

func TestSaveOssConfig_NewFieldsValidationAndFingerprintStability(t *testing.T) {
	s, _ := attachCrudAuditFixture(t)
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 77})

	// 1. 非法 public_endpoint 必须返回 48510
	for _, badPub := range []string{
		"ftp://cdn.example.com",
		"https://user:pass@cdn.example.com",
		"https://cdn.example.com?foo=bar",
		"https://cdn.example.com#frag",
		"http://",
	} {
		_, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
			Category:       "memory",
			OssCode:        "bad-pub",
			PublicEndpoint: badPub,
		})
		requireGrpcBizCode(t, err, xerr.ResourcePublicEndpointInvalid)
	}

	// 2. 非法 use_path_style 拒绝
	badStyle := int32(2)
	_, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category:     "memory",
		OssCode:      "bad-style",
		UsePathStyle: &badStyle,
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// 3. 非法 max_file_size 拒绝（<0, <1MiB, >500MiB）
	for _, badSize := range []int64{-1, 512 * 1024, (1 << 20) - 1, oss.MaxDirectMaxFileSize + 1} {
		_, err = s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
			Category:    "memory",
			OssCode:     fmt.Sprintf("bad-size-%d", badSize),
			MaxFileSize: badSize,
		})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "must reject max_file_size=%d", badSize)
	}

	// 4. 默认 use_path_style=1 及合法边界值透传至 ListOssConfigs (toProtoOssConfig)
	savedDefault, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category:       "memory",
		OssCode:        "valid-default-style",
		PublicEndpoint: "https://oss-pub.example.com/",
		MaxFileSize:    1 << 20, // 1 MiB 下限
	})
	require.NoError(t, err)

	zeroStyle := int32(0)
	savedVirtual, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category:     "memory",
		OssCode:      "valid-virtual-style",
		UsePathStyle: &zeroStyle,
		MaxFileSize:  oss.MaxDirectMaxFileSize, // 500 MiB 上限
	})
	require.NoError(t, err)

	list, err := s.ListOssConfigs(ctx, &resourcev1.ListOssConfigsRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	byID := make(map[int64]*resourcev1.OssConfigInfo, len(list.Records))
	for _, r := range list.Records {
		byID[r.Id] = r
	}
	require.Equal(t, "https://oss-pub.example.com", byID[savedDefault.Id].PublicEndpoint)
	require.EqualValues(t, 1, byID[savedDefault.Id].UsePathStyle)
	require.EqualValues(t, 1<<20, byID[savedDefault.Id].MaxFileSize)

	require.Equal(t, "", byID[savedVirtual.Id].PublicEndpoint)
	require.EqualValues(t, 0, byID[savedVirtual.Id].UsePathStyle)
	require.EqualValues(t, oss.MaxDirectMaxFileSize, byID[savedVirtual.Id].MaxFileSize)

	// 验证更新路径下 1 <-> 0 切换同样能正确持久化
	_, err = s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Id:             savedDefault.Id,
		Category:       "memory",
		OssCode:        "valid-default-style",
		PublicEndpoint: "https://oss-pub.example.com",
		UsePathStyle:   &zeroStyle,
		MaxFileSize:    2 << 20,
	})
	require.NoError(t, err)
	listAfterUpdate, err := s.ListOssConfigs(ctx, &resourcev1.ListOssConfigsRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	for _, r := range listAfterUpdate.Records {
		if r.Id == savedDefault.Id {
			require.EqualValues(t, 0, r.UsePathStyle)
			require.EqualValues(t, 2<<20, r.MaxFileSize)
		}
	}

	// 5. storageFingerprint 仅基于原 5 字段，不受 public_endpoint / use_path_style / max_file_size 影响
	flagTrue, flagFalse := true, false
	fpBase := storageFingerprint(oss.Config{
		Driver:     oss.DriverMinIO,
		Endpoint:   "http://10.0.0.10:9000",
		BucketName: "b1",
		Region:     "us-east-1",
	})
	fpChanged := storageFingerprint(oss.Config{
		Driver:            oss.DriverMinIO,
		Endpoint:          "http://10.0.0.10:9000/",
		PublicEndpoint:    "https://cdn.example.com",
		UsePathStyle:      &flagFalse,
		DirectMaxFileSize: 500 * 1024 * 1024,
		BucketName:        "b1",
		Region:            "us-east-1",
	})
	fpTrue := storageFingerprint(oss.Config{
		Driver:            oss.DriverMinIO,
		Endpoint:          "http://10.0.0.10:9000",
		PublicEndpoint:    "https://other.example.com",
		UsePathStyle:      &flagTrue,
		DirectMaxFileSize: 100 * 1024 * 1024,
		BucketName:        "b1",
		Region:            "us-east-1",
	})
	require.Equal(t, fpBase, fpChanged)
	require.Equal(t, fpBase, fpTrue)

	// 6. P2-2: 编辑已有配置省略 UsePathStyle (nil) 时保留原值（0 保持 0）
	_, err = s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Id:             savedVirtual.Id,
		Category:       "memory",
		OssCode:        "valid-virtual-style",
		PublicEndpoint: "https://oss-pub-v2.example.com",
		MaxFileSize:    4 << 20,
	})
	require.NoError(t, err)
	listOmitted, err := s.ListOssConfigs(ctx, &resourcev1.ListOssConfigsRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	for _, r := range listOmitted.Records {
		if r.Id == savedVirtual.Id {
			require.EqualValues(t, 0, r.UsePathStyle, "更新时省略 use_path_style 必须保留原值 0")
			require.Equal(t, "https://oss-pub-v2.example.com", r.PublicEndpoint)
		}
	}
}

func TestResource_GetUploadChannelAndGetAttachSummary(t *testing.T) {
	s, db := attachCrudAuditFixture(t)
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 11, DeptID: 101})
	otherCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100002"), &jwt.BladeClaims{TenantID: "100002", UserID: 22, DeptID: 202})

	// 1. 未认证请求拒绝
	_, err := s.GetUploadChannel(tenant.WithTenant(t.Context(), "100001"), &resourcev1.GetUploadChannelRequest{})
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// 2. 默认 Local 通道：mode=proxy, storage_driver=local, oss_code="", max_file_size=20MiB
	chLocal, err := s.GetUploadChannel(ctx, &resourcev1.GetUploadChannelRequest{})
	require.NoError(t, err)
	require.Equal(t, "proxy", chLocal.Mode)
	require.Equal(t, oss.DriverLocal, chLocal.StorageDriver)
	require.Equal(t, "", chLocal.OssCode)
	require.Equal(t, oss.DefaultMaxFileSize, chLocal.MaxFileSize)

	// 3. 启用 MinIO 后：mode=presigned_put, storage_driver=minio, oss_code=minio-ch, max_file_size=64MiB
	mockS3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer mockS3.Close()
	savedMinio, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category:    "minio",
		OssCode:     "minio-ch",
		Endpoint:    mockS3.URL,
		AccessKey:   "secret-ak",
		SecretKey:   "secret-sk",
		BucketName:  "private-bucket",
		MaxFileSize: 64 * 1024 * 1024,
	})
	require.NoError(t, err)
	_, err = s.EnableOssConfig(ctx, &resourcev1.EnableOssConfigRequest{Id: savedMinio.Id})
	require.NoError(t, err)

	chMinio, err := s.GetUploadChannel(ctx, &resourcev1.GetUploadChannelRequest{})
	require.NoError(t, err)
	require.Equal(t, "presigned_put", chMinio.Mode)
	require.Equal(t, oss.DriverMinIO, chMinio.StorageDriver)
	require.Equal(t, "minio-ch", chMinio.OssCode)
	require.Equal(t, int64(64*1024*1024), chMinio.MaxFileSize)

	// 4. 空租户 GetAttachSummary 全 0
	emptySummary, err := s.GetAttachSummary(ctx, &resourcev1.GetAttachSummaryRequest{})
	require.NoError(t, err)
	require.EqualValues(t, 0, emptySummary.All)
	require.EqualValues(t, 0, emptySummary.Enabled)
	require.EqualValues(t, 0, emptySummary.Disabled)
	require.EqualValues(t, 0, emptySummary.Unbound)

	// 5. 混合记录（2 enabled + 1 disabled + 1 unbound(enabled) + 1 deleted + 1 commerce_private + 1 他租户）
	rows := []model.Attach{
		{ID: snowflake.NextID(), TenantID: "100001", Name: "100001/a.png", OriginalName: "a.png", Extension: "png", StorageFingerprint: "fp1", Status: 1},
		{ID: snowflake.NextID(), TenantID: "100001", Name: "100001/b.png", OriginalName: "b.png", Extension: "png", StorageFingerprint: "fp1", Status: 2},
		{ID: snowflake.NextID(), TenantID: "100001", Name: "100001/u.png", OriginalName: "u.png", Extension: "png", StorageFingerprint: "", Status: 1},
		{ID: snowflake.NextID(), TenantID: "100001", Name: "100001/del.png", OriginalName: "del.png", Extension: "png", StorageFingerprint: "fp1", Status: 1, IsDeleted: 1},
		{ID: snowflake.NextID(), TenantID: "100001", Name: "100001/priv.zip", OriginalName: "priv.zip", Extension: "zip", StorageFingerprint: "fp1", Purpose: commercePrivate, Status: 1},
	}
	for _, r := range rows {
		require.NoError(t, db.WithContext(ctx).Create(&r).Error)
	}
	require.NoError(t, db.WithContext(ctx).Model(&model.Attach{}).Where("id = ?", rows[3].ID).Update("is_deleted", 1).Error)
	require.NoError(t, db.WithContext(otherCtx).Create(&model.Attach{
		ID: snowflake.NextID(), TenantID: "100002", Name: "100002/other.png", OriginalName: "other.png", Extension: "png", StorageFingerprint: "fp2", Status: 1,
	}).Error)

	summary, err := s.GetAttachSummary(ctx, &resourcev1.GetAttachSummaryRequest{})
	require.NoError(t, err)
	require.EqualValues(t, 3, summary.All)
	require.EqualValues(t, 2, summary.Enabled)
	require.EqualValues(t, 1, summary.Disabled)
	require.EqualValues(t, 1, summary.Unbound)
}

func TestGetPresignedURL_DirtyHistoricalContentType_ConvergesToOctetStream(t *testing.T) {
	s, db := attachCrudAuditFixture(t)
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 11, DeptID: 101})

	mockMinIO := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer mockMinIO.Close()

	savedS3, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category:       "minio",
		OssCode:        "minio-dirty-ct",
		Endpoint:       mockMinIO.URL,
		PublicEndpoint: "https://cdn-safe.example.com",
		AccessKey:      "ak",
		SecretKey:      "sk",
		BucketName:     "blade-files",
	})
	require.NoError(t, err)

	fp := storageFingerprint(oss.Config{
		Driver:     oss.DriverMinIO,
		Endpoint:   mockMinIO.URL,
		BucketName: "blade-files",
		Region:     oss.DefaultRegion,
	})
	for idx, dirty := range []struct {
		name string
		ext  string
		ct   string
	}{
		{name: "legacy.html", ext: "html", ct: "text/html; charset=utf-8"},
		{name: "vector.svg", ext: "svg", ct: "image/svg+xml"},
	} {
		row := model.Attach{
			ID:                 snowflake.NextID(),
			TenantID:           "100001",
			StorageConfigID:    snowflake.ID(savedS3.Id),
			StorageFingerprint: fp,
			Name:               fmt.Sprintf("100001/20261210/dirty-%d.%s", idx, dirty.ext),
			OriginalName:       dirty.name,
			Extension:          dirty.ext,
			AttachSize:         64,
			ContentType:        dirty.ct,
			Status:             1,
		}
		require.NoError(t, db.WithContext(ctx).Create(&row).Error)

		// 即使省略 disposition，历史脏 MIME 也必须统一收敛为 application/octet-stream
		resp, err := s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{
			AttachId: row.ID.Int64(),
		})
		require.NoError(t, err)
		parsed, err := url.Parse(resp.Url)
		require.NoError(t, err)
		require.Equal(t, "application/octet-stream", parsed.Query().Get("response-content-type"))
	}
}
