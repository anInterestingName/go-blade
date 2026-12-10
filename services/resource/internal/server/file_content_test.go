// Package server 验证文件真实读取、持久化和短期对象签名边界。
package server

import (
	"bytes"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/jwt"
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

// TestFileContent_PersistedReadAndSignedTenantBoundary 验证上传内容可回读，外租户、匿名及篡改签名不可读取。
func TestFileContent_PersistedReadAndSignedTenantBoundary(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "files.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&model.Attach{}, &model.OssConfig{}))
	c := config.Config{CryptoMasterKey: "test-resource-crypto-master-key", OSS: oss.Config{Driver: oss.DriverLocal, BaseDir: t.TempDir(), SecretKey: "test-only-object-signing"}}
	disabled := false
	c.MQ.Enabled = &disabled
	service := svc.NewServiceContext(c)
	service.DB = db
	s := NewResourceServer(service)
	ctx := tenant.WithTenant(t.Context(), "100001")
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1})
	content := []byte{137, 80, 78, 71, 13, 10, 26, 10, 0, 1, 2}
	uploaded, err := s.PutFile(ctx, &resourcev1.PutFileRequest{OriginalFilename: "image.png", Content: content, Size: int64(len(content)), ContentType: "image/png"})
	require.NoError(t, err)
	key := uploaded.Attach.Name
	require.True(t, strings.HasPrefix(uploaded.Attach.Link, "/blade-resource/attach/content?key="))
	read, err := s.GetFile(ctx, &resourcev1.GetFileRequest{ObjectKey: key})
	require.NoError(t, err)
	require.Equal(t, content, read.Content)
	_, err = s.GetFile(tenant.WithTenant(t.Context(), "100001"), &resourcev1.GetFileRequest{ObjectKey: key})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	other := jwt.WithClaims(tenant.WithTenant(t.Context(), "100002"), &jwt.BladeClaims{TenantID: "100002", UserID: 2})
	_, err = s.GetFile(other, &resourcev1.GetFileRequest{ObjectKey: key})
	require.Equal(t, codes.NotFound, status.Code(err))
	link, err := s.GetPresignedURL(ctx, &resourcev1.GetPresignedURLRequest{Method: "GET", ObjectKey: key, Expires: 60})
	require.NoError(t, err)
	parsed, err := url.Parse(link.Url)
	require.NoError(t, err)
	expires, err := strconv.ParseInt(parsed.Query().Get("expires"), 10, 64)
	require.NoError(t, err)
	signed := &resourcev1.GetFileRequest{ObjectKey: key, Expires: expires, Signature: parsed.Query().Get("signature")}
	read, err = s.GetFile(t.Context(), signed)
	require.NoError(t, err)
	require.Equal(t, content, read.Content)
	_, err = s.GetFile(t.Context(), &resourcev1.GetFileRequest{ObjectKey: strings.Replace(key, "100001/", "100002/", 1), Expires: expires, Signature: signed.Signature})
	require.Equal(t, codes.NotFound, status.Code(err), "跨租户对象元数据不可见")
	_, err = s.GetFile(t.Context(), &resourcev1.GetFileRequest{ObjectKey: key, Expires: time.Now().Add(-time.Second).Unix(), Signature: signed.Signature})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	bizCode, bizMsg, isBiz := xerr.ParseGrpcBizError(status.Convert(err).Message())
	require.True(t, isBiz)
	require.Equal(t, xerr.Forbidden, bizCode)
	require.NotEmpty(t, bizMsg)

	_, err = s.PutFile(ctx, &resourcev1.PutFileRequest{OriginalFilename: "bad.exe", Content: []byte("x"), Size: 1, ContentType: "application/octet-stream"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	bizCode, _, isBiz = xerr.ParseGrpcBizError(status.Convert(err).Message())
	require.True(t, isBiz)
	require.Equal(t, xerr.RequestParamError, bizCode)
	// 重建服务仍从磁盘读取同一对象，回显不依赖上传进程的内存。
	restarted := svc.NewServiceContext(c)
	restarted.DB = db
	read, err = NewResourceServer(restarted).GetFile(ctx, &resourcev1.GetFileRequest{ObjectKey: key})
	require.NoError(t, err)
	require.Equal(t, content, read.Content)
	_, err = s.DeleteAttaches(ctx, &resourcev1.DeleteAttachesRequest{Ids: []int64{uploaded.Attach.Id}})
	require.NoError(t, err)
	_, err = s.GetFile(t.Context(), signed)
	require.Equal(t, codes.NotFound, status.Code(err), "删除元数据后旧对象链接也不可读取")
}

// TestReadBoundedWithHint_SingleAllocationAndEdgeCases 验证已知大小提示下零倍增拷贝、空文件及大小偏移兜底。
func TestReadBoundedWithHint_SingleAllocationAndEdgeCases(t *testing.T) {
	// 1. 4 MiB 文件在已知 sizeHint 下应仅发生单次目标切片分配（无 io.ReadAll 倍增扩容）。
	large := bytes.Repeat([]byte("A"), 4*1024*1024)
	r := bytes.NewReader(large)
	allocs := testing.AllocsPerRun(5, func() {
		r.Reset(large)
		got, err := readBoundedWithHint(r, oss.DefaultMaxFileSize, int64(len(large)), false)
		if err != nil || len(got) != len(large) {
			t.Fatalf("unexpected read result: len=%d err=%v", len(got), err)
		}
	})
	require.LessOrEqual(t, allocs, float64(2), "expected single buffer allocation for exact sizeHint, got %.1f allocs", allocs)

	// 2. 实际流长小于提示长度
	short, err := readBoundedWithHint(bytes.NewReader([]byte("short")), oss.DefaultMaxFileSize, 64, false)
	require.NoError(t, err)
	require.Equal(t, []byte("short"), short)

	// 3. 实际流长大于提示长度且未超上限
	longer, err := readBoundedWithHint(bytes.NewReader([]byte("longer-payload")), oss.DefaultMaxFileSize, 4, false)
	require.NoError(t, err)
	require.Equal(t, []byte("longer-payload"), longer)

	// 4. 真实空文件 (*os.File exactZero=true) 零堆拷贝读取
	emptyFile, err := os.CreateTemp(t.TempDir(), "empty-*")
	require.NoError(t, err)
	defer emptyFile.Close()
	sizeHint, statSize, hasStat := inspectReaderSize(emptyFile, 0)
	require.True(t, hasStat)
	require.EqualValues(t, 0, sizeHint)
	require.EqualValues(t, 0, statSize)
	emptyGot, err := readBoundedWithHint(emptyFile, oss.DefaultMaxFileSize, sizeHint, hasStat)
	require.NoError(t, err)
	require.Empty(t, emptyGot)
}
