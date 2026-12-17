// Package server 验证商城封面 512B 头部零全量拉取校验、冻结与直链读取边界。
package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"image"
	"image/jpeg"
	"image/png"
	"io"
	"net/http"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/resource/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func sampleCover(t *testing.T) []byte {
	t.Helper()
	var content bytes.Buffer
	require.NoError(t, png.Encode(&content, image.NewRGBA(image.Rect(0, 0, 1, 1))))
	return content.Bytes()
}

func sampleJPEG(t *testing.T) []byte {
	t.Helper()
	var content bytes.Buffer
	require.NoError(t, jpeg.Encode(&content, image.NewRGBA(image.Rect(0, 0, 2, 2)), &jpeg.Options{Quality: 85}))
	return content.Bytes()
}

func sampleWebP(t *testing.T) []byte {
	t.Helper()
	raw, err := base64.StdEncoding.DecodeString("UklGRiIAAABXRUJQVlA4IBYAAAAwAQCdASoBAAEADsD+JaQAA3AAAAAA")
	require.NoError(t, err)
	return raw
}

func sampleLargeWebP(t *testing.T, totalSize int) []byte {
	t.Helper()
	base := sampleWebP(t)
	require.GreaterOrEqual(t, totalSize, len(base))
	buf := make([]byte, totalSize)
	copy(buf, base)
	// 更新 RIFF 容器总长字段：little-endian uint32(totalSize - 8)
	binary.LittleEndian.PutUint32(buf[4:8], uint32(totalSize-8))
	return buf
}

func directUploadTestFile(t *testing.T, s *ResourceServer, ctx context.Context, ossCode, filename string, content []byte, contentType, remark string) *v1.AttachInfo {
	t.Helper()
	initResp, err := s.InitDirectUpload(ctx, &v1.InitDirectUploadRequest{
		OriginalFilename: filename,
		Size:             int64(len(content)),
		ContentType:      contentType,
		Remark:           remark,
		OssCode:          ossCode,
	})
	require.NoError(t, err)
	require.Equal(t, "presigned_put", initResp.GetMode())

	putReq, err := http.NewRequestWithContext(ctx, http.MethodPut, initResp.GetUploadUrl(), bytes.NewReader(content))
	require.NoError(t, err)
	putReq.ContentLength = int64(len(content))
	for k, v := range initResp.GetRequiredHeaders() {
		if k != "content-length" {
			putReq.Header.Set(k, v)
		}
	}
	putResp, err := (&http.Client{Timeout: 5 * time.Second}).Do(putReq)
	require.NoError(t, err)
	_ = putResp.Body.Close()
	require.Equal(t, http.StatusOK, putResp.StatusCode)

	doneResp, err := s.CompleteDirectUpload(ctx, &v1.CompleteDirectUploadRequest{
		UploadId: initResp.GetUploadId(),
	})
	require.NoError(t, err)
	require.NotNil(t, doneResp.GetAttach())
	return doneResp.GetAttach()
}

func httpGetTestURL(t *testing.T, rawURL string) (*http.Response, []byte) {
	t.Helper()
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Get(rawURL)
	require.NoError(t, err)
	body, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.NoError(t, readErr)
	return resp, body
}

// TestCoverHeaderContentType 验证 512B 头部光栅探测与 WebP RIFF 20B 总长核验边界。
func TestCoverHeaderContentType(t *testing.T) {
	pngData := sampleCover(t)
	jpgData := sampleJPEG(t)
	webpSmall := sampleWebP(t)
	webpLarge := sampleLargeWebP(t, 4096)

	ct, err := coverHeaderContentType("hero.png", pngData, int64(len(pngData)))
	require.NoError(t, err)
	require.Equal(t, "image/png", ct)

	ct, err = coverHeaderContentType("hero.JPEG", jpgData, int64(len(jpgData)))
	require.NoError(t, err)
	require.Equal(t, "image/jpeg", ct)

	ct, err = coverHeaderContentType("small.webp", webpSmall, int64(len(webpSmall)))
	require.NoError(t, err)
	require.Equal(t, "image/webp", ct)

	// 仅传前 512B 头部与 4096 总长，验证 WebP RIFF 长度核验无需整图读取。
	ct, err = coverHeaderContentType("large.webp", webpLarge[:512], int64(len(webpLarge)))
	require.NoError(t, err)
	require.Equal(t, "image/webp", ct)

	// 拒绝非法格式、伪装魔数、超限体积、截断或篡改 RIFF 长度的 WebP。
	badWebP := append([]byte(nil), webpSmall...)
	binary.LittleEndian.PutUint32(badWebP[4:8], uint32(len(badWebP)+100))
	for _, tc := range []struct {
		name      string
		filename  string
		head      []byte
		totalSize int64
	}{
		{name: "svg extension", filename: "cover.svg", head: pngData, totalSize: int64(len(pngData))},
		{name: "svg payload as png", filename: "cover.png", head: []byte("<svg/>"), totalSize: 6},
		{name: "png payload as jpeg", filename: "cover.jpeg", head: pngData, totalSize: int64(len(pngData))},
		{name: "empty head", filename: "cover.png", head: nil, totalSize: 64},
		{name: "zero size", filename: "cover.png", head: pngData, totalSize: 0},
		{name: "over 2MiB", filename: "cover.png", head: pngData, totalSize: v1.CommerceCoverMaxBytes + 1},
		{name: "truncated webp under 20B", filename: "short.webp", head: webpSmall[:16], totalSize: 16},
		{name: "tampered webp riff length", filename: "bad.webp", head: badWebP, totalSize: int64(len(badWebP))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := coverHeaderContentType(tc.filename, tc.head, tc.totalSize)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
		})
	}
}

// TestCommerceCover 验证直传封面通过零全量 GET 的 512B 头探测冻结、直链读图及租户/私有隔离边界。
func TestCommerceCover(t *testing.T) {
	s, cfg, mockS3 := privateResource(t)
	actor := resourceActor()
	ctx := commerceIdentity(actor)

	for _, tc := range []struct {
		name, kind string
		data       []byte
	}{
		{"cover.png", "image/png", sampleCover(t)},
		{"cover.jpg", "image/jpeg", sampleJPEG(t)},
		{"cover-large.webp", "image/webp", sampleLargeWebP(t, 4096)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attach := directUploadTestFile(t, s, actor, "", tc.name, tc.data, tc.kind, "")
			mockS3.ResetCounts()

			res, err := s.ValidateCommerceCover(ctx, &v1.RegisterCommerceAssetRequest{AttachId: attach.GetId()})
			require.NoError(t, err)
			require.Equal(t, attach.GetId(), res.GetAttachId())
			require.Equal(t, tc.name, res.GetDisplayName())

			// 关键不变量：ValidateCommerceCover 全程 0 次全量 GET，仅发 1 次 Range GET + 2 次 HEAD（事务外 + 事务内）。
			require.Zero(t, mockS3.FullGetCount(), "ValidateCommerceCover 严禁发起全量无 Range GET")
			require.EqualValues(t, 1, mockS3.RangeGetCount(), "ValidateCommerceCover 应发起 1 次 512B Range GET")
			require.EqualValues(t, 2, mockS3.HeadCount(), "ValidateCommerceCover 应在事务外与 FOR UPDATE 锁内各发起 1 次 HEAD")

			var row model.Attach
			require.NoError(t, s.svcCtx.DB.WithContext(ctx).Where("id = ?", attach.GetId()).Take(&row).Error)
			require.Equal(t, publicCover, row.Purpose)

			// 冻结后经 GetPresignedURL(inline) 获取 S3/MinIO 直链并真实读取原图。
			presign, err := s.GetPresignedURL(actor, &v1.GetPresignedURLRequest{
				AttachId:    attach.GetId(),
				Disposition: "inline",
				Expires:     900,
			})
			require.NoError(t, err)
			require.True(t, presign.GetDirect())
			require.Equal(t, oss.DriverMinIO, presign.GetStorageDriver())

			resp, body := httpGetTestURL(t, presign.GetUrl())
			require.Equal(t, http.StatusOK, resp.StatusCode)
			require.Equal(t, tc.data, body)
			require.Equal(t, "inline", resp.Header.Get("Content-Disposition"))
			require.Equal(t, tc.kind, resp.Header.Get("Content-Type"))

			// 跨租户不可校验该封面。
			other := tenant.WithTenant(t.Context(), "other")
			other = jwt.WithClaims(other, &jwt.BladeClaims{TenantID: "other", UserID: 8})
			other = metadata.NewIncomingContext(other, metadata.Pairs(rpc.MetadataTenantID, "other", rpc.MetadataUserID, "8"))
			_, err = s.ValidateCommerceCover(other, &v1.RegisterCommerceAssetRequest{AttachId: attach.GetId()})
			require.Equal(t, codes.NotFound, status.Code(err))

			// 逻辑删除后校验返回 NotFound。
			require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.Attach{}).Where("id = ?", attach.GetId()).Update("is_deleted", 1).Error)
			_, err = s.ValidateCommerceCover(ctx, &v1.RegisterCommerceAssetRequest{AttachId: attach.GetId()})
			require.Equal(t, codes.NotFound, status.Code(err))
		})
	}

	// 校验非法 WebP RIFF 长度、伪装扩展名与 >2MiB 封面在零全量 GET 下被拒绝。
	fp := storageFingerprint(cfg.OSS)
	badWebP := sampleLargeWebP(t, 1024)
	binary.LittleEndian.PutUint32(badWebP[4:8], 999999)
	oversized := append(sampleCover(t), bytes.Repeat([]byte{0x00}, v1.CommerceCoverMaxBytes)...)

	for _, tc := range []struct {
		name     string
		filename string
		ext      string
		data     []byte
		wantCode codes.Code
	}{
		{name: "tampered webp riff", filename: "bad-riff.webp", ext: "webp", data: badWebP, wantCode: codes.InvalidArgument},
		{name: "svg disguised as png", filename: "fake.png", ext: "png", data: []byte("<svg xmlns='http://www.w3.org/2000/svg'/>"), wantCode: codes.InvalidArgument},
		{name: "oversized png", filename: "huge.png", ext: "png", data: oversized, wantCode: codes.FailedPrecondition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := "shop/20261211/" + tc.name + "." + tc.ext
			mockS3.PutObjectDirect("blade", key, tc.data, "image/"+tc.ext)
			row := model.Attach{
				ID:                 snowflake.NextID(),
				TenantID:           "shop",
				Name:               key,
				OriginalName:       tc.filename,
				Extension:          tc.ext,
				AttachSize:         int64(len(tc.data)),
				ContentType:        "image/" + tc.ext,
				StorageFingerprint: fp,
				Status:             1,
			}
			require.NoError(t, s.svcCtx.DB.WithContext(actor).Create(&row).Error)

			mockS3.ResetCounts()
			_, err := s.ValidateCommerceCover(ctx, &v1.RegisterCommerceAssetRequest{AttachId: row.ID.Int64()})
			require.Equal(t, tc.wantCode, status.Code(err))
			require.Zero(t, mockS3.FullGetCount(), "非法封面拒绝路径也不得发起全量 GET")
		})
	}

	// 已注册为 commerce_private 的附件禁止作为公开封面使用。
	privateFile := directUploadTestFile(t, s, actor, "", "private.png", sampleCover(t), "image/png", "")
	_, err := s.RegisterCommerceAsset(ctx, &v1.RegisterCommerceAssetRequest{AttachId: privateFile.GetId()})
	require.NoError(t, err)
	_, err = s.ValidateCommerceCover(ctx, &v1.RegisterCommerceAssetRequest{AttachId: privateFile.GetId()})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}
