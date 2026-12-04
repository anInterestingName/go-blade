// Package server 验证商城封面上传和读取的租户与内容边界。
package server

import (
	"bytes"
	"encoding/base64"
	"image"
	"image/png"
	"testing"

	v1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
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

// TestCommerceCover 验证封面冻结、格式拒绝和同租户读取。
func TestCommerceCover(t *testing.T) {
	s, _ := privateResource(t)
	ctx := commerceIdentity(resourceActor())
	content := sampleCover(t)
	webp, err := base64.StdEncoding.DecodeString("UklGRiIAAABXRUJQVlA4IBYAAAAwAQCdASoBAAEADsD+JaQAA3AAAAAA")
	require.NoError(t, err)
	for _, tc := range []struct {
		name, kind string
		data       []byte
	}{{"cover.png", "image/png", content}, {"cover.webp", "image/webp", webp}} {
		up, err := s.PutCommerceCover(ctx, &v1.PutCommerceCoverRequest{Filename: tc.name, Content: tc.data})
		require.NoError(t, err, tc.name)
		var row model.Attach
		require.NoError(t, s.svcCtx.DB.WithContext(ctx).Where("id = ?", up.GetAttachId()).Take(&row).Error)
		require.Equal(t, publicCover, row.Purpose)
		request := &v1.RegisterCommerceAssetRequest{AttachId: up.GetAttachId()}
		got, err := s.GetCommerceCover(ctx, request)
		require.NoError(t, err)
		require.Equal(t, tc.kind, got.ContentType)
		require.Equal(t, tc.data, got.Content)
		other := tenant.WithTenant(t.Context(), "other")
		other = jwt.WithClaims(other, &jwt.BladeClaims{TenantID: "other", UserID: 8})
		other = metadata.NewIncomingContext(other, metadata.Pairs(rpc.MetadataTenantID, "other", rpc.MetadataUserID, "8"))
		_, err = s.GetCommerceCover(other, request)
		require.Equal(t, codes.NotFound, status.Code(err))
		require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.Attach{}).Where("id = ?", up.GetAttachId()).Update("is_deleted", 1).Error)
		_, err = s.GetCommerceCover(ctx, request)
		require.Equal(t, codes.NotFound, status.Code(err))
	}
	for _, request := range []*v1.PutCommerceCoverRequest{
		{Filename: "cover.svg", Content: content},
		{Filename: "cover.png", Content: []byte("<svg/>")},
		{Filename: "cover.jpeg", Content: content},
		{Filename: "cover.png", Content: append(append([]byte{}, content...), make([]byte, v1.CommerceCoverMaxBytes)...)},
	} {
		_, err := s.PutCommerceCover(ctx, request)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	}
	file, err := s.PutFile(resourceActor(), &v1.PutFileRequest{OriginalFilename: "private.png", Content: content})
	require.NoError(t, err)
	private := &v1.RegisterCommerceAssetRequest{AttachId: file.GetAttach().GetId()}
	_, err = s.GetCommerceCover(ctx, private)
	require.Equal(t, codes.NotFound, status.Code(err))
	_, err = s.RegisterCommerceAsset(ctx, private)
	require.NoError(t, err)
	_, err = s.GetCommerceCover(ctx, private)
	require.Equal(t, codes.NotFound, status.Code(err))
	_, err = s.ValidateCommerceCover(ctx, private)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}
