// Package server 实现资源文件内容的租户身份校验与短期签名读取。
package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/url"
	"strings"

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func fileContentLink(key string) string {
	return "/blade-resource/attach/content?key=" + url.QueryEscape(key)
}

func localSignedLink(key, signedURL string) string {
	parsed, err := url.Parse(signedURL)
	if err != nil {
		return ""
	}
	q := url.Values{}
	q.Set("key", key)
	q.Set("expires", parsed.Query().Get("X-Blade-Expires"))
	q.Set("signature", parsed.Query().Get("X-Blade-Signature"))
	return "/blade-resource/attach/content?" + q.Encode()
}

// GetFile 仅允许当前租户身份或绑定完整对象路径的有效短期签名读取资源。
func (s *ResourceServer) GetFile(ctx context.Context, req *resourcev1.GetFileRequest) (*resourcev1.GetFileResponse, error) {
	if req == nil || req.ObjectKey == "" {
		return nil, status.Error(codes.InvalidArgument, "对象路径不能为空")
	}
	key := req.ObjectKey
	signed := req.Signature != ""
	if signed {
		parts := strings.Split(key, "/")
		if len(parts) != 3 || parts[0] == "" || parts[0] == "." || parts[0] == ".." {
			return nil, status.Error(codes.InvalidArgument, "对象路径无效")
		}
		ctx = tenant.WithTenant(ctx, parts[0])
	} else {
		claims := jwt.FromClaims(ctx)
		if claims == nil || claims.UserID <= 0 || claims.TenantID != tenant.FromTenant(ctx) {
			return nil, status.Error(codes.Unauthenticated, "读取资源需要登录")
		}
	}
	attach, err := s.findAttachment(ctx, key)
	if err != nil {
		return nil, err
	}
	provider, err := s.attachmentProvider(ctx, attach)
	if err != nil {
		return nil, err
	}
	if attach.Purpose == commercePrivate {
		if err := s.verifyCommerceSignature(ctx, attach, req.Expires, req.Signature); err != nil {
			return nil, err
		}
		if _, err := s.localPrivate(ctx, attach); err != nil {
			return nil, err
		}
	}

	if signed && attach.Purpose != commercePrivate {
		local, ok := provider.(*oss.LocalProvider)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "该存储驱动不支持本地签名读取")
		}
		if err := local.VerifyGetSignature(ctx, key, req.Expires, req.Signature); err != nil {
			return nil, mapOssErrorToGRPC(err)
		}
	}

	reader, err := provider.GetObject(ctx, key)
	if err != nil {
		if attach.Purpose == commercePrivate {
			return nil, status.Error(codes.Unavailable, "资料对象暂不可用，请稍后重试")
		}
		return nil, mapOssErrorToGRPC(err)
	}
	defer reader.Close()
	content, err := io.ReadAll(io.LimitReader(reader, oss.DefaultMaxFileSize+1))
	if err != nil || int64(len(content)) > oss.DefaultMaxFileSize {
		return nil, status.Error(codes.Internal, "读取文件失败")
	}
	if attach.Purpose == commercePrivate {
		digest := sha256.Sum256(content)
		if hex.EncodeToString(digest[:]) != attach.ContentSHA256 {
			return nil, status.Error(codes.FailedPrecondition, "资料版本不可用")
		}
	}
	return &resourcev1.GetFileResponse{Content: content, ContentType: attach.ContentType, OriginalName: attach.OriginalName}, nil
}
