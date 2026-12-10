// Package server 实现资源文件内容的租户身份校验与短期签名读取。
package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/url"
	"os"
	"strings"

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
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
	pq := parsed.Query()
	q := url.Values{}
	q.Set("key", key)
	q.Set("expires", pq.Get("X-Blade-Expires"))
	q.Set("signature", pq.Get("X-Blade-Signature"))
	if dl := pq.Get("download"); dl != "" {
		q.Set("download", dl)
	}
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
		if _, err := jwt.RequireTenantClaims(ctx); err != nil {
			return nil, err
		}
	}
	attach, err := s.findAttachment(ctx, key)
	if err != nil {
		return nil, err
	}

	var provider oss.Provider
	if attach.Purpose == commercePrivate {
		attach.ContentSHA256 = strings.TrimSpace(attach.ContentSHA256)
		if err := s.verifyCommerceSignature(ctx, attach, req.Expires, req.Signature); err != nil {
			return nil, err
		}
		if !isValidSHA256Hex(attach.ContentSHA256) {
			return nil, status.Error(codes.FailedPrecondition, "资料版本不可用")
		}
		// 单次查询 blade_oss 并完成私有本地存储驱动校验，避免重复查库。
		provider, _, err = s.localPrivateWithConfigDB(ctx, s.svcCtx.DB, attach)
		if err != nil {
			return nil, err
		}
	} else {
		provider, err = s.attachmentProvider(ctx, attach)
		if err != nil {
			return nil, err
		}
		if signed {
			local, ok := provider.(*oss.LocalProvider)
			if !ok {
				return nil, status.Error(codes.InvalidArgument, "该存储驱动不支持本地签名读取")
			}
			if err := local.VerifyGetSignatureWithDisposition(ctx, key, req.Expires, req.Signature, req.GetDisposition()); err != nil {
				return nil, xerr.ToGrpcError(err)
			}
		}
	}

	reader, err := provider.GetObject(ctx, key)
	if err != nil {
		if attach.Purpose == commercePrivate {
			return nil, status.Error(codes.Unavailable, "资料对象暂不可用，请稍后重试")
		}
		return nil, xerr.ToGrpcError(err)
	}
	defer reader.Close()

	sizeHint, statSize, hasStat := inspectReaderSize(reader, attach.AttachSize)
	if sizeHint > oss.DefaultMaxFileSize {
		return nil, status.Error(codes.Internal, "读取文件失败")
	}
	if attach.Purpose == commercePrivate && attach.AttachSize > 0 && hasStat && statSize != attach.AttachSize {
		return nil, status.Error(codes.FailedPrecondition, "资料版本不可用")
	}

	content, err := readBoundedWithHint(reader, oss.DefaultMaxFileSize, sizeHint, hasStat)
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

func inspectReaderSize(reader io.Reader, fallbackSize int64) (sizeHint int64, statSize int64, hasStat bool) {
	if f, ok := reader.(*os.File); ok {
		if info, err := f.Stat(); err == nil && info.Mode().IsRegular() {
			s := info.Size()
			return s, s, true
		}
	}
	return fallbackSize, 0, false
}

// readBoundedWithHint 基于已知大小提示一次性分配目标切片，避免 io.ReadAll 在大文件下载时的多轮倍增拷贝。
func readBoundedWithHint(r io.Reader, maxSize, sizeHint int64, exactZero bool) ([]byte, error) {
	if maxSize <= 0 {
		maxSize = oss.DefaultMaxFileSize
	}
	if sizeHint > maxSize {
		return nil, status.Error(codes.Internal, "读取文件失败")
	}
	if sizeHint == 0 && exactZero {
		var probe [1]byte
		probeN, probeErr := io.ReadAtLeast(r, probe[:], 1)
		if probeN == 0 && probeErr == io.EOF {
			return []byte{}, nil
		}
		if probeErr != nil && probeErr != io.EOF {
			return nil, probeErr
		}
		var rest bytes.Buffer
		rest.Write(probe[:probeN])
		if _, err := rest.ReadFrom(io.LimitReader(r, maxSize)); err != nil {
			return nil, err
		}
		return rest.Bytes(), nil
	}
	if sizeHint <= 0 {
		return io.ReadAll(io.LimitReader(r, maxSize+1))
	}
	buf := make([]byte, sizeHint)
	n := 0
	for n < len(buf) {
		readN, err := r.Read(buf[n:])
		n += readN
		if err == io.EOF {
			return buf[:n], nil
		}
		if err != nil {
			return nil, err
		}
	}
	var probe [1]byte
	probeN, probeErr := io.ReadAtLeast(r, probe[:], 1)
	if probeN == 0 && probeErr == io.EOF {
		return buf, nil
	}
	if probeErr != nil && probeErr != io.EOF {
		return nil, probeErr
	}
	var rest bytes.Buffer
	rest.Write(probe[:probeN])
	remaining := maxSize + 1 - int64(n) - int64(probeN)
	if remaining > 0 {
		if _, err := rest.ReadFrom(io.LimitReader(r, remaining)); err != nil {
			return nil, err
		}
	}
	out := make([]byte, n+rest.Len())
	copy(out, buf)
	copy(out[n:], rest.Bytes())
	return out, nil
}
