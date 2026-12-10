// Package handler 提供资源文件内容读取，支持登录身份或短期对象签名。
package handler

import (
	"bytes"
	"mime"
	"net/http"
	"strings"
	"time"

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
)

func handleFileContent(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if svcCtx.ResourceClient == nil {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.ServiceUnavailable, errResourceUnavailable))
			return
		}
		download := strings.TrimSpace(r.URL.Query().Get("download"))
		forceDownload := download == "1" || strings.EqualFold(download, "true")
		disposition := ""
		if forceDownload {
			disposition = "attachment"
		}
		out, err := svcCtx.ResourceClient.GetFile(ctx, &resourcev1.GetFileRequest{
			ObjectKey:   r.URL.Query().Get("key"),
			Expires:     parseQueryInt64(r, "expires", 0),
			Signature:   r.URL.Query().Get("signature"),
			Disposition: disposition,
		}, grpc.MaxCallRecvMsgSize(int(oss.DefaultMaxFileSize)+4096))
		if err != nil {
			response.ResultResponse(ctx, w, nil, err)
			return
		}
		contentType := resolveResponseContentType(out.ContentType, out.Content)
		if forceDownload || !isInlineMediaContentType(contentType) {
			w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": out.OriginalName}))
		}
		w.Header().Set("Content-Type", contentType)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; sandbox")
		w.Header().Set("Cache-Control", "private, no-store")
		http.ServeContent(w, r, out.OriginalName, time.Time{}, bytes.NewReader(out.Content))
	}
}

func resolveResponseContentType(rawType string, content []byte) string {
	mediaType := strings.ToLower(strings.TrimSpace(rawType))
	if parsed, _, err := mime.ParseMediaType(rawType); err == nil {
		mediaType = strings.ToLower(strings.TrimSpace(parsed))
	}
	switch mediaType {
	case "application/pdf":
		if bytes.HasPrefix(content, []byte("%PDF-")) {
			return "application/pdf"
		}
	case "image/jpeg", "image/png", "image/gif", "image/webp":
		if http.DetectContentType(content) == mediaType {
			return mediaType
		}
	default:
		if strings.HasPrefix(mediaType, "video/") && strings.HasPrefix(http.DetectContentType(content), "video/") {
			return mediaType
		}
	}
	return "application/octet-stream"
}

func isInlineMediaContentType(contentType string) bool {
	return strings.HasPrefix(contentType, "image/") || strings.HasPrefix(contentType, "video/")
}
