package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type stubResourceFileClient struct {
	resourcev1.ResourceServiceClient
	resp *resourcev1.GetFileResponse
}

func (c stubResourceFileClient) GetFile(context.Context, *resourcev1.GetFileRequest, ...grpc.CallOption) (*resourcev1.GetFileResponse, error) {
	return c.resp, nil
}

func TestHandleFileContent_PDFAndXSSDefense(t *testing.T) {
	cases := []struct {
		name            string
		resp            *resourcev1.GetFileResponse
		wantContentType string
		wantAttachment  bool
	}{
		{
			name: "valid pdf keeps application/pdf with attachment and sandbox",
			resp: &resourcev1.GetFileResponse{
				Content:      []byte("%PDF-1.7\n1 0 obj\n<<>>\nendobj\n"),
				ContentType:  "application/pdf",
				OriginalName: "manual.pdf",
			},
			wantContentType: "application/pdf",
			wantAttachment:  true,
		},
		{
			name: "html disguised as pdf downgrades to octet-stream",
			resp: &resourcev1.GetFileResponse{
				Content:      []byte("<html><script>alert(1)</script></html>"),
				ContentType:  "application/pdf",
				OriginalName: "xss.pdf",
			},
			wantContentType: "application/octet-stream",
			wantAttachment:  true,
		},
		{
			name: "legacy text/html downgrades to octet-stream",
			resp: &resourcev1.GetFileResponse{
				Content:      []byte("%PDF-1.7\n"),
				ContentType:  "text/html",
				OriginalName: "legacy.pdf",
			},
			wantContentType: "application/octet-stream",
			wantAttachment:  true,
		},
		{
			name: "svg downgrades to octet-stream with attachment",
			resp: &resourcev1.GetFileResponse{
				Content:      []byte(`<svg xmlns="http://www.w3.org/2000/svg"><script>alert(1)</script></svg>`),
				ContentType:  "image/svg+xml",
				OriginalName: "evil.svg",
			},
			wantContentType: "application/octet-stream",
			wantAttachment:  true,
		},
		{
			name: "valid png serves inline image/png with sandbox",
			resp: &resourcev1.GetFileResponse{
				Content:      []byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D},
				ContentType:  "image/png",
				OriginalName: "avatar.png",
			},
			wantContentType: "image/png",
			wantAttachment:  false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svcCtx := &svc.ServiceContext{
				ResourceClient: stubResourceFileClient{resp: tc.resp},
			}
			req := httptest.NewRequest(http.MethodGet, "/blade-resource/attach/content?key=000000/20261206/1_test", nil)
			rec := httptest.NewRecorder()
			handleFileContent(svcCtx).ServeHTTP(rec, req)

			require.Equal(t, http.StatusOK, rec.Code)
			require.Equal(t, tc.wantContentType, rec.Header().Get("Content-Type"))
			require.Equal(t, "nosniff", rec.Header().Get("X-Content-Type-Options"))
			require.Equal(t, "default-src 'none'; sandbox", rec.Header().Get("Content-Security-Policy"))
			require.Equal(t, "private, no-store", rec.Header().Get("Cache-Control"))
			if tc.wantAttachment {
				require.Contains(t, rec.Header().Get("Content-Disposition"), "attachment")
			} else {
				require.Empty(t, rec.Header().Get("Content-Disposition"))
			}
		})
	}
}
