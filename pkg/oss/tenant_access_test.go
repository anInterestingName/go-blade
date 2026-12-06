// Package oss_test 验证对象读取、删除与下载签名的租户访问边界。
package oss_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
)

// TestProvider_CrossTenantObjectAccessDenied 验证所有存储驱动拒绝访问其他租户的对象。
func TestProvider_CrossTenantObjectAccessDenied(t *testing.T) {
	for _, driver := range []string{oss.DriverMemory, oss.DriverLocal, oss.DriverS3, oss.DriverMinIO} {
		t.Run(driver, func(t *testing.T) {
			s3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					_, _ = io.WriteString(w, "owner content")
				}
			}))
			t.Cleanup(s3.Close)
			p, err := oss.NewProvider(oss.Config{Driver: driver, BaseDir: t.TempDir(), Endpoint: s3.URL, BucketName: "test", AccessKey: "test", SecretKey: "test-secret", AllowPrivateEndpoint: true})
			require.NoError(t, err)
			owner := tenant.WithTenant(context.Background(), "100001")
			other := tenant.WithTenant(context.Background(), "100002")
			file, err := p.PutObject(owner, "owner.txt", strings.NewReader("owner content"), 13, "text/plain")
			require.NoError(t, err)
			_, err = p.PresignedGetURL(other, file.Name, time.Minute)
			require.Error(t, err)
			r, err := p.GetObject(other, file.Name)
			if r != nil {
				_ = r.Close()
			}
			require.Error(t, err)
			require.Error(t, p.DeleteObject(other, file.Name))
			r, err = p.GetObject(owner, file.Name)
			require.NoError(t, err)
			body, err := io.ReadAll(r)
			_ = r.Close()
			require.NoError(t, err)
			require.Equal(t, "owner content", string(body))
		})
	}
}
