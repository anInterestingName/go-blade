// Package oss_test 验证对象读取、探测、删除与下载签名的租户访问边界。
package oss_test

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/oss/osstest"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
)

// TestProvider_CrossTenantObjectAccessDenied 验证所有允许的 S3/MinIO 存储驱动拒绝访问其他租户的对象。
func TestProvider_CrossTenantObjectAccessDenied(t *testing.T) {
	for _, driver := range []string{oss.DriverS3, oss.DriverMinIO} {
		t.Run(driver, func(t *testing.T) {
			mockS3 := osstest.NewMockS3Server()
			t.Cleanup(mockS3.Close)

			cfg := mockS3.Config("test")
			cfg.Driver = driver
			p, err := oss.NewProvider(cfg)
			require.NoError(t, err)

			owner := tenant.WithTenant(context.Background(), "100001")
			other := tenant.WithTenant(context.Background(), "100002")

			file, err := p.PutObject(owner, "owner.txt", strings.NewReader("owner content"), 13, "text/plain")
			require.NoError(t, err)

			_, err = p.PresignedGetURL(other, file.Name, time.Minute)
			require.Error(t, err)

			if direct, ok := p.(oss.DirectPresigner); ok {
				_, err = direct.PresignedGetURLWithOptions(other, file.Name, time.Minute, oss.PresignGetOptions{
					ResponseContentDisposition: "attachment",
				})
				require.Error(t, err)
			}

			if statter, ok := p.(oss.ObjectStatter); ok {
				_, err = statter.StatObject(other, file.Name)
				require.Error(t, err)

				info, statErr := statter.StatObject(owner, file.Name)
				require.NoError(t, statErr)
				require.Equal(t, int64(13), info.Size)
				require.NotEmpty(t, info.ETag)
			}

			if headReader, ok := p.(oss.ObjectHeadReader); ok {
				_, err = headReader.ReadObjectHead(other, file.Name, 512)
				require.Error(t, err)

				head, headErr := headReader.ReadObjectHead(owner, file.Name, 512)
				require.NoError(t, headErr)
				require.Equal(t, "owner content", string(head))
				require.Equal(t, int64(1), mockS3.RangeGetCount())
				require.Equal(t, int64(0), mockS3.FullGetCount())
			}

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
			require.Equal(t, int64(1), mockS3.FullGetCount())
			require.Equal(t, int64(2), mockS3.GetCount())
		})
	}
}
