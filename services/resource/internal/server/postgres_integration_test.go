//go:build integration

// Package server 验证 PostgreSQL 上的 S3/MinIO 存储竞争和私有下载。
package server

import (
	"path/filepath"
	"testing"

	v1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/oss/osstest"
	"github.com/stretchr/testify/require"
)

// TestPostgreSQLResourceStorage 验证默认存储切换和售后访问边界。
func TestPostgreSQLResourceStorage(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	t.Run("历史附件沿用原存储", func(t *testing.T) {
		s, ctx, mockS3 := storageFixtureForDB(t, testkit.PostgreSQLDatabase(t, dir))
		exerciseStorageSwitch(t, s, ctx, mockS3)
	})
	t.Run("购买后下载", func(t *testing.T) {
		s, cfg, mockS3 := privateResourceForDB(t, testkit.PostgreSQLDatabase(t, dir))
		exerciseCommercePrivateResource(t, s, cfg, mockS3)
	})
	t.Run("并行启用默认配置", func(t *testing.T) {
		db := testkit.PostgreSQLDatabase(t, dir)
		s, ctx, mockS3 := storageFixtureForDB(t, db)
		replica := NewResourceServer(s.svcCtx)
		start, results := make(chan struct{}), make(chan error, 2)
		for i, srv := range []*ResourceServer{s, replica} {
			code := []string{"first", "second"}[i]
			cfg, err := s.SaveOssConfig(ctx, &v1.SaveOssConfigRequest{
				Category:   "minio",
				OssCode:    code,
				Endpoint:   mockS3.URL(),
				AccessKey:  osstest.DefaultAccessKey,
				SecretKey:  osstest.DefaultSecretKey,
				BucketName: "pg-" + code,
			})
			require.NoError(t, err)
			go func() {
				<-start
				_, err := srv.EnableOssConfig(ctx, &v1.EnableOssConfigRequest{Id: cfg.Id})
				results <- err
			}()
		}
		close(start)
		for range cap(results) {
			require.NoError(t, <-results)
		}
		out, err := s.ListOssConfigs(ctx, &v1.ListOssConfigsRequest{})
		require.NoError(t, err)
		require.Len(t, out.GetRecords(), 2)
		active := 0
		for _, row := range out.GetRecords() {
			if row.GetStatus() == 2 {
				active++
			}
		}
		require.Equal(t, 1, active)
	})
}
