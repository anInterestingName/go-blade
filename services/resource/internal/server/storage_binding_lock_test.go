package server

import (
	"testing"

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/oss/osstest"
	"github.com/go-blade/services/resource/internal/model"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type capturedResourceLock struct {
	table    string
	strength string
}

// TestDirectUploadAndBindAttachmentStorageUseForShareOnOssConfig 验证 CompleteDirectUpload 与 BindAttachmentStorage 对 blade_oss 仅使用 FOR SHARE 共享锁。
func TestDirectUploadAndBindAttachmentStorageUseForShareOnOssConfig(t *testing.T) {
	s, ctx, mockS3 := storageFixture(t)
	var locks []capturedResourceLock
	require.NoError(t, s.svcCtx.DB.Callback().Query().Before("gorm:query").Register("test:capture_oss_lock", func(tx *gorm.DB) {
		if tx.Statement == nil {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok {
				locks = append(locks, capturedResourceLock{table: tx.Statement.Table, strength: lk.Strength})
			}
		}
	}))

	// 1. 启用独立 MinIO 存储配置后，CompleteDirectUpload 对 blade_oss 使用 SHARE（非 UPDATE）。
	cfg, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category:   "minio",
		OssCode:    "share-lock-store",
		Endpoint:   mockS3.URL(),
		AccessKey:  osstest.DefaultAccessKey,
		SecretKey:  osstest.DefaultSecretKey,
		BucketName: "share-lock-bucket",
	})
	require.NoError(t, err)
	_, err = s.EnableOssConfig(ctx, &resourcev1.EnableOssConfigRequest{Id: cfg.Id})
	require.NoError(t, err)

	locks = nil
	upload := directUploadTestFile(t, s, ctx, "", "configured-share.txt", []byte("configured payload"), "text/plain", "")
	require.Contains(t, locks, capturedResourceLock{table: "blade_oss", strength: "SHARE"})
	require.NotContains(t, locks, capturedResourceLock{table: "blade_oss", strength: "UPDATE"})

	// 2. BindAttachmentStorage 通过 StatObject（0 全量 GET）核验对象，并对 blade_oss 使用 SHARE、仅对 blade_attach 使用 UPDATE。
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.Attach{}).
		Where("id = ?", upload.Id).
		Updates(map[string]any{"storage_config_id": 0, "storage_fingerprint": ""}).Error)

	locks = nil
	mockS3.ResetCounts()
	bound, err := s.BindAttachmentStorage(ctx, &resourcev1.BindAttachmentStorageRequest{
		Id:              upload.Id,
		StorageConfigId: cfg.Id,
	})
	require.NoError(t, err)
	require.Equal(t, cfg.Id, bound.Attach.StorageConfigId)
	require.Zero(t, mockS3.FullGetCount(), "BindAttachmentStorage 应优先使用 StatObject 而非全量 GetObject")
	require.Equal(t, []capturedResourceLock{
		{table: "blade_oss", strength: "SHARE"},
		{table: "blade_attach", strength: "UPDATE"},
	}, locks)
}
