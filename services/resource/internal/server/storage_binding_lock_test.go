package server

import (
	"path/filepath"
	"testing"

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/services/resource/internal/model"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type capturedResourceLock struct {
	table    string
	strength string
}

// TestPutFileAndBindAttachmentStorageUseForShareOnOssConfig 验证 putFile 与 BindAttachmentStorage 对 blade_oss 仅使用 FOR SHARE 共享锁。
func TestPutFileAndBindAttachmentStorageUseForShareOnOssConfig(t *testing.T) {
	s, ctx := storageFixture(t)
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

	// 1. 默认存储路径下 putFile 对 blade_oss 使用 SHARE（非 UPDATE）。
	locks = nil
	_, err := s.PutFile(ctx, &resourcev1.PutFileRequest{
		OriginalFilename: "default-share.txt",
		Content:          []byte("default payload"),
	})
	require.NoError(t, err)
	require.Contains(t, locks, capturedResourceLock{table: "blade_oss", strength: "SHARE"})
	require.NotContains(t, locks, capturedResourceLock{table: "blade_oss", strength: "UPDATE"})

	// 2. 启用独立存储配置后 putFile 对 blade_oss 使用 SHARE（非 UPDATE）。
	cfg, err := s.SaveOssConfig(ctx, &resourcev1.SaveOssConfigRequest{
		Category:  "local",
		OssCode:   "share-lock-store",
		BaseDir:   filepath.Join(s.svcCtx.Config.OSS.BaseDir, "share-lock-store"),
		SecretKey: "fixture-signing-key",
	})
	require.NoError(t, err)
	_, err = s.EnableOssConfig(ctx, &resourcev1.EnableOssConfigRequest{Id: cfg.Id})
	require.NoError(t, err)

	locks = nil
	upload, err := s.PutFile(ctx, &resourcev1.PutFileRequest{
		OriginalFilename: "configured-share.txt",
		Content:          []byte("configured payload"),
	})
	require.NoError(t, err)
	require.Equal(t, []capturedResourceLock{{table: "blade_oss", strength: "SHARE"}}, locks)

	// 3. BindAttachmentStorage 对 blade_oss 使用 SHARE 校验指纹，仅对 blade_attach 使用 UPDATE。
	require.NoError(t, s.svcCtx.DB.WithContext(ctx).Model(&model.Attach{}).
		Where("id = ?", upload.Attach.Id).
		Updates(map[string]any{"storage_config_id": 0, "storage_fingerprint": ""}).Error)

	locks = nil
	bound, err := s.BindAttachmentStorage(ctx, &resourcev1.BindAttachmentStorageRequest{
		Id:              upload.Attach.Id,
		StorageConfigId: cfg.Id,
	})
	require.NoError(t, err)
	require.Equal(t, cfg.Id, bound.Attach.StorageConfigId)
	require.Equal(t, []capturedResourceLock{
		{table: "blade_oss", strength: "SHARE"},
		{table: "blade_attach", strength: "UPDATE"},
	}, locks)
}
