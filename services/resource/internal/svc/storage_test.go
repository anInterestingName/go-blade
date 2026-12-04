// Package svc 验证错误存储配置不能被静默替换为临时内存存储。
package svc

import (
	"testing"

	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/services/resource/internal/config"
	"github.com/stretchr/testify/require"
)

// TestInvalidDefaultStorageDoesNotFallback 验证默认存储驱动错误使服务启动失败，避免成功上传到错误位置。
func TestInvalidDefaultStorageDoesNotFallback(t *testing.T) {
	c := config.Config{OSS: oss.Config{Driver: "invalid-storage-driver"}}
	require.Panics(t, func() { NewServiceContext(c) })
}
