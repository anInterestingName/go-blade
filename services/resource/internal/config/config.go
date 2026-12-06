// Package config 定义资源与附件管理微服务的配置模型。
package config

import (
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/serviceboot"
)

// Config 包含 resource 微服务运行所需的全部配置。
type Config struct {
	pkgconfig.BaseServiceConfig
	serviceboot.RPCServiceConfig

	// CommerceDownloadKey 是独立持久Base64 32字节下载签名密钥；为空禁用私有托管。
	CommerceDownloadKey string     `json:"commerceDownloadKey,optional"`
	OSS                 oss.Config `json:"oss,optional"`
}
