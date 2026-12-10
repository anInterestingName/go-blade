// Package testkit 提供资源与附件管理微服务 (service-resource) 的进程内嵌入式测试装配器，供跨服务全栈 E2E 测试复用。
package testkit

import (
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/services/resource/internal/config"
	"github.com/go-blade/services/resource/internal/model"
	"github.com/go-blade/services/resource/internal/server"
	"github.com/go-blade/services/resource/internal/svc"
	"gorm.io/gorm"
)

// NewEmbeddedResourceServer 使用指定的共享 GORM 数据库与 MQ Broker 构造真实的 ResourceServiceServer 实例并自动迁移附件、上传会话与 OSS 配置表模型。
func NewEmbeddedResourceServer(db *gorm.DB, broker mq.Broker) (resourcev1.ResourceServiceServer, error) {
	return NewEmbeddedResourceServerWithOSS(db, broker, oss.Config{
		Driver: oss.DriverMemory,
	})
}

// NewEmbeddedResourceServerWithOSS 允许自定义 OSS 基础配置（例如测试环境中启用 AllowPrivateEndpoint 联调本地 Mock S3）。
func NewEmbeddedResourceServerWithOSS(db *gorm.DB, broker mq.Broker, ossCfg oss.Config) (resourcev1.ResourceServiceServer, error) {
	if db != nil && db.Dialector != nil && db.Dialector.Name() != "postgres" {
		if err := db.AutoMigrate(&model.Attach{}, &model.OssConfig{}, &model.AttachUploadSession{}); err != nil {
			return nil, err
		}
	}
	if ossCfg.Driver == "" {
		ossCfg.Driver = oss.DriverMemory
	}
	c := config.Config{
		CryptoMasterKey: "testkit-resource-crypto-master-key",
		OSS:             ossCfg,
	}
	if broker == nil {
		enabled := false
		c.MQ.Enabled = &enabled
	}
	ctx := svc.NewServiceContext(c, broker)
	ctx.DB = db
	return server.NewResourceServer(ctx), nil
}
