// Package testkit 提供资源与附件管理微服务 (service-resource) 的进程内嵌入式测试装配器，供跨服务全栈 E2E 测试复用。
package testkit

import (
	"sync"

	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/oss/osstest"
	"github.com/go-blade/services/resource/internal/config"
	"github.com/go-blade/services/resource/internal/model"
	"github.com/go-blade/services/resource/internal/server"
	"github.com/go-blade/services/resource/internal/svc"
	"gorm.io/gorm"
)

var (
	sharedMockS3Once sync.Once
	sharedMockS3     *osstest.MockS3Server
)

func defaultMockS3() *osstest.MockS3Server {
	sharedMockS3Once.Do(func() {
		sharedMockS3 = osstest.NewMockS3Server()
	})
	return sharedMockS3
}

// NewEmbeddedResourceServer 使用指定的共享 GORM 数据库、MQ Broker 与进程内 Mock S3 构造真实的 ResourceServiceServer 实例，并自动迁移附件、上传会话与 OSS 配置表模型。
func NewEmbeddedResourceServer(db *gorm.DB, broker mq.Broker) (resourcev1.ResourceServiceServer, error) {
	return NewEmbeddedResourceServerWithOSS(db, broker, defaultMockS3().Config(osstest.DefaultBucket))
}

// NewEmbeddedResourceServerWithMockS3 创建隔离的内存 Mock S3 实例并构造嵌入式 ResourceServiceServer，调用方负责在测试结束时调用 mockS3.Close。
func NewEmbeddedResourceServerWithMockS3(db *gorm.DB, broker mq.Broker) (resourcev1.ResourceServiceServer, *osstest.MockS3Server, error) {
	mockS3 := osstest.NewMockS3Server()
	srv, err := NewEmbeddedResourceServerWithOSS(db, broker, mockS3.Config(osstest.DefaultBucket))
	if err != nil {
		mockS3.Close()
		return nil, nil, err
	}
	return srv, mockS3, nil
}

// NewEmbeddedResourceServerWithOSS 允许自定义 OSS 基础配置（例如测试环境中启用 AllowPrivateEndpoint 联调独立 Mock S3，或留空以测试无默认存储模式）。
func NewEmbeddedResourceServerWithOSS(db *gorm.DB, broker mq.Broker, ossCfg oss.Config) (resourcev1.ResourceServiceServer, error) {
	if db != nil && db.Dialector != nil && db.Dialector.Name() != "postgres" {
		if err := db.AutoMigrate(&model.Attach{}, &model.OssConfig{}, &model.AttachUploadSession{}); err != nil {
			return nil, err
		}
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
