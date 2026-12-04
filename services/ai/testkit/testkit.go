// Package testkit 提供 AI 提示词微服务 (service-ai) 的进程内嵌入式测试装配器，供跨服务全栈集成测试复用。
package testkit

import (
	aiv1 "github.com/go-blade/api/proto/ai/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/services/ai/internal/config"
	"github.com/go-blade/services/ai/internal/model"
	"github.com/go-blade/services/ai/internal/server"
	"github.com/go-blade/services/ai/internal/svc"
	"gorm.io/gorm"
)

// NewEmbeddedAIServer 使用指定的共享 GORM 数据库与 MQ Broker 构造真实的 AIServiceServer 实例并自动迁移提示词主表与版本表。
func NewEmbeddedAIServer(db *gorm.DB, broker mq.Broker, systemClients ...systemv1.SystemServiceClient) (aiv1.AIServiceServer, error) {
	if db != nil {
		if err := db.AutoMigrate(&model.Prompt{}, &model.PromptVersion{}); err != nil {
			return nil, err
		}
	}
	c := config.Config{}
	if broker == nil {
		enabled := false
		c.MQ.Enabled = &enabled
	}
	ctx := svc.NewServiceContext(c, broker)
	ctx.DB = db
	if len(systemClients) > 0 {
		ctx.SystemClient = systemClients[0]
	}
	return server.NewAIServer(ctx), nil
}
