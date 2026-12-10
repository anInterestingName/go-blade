// Package svc 维护 AI 提示词管理与渲染微服务的全局运行时依赖。
package svc

import (
	"fmt"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"google.golang.org/grpc"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/mq"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/services/ai/internal/config"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
)

// ServiceContext 存放 AI 微服务的配置、GORM 数据库连接、可选 Redis 与 MQ Broker。
type ServiceContext struct {
	Config   config.Config
	DB       *gorm.DB
	Redis    *zeroredis.Redis
	MQBroker mq.Broker
	// SystemClient 通过契约查询当前身份、权限及数据范围，禁止读取其他服务业务表。
	SystemClient systemv1.SystemServiceClient
	systemConn   *grpc.ClientConn
}

// NewServiceContext 根据配置初始化 AI 微服务依赖上下文。
func NewServiceContext(c config.Config, customBroker ...mq.Broker) *ServiceContext {
	if c.Prompt.MaxFixedLength <= 0 {
		c.Prompt.MaxFixedLength = 32768
	}
	if c.Prompt.MaxUserTemplateLength <= 0 {
		c.Prompt.MaxUserTemplateLength = 32768
	}
	if c.Prompt.MaxVariableCount <= 0 {
		c.Prompt.MaxVariableCount = 100
	}
	if c.Prompt.MaxRenderedLength <= 0 {
		c.Prompt.MaxRenderedLength = 131072
	}

	var db *gorm.DB
	if c.DB.Driver != "" || c.DB.DSN != "" {
		var err error
		db, err = database.InitGorm(c.DB)
		if err != nil {
			panic(fmt.Sprintf("init ai database failed: %v", err))
		}
	}

	var rds *zeroredis.Redis
	if c.Redis.IsEnabled() {
		var err error
		rds, err = pkgredis.InitRedis(c.Redis)
		if err != nil {
			panic(fmt.Sprintf("init ai redis failed: %v", err))
		}
	}

	mqCfg := c.MQ
	if mqCfg.ServiceName == "" {
		mqCfg.ServiceName = "service-ai"
	}
	broker, mqErr := mq.NewOptionalBroker(mqCfg, customBroker...)
	if mqErr != nil {
		panic(fmt.Sprintf("init ai mq broker failed: %v", mqErr))
	}

	svcCtx := &ServiceContext{
		Config:   c,
		DB:       db,
		Redis:    rds,
		MQBroker: broker,
	}
	if c.Upstreams.System.Target != "" {
		conn, err := pkgrpc.DialUpstream(c.Upstreams.System)
		if err != nil {
			panic(fmt.Sprintf("dial system service failed: %v", err))
		}
		svcCtx.systemConn = conn
		svcCtx.SystemClient = systemv1.NewSystemServiceClient(conn)
	}
	return svcCtx
}

// Close 关闭 AI 服务持有的系统 RPC 连接。
func (s *ServiceContext) Close() {
	if s.systemConn != nil {
		_ = s.systemConn.Close()
	}
}
