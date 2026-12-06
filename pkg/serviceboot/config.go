package serviceboot

import (
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/rpc"
)

// RPCServiceConfig 封装后端 RPC 微服务通用的监听、持久化、缓存与消息队列配置。
// 服务配置结构体可通过匿名嵌入复用字段与基础 Validate() 钩子，保持既有 YAML 键路径零变化。
type RPCServiceConfig struct {
	// RpcServer gRPC 服务端监听配置。
	RpcServer rpc.ServerConfig `json:"rpcServer,optional"`
	// Redis 分布式缓存、限流与会话黑名单连接配置（可选）。
	Redis redis.Config `json:"redis,optional"`
	// DB 业务数据库连接配置（可选）。
	DB database.Config `json:"db,optional"`
	// MQ 消息队列与事务发件箱配置（可选）。
	MQ mq.Config `json:"mq,optional"`
}

// Validate 校验标准后端服务的基础数据库配置；业务服务可在外层 Config.Validate 中按需扩展。
func (c RPCServiceConfig) Validate() error {
	return c.DB.Validate()
}
