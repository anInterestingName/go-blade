// Package svc 维护协同工作台微服务的全局依赖与上下文。
package svc

import (
	"context"
	"fmt"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/services/desk/internal/report"
	"google.golang.org/grpc"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/redis"
	"github.com/go-blade/services/desk/internal/config"
	"gorm.io/gorm"
)

// ServiceContext 存放协同工作台微服务的 GORM 数据库、Redis、事务发件箱转发器与消息队列 Broker 依赖。
type ServiceContext struct {
	Config       config.Config
	DB           *gorm.DB
	MQBroker     mq.Broker
	OutboxRelay  *mq.OutboxRelay
	outboxRunner *mq.OutboxRelayRunner
	// Reports 托管独立契约的报表域，复用Desk生命周期。
	Reports    *report.Server
	systemConn *grpc.ClientConn
}

// NewServiceContext 初始化 ServiceContext 实例。
func NewServiceContext(c config.Config, customBroker ...mq.Broker) *ServiceContext {
	var db *gorm.DB
	if c.DB.Driver != "" || c.DB.DSN != "" {
		var err error
		db, err = database.InitGorm(c.DB)
		if err != nil {
			panic(fmt.Sprintf("init database failed: %v", err))
		}
	}

	if c.Redis.IsEnabled() {
		if _, err := redis.InitRedis(c.Redis); err != nil {
			panic(fmt.Sprintf("init desk redis failed: %v", err))
		}
	}

	mqCfg := c.MQ
	if mqCfg.ServiceName == "" {
		mqCfg.ServiceName = "service-desk"
	}
	broker, mqErr := mq.NewOptionalBroker(mqCfg, customBroker...)
	if mqErr != nil {
		panic(fmt.Sprintf("init desk mq broker failed: %v", mqErr))
	}

	svcCtx := &ServiceContext{
		Config:   c,
		DB:       db,
		MQBroker: broker,
	}
	svcCtx.StartOutboxRelay(context.Background())
	reports := &report.Server{DB: db, Enabled: c.Report.Enabled, Engine: report.NewEngine(c.Report)}
	if c.Upstreams.System.Target != "" {
		conn, err := pkgrpc.DialUpstream(c.Upstreams.System)
		if err != nil {
			panic(fmt.Sprintf("dial system: %v", err))
		}
		svcCtx.systemConn = conn
		reports.System = systemv1.NewSystemServiceClient(conn)
	}
	svcCtx.Reports = reports
	return svcCtx
}

// SystemConn 返回已装配的 System 微服务 gRPC 连接（未配置时为 nil），供报表与通知中台复用。
func (s *ServiceContext) SystemConn() *grpc.ClientConn {
	if s == nil {
		return nil
	}
	return s.systemConn
}

// CloseReportDependencies 关闭报表依赖的System连接。
func (s *ServiceContext) CloseReportDependencies() {
	if s.systemConn != nil {
		_ = s.systemConn.Close()
	}
}

const deskOutboxLockKey = "blade:mq:outbox:relay:desk:lock"

func (s *ServiceContext) ensureOutboxRunner() *mq.OutboxRelayRunner {
	if s == nil || s.DB == nil || s.MQBroker == nil {
		return nil
	}
	if s.outboxRunner == nil {
		s.outboxRunner = mq.NewOutboxRelayRunner(s.DB, s.MQBroker, deskOutboxLockKey)
	}
	return s.outboxRunner
}

// StartOutboxRelay 当 DB 与 MQBroker 均就绪时，初始化并启动 Desk 服务的本地事务发件箱后台投递协程。
func (s *ServiceContext) StartOutboxRelay(ctx context.Context) {
	runner := s.ensureOutboxRunner()
	if runner == nil {
		return
	}
	runner.Start(ctx)
	s.OutboxRelay = runner.Relay()
}

// StopOutboxRelay 优雅停止 Desk 服务的后台 OutboxRelay 轮询协程。
func (s *ServiceContext) StopOutboxRelay() {
	if s == nil || s.outboxRunner == nil {
		return
	}
	s.outboxRunner.Stop()
	s.OutboxRelay = nil
}

// FlushOutboxOnce 立即尝试投递 Desk 服务积压的事务发件箱消息。
func (s *ServiceContext) FlushOutboxOnce(ctx context.Context) {
	if runner := s.ensureOutboxRunner(); runner != nil {
		runner.FlushOnce(ctx)
	}
}
