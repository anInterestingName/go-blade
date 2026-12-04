// Package testkit 提供系统管理微服务 (service-system) 的进程内嵌入式测试装配器，供跨服务全栈 E2E 测试复用。
package testkit

import (
	"time"

	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/services/system/internal/config"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/server"
	"github.com/go-blade/services/system/internal/svc"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
)

// NewEmbeddedSystemServer 使用指定的共享 GORM 数据库与 MQ Broker 构造真实的 SystemServiceServer 实例，
// 自动迁移全部系统管理表模型并挂载 "blade.audit.api" 异步审计日志落库消费者。
func NewEmbeddedSystemServer(db *gorm.DB, broker mq.Broker) (systemv1.SystemServiceServer, error) {
	if db != nil {
		err := db.AutoMigrate(
			&model.Tenant{},
			&model.Role{},
			&model.Dept{},
			&model.User{},
			&model.Menu{},
			&model.RoleMenu{},
			&model.Dict{},
			&model.AuditLog{},
			&model.ErrorLog{},
			&model.Param{},
			&model.Post{},
			&model.Region{},
			&model.UsualLog{},
			&model.TopMenu{},
			&model.TopMenuSetting{},
			&model.Attach{},
			&model.TagCategory{},
			&model.Tag{},
			&mq.OutboxRecord{},
		)
		if err != nil {
			return nil, err
		}
	}
	c := config.Config{LegacyUserIdentity: true}
	if broker == nil {
		enabled := false
		c.MQ.Enabled = &enabled
	}
	ctx := svc.NewServiceContext(c, broker)
	ctx.DB = db
	return server.NewSystemServer(ctx), nil
}

// NewSystemServerForExistingSchema 装配已由测试迁移建立的独立数据库，不执行AutoMigrate或DDL。
func NewSystemServerForExistingSchema(db *gorm.DB, broker ...mq.Broker) systemv1.SystemServiceServer {
	ctx := &svc.ServiceContext{DB: db}
	if len(broker) > 0 {
		ctx.MQBroker = broker[0]
		ctx.RegisterAuditLogConsumer()
	}
	return server.NewSystemServer(ctx)
}

// SystemRuntimeSettingsServer 组合 System 基础服务与 SettingsService 受管配置服务端契约，供跨服务集成测试挂载。
type SystemRuntimeSettingsServer interface {
	systemv1.SystemServiceServer
	settingsv1.SettingsServiceServer
}

// RuntimeSettingsServerOptions 定义构造支持受管配置的 System 测试服务实例所需依赖。
type RuntimeSettingsServerOptions struct {
	// DB 共享 MySQL 数据库连接（须已挂载所需插件）。
	DB *gorm.DB
	// Redis 共享 Redis 缓存连接，用于验证多副本失效与读缓存。
	Redis *zeroredis.Redis
	// Callers 允许调用 GetRuntimeSetting 的内网服务凭证与命名空间策略表。
	Callers map[string]rpc.ServiceCallerPolicy
	// CacheTTL 运行期缓存过期时间（受服务端 30 秒上限约束）。
	CacheTTL time.Duration
	// ExtraDefinitions 除默认注册表外额外登记的设置声明。
	ExtraDefinitions []settings.Definition
}

// NewSystemServerWithSettings 构造启用共享 Redis 缓存、策略鉴权与多命名空间注册表的真实 System gRPC 服务端（不执行 DDL）。
func NewSystemServerWithSettings(opts RuntimeSettingsServerOptions) (SystemRuntimeSettingsServer, error) {
	defs := append(server.DefaultSettingsRegistry().Definitions(), opts.ExtraDefinitions...)
	reg, err := settings.NewRegistry(defs...)
	if err != nil {
		return nil, err
	}
	svcCtx := &svc.ServiceContext{
		DB:    opts.DB,
		Redis: opts.Redis,
	}
	return server.NewSystemServer(
		svcCtx,
		server.WithSettingsRegistry(reg),
		server.WithSettingsCallers(opts.Callers),
		server.WithSettingsCacheTTL(opts.CacheTTL),
	), nil
}
