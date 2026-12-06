// Package svc 维护系统微服务的全局依赖与上下文。
package svc

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/redis"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/config"
	sysmail "github.com/go-blade/services/system/internal/mail"
	"github.com/go-blade/services/system/internal/model"
	"github.com/zeromicro/go-zero/core/logx"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ServiceContext 存放系统微服务的 GORM 数据库、Redis、参数缓存、受管设置授权配置、事务发件箱转发器与消息队列 Broker 依赖。
type ServiceContext struct {
	Config                 config.Config
	DB                     *gorm.DB
	Redis                  *zeroredis.Redis
	MQBroker               mq.Broker
	ParamCache             *cache.Cache[string]
	OutboxRelay            *mq.OutboxRelay
	outboxRunner           *mq.OutboxRelayRunner
	RuntimeSettingCacheTTL time.Duration
	RuntimeSettingCallers  map[string]pkgrpc.ServiceCallerPolicy
	MailKeyring            *sysmail.Keyring
	MailService            *sysmail.Service
}

// NewServiceContext 初始化 ServiceContext 实例并挂载审计日志 MQ 消费者。
func NewServiceContext(c config.Config, customBroker ...mq.Broker) *ServiceContext {
	if err := c.Validate(); err != nil {
		panic(fmt.Sprintf("validate system config failed: %v", err))
	}

	var db *gorm.DB
	if c.DB.Driver != "" || c.DB.DSN != "" {
		var err error
		db, err = database.InitGorm(c.DB)
		if err != nil {
			panic(fmt.Sprintf("init database failed: %v", err))
		}
	}

	var rds *zeroredis.Redis
	if c.Redis.IsEnabled() {
		var err error
		rds, err = redis.InitRedis(c.Redis)
		if err != nil {
			panic(fmt.Sprintf("init system redis failed: %v", err))
		}
	}

	settingCacheTTL, settingCallers, err := c.ResolveRuntimeSettings()
	if err != nil {
		panic(fmt.Sprintf("init system runtime settings failed: %v", err))
	}

	mailKeyring, err := sysmail.LoadKeyringFromConfig(c.Mail)
	if err != nil {
		panic(fmt.Sprintf("init system mail keyring failed: %v", err))
	}
	var mailRedis sysmail.RedisStore
	if rds != nil {
		mailRedis = rds
	}
	mailService := sysmail.NewService(sysmail.ServiceOptions{
		DB:      db,
		Redis:   mailRedis,
		Keyring: mailKeyring,
		Config:  c.Mail,
	})

	mqCfg := c.MQ
	if mqCfg.ServiceName == "" {
		mqCfg.ServiceName = "service-system"
	}
	broker, mqErr := mq.NewOptionalBroker(mqCfg, customBroker...)
	if mqErr != nil {
		panic(fmt.Sprintf("init system mq broker failed: %v", mqErr))
	}

	paramCache := cache.NewCache[string](cache.Options{
		Prefix:     "blade:system:param:",
		DefaultTTL: 10 * time.Minute,
	})

	svcCtx := &ServiceContext{
		Config:                 c,
		DB:                     db,
		Redis:                  rds,
		MQBroker:               broker,
		ParamCache:             paramCache,
		RuntimeSettingCacheTTL: settingCacheTTL,
		RuntimeSettingCallers:  settingCallers,
		MailKeyring:            mailKeyring,
		MailService:            mailService,
	}

	svcCtx.RegisterAuditLogConsumer()
	svcCtx.RegisterErrorLogConsumer()
	svcCtx.StartOutboxRelay(context.Background())
	return svcCtx
}

const systemOutboxLockKey = "blade:mq:outbox:relay:system:lock"

func (s *ServiceContext) ensureOutboxRunner() *mq.OutboxRelayRunner {
	if s == nil || s.DB == nil || s.MQBroker == nil {
		return nil
	}
	if s.outboxRunner == nil {
		s.outboxRunner = mq.NewOutboxRelayRunner(s.DB, s.MQBroker, systemOutboxLockKey)
	}
	return s.outboxRunner
}

// StartOutboxRelay 当 DB 与 MQBroker 均就绪时，初始化并启动 System 服务的本地事务发件箱后台投递协程。
func (s *ServiceContext) StartOutboxRelay(ctx context.Context) {
	runner := s.ensureOutboxRunner()
	if runner == nil {
		return
	}
	runner.Start(ctx)
	s.OutboxRelay = runner.Relay()
}

// StopOutboxRelay 优雅停止 System 服务的后台 OutboxRelay 轮询协程。
func (s *ServiceContext) StopOutboxRelay() {
	if s == nil || s.outboxRunner == nil {
		return
	}
	s.outboxRunner.Stop()
	s.OutboxRelay = nil
}

// FlushOutboxOnce 立即尝试投递 System 服务积压的事务发件箱消息。
func (s *ServiceContext) FlushOutboxOnce(ctx context.Context) {
	if runner := s.ensureOutboxRunner(); runner != nil {
		runner.FlushOnce(ctx)
	}
}

// RegisterAuditLogConsumer 在当前 ServiceContext 的 MQBroker 上注册 `"blade.audit.api"` 集群消费者组，
// 异步消费网关及各服务产生的脱敏操作审计日志并持久化落盘至 `blade_log_api` 表。
func (s *ServiceContext) RegisterAuditLogConsumer() {
	if s == nil || s.MQBroker == nil {
		return
	}
	_ = s.MQBroker.Subscribe(auditlog.AuditEventTopic, func(ctx context.Context, msg mq.Message) error {
		if s.DB == nil {
			return nil
		}
		var entry auditlog.Entry
		if err := msg.DecodeJSON(&entry); err != nil {
			logx.WithContext(ctx).Errorf("[system-audit] decode audit log message failed: %v", err)
			return nil
		}

		id := entry.ID
		if id == 0 {
			if messageID, err := strconv.ParseInt(msg.ID, 10, 64); err == nil && messageID > 0 {
				id = snowflake.ID(messageID)
			} else {
				id = snowflake.NextID()
			}
		}
		tenantID := strings.TrimSpace(entry.TenantID)
		if tenantID == "" {
			tenantID = tenant.FromTenant(ctx)
		}
		createdAt := entry.CreatedAt
		if createdAt.IsZero() {
			createdAt = time.Now()
		}

		record := model.AuditLog{
			ID:          id,
			TenantID:    tenantID,
			ServiceName: entry.ServiceName,
			UserID:      entry.UserID,
			Account:     entry.Account,
			Method:      entry.Method,
			Path:        entry.Path,
			QueryParams: entry.Query,
			RequestBody: entry.RequestBody,
			StatusCode:  entry.StatusCode,
			DurationMs:  entry.DurationMs,
			ClientIP:    entry.ClientIP,
			TraceID:     entry.TraceID,
			CreatedAt:   createdAt,
		}

		writeCtx := tenant.WithTenant(ctx, tenantID)
		if err := s.DB.WithContext(writeCtx).
			Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "id"}}, DoNothing: true}).
			Create(&record).Error; err != nil {
			logx.WithContext(ctx).Errorf("[system-audit] persist audit log %d failed: %v", record.ID, err)
			return err
		}
		return nil
	}, mq.WithGroup("service-system-audit"))
}

// RegisterErrorLogConsumer 在当前 ServiceContext 的 MQBroker 上注册 `"blade.log.error"` 集群消费者组，
// 异步消费网关及各服务上报的系统异常/Panic 日志并持久化落盘至 `blade_log_error` 表。
func (s *ServiceContext) RegisterErrorLogConsumer() {
	if s == nil || s.MQBroker == nil {
		return
	}
	_ = s.MQBroker.Subscribe(errorlog.ErrorLogEventTopic, func(ctx context.Context, msg mq.Message) error {
		if s.DB == nil || !s.DB.Migrator().HasTable(&model.ErrorLog{}) {
			return nil
		}
		var entry errorlog.Entry
		if err := msg.DecodeJSON(&entry); err != nil {
			logx.WithContext(ctx).Errorf("[system-errorlog] decode error log message failed: %v", err)
			return nil
		}

		id := entry.ID
		if id == 0 {
			if messageID, err := strconv.ParseInt(msg.ID, 10, 64); err == nil && messageID > 0 {
				id = snowflake.ID(messageID)
			} else {
				id = snowflake.NextID()
			}
		}
		tenantID := strings.TrimSpace(entry.TenantID)
		if tenantID == "" {
			tenantID = tenant.FromTenant(ctx)
		}
		createdAt := entry.CreatedAt
		if createdAt.IsZero() {
			createdAt = time.Now()
		}

		record := model.ErrorLog{
			ID:          id,
			TenantID:    tenantID,
			ServiceName: entry.ServiceName,
			UserID:      entry.UserID,
			Account:     entry.Account,
			Method:      entry.Method,
			Path:        entry.Path,
			QueryParams: entry.Query,
			RequestBody: entry.RequestBody,
			StatusCode:  entry.StatusCode,
			ErrorType:   entry.ErrorType,
			ErrorMsg:    entry.ErrorMsg,
			StackTrace:  entry.StackTrace,
			ClientIP:    entry.ClientIP,
			TraceID:     entry.TraceID,
			CreatedAt:   createdAt,
		}

		writeCtx := tenant.WithTenant(ctx, tenantID)
		if err := s.DB.WithContext(writeCtx).
			Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "id"}}, DoNothing: true}).
			Create(&record).Error; err != nil {
			logx.WithContext(ctx).Errorf("[system-errorlog] persist error log %d failed: %v", record.ID, err)
			return err
		}
		return nil
	}, mq.WithGroup("service-system-errorlog"))
}
