// Package svc 维护系统微服务的全局依赖与上下文。
package svc

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/logpipeline"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/redis"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/config"
	sysmail "github.com/go-blade/services/system/internal/mail"
	"github.com/go-blade/services/system/internal/model"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	maxLogTenantIDRunes    = 12
	maxLogServiceNameRunes = 64
	maxLogAccountRunes     = 254
	maxLogMethodRunes      = 16
	maxLogPathRunes        = 255
	maxLogQueryParamsRunes = 1024
	maxLogClientIPRunes    = 64
	maxLogTraceIDRunes     = 64
	maxLogErrorTypeRunes   = 64
)

var svcLogger = logger.Component("system.svc")

type errorLogTableState struct {
	db     *gorm.DB
	exists bool
}

// ServiceContext 存放系统微服务的 GORM 数据库、Redis、参数与领域缓存、受管设置授权配置、事务发件箱转发器与消息队列 Broker 依赖。
type ServiceContext struct {
	Config                 config.Config
	DB                     *gorm.DB
	Redis                  *zeroredis.Redis
	MQBroker               mq.Broker
	ParamCache             *cache.Cache[string]
	RBACActorCache         *cache.Cache[RBACActorSnapshot]
	DeptTreeCache          *cache.Cache[[]model.Dept]
	PlatformMenusCache     *cache.Cache[PlatformExclusiveMenus]
	TenantActiveCache      *cache.Cache[bool]
	OutboxRelay            *mq.OutboxRelay
	outboxRunner           *mq.OutboxRelayRunner
	RuntimeSettingCacheTTL time.Duration
	RuntimeSettingCallers  map[string]pkgrpc.ServiceCallerPolicy
	MailKeyring            *sysmail.Keyring
	MailService            *sysmail.Service
	errorLogTable          atomic.Pointer[errorLogTableState]
}

// WithDB 浅拷贝 ServiceContext 并替换 DB 为指定事务会话，复用其余共享客户端与缓存实例。
func (s *ServiceContext) WithDB(tx *gorm.DB) *ServiceContext {
	if s == nil {
		return &ServiceContext{DB: tx}
	}
	return &ServiceContext{
		Config:                 s.Config,
		DB:                     tx,
		Redis:                  s.Redis,
		MQBroker:               s.MQBroker,
		ParamCache:             s.ParamCache,
		RBACActorCache:         s.RBACActorCache,
		DeptTreeCache:          s.DeptTreeCache,
		PlatformMenusCache:     s.PlatformMenusCache,
		TenantActiveCache:      s.TenantActiveCache,
		OutboxRelay:            s.OutboxRelay,
		outboxRunner:           s.outboxRunner,
		RuntimeSettingCacheTTL: s.RuntimeSettingCacheTTL,
		RuntimeSettingCallers:  s.RuntimeSettingCallers,
		MailKeyring:            s.MailKeyring,
		MailService:            s.MailService,
	}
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

	paramCache := NewParamCache(rds)
	rbacActorCache := NewRBACActorCache(rds)
	deptTreeCache := NewDeptTreeCache(rds)
	platformMenusCache := NewPlatformMenusCache(rds)
	tenantActiveCache := NewTenantActiveCache(rds)

	svcCtx := &ServiceContext{
		Config:                 c,
		DB:                     db,
		Redis:                  rds,
		MQBroker:               broker,
		ParamCache:             paramCache,
		RBACActorCache:         rbacActorCache,
		DeptTreeCache:          deptTreeCache,
		PlatformMenusCache:     platformMenusCache,
		TenantActiveCache:      tenantActiveCache,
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

func normalizeLogTimestamp(ts time.Time) time.Time {
	if ts.IsZero() {
		return time.Now().UTC()
	}
	return ts.UTC()
}

func (s *ServiceContext) hasErrorLogTable() bool {
	if s == nil || s.DB == nil {
		return false
	}
	db := s.DB
	if cached := s.errorLogTable.Load(); cached != nil && cached.db == db {
		return cached.exists
	}
	exists := db.Migrator().HasTable(&model.ErrorLog{})
	s.errorLogTable.Store(&errorLogTableState{db: db, exists: exists})
	return exists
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
			svcLogger.Error(ctx, "decode audit log message failed",
				logger.Event("system.audit_consumer.decode_failed"),
				logger.String("msg_id", msg.ID),
				logger.Err(err),
			)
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
		tenantID = logpipeline.TruncateRunes(tenantID, maxLogTenantIDRunes)
		createdAt := normalizeLogTimestamp(entry.CreatedAt)

		record := model.AuditLog{
			ID:          id,
			TenantID:    tenantID,
			ServiceName: logpipeline.TruncateRunes(entry.ServiceName, maxLogServiceNameRunes),
			UserID:      entry.UserID,
			Account:     logpipeline.TruncateRunes(entry.Account, maxLogAccountRunes),
			Method:      logpipeline.TruncateRunes(entry.Method, maxLogMethodRunes),
			Path:        logpipeline.TruncateRunes(entry.Path, maxLogPathRunes),
			QueryParams: logpipeline.TruncateRunes(entry.Query, maxLogQueryParamsRunes),
			RequestBody: entry.RequestBody,
			StatusCode:  entry.StatusCode,
			DurationMs:  entry.DurationMs,
			ClientIP:    logpipeline.TruncateRunes(entry.ClientIP, maxLogClientIPRunes),
			TraceID:     logpipeline.TruncateRunes(entry.TraceID, maxLogTraceIDRunes),
			CreatedAt:   createdAt,
		}

		writeCtx := tenant.WithTenant(ctx, tenantID)
		if err := s.DB.WithContext(writeCtx).
			Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "id"}}, DoNothing: true}).
			Create(&record).Error; err != nil {
			svcLogger.Error(ctx, "persist audit log failed",
				logger.Event("system.audit_consumer.persist_failed"),
				logger.Int64("log_id", record.ID.Int64()),
				logger.Err(err),
			)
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
	// 启动阶段若 DB 已就绪且存在 blade_log_error 表则预先缓存，避免消费热路径逐条执行 HasTable 元数据查询；
	// 若 DB 在测试环境中后置注入或尚未建表，则由 hasErrorLogTable 按 *gorm.DB 实例延迟探测并缓存。
	if s.DB != nil && s.DB.Migrator().HasTable(&model.ErrorLog{}) {
		s.errorLogTable.Store(&errorLogTableState{db: s.DB, exists: true})
	}
	_ = s.MQBroker.Subscribe(errorlog.ErrorLogEventTopic, func(ctx context.Context, msg mq.Message) error {
		if !s.hasErrorLogTable() {
			return nil
		}
		var entry errorlog.Entry
		if err := msg.DecodeJSON(&entry); err != nil {
			svcLogger.Error(ctx, "decode error log message failed",
				logger.Event("system.errorlog_consumer.decode_failed"),
				logger.String("msg_id", msg.ID),
				logger.Err(err),
			)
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
		tenantID = logpipeline.TruncateRunes(tenantID, maxLogTenantIDRunes)
		createdAt := normalizeLogTimestamp(entry.CreatedAt)

		record := model.ErrorLog{
			ID:          id,
			TenantID:    tenantID,
			ServiceName: logpipeline.TruncateRunes(entry.ServiceName, maxLogServiceNameRunes),
			UserID:      entry.UserID,
			Account:     logpipeline.TruncateRunes(entry.Account, maxLogAccountRunes),
			Method:      logpipeline.TruncateRunes(entry.Method, maxLogMethodRunes),
			Path:        logpipeline.TruncateRunes(entry.Path, maxLogPathRunes),
			QueryParams: logpipeline.TruncateRunes(entry.Query, maxLogQueryParamsRunes),
			RequestBody: entry.RequestBody,
			StatusCode:  entry.StatusCode,
			ErrorType:   logpipeline.TruncateRunes(entry.ErrorType, maxLogErrorTypeRunes),
			ErrorMsg:    entry.ErrorMsg,
			StackTrace:  entry.StackTrace,
			ClientIP:    logpipeline.TruncateRunes(entry.ClientIP, maxLogClientIPRunes),
			TraceID:     logpipeline.TruncateRunes(entry.TraceID, maxLogTraceIDRunes),
			CreatedAt:   createdAt,
		}

		writeCtx := tenant.WithTenant(ctx, tenantID)
		if err := s.DB.WithContext(writeCtx).
			Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "id"}}, DoNothing: true}).
			Create(&record).Error; err != nil {
			svcLogger.Error(ctx, "persist error log failed",
				logger.Event("system.errorlog_consumer.persist_failed"),
				logger.Int64("log_id", record.ID.Int64()),
				logger.Err(err),
			)
			return err
		}
		return nil
	}, mq.WithGroup("service-system-errorlog"))
}
