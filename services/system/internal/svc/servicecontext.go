// Package svc 维护系统微服务的全局依赖与上下文。
package svc

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"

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
	defaultLogConsumerWorkers = 8
	maxLogTenantIDRunes       = 12
	maxLogServiceNameRunes    = 64
	maxLogAccountRunes        = 254
	maxLogMethodRunes         = 16
	maxLogPathRunes           = 255
	maxLogQueryParamsRunes    = 1024
	maxLogClientIPRunes       = 64
	maxLogTraceIDRunes        = 64
	maxLogErrorTypeRunes      = 64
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
	RegionTreeCache        *cache.Cache[[]*systemv1.RegionInfo]
	PlatformMenusCache     *cache.Cache[PlatformExclusiveMenus]
	TenantActiveCache      *cache.Cache[bool]
	OutboxRelay            *mq.OutboxRelay
	outboxRunner           *mq.OutboxRelayRunner
	RuntimeSettingCacheTTL time.Duration
	RuntimeSettingCallers  map[string]pkgrpc.ServiceCallerPolicy
	MailKeyring            *sysmail.Keyring
	MailService            *sysmail.Service
	errorLogTable          atomic.Pointer[errorLogTableState]
	auditLogBatcher        atomic.Pointer[logBatcher[model.AuditLog]]
	errorLogBatcher        atomic.Pointer[logBatcher[model.ErrorLog]]
}

// WithDB 浅拷贝 ServiceContext 并替换 DB 为指定事务会话；
// 为防止短生命周期事务句柄（如 REPEATABLE READ）进入共享缓存 Singleflight 造成回滚连坐或旧快照脏回填，事务克隆体显式置空全部共享缓存字段。
func (s *ServiceContext) WithDB(tx *gorm.DB) *ServiceContext {
	if s == nil {
		return &ServiceContext{DB: tx}
	}
	return &ServiceContext{
		Config:                 s.Config,
		DB:                     tx,
		Redis:                  s.Redis,
		MQBroker:               s.MQBroker,
		ParamCache:             nil,
		RBACActorCache:         nil,
		DeptTreeCache:          nil,
		RegionTreeCache:        nil,
		PlatformMenusCache:     nil,
		TenantActiveCache:      nil,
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
	regionTreeCache := NewRegionTreeCache(rds)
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
		RegionTreeCache:        regionTreeCache,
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

func normalizeLogTenantID(ctx context.Context, entryTenantID string) string {
	tenantID := strings.TrimSpace(entryTenantID)
	if tenantID == "" {
		tenantID = tenant.FromTenant(ctx)
	}
	tenantID = logpipeline.TruncateRunes(tenantID, maxLogTenantIDRunes)
	if tenantID == "" {
		tenantID = tenant.DefaultTenantID
	}
	return tenantID
}

func sanitizeLogString(s string) string {
	if s == "" {
		return ""
	}
	if strings.ContainsRune(s, '\x00') {
		s = strings.ReplaceAll(s, "\x00", "")
	}
	return strings.ToValidUTF8(s, "")
}

func sanitizeAuditLogRecord(rec model.AuditLog) model.AuditLog {
	rec.TenantID = sanitizeLogString(rec.TenantID)
	rec.ServiceName = sanitizeLogString(rec.ServiceName)
	rec.Account = sanitizeLogString(rec.Account)
	rec.Method = sanitizeLogString(rec.Method)
	rec.Path = sanitizeLogString(rec.Path)
	rec.QueryParams = sanitizeLogString(rec.QueryParams)
	rec.RequestBody = sanitizeLogString(rec.RequestBody)
	rec.ClientIP = sanitizeLogString(rec.ClientIP)
	rec.TraceID = sanitizeLogString(rec.TraceID)
	return rec
}

func sanitizeErrorLogRecord(rec model.ErrorLog) model.ErrorLog {
	rec.TenantID = sanitizeLogString(rec.TenantID)
	rec.ServiceName = sanitizeLogString(rec.ServiceName)
	rec.Account = sanitizeLogString(rec.Account)
	rec.Method = sanitizeLogString(rec.Method)
	rec.Path = sanitizeLogString(rec.Path)
	rec.QueryParams = sanitizeLogString(rec.QueryParams)
	rec.RequestBody = sanitizeLogString(rec.RequestBody)
	rec.ErrorType = sanitizeLogString(rec.ErrorType)
	rec.ErrorMsg = sanitizeLogString(rec.ErrorMsg)
	rec.StackTrace = sanitizeLogString(rec.StackTrace)
	rec.ClientIP = sanitizeLogString(rec.ClientIP)
	rec.TraceID = sanitizeLogString(rec.TraceID)
	return rec
}

func deduplicateAuditLogs(records []model.AuditLog) ([]model.AuditLog, []int) {
	origToUnique := make([]int, len(records))
	if len(records) == 0 {
		return nil, origToUnique
	}
	seen := make(map[snowflake.ID]int, len(records))
	out := make([]model.AuditLog, 0, len(records))
	for i, rec := range records {
		rec = sanitizeAuditLogRecord(rec)
		if idx, ok := seen[rec.ID]; ok {
			origToUnique[i] = idx
			continue
		}
		idx := len(out)
		seen[rec.ID] = idx
		origToUnique[i] = idx
		out = append(out, rec)
	}
	return out, origToUnique
}

func deduplicateErrorLogs(records []model.ErrorLog) ([]model.ErrorLog, []int) {
	origToUnique := make([]int, len(records))
	if len(records) == 0 {
		return nil, origToUnique
	}
	seen := make(map[snowflake.ID]int, len(records))
	out := make([]model.ErrorLog, 0, len(records))
	for i, rec := range records {
		rec = sanitizeErrorLogRecord(rec)
		if idx, ok := seen[rec.ID]; ok {
			origToUnique[i] = idx
			continue
		}
		idx := len(out)
		seen[rec.ID] = idx
		origToUnique[i] = idx
		out = append(out, rec)
	}
	return out, origToUnique
}

// persistBatchWithPoisonIsolation 先尝试整批入库；若整体失败则通过二分拆批精准隔离毒丸记录，
// 确保同批健康日志正常落库并允许 XAck，仅毒丸索引收到非 nil 错误。
func persistBatchWithPoisonIsolation[T any](
	ctx context.Context,
	unique []T,
	origToUnique []int,
	insertFn func([]T) error,
) []error {
	origErrs := make([]error, len(origToUnique))
	if len(unique) == 0 {
		return origErrs
	}

	uniqueErrs := make([]error, len(unique))
	consecutiveLeafFails := 0
	var abortedErr error

	var runSplit func(start, end int)
	runSplit = func(start, end int) {
		if start >= end {
			return
		}
		if abortedErr != nil {
			for i := start; i < end; i++ {
				uniqueErrs[i] = abortedErr
			}
			return
		}
		err := insertFn(unique[start:end])
		if err == nil {
			consecutiveLeafFails = 0
			return
		}
		if end-start == 1 || ctx.Err() != nil {
			for i := start; i < end; i++ {
				uniqueErrs[i] = err
			}
			if end-start == 1 {
				consecutiveLeafFails++
				// 若连续 3 条单条写入均失败，判定为 DB 整体故障而非零星毒丸，提前中止拆分避免放大 DB 压力。
				if consecutiveLeafFails >= 3 {
					abortedErr = err
				}
			}
			return
		}
		mid := start + (end-start)/2
		runSplit(start, mid)
		runSplit(mid, end)
	}

	runSplit(0, len(unique))
	for origIdx, uIdx := range origToUnique {
		origErrs[origIdx] = uniqueErrs[uIdx]
	}
	return origErrs
}

func (s *ServiceContext) persistAuditLogBatch(ctx context.Context, records []model.AuditLog) []error {
	errs := make([]error, len(records))
	if s == nil || s.DB == nil || len(records) == 0 {
		return errs
	}
	unique, origToUnique := deduplicateAuditLogs(records)
	writeCtx := tenant.WithCrossTenant(ctx)
	errs = persistBatchWithPoisonIsolation(writeCtx, unique, origToUnique, func(batch []model.AuditLog) error {
		return s.DB.WithContext(writeCtx).
			Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "id"}}, DoNothing: true}).
			CreateInBatches(&batch, len(batch)).Error
	})
	var firstErr error
	var failedCount int
	for _, err := range errs {
		if err != nil {
			failedCount++
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	if firstErr != nil {
		svcLogger.Error(ctx, "persist audit log batch failed",
			logger.Event("system.audit_consumer.persist_failed"),
			logger.Int("batch_size", len(unique)),
			logger.Int("failed_count", failedCount),
			logger.Int64("first_log_id", unique[0].ID.Int64()),
			logger.Err(firstErr),
		)
	}
	return errs
}

func (s *ServiceContext) persistErrorLogBatch(ctx context.Context, records []model.ErrorLog) []error {
	errs := make([]error, len(records))
	if s == nil || s.DB == nil || len(records) == 0 {
		return errs
	}
	unique, origToUnique := deduplicateErrorLogs(records)
	writeCtx := tenant.WithCrossTenant(ctx)
	errs = persistBatchWithPoisonIsolation(writeCtx, unique, origToUnique, func(batch []model.ErrorLog) error {
		return s.DB.WithContext(writeCtx).
			Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "id"}}, DoNothing: true}).
			CreateInBatches(&batch, len(batch)).Error
	})
	var firstErr error
	var failedCount int
	for _, err := range errs {
		if err != nil {
			failedCount++
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	if firstErr != nil {
		svcLogger.Error(ctx, "persist error log batch failed",
			logger.Event("system.errorlog_consumer.persist_failed"),
			logger.Int("batch_size", len(unique)),
			logger.Int("failed_count", failedCount),
			logger.Int64("first_log_id", unique[0].ID.Int64()),
			logger.Err(firstErr),
		)
	}
	return errs
}

// FlushLogConsumers 立即刷盘当前已缓冲的审计与异常日志记录。
func (s *ServiceContext) FlushLogConsumers(ctx context.Context) error {
	if s == nil {
		return nil
	}
	var errs []error
	if b := s.auditLogBatcher.Load(); b != nil {
		if err := b.Flush(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if b := s.errorLogBatcher.Load(); b != nil {
		if err := b.Flush(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// CloseLogConsumers 优雅关闭审计与异常日志微批消费缓冲器，排空所有待落盘日志。
func (s *ServiceContext) CloseLogConsumers(ctx context.Context) error {
	if s == nil {
		return nil
	}
	var errs []error
	if b := s.auditLogBatcher.Load(); b != nil {
		if err := b.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if b := s.errorLogBatcher.Load(); b != nil {
		if err := b.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func decodeAuditLogRecord(ctx context.Context, msg mq.Message) (model.AuditLog, bool) {
	var entry auditlog.Entry
	if err := msg.DecodeJSON(&entry); err != nil {
		svcLogger.Error(ctx, "decode audit log message failed",
			logger.Event("system.audit_consumer.decode_failed"),
			logger.String("msg_id", msg.ID),
			logger.Err(err),
		)
		return model.AuditLog{}, false
	}
	id := entry.ID
	if id == 0 {
		if messageID, err := strconv.ParseInt(msg.ID, 10, 64); err == nil && messageID > 0 {
			id = snowflake.ID(messageID)
		} else {
			id = snowflake.NextID()
		}
	}
	msgCtx := ctx
	if tid := strings.TrimSpace(msg.TenantID); tid != "" {
		msgCtx = tenant.WithTenant(ctx, tid)
	}
	tenantID := normalizeLogTenantID(msgCtx, entry.TenantID)
	createdAt := normalizeLogTimestamp(entry.CreatedAt)
	return sanitizeAuditLogRecord(model.AuditLog{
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
	}), true
}

func decodeErrorLogRecord(ctx context.Context, msg mq.Message) (model.ErrorLog, bool) {
	var entry errorlog.Entry
	if err := msg.DecodeJSON(&entry); err != nil {
		svcLogger.Error(ctx, "decode error log message failed",
			logger.Event("system.errorlog_consumer.decode_failed"),
			logger.String("msg_id", msg.ID),
			logger.Err(err),
		)
		return model.ErrorLog{}, false
	}
	id := entry.ID
	if id == 0 {
		if messageID, err := strconv.ParseInt(msg.ID, 10, 64); err == nil && messageID > 0 {
			id = snowflake.ID(messageID)
		} else {
			id = snowflake.NextID()
		}
	}
	msgCtx := ctx
	if tid := strings.TrimSpace(msg.TenantID); tid != "" {
		msgCtx = tenant.WithTenant(ctx, tid)
	}
	tenantID := normalizeLogTenantID(msgCtx, entry.TenantID)
	createdAt := normalizeLogTimestamp(entry.CreatedAt)
	return sanitizeErrorLogRecord(model.ErrorLog{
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
	}), true
}

// RegisterAuditLogConsumer 在当前 ServiceContext 的 MQBroker 上注册 `"blade.audit.api"` 集群消费者组，
// 异步消费网关及各服务产生的脱敏操作审计日志，优先走 BatchBroker 整批订阅 + 微批落盘至 `blade_log_api` 表。
func (s *ServiceContext) RegisterAuditLogConsumer() {
	if s == nil || s.MQBroker == nil {
		return
	}
	batcher := newLogBatcher[model.AuditLog](defaultLogBatchSize, defaultLogBatchFlushInterval, s.persistAuditLogBatch)
	if old := s.auditLogBatcher.Swap(batcher); old != nil {
		_ = old.Close(context.Background())
	}
	workers := s.logConsumerWorkers()
	if bb, ok := s.MQBroker.(mq.BatchBroker); ok {
		batchHandler := func(ctx context.Context, msgs []mq.Message) []error {
			errs := make([]error, len(msgs))
			if s.DB == nil {
				return errs
			}
			records := make([]model.AuditLog, 0, len(msgs))
			validIdx := make([]int, 0, len(msgs))
			for i, msg := range msgs {
				rec, ok := decodeAuditLogRecord(ctx, msg)
				if !ok {
					continue
				}
				records = append(records, rec)
				validIdx = append(validIdx, i)
			}
			if len(records) == 0 {
				return errs
			}
			recErrs := batcher.SubmitBatch(ctx, records)
			for k, origIdx := range validIdx {
				if k < len(recErrs) {
					errs[origIdx] = recErrs[k]
				}
			}
			return errs
		}
		for i := 0; i < workers; i++ {
			_ = bb.SubscribeBatch(auditlog.AuditEventTopic, batchHandler, mq.WithGroup("service-system-audit"), mq.WithBatchSize(defaultLogBatchSize))
		}
		return
	}
	handler := func(ctx context.Context, msg mq.Message) error {
		if s.DB == nil {
			return nil
		}
		rec, ok := decodeAuditLogRecord(ctx, msg)
		if !ok {
			return nil
		}
		return batcher.Submit(ctx, rec)
	}
	for i := 0; i < workers; i++ {
		_ = s.MQBroker.Subscribe(auditlog.AuditEventTopic, handler, mq.WithGroup("service-system-audit"))
	}
}

// RegisterErrorLogConsumer 在当前 ServiceContext 的 MQBroker 上注册 `"blade.log.error"` 集群消费者组，
// 异步消费网关及各服务上报的系统异常/Panic 日志，优先走 BatchBroker 整批订阅 + 微批落盘至 `blade_log_error` 表。
func (s *ServiceContext) RegisterErrorLogConsumer() {
	if s == nil || s.MQBroker == nil {
		return
	}
	if s.DB != nil && s.DB.Migrator().HasTable(&model.ErrorLog{}) {
		s.errorLogTable.Store(&errorLogTableState{db: s.DB, exists: true})
	}
	batcher := newLogBatcher[model.ErrorLog](defaultLogBatchSize, defaultLogBatchFlushInterval, s.persistErrorLogBatch)
	if old := s.errorLogBatcher.Swap(batcher); old != nil {
		_ = old.Close(context.Background())
	}
	workers := s.logConsumerWorkers()
	if bb, ok := s.MQBroker.(mq.BatchBroker); ok {
		batchHandler := func(ctx context.Context, msgs []mq.Message) []error {
			errs := make([]error, len(msgs))
			if !s.hasErrorLogTable() {
				return errs
			}
			records := make([]model.ErrorLog, 0, len(msgs))
			validIdx := make([]int, 0, len(msgs))
			for i, msg := range msgs {
				rec, ok := decodeErrorLogRecord(ctx, msg)
				if !ok {
					continue
				}
				records = append(records, rec)
				validIdx = append(validIdx, i)
			}
			if len(records) == 0 {
				return errs
			}
			recErrs := batcher.SubmitBatch(ctx, records)
			for k, origIdx := range validIdx {
				if k < len(recErrs) {
					errs[origIdx] = recErrs[k]
				}
			}
			return errs
		}
		for i := 0; i < workers; i++ {
			_ = bb.SubscribeBatch(errorlog.ErrorLogEventTopic, batchHandler, mq.WithGroup("service-system-errorlog"), mq.WithBatchSize(defaultLogBatchSize))
		}
		return
	}
	handler := func(ctx context.Context, msg mq.Message) error {
		if !s.hasErrorLogTable() {
			return nil
		}
		rec, ok := decodeErrorLogRecord(ctx, msg)
		if !ok {
			return nil
		}
		return batcher.Submit(ctx, rec)
	}
	for i := 0; i < workers; i++ {
		_ = s.MQBroker.Subscribe(errorlog.ErrorLogEventTopic, handler, mq.WithGroup("service-system-errorlog"))
	}
}

func (s *ServiceContext) logConsumerWorkers() int {
	if s != nil && s.Config.MQ.Workers > defaultLogConsumerWorkers {
		return s.Config.MQ.Workers
	}
	return defaultLogConsumerWorkers
}
