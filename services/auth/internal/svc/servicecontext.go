// Package svc 维护认证微服务的运行时上下文与依赖组件。
package svc

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/api/events"
	mailv1 "github.com/go-blade/api/proto/mail/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/mq"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/hydra"
	"github.com/go-blade/services/auth/internal/mail"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
)

// ServiceContext 认证服务的上下文依赖结构体。
type ServiceContext struct {
	// SessionClock 为浏览器会话边界测试注入时钟；生产缺省使用 time.Now。
	SessionClock   func() time.Time
	Config         config.Config
	JWTHandler     *jwt.JWTHandler
	TokenValidator jwt.TokenValidator
	Redis          *redis.Redis
	DB             *gorm.DB
	HydraClient    hydra.AdminClient
	// ClientAdmin 提供协议客户端管理能力，与登录 challenge 适配分离。
	ClientAdmin hydra.ClientAdmin
	// SystemClient 每次客户端管理操作实时复核账号和权限。
	SystemClient systemv1.SystemServiceClient
	// SettingsRPC 调用 System 托管的 settings.v1.SettingsService 读取运行时开关与租户安全策略。
	SettingsRPC settingsv1.SettingsServiceClient
	// SettingsClient 封装类型化布尔受管设置客户端，复用 SettingsRPC。
	SettingsClient *settings.Client
	// LoginFailures 维护当前 ServiceContext 隔离的进程内登录失败计数存储（Redis 故障时兜底）。
	LoginFailures *LoginFailureStore
	// EmailConfigCache 缓存 GetEmailLoginConfig 租户配置快照（纯 L2 Redis 共享缓存，20s TTL）。
	EmailConfigCache *cache.Cache[EmailLoginConfigSnapshot]
	// MailClient 调用 System 托管的 mail.v1.MailService 执行动态发信与运行时就绪探测。
	MailClient mailv1.MailServiceClient
	// MailSender 只在接入 MailService 或显式启用本地邮箱功能时配置，测试可注入隔离收件箱。
	MailSender mail.Sender
	// MailQueue 有界后台投递器，避免公开接口通过SMTP耗时泄露绑定状态。
	MailQueue *mail.Dispatcher
	// MQBroker 可选消息队列，用于跨副本广播 blade.auth.session.revoked 踢线事件（绝不携带 Token 明文）。
	MQBroker   mq.Broker
	systemConn *grpc.ClientConn
}

// NewServiceContext 根据配置初始化 ServiceContext 实例（支持可选注入自定义 mq.Broker）。
func NewServiceContext(c config.Config, customBroker ...mq.Broker) *ServiceContext {
	accessExpire := time.Duration(c.Auth.AccessExpire) * time.Second
	if accessExpire <= 0 {
		accessExpire = 24 * time.Hour
	}
	refreshExpire := time.Duration(c.Auth.RefreshExpire) * time.Second
	if refreshExpire <= 0 {
		refreshExpire = 7 * 24 * time.Hour
	}

	jwtHandler, err := jwt.NewJWTHandler(c.Auth.AccessSecret, accessExpire, refreshExpire, c.Auth.Issuer)
	if err != nil {
		panic(err)
	}

	var rds *redis.Redis
	if c.Redis.IsEnabled() {
		var redisErr error
		rds, redisErr = pkgredis.InitRedis(c.Redis)
		if redisErr != nil {
			panic(fmt.Sprintf("init auth redis failed: %v", redisErr))
		}
	}

	var db *gorm.DB
	if c.DB.Driver != "" || c.DB.DSN != "" {
		var err error
		db, err = database.InitGorm(c.DB)
		if err != nil {
			panic(fmt.Sprintf("init database failed: %v", err))
		}
	}

	var hydraClient hydra.AdminClient
	if c.Auth.HydraAdminURL != "" {
		hydraClient = hydra.NewHTTPAdminClient(c.Auth.HydraAdminURL)
	}

	var validators []jwt.TokenValidator
	if c.Auth.JWKSURL != "" {
		validators = append(validators, jwt.NewJWKSAccessValidator(c.Auth.JWKSURL, c.Auth.JWKSIssuer, c.Auth.JWKSAudience, time.Hour))
	}
	validators = append(validators, jwtHandler)
	tokenValidator := jwt.NewCompositeValidator(validators...)

	var broker mq.Broker
	if len(customBroker) > 0 || c.MQ.Driver != "" || c.Redis.IsEnabled() {
		mqCfg := c.MQ
		if mqCfg.ServiceName == "" {
			mqCfg.ServiceName = "service-auth"
		}
		if b, mqErr := mq.NewOptionalBroker(mqCfg, customBroker...); mqErr != nil {
			logger.Component("auth.svc").Warn(context.Background(), "init auth mq broker failed",
				logger.Event("auth.mq.init_failed"),
				logger.Err(mqErr),
			)
		} else {
			broker = b
		}
	}

	result := &ServiceContext{
		Config:           c,
		JWTHandler:       jwtHandler,
		TokenValidator:   tokenValidator,
		Redis:            rds,
		DB:               db,
		HydraClient:      hydraClient,
		LoginFailures:    NewLoginFailureStore(),
		EmailConfigCache: NewEmailConfigCache(rds),
		MQBroker:         broker,
	}
	if c.Auth.HydraAdminURL != "" {
		result.ClientAdmin = hydra.NewHTTPAdminClient(c.Auth.HydraAdminURL)
	}
	if c.Upstreams.System.Target != "" {
		conn, err := pkgrpc.DialUpstream(c.Upstreams.System)
		if err != nil {
			panic(fmt.Sprintf("dial system: %v", err))
		}
		result.systemConn = conn
		result.SystemClient = systemv1.NewSystemServiceClient(conn)
		result.UseMailClient(mailv1.NewMailServiceClient(conn))
		result.UseSettingsClient(settingsv1.NewSettingsServiceClient(conn))
	} else if c.Email.Enabled && c.Email.Validate() == nil {
		result.MailSender = &mail.SMTPSender{Config: c.Email}
		result.MailQueue = mail.NewDispatcher(result.MailSender)
	}
	return result
}

// UseMailClient 注入 MailServiceClient 并装配基于 SystemSender 的有界内存投递队列。
// 传入 nil 时会安全排空并清空动态发信装配，便于测试或回退本地发送器。
func (s *ServiceContext) UseMailClient(client mailv1.MailServiceClient) {
	if s.MailQueue != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = s.MailQueue.Close(ctx)
		cancel()
	}
	s.MailClient = client
	if client == nil {
		s.MailSender = nil
		s.MailQueue = nil
		return
	}
	s.MailSender = mail.NewSystemSender(client)
	s.MailQueue = mail.NewDispatcher(s.MailSender)
}

var (
	fallbackLoginFailureStore = NewLoginFailureStore()
	fallbackEmailConfigCache  = NewEmailConfigCache(nil)
	emailConfigCacheByRedis   sync.Map
	userAuthCacheByRedis      sync.Map
)

type userAuthCacheInvalidators struct {
	systemRBAC        *cache.Cache[struct{}]
	gatewayUserIDCard *cache.Cache[struct{}]
}

func getUserAuthCacheInvalidators(rds *redis.Redis) userAuthCacheInvalidators {
	if existing, ok := userAuthCacheByRedis.Load(rds); ok {
		return existing.(userAuthCacheInvalidators)
	}
	created := userAuthCacheInvalidators{
		systemRBAC: cache.NewCache[struct{}](cache.Options{
			Service:            "system",
			Domain:             "rbac",
			Namespace:          "system:rbac",
			EnableGlobalEpoch:  true,
			DisableLocalMemory: true,
			LocalL1TTL:         0,
			Remote:             rds,
		}),
		gatewayUserIDCard: cache.NewCache[struct{}](cache.Options{
			Service:            "gateway",
			Domain:             "user_id",
			Namespace:          "gateway:user_identity",
			EnableGlobalEpoch:  true,
			DisableLocalMemory: true,
			LocalL1TTL:         0,
			Remote:             rds,
		}),
	}
	actual, _ := userAuthCacheByRedis.LoadOrStore(rds, created)
	return actual.(userAuthCacheInvalidators)
}

// InvalidateUserAuthCaches 主动失效共享 Redis L2 中 System(system:rbac) 与 Gateway(gateway:user_id) 的单用户身份缓存。
// 架构契约：service-auth 当前不装配 MQBroker，因此改绑邮箱等用户身份变更直接精准失效共享 Redis 中的上述两域缓存，不经 MQ 事件广播。
func (s *ServiceContext) InvalidateUserAuthCaches(ctx context.Context, tenantID string, userID int64) {
	if s == nil || s.Redis == nil || userID <= 0 {
		return
	}
	tid := strings.TrimSpace(tenantID)
	if tid == "" {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	invCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()

	uid := strconv.FormatInt(userID, 10)
	invalidators := getUserAuthCacheInvalidators(s.Redis)
	if err := invalidators.systemRBAC.InvalidateKeyInScope(invCtx, tid, uid); err != nil {
		logger.Component("auth.svc").Warn(invCtx, "invalidate system rbac cache after email bind failed",
			logger.Event("auth.cache.invalidate_failed"),
			logger.String("domain", "system:rbac"),
			logger.String(logger.FieldTenantID, tid),
			logger.Int64("user_id", userID),
			logger.Err(err),
		)
	}
	if err := invalidators.gatewayUserIDCard.InvalidateKeyInScope(invCtx, tid, uid); err != nil {
		logger.Component("auth.svc").Warn(invCtx, "invalidate gateway user identity cache after email bind failed",
			logger.Event("auth.cache.invalidate_failed"),
			logger.String("domain", "gateway:user_id"),
			logger.String(logger.FieldTenantID, tid),
			logger.Int64("user_id", userID),
			logger.Err(err),
		)
	}
}

const (
	emailLoginConfigCacheTTL      = 20 * time.Second
	emailLoginConfigMaxValueBytes = 2 * 1024
)

// EmailLoginConfigSnapshot 表示按租户缓存的公开邮箱登录与找回密码配置快照。
type EmailLoginConfigSnapshot struct {
	Enabled              bool `json:"enabled"`
	PasswordResetEnabled bool `json:"password_reset_enabled"`
}

// NewEmailConfigCache 构造基于 pkg/cache 的纯 L2 邮箱登录配置缓存（禁用进程内 L1 与负缓存）。
func NewEmailConfigCache(rds *redis.Redis) *cache.Cache[EmailLoginConfigSnapshot] {
	var remote cache.RemoteStore
	if rds != nil {
		remote = rds
	}
	return cache.NewCache[EmailLoginConfigSnapshot](cache.Options{
		Service:            "auth",
		Domain:             "email_cfg",
		DefaultTTL:         emailLoginConfigCacheTTL,
		NegativeTTL:        -1,
		MaxValueBytes:      emailLoginConfigMaxValueBytes,
		DisableLocalMemory: true,
		LocalL1TTL:         0,
		Remote:             remote,
	})
}

// EmailLoginConfigCache 返回当前 ServiceContext 绑定的纯 L2 邮箱配置缓存实例。
func (s *ServiceContext) EmailLoginConfigCache() *cache.Cache[EmailLoginConfigSnapshot] {
	if s != nil {
		if s.EmailConfigCache != nil && (s.Redis == nil || s.EmailConfigCache.Remote != nil) {
			return s.EmailConfigCache
		}
		if s.Redis != nil {
			if existing, ok := emailConfigCacheByRedis.Load(s.Redis); ok {
				return existing.(*cache.Cache[EmailLoginConfigSnapshot])
			}
			created := NewEmailConfigCache(s.Redis)
			actual, _ := emailConfigCacheByRedis.LoadOrStore(s.Redis, created)
			return actual.(*cache.Cache[EmailLoginConfigSnapshot])
		}
	}
	return fallbackEmailConfigCache
}

// UseSettingsClient 注入 SettingsServiceClient 并装配类型化运行时设置客户端。
// 传入 nil 时清空设置客户端，所有运行期受管开关回落至严格 fail-closed 状态。
func (s *ServiceContext) UseSettingsClient(client settingsv1.SettingsServiceClient) {
	s.SettingsRPC = client
	if client == nil {
		s.SettingsClient = nil
		return
	}
	s.SettingsClient = settings.NewClient(client, settings.ClientConfig{})
}

// LoginFailureStore 返回当前 ServiceContext 绑定的进程内登录失败计数存储。
func (s *ServiceContext) LoginFailureStore() *LoginFailureStore {
	if s != nil && s.LoginFailures != nil {
		return s.LoginFailures
	}
	return fallbackLoginFailureStore
}

// PublishSessionRevoked 通过 MQBroker 跨副本广播脱敏的会话撤销事件（严禁携带 Token 明文）。
// 若 MQBroker 未装配则安全跳过；发送失败仅记告警日志，不阻断主退出/改密流程。
func (s *ServiceContext) PublishSessionRevoked(ctx context.Context, tenantID string, userID int64, sessionID, reason string) {
	if s == nil || s.MQBroker == nil || userID <= 0 {
		return
	}
	tid := strings.TrimSpace(tenantID)
	if tid == "" {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	pubCtx, cancel := context.WithTimeout(tenant.WithTenant(context.WithoutCancel(ctx), tid), 2*time.Second)
	defer cancel()
	ev := events.SessionRevokedEvent{
		TenantID:  tid,
		UserID:    events.ID(userID),
		SessionID: strings.TrimSpace(sessionID),
		Reason:    strings.TrimSpace(reason),
		RevokedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	if err := s.MQBroker.Publish(pubCtx, events.TopicSessionRevoked, ev, mq.WithKey(ev.UserID.String())); err != nil {
		logger.Component("auth.svc").Warn(pubCtx, "publish session revoked event failed",
			logger.Event("auth.session_revoked.publish_failed"),
			logger.String(logger.FieldTenantID, tid),
			logger.Int64("user_id", userID),
			logger.String("reason", ev.Reason),
			logger.Err(err),
		)
	}
}

// Close 排空异步邮件投递队列并释放认证服务的系统权限连接与可选消息队列。
func (s *ServiceContext) Close() {
	if s.MailQueue != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = s.MailQueue.Close(ctx)
		cancel()
	}
	if s.MQBroker != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = s.MQBroker.Close(ctx)
		cancel()
	}
	if s.systemConn != nil {
		_ = s.systemConn.Close()
	}
}
