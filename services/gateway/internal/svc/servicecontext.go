// Package svc 提供网关服务的全局依赖上下文。
package svc

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/api/events"
	aiv1 "github.com/go-blade/api/proto/ai/v1"
	authv1 "github.com/go-blade/api/proto/auth/v1"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	deskv1 "github.com/go-blade/api/proto/desk/v1"
	mailv1 "github.com/go-blade/api/proto/mail/v1"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	reportv1 "github.com/go-blade/api/proto/report/v1"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/cache"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/ratelimit"
	"github.com/go-blade/pkg/redis"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/sse"
	"github.com/go-blade/services/gateway/internal/config"
	gwmiddleware "github.com/go-blade/services/gateway/internal/middleware"
	"google.golang.org/grpc"
)

// UserIdentitySnapshot 表示网关鉴权热路径缓存的精简用户身份快照。
type UserIdentitySnapshot struct {
	ID       int64  `json:"id"`
	TenantID string `json:"tenant_id"`
	Account  string `json:"account"`
	Name     string `json:"name"`
	RoleID   string `json:"role_id"`
	RoleName string `json:"role_name"`
	DeptID   int64  `json:"dept_id"`
	Status   int32  `json:"status"`
}

func cloneStringSlice(s []string) []string {
	if s == nil {
		return nil
	}
	out := make([]string, len(s))
	copy(out, s)
	return out
}

// ServiceContext 维护网关运行时所需的 gRPC Client、JWT 校验器、限流器与 MQ Broker。
type ServiceContext struct {
	// VPNClient 是可选的 VPN 面板及账户服务客户端。
	VPNClient vpnv1.VPNServiceClient
	vpnConn   *grpc.ClientConn
	// CommerceClient 是商城服务的 gRPC 客户端。
	CommerceClient commercev1.CommerceServiceClient
	// CommercePaymentClient 复用商城连接提供支付充值 RPC。
	CommercePaymentClient commercev1.CommercePaymentServiceClient
	// CommercePromoClient 复用商城连接提供充值优惠码与营销活动 RPC。
	CommercePromoClient commercev1.CommercePromoServiceClient
	commerceConn        *grpc.ClientConn
	// Config 网关核心配置
	Config config.Config
	// JWTHandler JWT 令牌签发与解析处理器（对称 HMAC）
	JWTHandler *jwt.JWTHandler
	// JWKSValidator RSA JWKS 非对称公钥验签器（可选）
	JWKSValidator *jwt.JWKSValidator
	// TokenValidator 统一双模令牌验签器（组合 JWKS 与 HMAC）
	TokenValidator jwt.TokenValidator
	// AuthMiddleware 网关统一鉴权中间件实例（支持运行时白名单热更新）
	AuthMiddleware *gwmiddleware.GatewayAuthMiddleware
	// ContractPublicPaths 返回契约驱动路由登记的公开白名单路径模式（供热更新合并）。
	ContractPublicPaths func() []string
	// ContractOptionalAuthPaths 返回契约驱动路由登记的可选鉴权公开路径模式（供热更新同步）。
	ContractOptionalAuthPaths func() []string
	// RateLimiter 网关动态限流器（支持运行时启停与配额热更新）
	RateLimiter *ratelimit.Limiter
	// ConfigLoader Nacos 动态配置加载与监听器（当启用 Nacos 时保存以便优雅关闭）
	ConfigLoader *pkgconfig.Loader
	// PermCache 用户按钮权限码缓存（纯 L2 Redis 共享缓存）；MQ 关闭时为 nil，每次请求直接查询 System。
	PermCache *cache.Cache[[]string]
	// UserIdentityCache 用户身份快照缓存（纯 L2 Redis 共享缓存）；MQ 关闭时为 nil，每次请求直接查询 System。
	UserIdentityCache *cache.Cache[UserIdentitySnapshot]
	// MQBroker 可选消息队列 Broker，MQ 关闭时为 nil。
	MQBroker mq.Broker
	// SSEHub 网关多租户实时推送中心，MQ 关闭时为 nil。
	SSEHub *sse.Hub
	// HealthChecker 网关专属存活与就绪探针管理器（仅监控网关自身核心依赖与基础认证鉴权上游 auth/system）
	HealthChecker *health.Checker
	// AuditRecorder 网关内存审计日志记录器（便于进程内快速诊断与测试断言）
	AuditRecorder *auditlog.MemoryRecorder
	// AuditPipeline 网关组合审计记录器，写入近期内存缓存与 MQ 或本地运行日志。
	AuditPipeline auditlog.Recorder
	// ErrorRecorder 网关内存系统异常日志记录器
	ErrorRecorder *errorlog.MemoryRecorder
	// ErrorPipeline 网关组合异常日志记录器，写入近期内存缓存与 MQ 或本地运行日志。
	ErrorPipeline errorlog.Recorder
	// AuthClient 下游 Auth 认证微服务 gRPC 客户端
	AuthClient authv1.AuthServiceClient
	authConn   *grpc.ClientConn
	// SystemClient 下游 System 系统微服务 gRPC 客户端
	SystemClient systemv1.SystemServiceClient
	// SettingsClient 复用 System 连接调用运行期与管理期受管配置 gRPC 接口。
	SettingsClient settingsv1.SettingsServiceClient
	// MailClient 复用 System 连接调用邮件服务配置中心与发送格式模板 gRPC 接口。
	MailClient mailv1.MailServiceClient
	systemConn *grpc.ClientConn
	// DeskClient 下游 Desk 协同工作台微服务 gRPC 客户端
	DeskClient deskv1.DeskServiceClient
	// NotificationClient 统一通知触达中台 gRPC 客户端（复用 Desk 连接）
	NotificationClient notificationv1.NotificationServiceClient
	// ReportClient 首期通过Desk连接调用独立的报表域契约。
	ReportClient reportv1.ReportServiceClient
	deskConn     *grpc.ClientConn
	// ResourceClient 下游 Resource 资源与附件管理微服务 gRPC 客户端
	ResourceClient resourcev1.ResourceServiceClient
	resourceConn   *grpc.ClientConn
	// AIClient 下游 AI 提示词管理与渲染微服务 gRPC 客户端
	AIClient aiv1.AIServiceClient
	aiConn   *grpc.ClientConn

	logDrainHooks []func(context.Context) error
	closeOnce     sync.Once
	closeErr      error
}

// NewServiceContext 根据网关配置初始化各服务依赖（支持可选注入自定义 mq.Broker）。
func NewServiceContext(c config.Config, customBroker ...mq.Broker) *ServiceContext {
	if c.Upstreams.Commerce.Target != "" && c.CommerceTenantID == "" {
		panic("commerce upstream requires operating tenant")
	}
	var redisEnabled bool
	if c.Redis.IsEnabled() {
		if _, rErr := redis.InitRedis(c.Redis); rErr != nil {
			panic(fmt.Sprintf("init gateway redis failed: %v", rErr))
		} else {
			redisEnabled = true
		}
	}

	jwtHandler, err := jwt.NewJWTHandler(c.Auth.AccessSecret, 2*time.Hour, 24*time.Hour, "blade")
	if err != nil {
		panic(fmt.Sprintf("init jwt handler failed: %v", err))
	}

	var jwksValidator *jwt.JWKSValidator
	var validators []jwt.TokenValidator
	if c.Auth.JWKSURL != "" {
		jwksValidator = jwt.NewJWKSAccessValidator(c.Auth.JWKSURL, c.Auth.JWKSIssuer, c.Auth.JWKSAudience, time.Hour)
		validators = append(validators, jwksValidator)
	}
	validators = append(validators, jwtHandler)
	tokenValidator := jwt.NewCompositeValidator(validators...)

	limiter := ratelimit.NewDynamicLimiter(c.RateLimit)
	authMiddleware := gwmiddleware.NewGatewayAuthMiddleware(
		tokenValidator,
		gwmiddleware.BuildGatewayWhitelistWithDisabled(c.Auth.Whitelist, c.DisabledBuiltinEndpoints()...),
	)

	mqCfg := c.MQ
	if mqCfg.ServiceName == "" {
		mqCfg.ServiceName = "service-gateway"
	}
	broker, mqErr := mq.NewOptionalBroker(mqCfg, customBroker...)
	if mqErr != nil {
		panic(fmt.Sprintf("init gateway mq broker failed: %v", mqErr))
	}

	// 无跨进程失效通知时直接查询权限与身份，保证权限/身份撤销在下一次请求生效。
	var permCache *cache.Cache[[]string]
	var userIdentityCache *cache.Cache[UserIdentitySnapshot]
	if broker != nil {
		permCache = cache.NewCache[[]string](cache.Options{
			Service:            "gateway",
			Domain:             "perm",
			Namespace:          "gateway:perm",
			EnableGlobalEpoch:  true,
			DefaultTTL:         5 * time.Minute,
			NegativeTTL:        -1,
			MaxValueBytes:      64 * 1024,
			LocalL1TTL:         0,
			DisableLocalMemory: true,
			Clone:              cloneStringSlice,
		})
		userIdentityCache = cache.NewCache[UserIdentitySnapshot](cache.Options{
			Service:            "gateway",
			Domain:             "user_id",
			Namespace:          "gateway:user_identity",
			EnableGlobalEpoch:  true,
			DefaultTTL:         45 * time.Second,
			NegativeTTL:        15 * time.Second,
			MaxValueBytes:      4 * 1024,
			LocalL1TTL:         0,
			DisableLocalMemory: true,
		})
	}

	memRecorder := auditlog.NewMemoryRecorder()
	var auditSink auditlog.Recorder = auditlog.NewLogRecorder()
	var logDrainHooks []func(context.Context) error
	if broker != nil {
		asyncAudit := auditlog.NewAsyncMQRecorder(broker, auditlog.AsyncMQOptions{
			Fallback:    auditlog.NewLogRecorder(),
			ServiceName: mqCfg.ServiceName,
		})
		auditSink = asyncAudit
		logDrainHooks = append(logDrainHooks, asyncAudit.Close)
	}
	auditPipeline := auditlog.NewMultiRecorder(memRecorder, auditSink)
	memErrRecorder := errorlog.NewMemoryRecorder()
	var errorSink errorlog.Recorder = errorlog.NewLogRecorder()
	if broker != nil {
		asyncErr := errorlog.NewAsyncMQRecorder(broker, errorlog.AsyncMQOptions{
			Fallback:    errorlog.NewLogRecorder(),
			ServiceName: mqCfg.ServiceName,
		})
		errorSink = asyncErr
		logDrainHooks = append(logDrainHooks, asyncErr.Close)
	}
	errPipeline := errorlog.NewMultiRecorder(memErrRecorder, errorSink)
	var sseHub *sse.Hub
	if broker != nil && (c.SSEEnabled == nil || *c.SSEEnabled) {
		sseHub = sse.NewHub(sse.WithResyncPayload("消费过慢，请刷新公告列表"))
	}
	healthChecker := health.NewChecker()
	if redisEnabled {
		healthChecker.Register("redis", redis.PingContext)
	}

	svcCtx := &ServiceContext{
		Config:            c,
		JWTHandler:        jwtHandler,
		JWKSValidator:     jwksValidator,
		TokenValidator:    tokenValidator,
		AuthMiddleware:    authMiddleware,
		RateLimiter:       limiter,
		PermCache:         permCache,
		UserIdentityCache: userIdentityCache,
		MQBroker:          broker,
		SSEHub:            sseHub,
		HealthChecker:     healthChecker,
		AuditRecorder:     memRecorder,
		AuditPipeline:     auditPipeline,
		ErrorRecorder:     memErrRecorder,
		ErrorPipeline:     errPipeline,
		logDrainHooks:     logDrainHooks,
	}

	svcCtx.RegisterRBACCacheInvalidationSubscriber()
	svcCtx.RegisterRBACSessionKickSubscriber()
	svcCtx.RegisterSessionRevokedSubscriber()
	svcCtx.RegisterNoticeRealtimePushSubscriber()
	svcCtx.RegisterInboxRealtimePushSubscriber()
	svcCtx.RegisterPaymentRealtimePushSubscriber()

	// 初始化 Auth 微服务的 gRPC 客户端连接
	if c.Upstreams.Auth.Target != "" {
		conn, err := pkgrpc.DialUpstream(c.Upstreams.Auth)
		if err != nil {
			panic(fmt.Sprintf("dial auth service upstream %s failed: %v", c.Upstreams.Auth.Target, err))
		}
		svcCtx.authConn = conn
		svcCtx.AuthClient = authv1.NewAuthServiceClient(conn)
		healthChecker.AddChecker(health.GRPCConnChecker("upstream-auth", conn))
	}

	// 初始化 System 微服务的 gRPC 客户端连接
	if c.Upstreams.System.Target != "" {
		conn, err := pkgrpc.DialUpstream(c.Upstreams.System)
		if err != nil {
			panic(fmt.Sprintf("dial system service upstream %s failed: %v", c.Upstreams.System.Target, err))
		}
		svcCtx.systemConn = conn
		svcCtx.SystemClient = systemv1.NewSystemServiceClient(conn)
		svcCtx.SettingsClient = settingsv1.NewSettingsServiceClient(conn)
		svcCtx.MailClient = mailv1.NewMailServiceClient(conn)
		healthChecker.AddChecker(health.GRPCConnChecker("upstream-system", conn))
	}

	// 初始化 Desk 微服务的 gRPC 客户端连接
	if c.Upstreams.Desk.Target != "" {
		conn, err := pkgrpc.DialUpstream(c.Upstreams.Desk)
		if err != nil {
			panic(fmt.Sprintf("dial desk service upstream %s failed: %v", c.Upstreams.Desk.Target, err))
		}
		svcCtx.deskConn = conn
		svcCtx.DeskClient = deskv1.NewDeskServiceClient(conn)
		svcCtx.NotificationClient = notificationv1.NewNotificationServiceClient(conn)
		svcCtx.ReportClient = reportv1.NewReportServiceClient(conn)
	}

	// 初始化 Resource 微服务的 gRPC 客户端连接
	if c.Upstreams.Resource.Target != "" {
		conn, err := pkgrpc.DialUpstream(c.Upstreams.Resource)
		if err != nil {
			panic(fmt.Sprintf("dial resource service upstream %s failed: %v", c.Upstreams.Resource.Target, err))
		}
		svcCtx.resourceConn = conn
		svcCtx.ResourceClient = resourcev1.NewResourceServiceClient(conn)
	}

	// 初始化 AI 微服务的 gRPC 客户端连接
	if c.Upstreams.AI.Target != "" {
		conn, err := pkgrpc.DialUpstream(c.Upstreams.AI)
		if err != nil {
			panic(fmt.Sprintf("dial ai service upstream %s failed: %v", c.Upstreams.AI.Target, err))
		}
		svcCtx.aiConn = conn
		svcCtx.AIClient = aiv1.NewAIServiceClient(conn)
	}

	if c.Upstreams.Commerce.Target != "" {
		conn, err := pkgrpc.DialUpstream(c.Upstreams.Commerce)
		if err != nil {
			panic(fmt.Sprintf("commerce upstream connection failed: %v", err))
		}
		svcCtx.commerceConn = conn
		svcCtx.CommerceClient = commercev1.NewCommerceServiceClient(conn)
		svcCtx.CommercePaymentClient = commercev1.NewCommercePaymentServiceClient(conn)
		svcCtx.CommercePromoClient = commercev1.NewCommercePromoServiceClient(conn)
	}
	if c.Upstreams.VPN.Target != "" {
		if conn, err := pkgrpc.DialUpstream(c.Upstreams.VPN); err != nil {
			logger.Component("gateway.svc").Error(context.Background(), "invalid vpn upstream config",
				logger.Event("gateway.upstream.vpn.invalid"),
				logger.Err(err),
			)
		} else {
			svcCtx.vpnConn = conn
			svcCtx.VPNClient = vpnv1.NewVPNServiceClient(conn)
		}
	}
	return svcCtx
}

// RegisterRBACCacheInvalidationSubscriber 以集群消费组模式订阅 `"blade.system.rbac.changed"` 主题。
// PermCache 与 UserIdentityCache 均为纯 L2 共享 Redis 缓存，多网关副本仅需单实例推进一次 Epoch / 键失效，避免 N 倍重复写入。
func (s *ServiceContext) RegisterRBACCacheInvalidationSubscriber() {
	if s == nil || s.MQBroker == nil || (s.PermCache == nil && s.UserIdentityCache == nil) {
		return
	}
	_ = s.MQBroker.Subscribe(events.TopicRBACChanged, func(ctx context.Context, msg mq.Message) error {
		var ev events.RBACChangedEvent
		if err := msg.DecodeJSON(&ev); err != nil {
			return s.InvalidateRBACCaches(ctx, "")
		}
		tenantID := strings.TrimSpace(ev.TenantID)
		if tenantID == "" {
			return s.InvalidateRBACCaches(ctx, "")
		}
		var firstErr error
		// service-auth 当前不装配 MQBroker，改绑邮箱由其直接精准失效共享 Redis(system:rbac 与 gateway:user_id)；
		// 此处保留 "bind_email" 过滤分支作为前向事件契约兼容（改绑邮箱仅变更身份摘要，不触发角色菜单权限整域失效）。
		if s.PermCache != nil && ev.Action != "update_user_info" && ev.Action != "bind_email" {
			if err := s.PermCache.InvalidateScope(ctx, tenantID); err != nil {
				firstErr = err
			}
		}
		if s.UserIdentityCache != nil {
			if err := s.invalidateUserIdentityByEvent(ctx, tenantID, ev); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		return firstErr
	}, mq.WithGroup("service-gateway-rbac"))
}

// InvalidateRBACCaches 通过 O(1) Epoch 失效指定租户（tenantID 为空时全量）的 PermCache 与 UserIdentityCache 缓存。
func (s *ServiceContext) InvalidateRBACCaches(ctx context.Context, tenantID string) error {
	if s == nil {
		return nil
	}
	tid := strings.TrimSpace(tenantID)
	var firstErr error
	if tid == "" {
		if s.PermCache != nil {
			if err := s.PermCache.InvalidateAll(ctx); err != nil {
				firstErr = err
			}
		}
		if s.UserIdentityCache != nil {
			if err := s.UserIdentityCache.InvalidateAll(ctx); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		return firstErr
	}
	if s.PermCache != nil {
		if err := s.PermCache.InvalidateScope(ctx, tid); err != nil {
			firstErr = err
		}
	}
	if s.UserIdentityCache != nil {
		if err := s.UserIdentityCache.InvalidateScope(ctx, tid); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (s *ServiceContext) invalidateUserIdentityByEvent(ctx context.Context, tenantID string, ev events.RBACChangedEvent) error {
	if s == nil || s.UserIdentityCache == nil {
		return nil
	}
	switch ev.Action {
	// service-auth 当前优先直接精准失效共享 Redis 缓存，此处保留 "bind_email" 分支作前向事件契约兼容。
	case "save_user", "delete_users", "reset_password", "password_changed", "user_disabled", "disable_user", "disable_users", "update_user_info", "bind_email":
		if len(ev.UserIDs) > 0 && len(ev.UserIDs) <= 20 {
			var firstErr error
			invalidated := 0
			for _, uid := range ev.UserIDs {
				if uid <= 0 {
					continue
				}
				invalidated++
				if err := s.UserIdentityCache.InvalidateKeyInScope(ctx, tenantID, strconv.FormatInt(uid, 10)); err != nil && firstErr == nil {
					firstErr = err
				}
			}
			if invalidated > 0 {
				return firstErr
			}
		}
	}
	return s.UserIdentityCache.InvalidateScope(ctx, tenantID)
}

// RegisterRBACSessionKickSubscriber 以全实例广播模式 (mq.WithBroadcast) 独立订阅 `"blade.system.rbac.changed"`，
// 在删除用户、重置密码或禁用用户时主动断开对应用户的在线 SSE 连接（下发 session.revoked 帧）。
func (s *ServiceContext) RegisterRBACSessionKickSubscriber() {
	if s == nil || s.MQBroker == nil || s.SSEHub == nil {
		return
	}
	_ = s.MQBroker.Subscribe(events.TopicRBACChanged, func(_ context.Context, msg mq.Message) error {
		var ev events.RBACChangedEvent
		if err := msg.DecodeJSON(&ev); err != nil {
			return nil
		}
		if ev.TenantID == "" || ev.TenantID != msg.TenantID {
			return nil
		}
		var reason string
		switch ev.Action {
		case "delete_users":
			reason = "user_deleted"
		case "reset_password":
			reason = "password_reset"
		case "password_changed":
			reason = "password_changed"
		case "user_disabled", "disable_user", "disable_users":
			reason = "user_disabled"
		default:
			return nil
		}
		seenUsers := make(map[int64]struct{}, len(ev.UserIDs))
		for _, uid := range ev.UserIDs {
			if uid <= 0 {
				continue
			}
			if _, dup := seenUsers[uid]; dup {
				continue
			}
			seenUsers[uid] = struct{}{}
			s.SSEHub.DisconnectUser(ev.TenantID, uid, reason)
		}
		return nil
	}, mq.WithGroup("service-gateway-rbac-kick"), mq.WithBroadcast())
}

// RegisterSessionRevokedSubscriber 以全实例广播模式 (mq.WithBroadcast) 订阅 `"blade.auth.session.revoked"`，
// 强校验租户一致后按 SessionID / TokenDigest 精准踢线或断开该用户全部在线 SSE 连接。
func (s *ServiceContext) RegisterSessionRevokedSubscriber() {
	if s == nil || s.MQBroker == nil || s.SSEHub == nil {
		return
	}
	_ = s.MQBroker.Subscribe(events.TopicSessionRevoked, func(_ context.Context, msg mq.Message) error {
		var ev events.SessionRevokedEvent
		if err := msg.DecodeJSON(&ev); err != nil {
			return nil
		}
		if ev.TenantID == "" || ev.TenantID != msg.TenantID {
			return nil
		}
		uid := ev.UserID.Int64()
		if uid <= 0 {
			return nil
		}
		reason := strings.TrimSpace(ev.Reason)
		if reason == "" {
			reason = "logout"
		}
		sessionID := strings.TrimSpace(ev.SessionID)
		tokenDigest := strings.TrimSpace(ev.TokenDigest)
		if sessionID == "" && tokenDigest == "" {
			s.SSEHub.DisconnectUser(ev.TenantID, uid, reason)
			return nil
		}
		if sessionID != "" {
			s.SSEHub.DisconnectSession(ev.TenantID, uid, sessionID, reason)
		}
		if tokenDigest != "" {
			s.SSEHub.DisconnectSession(ev.TenantID, uid, tokenDigest, reason)
		}
		return nil
	}, mq.WithGroup("service-gateway-session-revoked"), mq.WithBroadcast())
}

// RegisterNoticeRealtimePushSubscriber 以全实例广播模式 (mq.WithBroadcast) 订阅 `"blade.desk.notice.published"` 与 `"blade.desk.notice.deleted"` 主题，
// 收到 Desk 服务发布的公告变更事件后立即通过网关 SSEHub 定向实时推送给对应租户的在线客户端。
func (s *ServiceContext) RegisterNoticeRealtimePushSubscriber() {
	if s == nil || s.MQBroker == nil || s.SSEHub == nil {
		return
	}
	_ = s.MQBroker.Subscribe(events.TopicNoticePublished, func(ctx context.Context, msg mq.Message) error {
		var ev events.NoticePublishedEvent
		if err := msg.DecodeJSON(&ev); err != nil {
			return nil
		}
		if ev.TenantID == "" || ev.TenantID != msg.TenantID {
			return nil
		}
		s.SSEHub.BroadcastToTenant(ev.TenantID, sse.Event{
			ID:    msg.ID,
			Event: "notice.published",
			Data:  ev,
		})
		return nil
	}, mq.WithGroup("service-gateway-notice"), mq.WithBroadcast())

	_ = s.MQBroker.Subscribe(events.TopicNoticeDeleted, func(_ context.Context, msg mq.Message) error {
		var ev events.NoticeDeletedEvent
		if err := msg.DecodeJSON(&ev); err != nil {
			return nil
		}
		if ev.TenantID == "" || ev.TenantID != msg.TenantID {
			return nil
		}
		s.SSEHub.BroadcastToTenant(ev.TenantID, sse.Event{
			ID:    msg.ID,
			Event: "notice.deleted",
			Data:  ev,
		})
		return nil
	}, mq.WithGroup("service-gateway-notice-deleted"), mq.WithBroadcast())
}

type inboxMessageSSEPayload struct {
	ID              string       `json:"id,omitempty"`
	TenantID        string       `json:"tenant_id"`
	RecipientUserID snowflake.ID `json:"recipient_user_id"`
	EventType       string       `json:"event_type"`
	BizType         string       `json:"biz_type"`
	BizID           snowflake.ID `json:"biz_id"`
	Title           string       `json:"title"`
	Summary         string       `json:"summary"`
	ActionURL       string       `json:"action_url"`
	ActionStatus    string       `json:"action_status"`
	IsRead          bool         `json:"is_read"`
	CreateTime      string       `json:"create_time"`
	SyncSeq         int64        `json:"sync_seq,omitempty"`
}

type inboxResolvedSSEPayload struct {
	TenantID      string       `json:"tenant_id"`
	BizType       string       `json:"biz_type"`
	BizID         snowflake.ID `json:"biz_id"`
	HandledBy     snowflake.ID `json:"handled_by"`
	HandledByName string       `json:"handled_by_name"`
	HandledAt     string       `json:"handled_at"`
	HandleResult  string       `json:"handle_result"`
	SyncSeq       int64        `json:"sync_seq,omitempty"`
}

// RegisterInboxRealtimePushSubscriber 以全实例广播模式 (mq.WithBroadcast) 订阅个人定向收件箱推送与归档消红点事件，
// 严格通过 SSEHub.SendToUser 向指定接收人单播 `"inbox.message"` 与 `"inbox.resolved"` 事件帧，绝不向全租户广播。
func (s *ServiceContext) RegisterInboxRealtimePushSubscriber() {
	if s == nil || s.MQBroker == nil || s.SSEHub == nil {
		return
	}
	_ = s.MQBroker.Subscribe(events.TopicInboxPushed, func(_ context.Context, msg mq.Message) error {
		var ev events.InboxPushedEvent
		if err := msg.DecodeJSON(&ev); err != nil {
			return nil
		}
		if ev.TenantID == "" || ev.TenantID != msg.TenantID {
			return nil
		}
		seenUsers := make(map[int64]struct{}, len(ev.Recipients))
		for _, rec := range ev.Recipients {
			uid := rec.RecipientUserID.Int64()
			if uid <= 0 {
				continue
			}
			if _, dup := seenUsers[uid]; dup {
				continue
			}
			seenUsers[uid] = struct{}{}
			var itemID string
			if rec.ID > 0 {
				itemID = rec.ID.String()
			}
			s.SSEHub.SendToUser(ev.TenantID, uid, sse.Event{
				ID:    msg.ID,
				Event: "inbox.message",
				Data: inboxMessageSSEPayload{
					ID:              itemID,
					TenantID:        ev.TenantID,
					RecipientUserID: snowflake.ID(rec.RecipientUserID),
					EventType:       ev.EventType,
					BizType:         ev.BizType,
					BizID:           snowflake.ID(ev.BizID),
					Title:           ev.Title,
					Summary:         ev.Summary,
					ActionURL:       ev.ActionURL,
					ActionStatus:    ev.ActionStatus,
					IsRead:          false,
					CreateTime:      ev.CreateTime,
					SyncSeq:         rec.SyncSeq,
				},
			})
		}
		return nil
	}, mq.WithGroup("service-gateway-inbox-pushed"), mq.WithBroadcast())

	_ = s.MQBroker.Subscribe(events.TopicInboxResolved, func(_ context.Context, msg mq.Message) error {
		var ev events.InboxResolvedEvent
		if err := msg.DecodeJSON(&ev); err != nil {
			return nil
		}
		if ev.TenantID == "" || ev.TenantID != msg.TenantID {
			return nil
		}
		seenUsers := make(map[int64]struct{}, len(ev.AffectedUserIDs))
		for _, rawUID := range ev.AffectedUserIDs {
			uid := rawUID.Int64()
			if uid <= 0 {
				continue
			}
			if _, dup := seenUsers[uid]; dup {
				continue
			}
			seenUsers[uid] = struct{}{}
			payload := inboxResolvedSSEPayload{
				TenantID:      ev.TenantID,
				BizType:       ev.BizType,
				BizID:         snowflake.ID(ev.BizID),
				HandledBy:     snowflake.ID(ev.HandledBy),
				HandledByName: ev.HandledByName,
				HandledAt:     ev.HandledAt,
				HandleResult:  ev.HandleResult,
				SyncSeq:       ev.SyncSeqs[uid],
			}
			s.SSEHub.SendToUser(ev.TenantID, uid, sse.Event{
				ID:    msg.ID,
				Event: "inbox.resolved",
				Data:  payload,
			})
		}
		return nil
	}, mq.WithGroup("service-gateway-inbox-resolved"), mq.WithBroadcast())
}

// RegisterPaymentRealtimePushSubscriber 以全实例广播模式 (mq.WithBroadcast) 订阅 `"blade.commerce.payment.updated"`，
// 强校验租户一致性后严格通过 SSEHub.SendToUser 单播给买家，绝不向全租户或其他用户广播。
func (s *ServiceContext) RegisterPaymentRealtimePushSubscriber() {
	if s == nil || s.MQBroker == nil || s.SSEHub == nil {
		return
	}
	_ = s.MQBroker.Subscribe(events.TopicPaymentUpdated, func(_ context.Context, msg mq.Message) error {
		var ev events.PaymentUpdatedEvent
		if err := msg.DecodeJSON(&ev); err != nil {
			return nil
		}
		if ev.TenantID == "" || ev.TenantID != msg.TenantID {
			return nil
		}
		buyerID := ev.BuyerID.Int64()
		if buyerID <= 0 {
			return nil
		}
		s.SSEHub.SendToUser(ev.TenantID, buyerID, sse.Event{
			ID:    msg.ID,
			Event: "payment.updated",
			Data:  ev,
		})
		return nil
	}, mq.WithGroup("service-gateway-payment-updated"), mq.WithBroadcast())
}

// ApplyDynamicConfig 在运行时无重启地将新配置热更新至网关的鉴权白名单与双模限流器。
func (s *ServiceContext) ApplyDynamicConfig(newCfg config.Config) {
	if s == nil {
		return
	}
	s.Config.Auth.Whitelist = append([]string(nil), newCfg.Auth.Whitelist...)
	s.Config.RateLimit = newCfg.RateLimit

	if s.AuthMiddleware != nil {
		whitelist := append([]string(nil), newCfg.Auth.Whitelist...)
		if s.ContractPublicPaths != nil {
			whitelist = append(whitelist, s.ContractPublicPaths()...)
		}
		s.AuthMiddleware.UpdateWhitelist(gwmiddleware.BuildGatewayWhitelistWithDisabled(whitelist, s.Config.DisabledBuiltinEndpoints()...))
		if s.ContractOptionalAuthPaths != nil {
			s.AuthMiddleware.UpdateOptionalAuthPaths(s.ContractOptionalAuthPaths())
		}
	}
	if s.RateLimiter != nil {
		s.RateLimiter.UpdateConfig(newCfg.RateLimit)
	}
}

// StartConfigHotReload 当网关配置了有效的 Nacos 连接或传入了自定义 Loader 时，启动对公共配置与网关专属配置的动态监听。
// 每次 Nacos 推送配置变更后，自动重新合并全量配置并调用 ApplyDynamicConfig 无损热更新白名单与限流阈值。
func (s *ServiceContext) StartConfigHotReload(ctx context.Context, opts ...pkgconfig.Option) error {
	if s == nil {
		return nil
	}
	nc := s.Config.Nacos
	if strings.TrimSpace(nc.DataID) == "" && len(nc.ServerConfigs) == 0 {
		return nil
	}
	if strings.TrimSpace(nc.DataID) == "" {
		return fmt.Errorf("配置热更新需要由引导文件指定 Nacos DataID")
	}

	loader := pkgconfig.NewLoader(opts...)
	err := loader.ListenConfig(nc, func(namespace, group, dataId, data string) {
		var reloaded config.Config
		if loadErr := loader.LoadFromNacos(ctx, nc, &reloaded); loadErr != nil {
			logger.Component("gateway.hot_reload").Error(ctx, "reload config from nacos failed",
				logger.Event("gateway.hot_reload.failed"),
				logger.String("data_id", dataId),
				logger.Err(loadErr),
			)
			return
		}
		s.ApplyDynamicConfig(reloaded)
		logger.Component("gateway.hot_reload").Info(ctx, "applied dynamic gateway config update",
			logger.Event("gateway.hot_reload.applied"),
			logger.String("data_id", dataId),
			logger.Int("rate", reloaded.RateLimit.Rate),
			logger.Int("whitelist_count", len(reloaded.Auth.Whitelist)),
		)
	})
	if err != nil {
		loader.Close()
		return err
	}
	s.ConfigLoader = loader
	return nil
}

// StopConfigHotReload 取消网关在 Nacos 上注册的动态配置变更监听器。
func (s *ServiceContext) StopConfigHotReload() {
	if s != nil && s.ConfigLoader != nil {
		_ = s.ConfigLoader.CancelListenConfig(s.Config.Nacos)
		s.ConfigLoader.Close()
		s.ConfigLoader = nil
	}
}

// DrainLogPipelines 幂等排空网关异步审计与异常日志缓冲管线，确保在途条目在消息队列关闭前完成投递或降级。
func (s *ServiceContext) DrainLogPipelines(ctx context.Context) error {
	if s == nil || len(s.logDrainHooks) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	for _, hook := range s.logDrainHooks {
		if hook == nil {
			continue
		}
		wg.Add(1)
		go func(fn func(context.Context) error) {
			defer wg.Done()
			if err := fn(ctx); err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
			}
		}(hook)
	}
	wg.Wait()
	return firstErr
}

// Close 幂等且优雅地释放网关持有的外部连接、配置监听器与消息队列资源。
func (s *ServiceContext) Close() {
	_ = s.CloseWithContext(context.Background())
}

// CloseWithContext 在给定上下文超时预算内幂等且优雅地排空日志管线并释放网关持有的外部连接、配置监听器与消息队列资源。
func (s *ServiceContext) CloseWithContext(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.closeOnce.Do(func() {
		if err := s.DrainLogPipelines(ctx); err != nil {
			logger.Component("gateway.svc").Error(ctx, "drain log pipelines failed",
				logger.Event("gateway.shutdown.drain_logs.failed"),
				logger.Err(err),
			)
			s.closeErr = err
		}
		if s.vpnConn != nil {
			_ = s.vpnConn.Close()
		}
		if s.commerceConn != nil {
			_ = s.commerceConn.Close()
		}
		s.StopConfigHotReload()
		if s.MQBroker != nil {
			if err := s.MQBroker.Close(ctx); err != nil {
				logger.Component("gateway.svc").Error(ctx, "close mq broker failed",
					logger.Event("gateway.shutdown.close_mq.failed"),
					logger.Err(err),
				)
				if s.closeErr == nil {
					s.closeErr = err
				}
			}
		}
		if s.authConn != nil {
			_ = s.authConn.Close()
		}
		if s.systemConn != nil {
			_ = s.systemConn.Close()
		}
		if s.deskConn != nil {
			_ = s.deskConn.Close()
		}
		if s.resourceConn != nil {
			_ = s.resourceConn.Close()
		}
		if s.aiConn != nil {
			_ = s.aiConn.Close()
		}
	})
	return s.closeErr
}
