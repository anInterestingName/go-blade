// Package svc 装配积分商城的数据库、内部 RPC 和显式可选消息组件。
package svc

import (
	"context"
	"errors"
	"sync"
	"time"

	deskv1 "github.com/go-blade/api/proto/desk/v1"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/access"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/entitlement"
	"github.com/go-blade/services/commerce/internal/inventory"
	"github.com/go-blade/services/commerce/internal/order"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/go-blade/services/commerce/internal/payment/recharge"
	"github.com/go-blade/services/commerce/internal/persistence"
	"github.com/go-blade/services/commerce/internal/schema"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health/grpc_health_v1"
	"gorm.io/gorm"
)

// CommerceOutboxRelayLockKey 是商城事务发件箱转发器在分布式锁中的专属键名（与 system/desk 隔离）。
const CommerceOutboxRelayLockKey = "blade:mq:outbox:relay:commerce:lock"

// ServiceContext 拥有商城运行依赖；关闭 MQ 时 Broker、OutboxRunner 和 Relay 均为 nil。
type ServiceContext struct {
	// Config 是启动时确定的配置，安全边界变更需要重启。
	Config config.Config
	// DB 是同库本地事务的连接池，不在请求中执行 DDL。
	DB *gorm.DB
	// Redis 是可选共享 Redis 客户端（启用 Redis 时注入，供跨副本共享水位等状态使用）。
	Redis *zeroredis.Redis
	// Store 是带经营租户与写入约束的内部持久化入口。
	Store *persistence.Store
	// CardKeys 是已校验的持久卡密密钥环，缺失时库存不就绪。
	CardKeys *inventory.Keyring
	// Resource 是资料内部契约，未配置时FILE发布与下载关闭。
	Resource entitlement.Resource
	// Providers 是受信内网履约注册表。
	Providers servicefulfillment.Providers
	// Policy 通过 System 查询商城操作权限和数据范围。
	Policy access.BusinessPolicy
	// UserDirectory 提供积分用户查询与自动开户身份。
	UserDirectory asset.UserDirectory
	// BuyerDirectory 提供订单引用的兑换人名称。
	BuyerDirectory order.BuyerDirectory
	// Payment 是支付设置和租户商户凭据入口。
	Payment configuration.Service
	// Desk 提供工作台定向通知与待办消红点契约（未配置 Desk 上游时为 nil）。
	Desk deskv1.DeskServiceClient
	// Notification 提供统一通知中台 DispatchEvent 机器契约（复用 Desk 上游连接；未配置时为 nil）。
	Notification notificationv1.NotificationServiceClient
	// RefundNotifier 是接入 System/Desk 的跨服务退款审核通知器。
	RefundNotifier recharge.RefundNotifier
	// DirectFulfiller 是直付实收后的同库原子成交与 FALLBACK_CREDITED 编排器。
	DirectFulfiller recharge.DirectFulfiller
	// DirectPurchaseNotifier 是直付兜底转余额后的买家定向通知器。
	DirectPurchaseNotifier recharge.DirectPurchaseNotifier
	// Health 汇总必需依赖与停机状态。
	Health *health.Checker
	// Broker 是显式启用的持久消息驱动。
	Broker mq.Broker
	// OutboxRunner 是仅在 MQ 启用时创建的统一事务发件箱转发器运行器（使用独立锁键 CommerceOutboxRelayLockKey）。
	OutboxRunner *mq.OutboxRelayRunner
	// Relay 是 OutboxRunner 运行期间暴露的当前事务发件箱转发器；未启用或已停止时为 nil。
	Relay         *mq.OutboxRelay
	systemConn    *grpc.ClientConn
	deskConn      *grpc.ClientConn
	resourceConn  *grpc.ClientConn
	providerConns []*grpc.ClientConn
	brokerOnce    sync.Once
	brokerErr     error
}

type dependencies struct {
	openDB    func(database.Config) (*gorm.DB, error)
	initRedis func(redis.Config) error
	pingRedis func(context.Context) error
	newBroker func(mq.Config) (mq.Broker, error)
}

// NewServiceContext 创建必需依赖；配置缺失、依赖故障均返回安全错误并释放已创建资源。
func NewServiceContext(ctx context.Context, c config.Config) (*ServiceContext, error) {
	return newServiceContext(ctx, c, dependencies{
		openDB:    database.InitGorm,
		initRedis: func(c redis.Config) error { _, err := redis.InitRedis(c); return err },
		pingRedis: redis.PingContext,
		newBroker: func(c mq.Config) (mq.Broker, error) { return mq.NewOptionalBroker(c) },
	})
}

func newServiceContext(ctx context.Context, c config.Config, d dependencies) (_ *ServiceContext, err error) {
	if err = c.Validate(); err != nil {
		return nil, err
	}
	if err = c.LoadCardKeyring(); err != nil {
		return nil, err
	}
	paymentKeys, err := loadPaymentKeyring(c)
	if err != nil {
		return nil, err
	}
	s := &ServiceContext{Config: c, Health: health.NewChecker()}
	defer func() {
		if err != nil {
			_ = s.Close(context.Background())
		}
	}()
	s.DB, err = d.openDB(c.DB)
	if err != nil || s.DB == nil {
		return nil, errors.New("commerce PostgreSQL initialization failed")
	}
	sqlDB, err := s.DB.DB()
	if err != nil {
		return nil, errors.New("commerce PostgreSQL connection pool unavailable")
	}
	s.Health.Register(c.DB.DriverName(), sqlDB.PingContext)
	s.Store = persistence.New(s.DB, c.OperatingTenantID)
	s.CardKeys, err = inventory.NewKeyring(c.CardActiveKeyVersion, c.CardKeys, c.CardHashKey)
	if err != nil && (c.CardActiveKeyVersion != "" || len(c.CardKeys) > 0 || c.CardHashKey != "") {
		return nil, errors.New("commerce persistent card keyring is invalid")
	}
	err = nil
	s.Health.Register("inventory-keys", func(context.Context) error {
		if s.CardKeys == nil {
			return errors.New("commerce persistent card keyring unavailable")
		}
		return nil
	})
	if s.DB.Dialector.Name() == database.DriverPostgres {
		s.Health.Register("commerce-schema", func(ctx context.Context) error {
			return schema.VerifyPostgreSQL(ctx, s.DB)
		})
	}
	if c.Redis.Enabled != nil && *c.Redis.Enabled {
		if err = d.initRedis(c.Redis); err != nil {
			return nil, errors.New("commerce Redis initialization failed")
		}
		if rds, rErr := redis.GetRedis(); rErr == nil {
			s.Redis = rds
		}
		pingRedis := d.pingRedis
		if pingRedis == nil {
			pingRedis = redis.PingContext
		}
		if err = pingRedis(ctx); err != nil {
			return nil, errors.New("commerce Redis is unavailable")
		}
		s.Health.Register("redis", pingRedis)
	}
	if _, err = snowflake.InitAutoNode(ctx, "service-commerce"); err != nil {
		return nil, err
	}
	s.systemConn, err = rpc.DialUpstream(c.System)
	if err != nil {
		return nil, errors.New("commerce System connection failed")
	}
	system := systemv1.NewSystemServiceClient(s.systemConn)
	s.Policy = access.BusinessPolicy{System: system}
	s.UserDirectory.Client = system
	s.BuyerDirectory = order.BuyerDirectory{Client: system}
	if c.AccountRoster != nil && rpc.MachineAuthenticationEnabled() {
		s.UserDirectory.BackgroundSync = true
	}
	s.Providers, s.providerConns, err = servicefulfillment.DialProviders(c.FulfillmentProviders)
	if err != nil {
		return nil, err
	}
	provider, hasVPN := s.Providers[config.VPNProviderCode]
	settingsClient := settings.NewClientFromConn(s.systemConn, settings.ClientConfig{})
	s.Payment = configuration.Service{DB: s.DB, Tenant: c.OperatingTenantID, Keys: paymentKeys,
		Settings: settingsClient, Supports: channel.Supports, ValidateCredentials: channel.ValidateCredentials,
		DefaultNotifyOrigin: c.PaymentNotifyOrigin, DefaultReturnURL: c.PaymentReturnURL}
	if hasVPN {
		provider.Settings = settingsClient
		s.Providers[config.VPNProviderCode] = provider
	}
	if c.Desk != nil {
		s.deskConn, err = rpc.DialUpstream(*c.Desk)
		if err != nil {
			return nil, errors.New("commerce Desk connection failed")
		}
		s.Desk = deskv1.NewDeskServiceClient(s.deskConn)
		s.Notification = notificationv1.NewNotificationServiceClient(s.deskConn)
		legacyRefund := recharge.NewDeskRefundNotifier(c.OperatingTenantID, system, s.Desk)
		legacyDirect := recharge.NewDeskDirectPurchaseNotifier(c.OperatingTenantID, s.Desk)
		if c.IsUseUnifiedNotification() {
			s.RefundNotifier = recharge.NewUnifiedRefundNotifier(c.OperatingTenantID, s.Notification, s.Desk, legacyRefund)
			s.DirectPurchaseNotifier = recharge.NewUnifiedDirectPurchaseNotifier(c.OperatingTenantID, s.Notification, legacyDirect)
		} else {
			s.RefundNotifier = legacyRefund
			s.DirectPurchaseNotifier = legacyDirect
		}
	}
	if c.Resource != nil {
		s.resourceConn, err = rpc.DialUpstream(*c.Resource)
		if err != nil {
			return nil, errors.New("commerce Resource connection failed")
		}
		s.Resource = resourcev1.NewResourceServiceClient(s.resourceConn)
	}
	inv := inventory.Service{DB: s.DB, Tenant: c.OperatingTenantID, Keys: s.CardKeys}
	cat := catalog.Service{
		DB:        s.DB,
		Tenant:    c.OperatingTenantID,
		Files:     entitlement.Service{DB: s.DB, Tenant: c.OperatingTenantID, Resource: s.Resource},
		Providers: s.Providers,
	}
	s.DirectFulfiller = directFulfillerAdapter{
		order: order.Service{DB: s.DB, Tenant: c.OperatingTenantID, Inventory: inv, Catalog: cat, Directory: s.BuyerDirectory},
	}
	s.Health.Register("system", func(ctx context.Context) error {
		callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		resp, err := grpc_health_v1.NewHealthClient(s.systemConn).Check(callCtx, &grpc_health_v1.HealthCheckRequest{})
		if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
			return errors.New("System dependency unavailable")
		}
		return nil
	})
	if c.MQ.Enabled != nil && *c.MQ.Enabled {
		mqCfg := c.MQ
		if mqCfg.ServiceName == "" {
			mqCfg.ServiceName = "service-commerce"
		}
		s.Broker, err = d.newBroker(mqCfg)
		if err != nil || s.Broker == nil {
			return nil, errors.New("commerce MQ initialization failed")
		}
		if !s.DB.Migrator().HasTable(&mq.OutboxRecord{}) {
			return nil, errors.New("commerce outbox schema is missing; run deployment migrations")
		}
		s.OutboxRunner = mq.NewOutboxRelayRunner(s.DB, s.Broker, CommerceOutboxRelayLockKey)
	}
	return s, nil
}

// StartOutboxRelay 仅在 MQ 已显式启用且 OutboxRunner 已装配时启动商城事务发件箱后台投递协程（500ms 轮询与独立锁键）。
func (s *ServiceContext) StartOutboxRelay(ctx context.Context) {
	if s == nil || s.OutboxRunner == nil {
		return
	}
	s.OutboxRunner.Start(ctx)
	s.Relay = s.OutboxRunner.Relay()
}

// StopOutboxRelay 优雅停止商城事务发件箱后台投递协程（幂等空安全）。
func (s *ServiceContext) StopOutboxRelay() {
	if s == nil {
		return
	}
	if s.OutboxRunner != nil {
		s.OutboxRunner.Stop()
	} else if s.Relay != nil {
		s.Relay.Stop()
	}
	s.Relay = nil
}

// FlushOutboxOnce 立即尝试投递商城积压的事务发件箱消息；MQ 关闭时安全跳过。
func (s *ServiceContext) FlushOutboxOnce(ctx context.Context) {
	if s == nil || s.OutboxRunner == nil {
		return
	}
	s.OutboxRunner.FlushOnce(ctx)
}

// Close 关闭发件箱、消息驱动、RPC 和数据库；不修改已有业务数据。
func (s *ServiceContext) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.StopOutboxRelay()
	var err error
	err = s.CloseBroker(ctx)
	if s.systemConn != nil {
		err = errors.Join(err, s.systemConn.Close())
	}
	if s.deskConn != nil {
		err = errors.Join(err, s.deskConn.Close())
	}
	if s.resourceConn != nil {
		err = errors.Join(err, s.resourceConn.Close())
	}
	for _, conn := range s.providerConns {
		err = errors.Join(err, conn.Close())
	}
	if s.DB != nil {
		if db, e := s.DB.DB(); e == nil {
			err = errors.Join(err, db.Close())
		}
	}
	return err
}

// CloseBroker 幂等排空消息驱动，供生命周期的消息队列阶段使用。
func (s *ServiceContext) CloseBroker(ctx context.Context) error {
	s.brokerOnce.Do(func() {
		if s.Broker != nil {
			s.brokerErr = s.Broker.Close(ctx)
		}
	})
	return s.brokerErr
}

func loadPaymentKeyring(c config.Config) (*configuration.Keyring, error) {
	if c.PaymentKeyringFile != "" && c.PaymentKeyring != nil {
		return nil, errors.New("commerce payment keyring file cannot be combined with inline payment keyring")
	}
	if c.PaymentKeyring != nil {
		return configuration.NewKeyring(c.PaymentKeyring.Active, c.PaymentKeyring.Keys)
	}
	return configuration.LoadKeyring(c.PaymentKeyringFile)
}

type directFulfillerAdapter struct {
	order order.Service
}

func (a directFulfillerAdapter) FulfillDirectPurchase(ctx context.Context, session *domain.Session, rechargeID snowflake.ID) (recharge.DirectFulfillOutcome, error) {
	res, err := a.order.FulfillDirectPurchase(ctx, session, rechargeID)
	if err != nil {
		return recharge.DirectFulfillOutcome{}, err
	}
	return recharge.DirectFulfillOutcome{
		Handled:        res.Handled,
		Transitioned:   res.Transitioned,
		Completed:      res.Completed,
		Fallback:       res.Fallback,
		DirectID:       res.DirectID,
		BuyerID:        res.BuyerID,
		OrderID:        res.OrderID,
		ProductName:    res.ProductName,
		SKUName:        res.SKUName,
		CashAmountFen:  res.CashAmountFen,
		FallbackReason: res.FallbackReason,
	}, nil
}
