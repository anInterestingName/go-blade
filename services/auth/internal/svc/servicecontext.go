// Package svc 维护认证微服务的运行时上下文与依赖组件。
package svc

import (
	"fmt"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	pkgrpc "github.com/go-blade/pkg/rpc"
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
	SessionClock func() time.Time
	Config       config.Config
	JWTHandler   *jwt.JWTHandler
	Redis        *redis.Redis
	DB           *gorm.DB
	HydraClient  hydra.AdminClient
	// ClientAdmin 提供协议客户端管理能力，与登录 challenge 适配分离。
	ClientAdmin hydra.ClientAdmin
	// SystemClient 每次客户端管理操作实时复核账号和权限。
	SystemClient systemv1.SystemServiceClient
	// MailSender 只在显式启用邮箱功能时配置，测试可注入隔离收件箱。
	MailSender mail.Sender
	// MailQueue 有界后台投递器，避免公开接口通过SMTP耗时泄露绑定状态。
	MailQueue  *mail.Dispatcher
	systemConn *grpc.ClientConn
}

// NewServiceContext 根据配置初始化 ServiceContext 实例。
func NewServiceContext(c config.Config) *ServiceContext {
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
		rds, _ = pkgredis.GetRedis()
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

	result := &ServiceContext{
		Config:      c,
		JWTHandler:  jwtHandler,
		Redis:       rds,
		DB:          db,
		HydraClient: hydraClient,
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
	}
	if c.Email.Enabled && c.Email.Validate() == nil {
		result.MailSender = &mail.SMTPSender{Config: c.Email}
		result.MailQueue = mail.NewDispatcher(result.MailSender)
	}
	return result
}

// Close 释放认证服务的系统权限连接。
func (s *ServiceContext) Close() {
	if s.systemConn != nil {
		_ = s.systemConn.Close()
	}
}
