// Package testkit 提供认证微服务 (service-auth) 的进程内嵌入式测试装配器，供跨服务全栈 E2E 测试复用。
package testkit

import (
	"context"
	"strings"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/hydra"
	"github.com/go-blade/services/auth/internal/mail"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/server"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
)

// NewPasswordResetAuthServer 装配真实密码重置 RPC 和隔离收件箱，使用已初始化的数据库。
func NewPasswordResetAuthServer(db *gorm.DB, rds *redis.Redis, jwtSecret string, sender interface {
	Send(context.Context, string, string) error
}) (authv1.AuthServiceServer, func(context.Context) error) {
	ctx := svc.NewServiceContext(config.Config{Auth: config.AuthConfig{
		BrowserSessionEnabled: true,
		AccessSecret:          jwtSecret,
		AccessExpire:          900,
		RefreshExpire:         86400,
		Issuer:                "blade",
	}})
	ctx.DB, ctx.Redis, ctx.MailSender = db, rds, sender
	ctx.Config.Email = mail.Config{Enabled: true, HMACSecret: strings.Repeat("synthetic-password-reset-key", 2)}
	ctx.MailQueue = mail.NewDispatcher(sender)
	return server.NewAuthServer(ctx), ctx.MailQueue.Close
}

// NewEmbeddedAuthServer 使用指定的共享 GORM 数据库、Redis 与 JWT 密钥构造真实的 AuthServiceServer 实例并自动迁移表结构。
func NewEmbeddedAuthServer(db *gorm.DB, rds *redis.Redis, jwtSecret string, browserSessions ...bool) (authv1.AuthServiceServer, error) {
	enabled := len(browserSessions) > 0 && browserSessions[0]
	return newEmbeddedAuthServer(db, rds, jwtSecret, enabled, "", nil)
}

// NewEmbeddedHydraAuthServer 构造启用了 Ory Hydra Admin URL（及可选浏览器会话）的真实 AuthServiceServer 实例，供 OIDC Challenge E2E 测试复用。
func NewEmbeddedHydraAuthServer(db *gorm.DB, rds *redis.Redis, jwtSecret, hydraAdminURL string) (authv1.AuthServiceServer, error) {
	return newEmbeddedAuthServer(db, rds, jwtSecret, true, hydraAdminURL, nil)
}

// NewEmbeddedEmailAuthServer 构造使用隔离收件箱的注册认证测试服务，不连接真实邮件服务。
func NewEmbeddedEmailAuthServer(db *gorm.DB, rds *redis.Redis, jwtSecret string, sender interface {
	Send(context.Context, string, string) error
}) (authv1.AuthServiceServer, error) {
	return newEmbeddedAuthServer(db, rds, jwtSecret, false, "", sender)
}

func newEmbeddedAuthServer(db *gorm.DB, rds *redis.Redis, jwtSecret string, enabled bool, hydraAdminURL string, sender interface {
	Send(context.Context, string, string) error
}) (authv1.AuthServiceServer, error) {
	if db != nil {
		if err := db.AutoMigrate(&model.User{}, &model.Role{}, &model.Tenant{}, &model.Param{}); err != nil {
			return nil, err
		}
		if enabled {
			if err := db.AutoMigrate(&model.BrowserSession{}, &model.ConsumedSessionCredential{}); err != nil {
				return nil, err
			}
		}
		if sender != nil {
			if err := db.AutoMigrate(&model.EmailBinding{}, &model.EmailCode{}, &model.EmailRate{}, &model.EmailFlow{}); err != nil {
				return nil, err
			}
		}
	}
	ctx := svc.NewServiceContext(config.Config{
		Auth: config.AuthConfig{
			LegacyUserIdentity:    true,
			BrowserSessionEnabled: enabled,
			AccessSecret:          jwtSecret,
			AccessExpire:          7200,
			RefreshExpire:         86400,
			Issuer:                "blade",
			HydraAdminURL:         hydraAdminURL,
		},
	})
	ctx.DB = db
	ctx.Redis = rds
	if hydraAdminURL != "" {
		ctx.HydraClient = hydra.NewHTTPAdminClient(hydraAdminURL)
		ctx.ClientAdmin = hydra.NewHTTPAdminClient(hydraAdminURL)
	}
	if sender != nil {
		ctx.MailSender = sender
		ctx.Config.Email.Enabled = true
		ctx.Config.Email.HMACSecret = strings.Repeat("synthetic-registration-key", 2)
	}
	return server.NewAuthServer(ctx), nil
}
