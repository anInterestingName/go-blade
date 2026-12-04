// Package config 定义系统微服务的配置模型。
package config

import (
	"errors"
	"fmt"
	"strings"
	"time"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/mq"
	pkgredis "github.com/go-blade/pkg/redis"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/rest"
)

// MaxRuntimeSettingCacheTTL 限定受管设置常规读取缓存的硬性上限（30 秒）。
const MaxRuntimeSettingCacheTTL = 30 * time.Second

// RuntimeSettingCallerConfig 定义允许读取特定命名空间运行期配置的服务调用方与凭证。
type RuntimeSettingCallerConfig struct {
	// Caller 调用方服务名称（如 "service-vpn"）。
	Caller string `json:"caller"`
	// Credential 是配置中心提供的 32 字节 Base64URL 服务凭证。
	Credential string `json:"credential,optional"`
	// CredentialFile 32 字节 Base64URL 服务凭证文件路径。
	CredentialFile string `json:"credentialFile,optional"`
	// Namespaces 允许该调用方读取的配置命名空间列表。
	Namespaces []string `json:"namespaces"`
	// TenantIDs 限制调用方读取的租户。机器主体必须命中非空名单。
	TenantIDs []string `json:"tenantIds,optional"`
}

// RuntimeSettingsConfig 定义 System 运行时配置服务的缓存有效期与服务调用方授权策略。
type RuntimeSettingsConfig struct {
	// CacheTTL 常规读取共享 Redis 缓存有效期，最大 30 秒，默认 30 秒。
	CacheTTL time.Duration `json:"cacheTTL,optional"`
	// Callers 允许调用运行期读取接口的受信内网服务列表。
	Callers []RuntimeSettingCallerConfig `json:"callers,optional"`
}

// Config 包含 system 微服务运行所需的全部配置。
type Config struct {
	rest.RestConf
	RpcServer pkgrpc.ServerConfig `json:"rpcServer,optional"`
	// LegacyUserIdentity 临时允许迁移前的独立账号与资料邮箱写入。
	LegacyUserIdentity bool `json:",optional"`

	Nacos           pkgconfig.NacosConfig `json:"nacos,optional"`
	Redis           pkgredis.Config       `json:"redis,optional"`
	DB              database.Config       `json:"db,optional"`
	MQ              mq.Config             `json:"mq,optional"`
	RuntimeSettings RuntimeSettingsConfig `json:"runtimeSettings,optional"`
}

// GetNacos 返回 Nacos 配置中心与服务注册配置，实现 pkgconfig 的 nacosHolder 接口。
func (c Config) GetNacos() pkgconfig.NacosConfig {
	return c.Nacos
}

// ResolveRuntimeSettings 解析并校验运行时配置缓存上限与服务调用方策略。
func (c Config) ResolveRuntimeSettings() (time.Duration, map[string]pkgrpc.ServiceCallerPolicy, error) {
	ttl := c.RuntimeSettings.CacheTTL
	if ttl <= 0 {
		ttl = MaxRuntimeSettingCacheTTL
	} else if ttl > MaxRuntimeSettingCacheTTL {
		logx.Errorf("[system-settings] runtimeSettings.cacheTTL=%s exceeds ceiling %s, clamping to %s", ttl, MaxRuntimeSettingCacheTTL, MaxRuntimeSettingCacheTTL)
		ttl = MaxRuntimeSettingCacheTTL
	}

	policies := make(map[string]pkgrpc.ServiceCallerPolicy, len(c.RuntimeSettings.Callers))
	for i, entry := range c.RuntimeSettings.Callers {
		caller := strings.TrimSpace(entry.Caller)
		if caller == "" {
			return 0, nil, errors.New("runtimeSettings.callers caller cannot be empty")
		}
		if _, dup := policies[caller]; dup {
			return 0, nil, errors.New("runtimeSettings.callers contains duplicate caller: " + caller)
		}
		var cred string
		if !pkgrpc.MachineAuthenticationEnabled() {
			credentialFile := strings.TrimSpace(entry.CredentialFile)
			if entry.Credential == "" && credentialFile == "" {
				return 0, nil, fmt.Errorf("runtimeSettings.callers[%d] (%q): configure Credential or CredentialFile for shared credentials, or enable OAuth2 RPC with BLADE_RPC_ISSUER and its deployment configuration", i, caller)
			}
			var err error
			cred, err = pkgrpc.ResolveServiceCredential(entry.Credential, credentialFile)
			if err != nil {
				return 0, nil, fmt.Errorf("runtimeSettings.callers[%d] (%q): %w", i, caller, err)
			}
		}
		if len(entry.Namespaces) == 0 {
			return 0, nil, errors.New("runtimeSettings.callers namespaces cannot be empty for " + caller)
		}
		nsSet := make(map[string]struct{}, len(entry.Namespaces))
		for _, ns := range entry.Namespaces {
			trimmed := strings.TrimSpace(ns)
			if trimmed == "" {
				return 0, nil, errors.New("runtimeSettings.callers contains empty namespace for " + caller)
			}
			nsSet[trimmed] = struct{}{}
		}
		var tenantSet map[string]struct{}
		if len(entry.TenantIDs) > 0 {
			tenantSet = make(map[string]struct{}, len(entry.TenantIDs))
			for _, tid := range entry.TenantIDs {
				trimmed := strings.TrimSpace(tid)
				if trimmed == "" {
					return 0, nil, errors.New("runtimeSettings.callers contains empty tenantId for " + caller)
				}
				tenantSet[trimmed] = struct{}{}
			}
		}
		policies[caller] = pkgrpc.ServiceCallerPolicy{
			Caller:            caller,
			Credential:        cred,
			AllowedNamespaces: nsSet,
			AllowedTenants:    tenantSet,
		}
	}
	return ttl, policies, nil
}
