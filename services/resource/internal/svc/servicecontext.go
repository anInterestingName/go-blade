// Package svc 维护资源与附件管理微服务的全局依赖与上下文。
package svc

import (
	"fmt"
	"strings"
	"sync"

	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/redis"
	"github.com/go-blade/services/resource/internal/config"
	"gorm.io/gorm"
)

const defaultMaxTenantProviderCacheEntries = 256

// ServiceContext 存放资源与附件管理微服务的 GORM 数据库、默认 OSS Provider、租户动态 Provider 缓存及消息队列 Broker 依赖。
type ServiceContext struct {
	Config             config.Config
	DB                 *gorm.DB
	DefaultProvider    oss.Provider
	MQBroker           mq.Broker
	providerMu         sync.RWMutex
	tenantProviders    map[string]oss.Provider
	providerOrder      []string
	maxTenantProviders int
}

// EnsureCryptoReady 注入配置文件或环境变量提供的全局主密钥，并在非 dev 环境未就绪时 Fail-Fast 返回错误。
func EnsureCryptoReady(c config.Config) error {
	if key := c.ResolveCryptoMasterKey(); key != "" {
		return crypto.SetGlobalKey(key)
	}
	return c.Validate()
}

// NewServiceContext 初始化 ServiceContext 实例。
func NewServiceContext(c config.Config, customBroker ...mq.Broker) *ServiceContext {
	if err := EnsureCryptoReady(c); err != nil {
		panic(fmt.Sprintf("init resource crypto failed: %v", err))
	}
	var db *gorm.DB
	if c.DB.Driver != "" || c.DB.DSN != "" {
		var err error
		db, err = database.InitGorm(c.DB)
		if err != nil {
			panic(fmt.Sprintf("init resource database failed: %v", err))
		}
	}

	if c.Redis.IsEnabled() {
		if _, err := redis.InitRedis(c.Redis); err != nil {
			panic(fmt.Sprintf("init resource redis failed: %v", err))
		}
	}

	var defaultProvider oss.Provider
	ossCfg := c.OSS
	if strings.TrimSpace(ossCfg.Driver) != "" || strings.TrimSpace(ossCfg.Endpoint) != "" {
		var err error
		defaultProvider, err = oss.NewProvider(ossCfg)
		if err != nil {
			panic(fmt.Sprintf("init default resource storage failed: %v", err))
		}
	}

	mqCfg := c.MQ
	if mqCfg.ServiceName == "" {
		mqCfg.ServiceName = "service-resource"
	}
	broker, mqErr := mq.NewOptionalBroker(mqCfg, customBroker...)
	if mqErr != nil {
		panic(fmt.Sprintf("init resource mq broker failed: %v", mqErr))
	}

	return &ServiceContext{
		Config:             c,
		DB:                 db,
		DefaultProvider:    defaultProvider,
		MQBroker:           broker,
		tenantProviders:    make(map[string]oss.Provider),
		maxTenantProviders: defaultMaxTenantProviderCacheEntries,
	}
}

// InvalidateTenantProvider 按租户前缀清理已缓存的动态 OSS Provider 实例；tenantID 为空时清空全部缓存。
func (s *ServiceContext) InvalidateTenantProvider(tenantID string) {
	if s == nil {
		return
	}
	s.providerMu.Lock()
	defer s.providerMu.Unlock()
	if tenantID == "" {
		s.tenantProviders = make(map[string]oss.Provider)
		s.providerOrder = nil
		return
	}
	prefix := tenantID + ":"
	for k := range s.tenantProviders {
		if strings.HasPrefix(k, prefix) {
			delete(s.tenantProviders, k)
		}
	}
	if len(s.providerOrder) > 0 {
		kept := s.providerOrder[:0]
		for _, k := range s.providerOrder {
			if _, ok := s.tenantProviders[k]; ok {
				kept = append(kept, k)
			}
		}
		s.providerOrder = kept
	}
}

// LoadStorageProvider 按配置内容摘要复用实例并限制最大缓存条目上限；调用方每次先读取数据库，不缓存启用状态。
func (s *ServiceContext) LoadStorageProvider(key string, build func() (oss.Provider, error)) (oss.Provider, error) {
	s.providerMu.RLock()
	if p, ok := s.tenantProviders[key]; ok {
		s.providerMu.RUnlock()
		return p, nil
	}
	s.providerMu.RUnlock()

	p, err := build()
	if err != nil {
		return nil, err
	}

	s.providerMu.Lock()
	defer s.providerMu.Unlock()
	if existing, ok := s.tenantProviders[key]; ok {
		return existing, nil
	}
	if s.tenantProviders == nil {
		s.tenantProviders = make(map[string]oss.Provider)
	}
	limit := s.maxTenantProviders
	if limit <= 0 {
		limit = defaultMaxTenantProviderCacheEntries
	}
	for len(s.tenantProviders) >= limit && len(s.providerOrder) > 0 {
		oldest := s.providerOrder[0]
		s.providerOrder = s.providerOrder[1:]
		delete(s.tenantProviders, oldest)
	}
	if len(s.tenantProviders) >= limit {
		for k := range s.tenantProviders {
			delete(s.tenantProviders, k)
			break
		}
	}
	s.tenantProviders[key] = p
	s.providerOrder = append(s.providerOrder, key)
	return p, nil
}
