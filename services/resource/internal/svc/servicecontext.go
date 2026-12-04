// Package svc 维护资源与附件管理微服务的全局依赖与上下文。
package svc

import (
	"fmt"
	"sync"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/redis"
	"github.com/go-blade/services/resource/internal/config"
	"gorm.io/gorm"
)

// ServiceContext 存放资源与附件管理微服务的 GORM 数据库、默认 OSS Provider、租户动态 Provider 缓存及消息队列 Broker 依赖。
type ServiceContext struct {
	Config          config.Config
	DB              *gorm.DB
	DefaultProvider oss.Provider
	MQBroker        mq.Broker
	providerMu      sync.RWMutex
	tenantProviders map[string]oss.Provider
}

// NewServiceContext 初始化 ServiceContext 实例。
func NewServiceContext(c config.Config, customBroker ...mq.Broker) *ServiceContext {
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

	ossCfg := c.OSS
	if ossCfg.Driver == "" && ossCfg.BaseDir == "" {
		ossCfg.Driver = oss.DriverMemory
	}
	defaultProvider, err := oss.NewProvider(ossCfg)
	if err != nil {
		panic("init default resource storage failed; refusing to replace the configured storage with memory")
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
		Config:          c,
		DB:              db,
		DefaultProvider: defaultProvider,
		MQBroker:        broker,
		tenantProviders: make(map[string]oss.Provider),
	}
}

// InvalidateTenantProvider 清理指定租户缓存的动态 OSS Provider 实例。
func (s *ServiceContext) InvalidateTenantProvider(tenantID string) {
	if s == nil {
		return
	}
	s.providerMu.Lock()
	defer s.providerMu.Unlock()
	if tenantID == "" {
		s.tenantProviders = make(map[string]oss.Provider)
		return
	}
	delete(s.tenantProviders, tenantID)
}

// GetCachedTenantProvider 读取指定租户已缓存的动态 OSS Provider。
func (s *ServiceContext) GetCachedTenantProvider(tenantID string) (oss.Provider, bool) {
	if s == nil {
		return nil, false
	}
	s.providerMu.RLock()
	defer s.providerMu.RUnlock()
	p, ok := s.tenantProviders[tenantID]
	return p, ok
}

// SetCachedTenantProvider 缓存指定租户的动态 OSS Provider。
func (s *ServiceContext) SetCachedTenantProvider(tenantID string, p oss.Provider) {
	if s == nil || tenantID == "" || p == nil {
		return
	}
	s.providerMu.Lock()
	defer s.providerMu.Unlock()
	if s.tenantProviders == nil {
		s.tenantProviders = make(map[string]oss.Provider)
	}
	s.tenantProviders[tenantID] = p
}

// LoadStorageProvider 按配置内容摘要复用实例；调用方每次先读取数据库，不缓存启用状态。
func (s *ServiceContext) LoadStorageProvider(key string, build func() (oss.Provider, error)) (oss.Provider, error) {
	s.providerMu.Lock()
	defer s.providerMu.Unlock()
	if p, ok := s.tenantProviders[key]; ok {
		return p, nil
	}
	p, err := build()
	if err == nil {
		if s.tenantProviders == nil {
			s.tenantProviders = make(map[string]oss.Provider)
		}
		s.tenantProviders[key] = p
	}
	return p, err
}
