// Package redis 提供基于 go-zero 的 Redis 客户端单例封装与防重放验证码存储能力。
package redis

import (
	"context"
	"errors"
	"sync"
	"time"

	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

var (
	// ErrRedisDisabled 表示 Redis 已被配置显式关闭。
	ErrRedisDisabled = errors.New("redis is disabled")
	// ErrRedisNotInitialized 表示 Redis 客户端未被初始化。
	ErrRedisNotInitialized = errors.New("redis client is not initialized")
)

var (
	defaultRedis *zeroredis.Redis
	mu           sync.RWMutex
)

// Config Redis 连接配置结构体。
type Config struct {
	// Enabled 是否启用 Redis；未指定时由 Host 是否配置决定，false 时忽略连接配置。
	Enabled *bool `json:",optional"`
	// Host Redis 节点或集群连接地址，默认 "127.0.0.1:6379"。
	Host string `json:",default=127.0.0.1:6379"`
	// Type 部署架构类型，可选 "node" 或 "cluster"，默认 "node"。
	Type string `json:",default=node,options=node|cluster"`
	// Pass Redis 认证密码，可选。
	Pass string `json:",optional"`
	// TLS 是否开启 TLS 加密传输，可选。
	TLS bool `json:",optional"`
	// PingTimeout Redis Ping 心跳超时时间，默认 1s。
	PingTimeout time.Duration `json:",default=1s"`
}

// IsEnabled 返回是否启用 Redis，显式开关优先于连接地址。
func (c Config) IsEnabled() bool {
	if c.Enabled != nil {
		return *c.Enabled
	}
	return c.Host != ""
}

// applyDefaults 补全 Config 的零值，提供默认配置项。
func (c *Config) applyDefaults() {
	if c.Host == "" {
		c.Host = "127.0.0.1:6379"
	}
	if c.Type == "" {
		c.Type = zeroredis.NodeType
	}
	if c.PingTimeout == 0 {
		c.PingTimeout = time.Second
	}
}

// InitRedis 初始化 Redis 全局单例实例。
// 支持在初始化失败后重试，避免死锁；线程安全。
func InitRedis(cfg Config) (*zeroredis.Redis, error) {
	if cfg.Enabled != nil && !*cfg.Enabled {
		return nil, ErrRedisDisabled
	}
	cfg.applyDefaults()

	mu.Lock()
	defer mu.Unlock()

	conf := zeroredis.RedisConf{
		Host:        cfg.Host,
		Type:        cfg.Type,
		Pass:        cfg.Pass,
		Tls:         cfg.TLS,
		PingTimeout: cfg.PingTimeout,
	}

	client, err := zeroredis.NewRedis(conf)
	if err != nil {
		return nil, err
	}

	defaultRedis = client
	return defaultRedis, nil
}

// GetRedis 获取全局 Redis 客户端单例。
// 若尚未初始化，则返回 ErrRedisNotInitialized。
func GetRedis() (*zeroredis.Redis, error) {
	mu.RLock()
	defer mu.RUnlock()

	if defaultRedis == nil {
		return nil, ErrRedisNotInitialized
	}
	return defaultRedis, nil
}

// SetRedis 用于在单元测试中注入自定义或 mock 的 Redis 客户端实例。
func SetRedis(r *zeroredis.Redis) {
	mu.Lock()
	defer mu.Unlock()
	defaultRedis = r
}

// PingContext 对全局已初始化的 Redis 客户端执行存活/就绪 Ping 探测。
// 若 Redis 尚未初始化则返回 ErrRedisNotInitialized；若 Ping 返回 false 则返回连接不可用错误。
func PingContext(ctx context.Context) error {
	client, err := GetRedis()
	if err != nil {
		return err
	}
	if !client.PingCtx(ctx) {
		return errors.New("redis ping failed")
	}
	return nil
}
