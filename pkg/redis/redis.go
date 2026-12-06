// Package redis 提供基于 go-zero 与 go-redis 的 Redis 客户端单例及通用客户端工厂封装能力。
package redis

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	goredis "github.com/redis/go-redis/v9"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

const (
	defaultDialTimeout  = 5 * time.Second
	defaultReadTimeout  = 30 * time.Second
	defaultWriteTimeout = 10 * time.Second
)

var (
	// ErrRedisDisabled 表示 Redis 已被配置显式关闭。
	ErrRedisDisabled = errors.New("redis is disabled")
	// ErrRedisNotInitialized 表示 Redis 客户端未被初始化。
	ErrRedisNotInitialized = errors.New("redis client is not initialized")
)

var (
	defaultRedis  *zeroredis.Redis
	defaultConfig *Config
	mu            sync.RWMutex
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
	c.Host = strings.TrimSpace(c.Host)
	if c.Host == "" {
		c.Host = "127.0.0.1:6379"
	}
	c.Type = strings.ToLower(strings.TrimSpace(c.Type))
	if c.Type == "" {
		c.Type = zeroredis.NodeType
	}
	if c.PingTimeout <= 0 {
		c.PingTimeout = time.Second
	}
}

// InitRedis 初始化 Redis 全局单例实例，并保存规范化后的连接配置快照。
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

	snapshot := cfg
	if snapshot.Enabled != nil {
		enabled := *snapshot.Enabled
		snapshot.Enabled = &enabled
	}
	defaultRedis = client
	defaultConfig = &snapshot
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
// 传入 nil 时同时清空全局客户端与连接配置快照；传入非空实例时同步更新基于实例字段推导的连接配置快照。
func SetRedis(r *zeroredis.Redis) {
	mu.Lock()
	defer mu.Unlock()
	defaultRedis = r
	if r == nil {
		defaultConfig = nil
		return
	}
	snapshot := deriveConfigFromRedis(r)
	defaultConfig = &snapshot
}

// NewUniversalClient 基于当前全局 Redis 连接配置快照构建 go-redis 通用客户端。
// 支持单节点 ("node") 与集群 ("cluster"，兼容逗号分隔多节点及单 Seed 节点) 部署模式，
// 并在开启 TLS 时强制启用 TLS 1.2 及以上版本，同时为阻塞命令（如 XREAD / XREADGROUP BLOCK）保留安全读取超时。
// 若全局 Redis 尚未初始化则返回 ErrRedisNotInitialized；返回错误绝不包含认证密码。
func NewUniversalClient() (goredis.UniversalClient, error) {
	mu.RLock()
	if defaultRedis == nil {
		mu.RUnlock()
		return nil, ErrRedisNotInitialized
	}
	var cfg Config
	if defaultConfig != nil {
		cfg = *defaultConfig
	} else {
		cfg = deriveConfigFromRedis(defaultRedis)
	}
	mu.RUnlock()

	return buildUniversalClient(cfg)
}

func deriveConfigFromRedis(r *zeroredis.Redis) Config {
	typ := strings.ToLower(strings.TrimSpace(r.Type))
	if typ == "" {
		typ = zeroredis.NodeType
	}
	return Config{
		Host:        strings.TrimSpace(r.Addr),
		Type:        typ,
		Pass:        r.Pass,
		PingTimeout: time.Second,
	}
}

func buildUniversalClient(cfg Config) (goredis.UniversalClient, error) {
	typ := strings.ToLower(strings.TrimSpace(cfg.Type))
	if typ == "" {
		typ = zeroredis.NodeType
	}

	var tlsConfig *tls.Config
	if cfg.TLS {
		tlsConfig = &tls.Config{
			MinVersion: tls.VersionTLS12,
		}
	}

	dialTimeout := defaultDialTimeout
	if cfg.PingTimeout > dialTimeout {
		dialTimeout = cfg.PingTimeout
	}
	readTimeout := defaultReadTimeout
	if cfg.PingTimeout*3 > readTimeout {
		readTimeout = cfg.PingTimeout * 3
	}

	switch typ {
	case zeroredis.NodeType:
		addrs, err := parseRedisAddrs(cfg.Host)
		if err != nil {
			return nil, err
		}
		if len(addrs) != 1 {
			return nil, errors.New("redis node mode requires exactly one host address")
		}
		return goredis.NewClient(&goredis.Options{
			Addr:                  addrs[0],
			Password:              cfg.Pass,
			DialTimeout:           dialTimeout,
			ReadTimeout:           readTimeout,
			WriteTimeout:          defaultWriteTimeout,
			ContextTimeoutEnabled: true,
			TLSConfig:             tlsConfig,
		}), nil
	case zeroredis.ClusterType:
		addrs, err := parseRedisAddrs(cfg.Host)
		if err != nil {
			return nil, err
		}
		return goredis.NewClusterClient(&goredis.ClusterOptions{
			Addrs:                 addrs,
			Password:              cfg.Pass,
			DialTimeout:           dialTimeout,
			ReadTimeout:           readTimeout,
			WriteTimeout:          defaultWriteTimeout,
			ContextTimeoutEnabled: true,
			TLSConfig:             tlsConfig,
		}), nil
	default:
		return nil, fmt.Errorf("unsupported redis type: %s", typ)
	}
}

func parseRedisAddrs(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	addrs := make([]string, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for _, part := range parts {
		addr := strings.TrimSpace(part)
		if addr == "" {
			continue
		}
		if _, exists := seen[addr]; exists {
			continue
		}
		seen[addr] = struct{}{}
		addrs = append(addrs, addr)
	}
	if len(addrs) == 0 {
		return nil, errors.New("redis host address list is empty")
	}
	return addrs, nil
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
