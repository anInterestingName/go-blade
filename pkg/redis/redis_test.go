package redis

import (
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

func TestConfig_ApplyDefaults(t *testing.T) {
	cfg := Config{}
	cfg.applyDefaults()

	if cfg.Host != "127.0.0.1:6379" {
		t.Errorf("expected default Host 127.0.0.1:6379, got %s", cfg.Host)
	}
	if cfg.Type != zeroredis.NodeType {
		t.Errorf("expected default Type %s, got %s", zeroredis.NodeType, cfg.Type)
	}
	if cfg.PingTimeout != time.Second {
		t.Errorf("expected default PingTimeout 1s, got %v", cfg.PingTimeout)
	}
}

func TestInitRedis_And_GetRedis(t *testing.T) {
	// 重置全局 Redis
	SetRedis(nil)
	t.Cleanup(func() { SetRedis(nil) })

	// 未初始化时 GetRedis 应当报错
	_, err := GetRedis()
	if err == nil {
		t.Fatal("expected error when redis is not initialized, got nil")
	}

	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("failed to start miniredis: %v", err)
	}
	defer mr.Close()

	// 初始化 Redis
	client, err := InitRedis(Config{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	if err != nil {
		t.Fatalf("InitRedis failed: %v", err)
	}
	if client == nil {
		t.Fatal("expected non-nil redis client")
	}

	// 再次获取
	got, err := GetRedis()
	if err != nil {
		t.Fatalf("GetRedis failed: %v", err)
	}
	if got == nil {
		t.Fatal("expected non-nil redis client from GetRedis")
	}
}
