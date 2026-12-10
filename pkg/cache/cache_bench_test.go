// Package cache 提供核心热路径与编解码器的微基准测试。
package cache

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	pkgredis "github.com/go-blade/pkg/redis"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

func BenchmarkCache_RedisHit_ZeroLocalLock(b *testing.B) {
	pkgredis.SetRedis(nil)
	mr, err := miniredis.Run()
	if err != nil {
		b.Fatal(err)
	}
	defer mr.Close()

	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	c := NewCache[testProfile](Options{
		Prefix:         "blade:bench:hit:",
		TTLJitterRatio: -1,
		Remote:         rds,
		Namespace:      "bench:hit",
	})
	ctx := context.Background()
	if err := c.Set(ctx, "u1", testProfile{ID: 1, Name: "Bench", Roles: []string{"user"}}, time.Minute); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, ok, gErr := c.Get(ctx, "u1")
			if gErr != nil || !ok {
				b.Fatalf("unexpected get result: ok=%v err=%v", ok, gErr)
			}
		}
	})
}

func BenchmarkCache_GenerationHit(b *testing.B) {
	pkgredis.SetRedis(nil)
	mr, err := miniredis.Run()
	if err != nil {
		b.Fatal(err)
	}
	defer mr.Close()

	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	c := NewCache[testProfile](Options{
		Prefix:         "blade:bench:gen:",
		TTLJitterRatio: -1,
		Remote:         rds,
		Namespace:      "bench:gen",
	})
	ctx := context.Background()
	_, err = c.GetOrLoadWithGeneration(ctx, "u1", time.Minute, func(context.Context) (testProfile, error) {
		return testProfile{ID: 1, Name: "BenchGen", Roles: []string{"admin"}}, nil
	})
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, lErr := c.GetOrLoadWithGeneration(ctx, "u1", time.Minute, func(context.Context) (testProfile, error) {
				return testProfile{}, nil
			})
			if lErr != nil {
				b.Fatalf("unexpected generation hit error: %v", lErr)
			}
		}
	})
}

func BenchmarkEncryptedCodec(b *testing.B) {
	codec, err := NewEncryptedCodec[testProfile](EncryptedCodecOptions[testProfile]{
		ActiveKeyID: "k1",
		Keys:        map[string][]byte{"k1": bytes.Repeat([]byte{0x42}, 32)},
	})
	if err != nil {
		b.Fatal(err)
	}
	val := testProfile{ID: 9001, Name: "CipherBench", Roles: []string{"admin", "finance"}}
	key := "blade:bench:enc:{u9001}:profile"

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		enc, eErr := codec.EncodeKey(key, val)
		if eErr != nil {
			b.Fatal(eErr)
		}
		if _, dErr := codec.DecodeKey(key, enc); dErr != nil {
			b.Fatal(dErr)
		}
	}
}

func BenchmarkLocalLRU(b *testing.B) {
	lru := newLocalLRU[string](10000)
	now := time.Now()
	exp := now.Add(time.Minute)
	keys := make([]string, 1024)
	for i := range keys {
		keys[i] = fmt.Sprintf("k:%d", i)
		lru.set(keys[i], "s1", "val", false, exp)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k := keys[i&(len(keys)-1)]
		lru.get(k, now)
		lru.set(k, "s1", "val", false, exp)
	}
}
