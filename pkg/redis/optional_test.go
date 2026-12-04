// Package redis 验证显式关闭 Redis 时不会初始化外部连接。
package redis

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestRedisDisabled_IgnoresAddress 验证关闭开关优先于地址，且不会创建全局 Redis 实例。
func TestRedisDisabled_IgnoresAddress(t *testing.T) {
	SetRedis(nil)
	t.Cleanup(func() { SetRedis(nil) })
	enabled := false
	cfg := Config{Enabled: &enabled, Host: "unreachable.invalid:6379"}
	require.False(t, cfg.IsEnabled())
	client, err := InitRedis(cfg)
	require.ErrorIs(t, err, ErrRedisDisabled)
	require.Nil(t, client)
	_, err = GetRedis()
	require.ErrorIs(t, err, ErrRedisNotInitialized)
	require.False(t, Config{}.IsEnabled())
	require.True(t, Config{Host: "localhost:6379"}.IsEnabled())
}

// TestCaptchaWithoutRedis_SingleConsumptionAndExpiry 验证本地验证码支持图片生成、错误重试、并发单次消费和到期失效。
func TestCaptchaWithoutRedis_SingleConsumptionAndExpiry(t *testing.T) {
	SetRedis(nil)
	t.Cleanup(func() { SetRedis(nil) })
	captcha, err := GenerateCaptcha(t.Context(), time.Minute)
	require.NoError(t, err)
	require.Contains(t, captcha.Image, "data:image/png;base64,")
	valid, err := VerifyCaptcha(t.Context(), captcha.Key, "incorrect", true)
	require.NoError(t, err)
	require.False(t, valid)
	var successes atomic.Int32
	var workers sync.WaitGroup
	for range 32 {
		workers.Go(func() {
			valid, err := VerifyCaptcha(t.Context(), captcha.Key, captcha.Code, true)
			if err == nil && valid {
				successes.Add(1)
			}
		})
	}
	workers.Wait()
	require.EqualValues(t, 1, successes.Load())
	expired, err := GenerateCaptcha(t.Context(), time.Millisecond)
	require.NoError(t, err)
	time.Sleep(5 * time.Millisecond)
	valid, err = VerifyCaptcha(t.Context(), expired.Key, expired.Code, true)
	require.NoError(t, err)
	require.False(t, valid)
}
