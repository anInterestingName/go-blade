// Package cache 提供基于预编译 *zeroredis.Script (ScriptRunCtx / EVALSHA) 的原子 Redis 脚本及兼容 Mock 降级封装。
package cache

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"
	"time"

	goredis "github.com/redis/go-redis/v9"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

type remoteScriptRunner interface {
	ScriptRunCtx(ctx context.Context, script *zeroredis.Script, keys []string, args ...any) (any, error)
}

type remoteIncr interface {
	IncrCtx(ctx context.Context, key string) (int64, error)
}

type remotePipeliner interface {
	PipelinedCtx(ctx context.Context, fn func(zeroredis.Pipeliner) error) error
}

type remotePrefixScanner interface {
	ScanCtx(ctx context.Context, cursor uint64, match string, count int64) ([]string, uint64, error)
}

// setPXScript 以毫秒精度原子写入缓存键。
// KEYS[1]: 数据缓存键
// ARGV[1]: 序列化载荷
// ARGV[2]: 过期毫秒数 (> 0)
var setPXScript = zeroredis.NewScript(`
redis.call("SET", KEYS[1], ARGV[1], "PX", tonumber(ARGV[2]))
return 1
`)

// epochBumpScript 原子推进 Epoch 版本号并刷新 TTL。
// 若键不存在则以大于 0 的 unixMilli 初始化，防止 allkeys-lru 逐出后回退到 e0 重生旧版本数据。
// KEYS[1]: Epoch 键
// ARGV[1]: 当前 Unix 毫秒时间戳 (> 0)
// ARGV[2]: Epoch 保留秒数
var epochBumpScript = zeroredis.NewScript(`
local ttlSec = tonumber(ARGV[2])
if redis.call("EXISTS", KEYS[1]) == 0 then
	redis.call("SET", KEYS[1], ARGV[1], "EX", ttlSec)
	return tonumber(ARGV[1])
end
local nxt = redis.call("INCR", KEYS[1])
redis.call("EXPIRE", KEYS[1], ttlSec)
return nxt
`)

// genAcquireScript 在 Singleflight 内部 1 RTT 内执行 Double-Check 并原子获取/初始化 Generation 令牌。
// KEYS[1]: 数据缓存键
// KEYS[2]: Generation 栅栏键 (:gen)
// ARGV[1]: 新生成的随机令牌
// ARGV[2]: Generation 键过期毫秒数
var genAcquireScript = zeroredis.NewScript(`
local data = redis.call("GET", KEYS[1])
if data ~= false then
	return {1, data}
end
redis.call("SET", KEYS[2], ARGV[1], "NX", "PX", tonumber(ARGV[2]))
local gen = redis.call("GET", KEYS[2])
return {0, gen}
`)

// genBackfillScript 采用 Fail-Closed 策略校验 Generation 令牌后原子回填数据或负缓存哨兵。
// 若 :gen 键缺失或与预期令牌不匹配，一律返回 0（stale_skip）。
// KEYS[1]: 数据缓存键
// KEYS[2]: Generation 栅栏键 (:gen)
// ARGV[1]: 期望的 Generation 令牌
// ARGV[2]: 序列化载荷或负缓存哨兵
// ARGV[3]: 剩余有效期毫秒数
var genBackfillScript = zeroredis.NewScript(`
local cur = redis.call("GET", KEYS[2])
if cur == false or cur ~= ARGV[1] then
	return 0
end
redis.call("SET", KEYS[1], ARGV[2], "PX", tonumber(ARGV[3]))
return 1
`)

// genInvalidateScript 原子轮转 Generation 令牌并删除数据键，阻断在途慢回填。
// KEYS[1]: 数据缓存键
// KEYS[2]: Generation 栅栏键 (:gen)
// ARGV[1]: 新生成的随机令牌
// ARGV[2]: Generation 键过期毫秒数
var genInvalidateScript = zeroredis.NewScript(`
redis.call("SET", KEYS[2], ARGV[1], "PX", tonumber(ARGV[2]))
redis.call("DEL", KEYS[1])
return 1
`)

// revBackfillScript 校验单调修订版本栅栏后原子回填数据或负缓存哨兵。
// 若栅栏已存在且 ver < fence，返回 0（stale_skip）；若栅栏缺失或 ver > fence，则推进栅栏至 ver（防旧读覆盖新读）。
// KEYS[1]: 数据缓存键
// KEYS[2]: 修订版本栅栏键 (:rev)
// ARGV[1]: 序列化载荷或负缓存哨兵
// ARGV[2]: 本次加载的版本号
// ARGV[3]: 剩余有效期毫秒数
// ARGV[4]: 栅栏键保留毫秒数
var revBackfillScript = zeroredis.NewScript(`
local rawFence = redis.call("GET", KEYS[2])
local ver = tonumber(ARGV[2])
if rawFence ~= false then
	local fence = tonumber(rawFence)
	if fence ~= nil and ver < fence then
		return 0
	end
	if fence == nil or ver > fence then
		redis.call("SET", KEYS[2], ARGV[2], "PX", tonumber(ARGV[4]))
	end
else
	redis.call("SET", KEYS[2], ARGV[2], "PX", tonumber(ARGV[4]))
end
redis.call("SET", KEYS[1], ARGV[1], "PX", tonumber(ARGV[3]))
return 1
`)

// revInvalidateScript 原子推进单调修订版本栅栏（或刷新既有更大栅栏的 TTL）并删除数据键。
// KEYS[1]: 数据缓存键
// KEYS[2]: 修订版本栅栏键 (:rev)
// ARGV[1]: 已提交的最新版本号
// ARGV[2]: 栅栏键保留毫秒数
var revInvalidateScript = zeroredis.NewScript(`
local rawFence = redis.call("GET", KEYS[2])
local nxt = tonumber(ARGV[1])
if rawFence == false then
	redis.call("SET", KEYS[2], ARGV[1], "PX", tonumber(ARGV[2]))
else
	local cur = tonumber(rawFence)
	if cur == nil or nxt > cur then
		redis.call("SET", KEYS[2], ARGV[1], "PX", tonumber(ARGV[2]))
	else
		redis.call("PEXPIRE", KEYS[2], tonumber(ARGV[2]))
	end
end
redis.call("DEL", KEYS[1])
return 1
`)

func ttlToMillis(d time.Duration) int64 {
	ms := d.Milliseconds()
	if ms <= 0 {
		return 1
	}
	return ms
}

func ttlToSeconds(d time.Duration) int {
	if d <= 0 {
		return 1
	}
	sec := int((d + time.Second - 1) / time.Second)
	if sec <= 0 {
		return 1
	}
	return sec
}

func asInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case uint64:
		return int64(x), true
	case string:
		n, err := strconv.ParseInt(x, 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}

func execSetPX(ctx context.Context, rds RemoteStore, key, value string, ttl time.Duration) error {
	if runner, ok := rds.(remoteScriptRunner); ok {
		_, err := runner.ScriptRunCtx(ctx, setPXScript, []string{key}, value, strconv.FormatInt(ttlToMillis(ttl), 10))
		return err
	}
	return rds.SetexCtx(ctx, key, value, ttlToSeconds(ttl))
}

func execEpochBump(ctx context.Context, rds RemoteStore, epochKey string, epochTTL time.Duration) (int64, error) {
	unixMs := time.Now().UnixMilli()
	if unixMs <= 0 {
		unixMs = 1
	}
	ttlSec := ttlToSeconds(epochTTL)
	if runner, ok := rds.(remoteScriptRunner); ok {
		res, err := runner.ScriptRunCtx(ctx, epochBumpScript, []string{epochKey}, strconv.FormatInt(unixMs, 10), strconv.Itoa(ttlSec))
		if err != nil {
			return 0, err
		}
		if n, ok := asInt64(res); ok && n > 0 {
			return n, nil
		}
		return unixMs, nil
	}
	if incr, ok := rds.(remoteIncr); ok {
		return incr.IncrCtx(ctx, epochKey)
	}
	raw, err := rds.GetCtx(ctx, epochKey)
	if err != nil && !errors.Is(err, goredis.Nil) {
		return 0, err
	}
	next := unixMs
	if raw != "" {
		if cur, pErr := strconv.ParseInt(raw, 10, 64); pErr == nil && cur >= next {
			next = cur + 1
		}
	}
	if err := rds.SetexCtx(ctx, epochKey, strconv.FormatInt(next, 10), ttlSec); err != nil {
		return 0, err
	}
	return next, nil
}

func execReadEpochs(ctx context.Context, rds RemoteStore, globalKey, scopeKey string, readGlobal bool) (int64, int64, error) {
	if !readGlobal {
		raw, err := rds.GetCtx(ctx, scopeKey)
		if err != nil {
			if errors.Is(err, goredis.Nil) {
				return 0, 0, nil
			}
			return 0, 0, err
		}
		if raw == "" {
			return 0, 0, nil
		}
		s, pErr := strconv.ParseInt(raw, 10, 64)
		if pErr != nil {
			return 0, 0, fmt.Errorf("cache: invalid scope epoch %q: %w", raw, pErr)
		}
		return 0, s, nil
	}

	if pipeliner, ok := rds.(remotePipeliner); ok {
		var globalCmd, scopeCmd *goredis.StringCmd
		err := pipeliner.PipelinedCtx(ctx, func(pipe zeroredis.Pipeliner) error {
			globalCmd = pipe.Get(ctx, globalKey)
			scopeCmd = pipe.Get(ctx, scopeKey)
			return nil
		})
		if err != nil && !errors.Is(err, goredis.Nil) {
			return 0, 0, err
		}
		gVal, gErr := parsePipelineEpochCmd(globalCmd)
		if gErr != nil {
			return 0, 0, gErr
		}
		sVal, sErr := parsePipelineEpochCmd(scopeCmd)
		if sErr != nil {
			return 0, 0, sErr
		}
		return gVal, sVal, nil
	}

	rawG, err := rds.GetCtx(ctx, globalKey)
	if err != nil && !errors.Is(err, goredis.Nil) {
		return 0, 0, err
	}
	rawS, err := rds.GetCtx(ctx, scopeKey)
	if err != nil && !errors.Is(err, goredis.Nil) {
		return 0, 0, err
	}
	var gVal, sVal int64
	if rawG != "" {
		gVal, err = strconv.ParseInt(rawG, 10, 64)
		if err != nil {
			return 0, 0, err
		}
	}
	if rawS != "" {
		sVal, err = strconv.ParseInt(rawS, 10, 64)
		if err != nil {
			return 0, 0, err
		}
	}
	return gVal, sVal, nil
}

func parsePipelineEpochCmd(cmd *goredis.StringCmd) (int64, error) {
	if cmd == nil {
		return 0, nil
	}
	err := cmd.Err()
	if errors.Is(err, goredis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	val := cmd.Val()
	if val == "" {
		return 0, nil
	}
	return strconv.ParseInt(val, 10, 64)
}

func execGenAcquire(ctx context.Context, rds RemoteStore, dataKey string, genTTL time.Duration) (hit bool, data string, genToken string, err error) {
	genKey := dataKey + ":gen"
	newToken := rand.Text()
	if runner, ok := rds.(remoteScriptRunner); ok {
		res, sErr := runner.ScriptRunCtx(ctx, genAcquireScript, []string{dataKey, genKey}, newToken, strconv.FormatInt(ttlToMillis(genTTL), 10))
		if sErr != nil {
			return false, "", "", sErr
		}
		arr, ok := res.([]any)
		if !ok || len(arr) < 2 {
			return false, "", "", errors.New("cache: unexpected genAcquireScript result")
		}
		flag, _ := asInt64(arr[0])
		payload, _ := arr[1].(string)
		if flag == 1 {
			return true, payload, "", nil
		}
		return false, "", payload, nil
	}

	raw, gErr := rds.GetCtx(ctx, dataKey)
	if gErr != nil && !errors.Is(gErr, goredis.Nil) {
		return false, "", "", gErr
	}
	if raw != "" {
		return true, raw, "", nil
	}
	curGen, gErr := rds.GetCtx(ctx, genKey)
	if gErr != nil && !errors.Is(gErr, goredis.Nil) {
		return false, "", "", gErr
	}
	if curGen != "" {
		return false, "", curGen, nil
	}
	if sErr := rds.SetexCtx(ctx, genKey, newToken, ttlToSeconds(genTTL)); sErr != nil {
		return false, "", "", sErr
	}
	return false, "", newToken, nil
}

func execGenBackfill(ctx context.Context, rds RemoteStore, dataKey, genToken, value string, remaining time.Duration) (written bool, err error) {
	genKey := dataKey + ":gen"
	if runner, ok := rds.(remoteScriptRunner); ok {
		res, sErr := runner.ScriptRunCtx(ctx, genBackfillScript, []string{dataKey, genKey}, genToken, value, strconv.FormatInt(ttlToMillis(remaining), 10))
		if sErr != nil {
			return false, sErr
		}
		code, _ := asInt64(res)
		return code == 1, nil
	}
	curGen, gErr := rds.GetCtx(ctx, genKey)
	if gErr != nil && !errors.Is(gErr, goredis.Nil) {
		return false, gErr
	}
	if curGen == "" || curGen != genToken {
		return false, nil
	}
	if sErr := rds.SetexCtx(ctx, dataKey, value, ttlToSeconds(remaining)); sErr != nil {
		return false, sErr
	}
	return true, nil
}

func execGenInvalidate(ctx context.Context, rds RemoteStore, dataKey string, genTTL time.Duration) error {
	genKey := dataKey + ":gen"
	newToken := rand.Text()
	if runner, ok := rds.(remoteScriptRunner); ok {
		_, err := runner.ScriptRunCtx(ctx, genInvalidateScript, []string{dataKey, genKey}, newToken, strconv.FormatInt(ttlToMillis(genTTL), 10))
		return err
	}
	if err := rds.SetexCtx(ctx, genKey, newToken, ttlToSeconds(genTTL)); err != nil {
		return err
	}
	_, err := rds.DelCtx(ctx, dataKey)
	return err
}

func execRevBackfill(ctx context.Context, rds RemoteStore, dataKey, value string, ver int64, remaining, fenceTTL time.Duration) (written bool, err error) {
	revKey := dataKey + ":rev"
	if runner, ok := rds.(remoteScriptRunner); ok {
		res, sErr := runner.ScriptRunCtx(
			ctx,
			revBackfillScript,
			[]string{dataKey, revKey},
			value,
			strconv.FormatInt(ver, 10),
			strconv.FormatInt(ttlToMillis(remaining), 10),
			strconv.FormatInt(ttlToMillis(fenceTTL), 10),
		)
		if sErr != nil {
			return false, sErr
		}
		code, _ := asInt64(res)
		return code == 1, nil
	}
	rawFence, gErr := rds.GetCtx(ctx, revKey)
	if gErr != nil && !errors.Is(gErr, goredis.Nil) {
		return false, gErr
	}
	if rawFence != "" {
		fence, pErr := strconv.ParseInt(rawFence, 10, 64)
		if pErr == nil && ver < fence {
			return false, nil
		}
		if pErr != nil || ver > fence {
			if sErr := rds.SetexCtx(ctx, revKey, strconv.FormatInt(ver, 10), ttlToSeconds(fenceTTL)); sErr != nil {
				return false, sErr
			}
		}
	} else {
		if sErr := rds.SetexCtx(ctx, revKey, strconv.FormatInt(ver, 10), ttlToSeconds(fenceTTL)); sErr != nil {
			return false, sErr
		}
	}
	if sErr := rds.SetexCtx(ctx, dataKey, value, ttlToSeconds(remaining)); sErr != nil {
		return false, sErr
	}
	return true, nil
}

func execRevInvalidate(ctx context.Context, rds RemoteStore, dataKey string, committedRev int64, fenceTTL time.Duration) error {
	revKey := dataKey + ":rev"
	if runner, ok := rds.(remoteScriptRunner); ok {
		_, err := runner.ScriptRunCtx(
			ctx,
			revInvalidateScript,
			[]string{dataKey, revKey},
			strconv.FormatInt(committedRev, 10),
			strconv.FormatInt(ttlToMillis(fenceTTL), 10),
		)
		return err
	}
	rawFence, gErr := rds.GetCtx(ctx, revKey)
	if gErr != nil && !errors.Is(gErr, goredis.Nil) {
		return gErr
	}
	nextRev := committedRev
	if rawFence != "" {
		if cur, pErr := strconv.ParseInt(rawFence, 10, 64); pErr == nil && cur > nextRev {
			nextRev = cur
		}
	}
	if sErr := rds.SetexCtx(ctx, revKey, strconv.FormatInt(nextRev, 10), ttlToSeconds(fenceTTL)); sErr != nil {
		return sErr
	}
	_, err := rds.DelCtx(ctx, dataKey)
	return err
}
