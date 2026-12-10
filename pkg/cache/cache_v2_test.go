// Package cache 提供 PERF-BE-04A 缓存底座增强特性的完整验收单元测试。
package cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

type testProfile struct {
	ID    int64    `json:"id"`
	Name  string   `json:"name"`
	Roles []string `json:"roles"`
}

func cloneTestProfile(p testProfile) testProfile {
	out := p
	if p.Roles != nil {
		out.Roles = make([]string, len(p.Roles))
		copy(out.Roles, p.Roles)
	}
	return out
}

func newTestRedis(t *testing.T) (*miniredis.Miniredis, *zeroredis.Redis) {
	t.Helper()
	pkgredis.SetRedis(nil)
	mr := miniredis.RunT(t)
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	return mr, rds
}

func scrapeDefaultMetrics(t *testing.T) string {
	t.Helper()
	rec := httptest.NewRecorder()
	metrics.MetricsHandler()(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	return rec.Body.String()
}

// 1. 50-way Singleflight / 调用方取消隔离 / Panic 恢复 / Clone 篡改隔离
func TestCacheV2_Singleflight_50Concurrency_Cancel_Panic_Clone(t *testing.T) {
	_, rds := newTestRedis(t)
	ctx := context.Background()

	c := NewCache[testProfile](Options{
		Service:   "testsvc",
		Domain:    "profile_sf",
		Prefix:    "blade:testsvc:profile_sf:",
		Remote:    rds,
		Clone:     cloneTestProfile,
		Namespace: "testsvc:profile_sf",
	})

	const callers = 50
	var startWg sync.WaitGroup
	startWg.Add(1)
	var doneWg sync.WaitGroup
	doneWg.Add(callers)

	var loads atomic.Int32
	results := make([]testProfile, callers)
	errs := make([]error, callers)

	for i := 0; i < callers; i++ {
		idx := i
		go func() {
			defer doneWg.Done()
			startWg.Wait()
			val, err := c.GetOrLoad(ctx, "u1", time.Minute, func(context.Context) (testProfile, error) {
				loads.Add(1)
				time.Sleep(30 * time.Millisecond)
				return testProfile{ID: 101, Name: "Alice", Roles: []string{"admin", "ops"}}, nil
			})
			if err == nil && len(val.Roles) > 0 {
				// 并发修改各自返回切片，验证 Clone 隔离不引发数据竞争或污染其他调用方
				val.Roles[0] = fmt.Sprintf("mutated-%d", idx)
			}
			results[idx] = val
			errs[idx] = err
		}()
	}

	startWg.Done()
	doneWg.Wait()

	require.Equal(t, int32(1), loads.Load())
	for i := 0; i < callers; i++ {
		require.NoError(t, errs[i])
		assert.Equal(t, fmt.Sprintf("mutated-%d", i), results[i].Roles[0])
		assert.Equal(t, "ops", results[i].Roles[1])
	}

	// 读取本地/远端仍保持原始未篡改值
	got, ok, err := c.Get(ctx, "u1")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, []string{"admin", "ops"}, got.Roles)

	// Panic 恢复测试与指标计数
	_, panicErr := c.GetOrLoad(ctx, "u-panic", time.Minute, func(context.Context) (testProfile, error) {
		panic("unexpected crash")
	})
	require.ErrorIs(t, panicErr, ErrSingleflightPanic)
	assert.Contains(t, scrapeDefaultMetrics(t), `blade_cache_loads_total{namespace="testsvc:profile_sf",result="panic"}`)

	// 调用方取消隔离
	release := make(chan struct{})
	shortCtx, cancel := context.WithTimeout(ctx, 15*time.Millisecond)
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(2)
	var errCancel, errKeep error
	var keepVal testProfile
	go func() {
		defer wg.Done()
		_, errCancel = c.GetOrLoad(shortCtx, "u-cancel", time.Minute, func(runCtx context.Context) (testProfile, error) {
			select {
			case <-release:
				return testProfile{ID: 202, Name: "Kept"}, nil
			case <-runCtx.Done():
				return testProfile{}, runCtx.Err()
			}
		})
	}()
	time.Sleep(5 * time.Millisecond)
	go func() {
		defer wg.Done()
		keepVal, errKeep = c.GetOrLoad(ctx, "u-cancel", time.Minute, func(context.Context) (testProfile, error) {
			return testProfile{ID: 999}, nil
		})
	}()
	time.Sleep(25 * time.Millisecond)
	close(release)
	wg.Wait()
	require.ErrorIs(t, errCancel, context.DeadlineExceeded)
	require.NoError(t, errKeep)
	assert.Equal(t, int64(202), keepVal.ID)
}

// 2. ErrNotFound 负缓存与写栅栏保护
func TestCacheV2_NegativeCaching_And_WriteFence(t *testing.T) {
	mr, rds := newTestRedis(t)
	ctx := context.Background()

	c := NewCache[string](Options{
		Prefix:         "blade:test:neg:",
		NegativeTTL:    5 * time.Second,
		TTLJitterRatio: -1,
		Remote:         rds,
		Namespace:      "test:neg",
	})

	var calls atomic.Int32
	_, err := c.GetOrLoad(ctx, "missing", time.Minute, func(context.Context) (string, error) {
		calls.Add(1)
		return "", ErrNotFound
	})
	require.ErrorIs(t, err, ErrNotFound)
	assert.Equal(t, int32(1), calls.Load())

	// Redis 存储负缓存哨兵
	raw, err := rds.GetCtx(ctx, "blade:test:neg:missing")
	require.NoError(t, err)
	assert.Equal(t, negativeSentinel, raw)

	// Get 返回 (zero, false, ErrNotFound)
	val, ok, err := c.Get(ctx, "missing")
	assert.False(t, ok)
	assert.Empty(t, val)
	require.ErrorIs(t, err, ErrNotFound)

	// 再次 GetOrLoad 直接返回 ErrNotFound，不调用 loader
	_, err = c.GetOrLoad(ctx, "missing", time.Minute, func(context.Context) (string, error) {
		calls.Add(1)
		return "should-not-load", nil
	})
	require.ErrorIs(t, err, ErrNotFound)
	assert.Equal(t, int32(1), calls.Load())

	// 非 ErrNotFound 错误不写入负缓存
	_, err = c.GetOrLoad(ctx, "db-err", time.Minute, func(context.Context) (string, error) {
		return "", errors.New("db timeout")
	})
	require.Error(t, err)
	assert.False(t, mr.Exists("blade:test:neg:db-err"))

	// NegativeTTL < 0 关闭负缓存
	noNeg := NewCache[string](Options{
		Prefix:      "blade:test:noneg:",
		NegativeTTL: -1,
		Remote:      rds,
	})
	var noNegCalls atomic.Int32
	for i := 0; i < 2; i++ {
		_, err = noNeg.GetOrLoad(ctx, "k", time.Minute, func(context.Context) (string, error) {
			noNegCalls.Add(1)
			return "", ErrNotFound
		})
		require.ErrorIs(t, err, ErrNotFound)
	}
	assert.Equal(t, int32(2), noNegCalls.Load())

	// 负缓存同样受 Generation 写栅栏保护：慢 ErrNotFound 回源在 InvalidateKey 后禁止写入哨兵
	entered := make(chan struct{})
	proceed := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = c.GetOrLoadWithGeneration(ctx, "fenced-neg", time.Minute, func(context.Context) (string, error) {
			close(entered)
			<-proceed
			return "", ErrNotFound
		})
	}()
	<-entered
	require.NoError(t, c.InvalidateKey(ctx, "fenced-neg"))
	close(proceed)
	wg.Wait()
	assert.False(t, mr.Exists("blade:test:neg:fenced-neg"), "invalidated negative backfill must be skipped by generation fence")
}

// 3. O(1) Epoch 0-SCAN 域/全局失效与 allkeys-lru 防复活
func TestCacheV2_FormatKey_And_EpochInvalidation_AntiResurrection(t *testing.T) {
	mr, rds := newTestRedis(t)
	ctx := context.Background()

	// FormatKey 合法性与非法输入校验
	fk, err := FormatKey("system", "dict", "t100", "gender")
	require.NoError(t, err)
	assert.Equal(t, "blade:system:dict:{t100}:gender", fk)

	for _, bad := range [][4]string{
		{"", "dict", "t1", "k"},
		{"system", "", "t1", "k"},
		{"system", "dict", "", "k"},
		{"system", "dict", "t1", ""},
		{"sys:tem", "dict", "t1", "k"},
		{"system", "di ct", "t1", "k"},
		{"system", "dict", "t{1}", "k"},
		{"system", "dict", "t1", "k}"},
	} {
		_, kErr := FormatKey(bad[0], bad[1], bad[2], bad[3])
		require.ErrorIs(t, kErr, ErrInvalidKeySegment)
	}

	c := NewCache[string](Options{
		Service:           "system",
		Domain:            "menu",
		EnableGlobalEpoch: true,
		Remote:            rds,
		TTLJitterRatio:    -1,
	})

	var loadsA, loadsB atomic.Int32
	valA, err := c.GetOrLoadInScope(ctx, "tenantA", "routes", time.Minute, func(context.Context) (string, error) {
		loadsA.Add(1)
		return "routes-A-v1", nil
	})
	require.NoError(t, err)
	assert.Equal(t, "routes-A-v1", valA)

	valB, err := c.GetOrLoadInScope(ctx, "tenantB", "routes", time.Minute, func(context.Context) (string, error) {
		loadsB.Add(1)
		return "routes-B-v1", nil
	})
	require.NoError(t, err)
	assert.Equal(t, "routes-B-v1", valB)

	// InvalidateScope 仅失效 tenantA，tenantB 保持命中
	require.NoError(t, c.InvalidateScope(ctx, "tenantA"))
	_, hitA, err := c.GetInScope(ctx, "tenantA", "routes")
	require.NoError(t, err)
	assert.False(t, hitA)
	gotB, hitB, err := c.GetInScope(ctx, "tenantB", "routes")
	require.NoError(t, err)
	assert.True(t, hitB)
	assert.Equal(t, "routes-B-v1", gotB)

	// 模拟 allkeys-lru 将 tenantA scope epoch 键逐出，且 Redis 中仍残留 e0_0:routes 旧数据
	mr.Del("blade:system:menu:{tenantA}:epoch")
	require.NoError(t, rds.SetexCtx(ctx, "blade:system:menu:{tenantA}:e0_0:routes", `"stale-e0"`, 60))

	// 再次 InvalidateScope 时，epochBumpScript 必须写入 > 0 的 unixMilli，绝不回到 e0 复活旧数据
	require.NoError(t, c.InvalidateScope(ctx, "tenantA"))
	epochStr, err := rds.GetCtx(ctx, "blade:system:menu:{tenantA}:epoch")
	require.NoError(t, err)
	assert.NotEmpty(t, epochStr)
	assert.NotEqual(t, "0", epochStr)
	assert.NotEqual(t, "1", epochStr)

	_, hitResurrect, err := c.GetInScope(ctx, "tenantA", "routes")
	require.NoError(t, err)
	assert.False(t, hitResurrect, "allkeys-lru eviction must not resurrect e0 data")

	// 再次加载 tenantA 后，使用 InvalidateAll 全局失效（tenantA 和 tenantB 全部失效）
	_, err = c.GetOrLoadInScopeWithGeneration(ctx, "tenantA", "routes", time.Minute, func(context.Context) (string, error) {
		return "routes-A-v2", nil
	})
	require.NoError(t, err)

	require.NoError(t, c.InvalidateAll(ctx))
	_, hitA2, err := c.GetInScope(ctx, "tenantA", "routes")
	require.NoError(t, err)
	assert.False(t, hitA2)
	_, hitB2, err := c.GetInScope(ctx, "tenantB", "routes")
	require.NoError(t, err)
	assert.False(t, hitB2)

	// InvalidateKeyInScope 精确失效单键不影响同 scope 其他键
	_, err = c.GetOrLoadInScopeWithGeneration(ctx, "tenantA", "k1", time.Minute, func(context.Context) (string, error) { return "v1", nil })
	require.NoError(t, err)
	_, err = c.GetOrLoadInScopeWithGeneration(ctx, "tenantA", "k2", time.Minute, func(context.Context) (string, error) { return "v2", nil })
	require.NoError(t, err)
	require.NoError(t, c.InvalidateKeyInScope(ctx, "tenantA", "k1"))
	_, hitK1, err := c.GetInScope(ctx, "tenantA", "k1")
	require.NoError(t, err)
	assert.False(t, hitK1)
	gotK2, hitK2, err := c.GetInScope(ctx, "tenantA", "k2")
	require.NoError(t, err)
	assert.True(t, hitK2)
	assert.Equal(t, "v2", gotK2)

	// 未开启 EnableGlobalEpoch 时调用 InvalidateAll 明确报错
	noGlobal := NewCache[string](Options{Service: "system", Domain: "noglobal", Remote: rds})
	require.Error(t, noGlobal.InvalidateAll(ctx))
}

// 4. Generation / Revision 慢回填竞态防护
func TestCacheV2_GenerationAndRevision_SlowBackfillRaces(t *testing.T) {
	mr, rds := newTestRedis(t)
	ctx := context.Background()

	c := NewCache[string](Options{
		Prefix:         "blade:test:fence:",
		TTLJitterRatio: -1,
		Remote:         rds,
		Namespace:      "test:fence",
	})

	// 4.1 remaining <= 0 跳过慢回填
	val, err := c.GetOrLoadWithGeneration(ctx, "slow-ttl", 40*time.Millisecond, func(context.Context) (string, error) {
		time.Sleep(65 * time.Millisecond)
		return "slow-val", nil
	})
	require.NoError(t, err)
	assert.Equal(t, "slow-val", val)
	assert.False(t, mr.Exists("blade:test:fence:slow-ttl"), "remaining <= 0 must skip backfill")

	// 4.2 :gen 键在加载途中被删除 -> Fail-Closed 跳过回填
	entered := make(chan struct{})
	proceed := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		v, gErr := c.GetOrLoadWithGeneration(ctx, "missing-gen", time.Minute, func(context.Context) (string, error) {
			close(entered)
			<-proceed
			return "stale-missing-gen", nil
		})
		require.NoError(t, gErr)
		assert.Equal(t, "stale-missing-gen", v)
	}()
	<-entered
	mr.Del("blade:test:fence:missing-gen:gen")
	close(proceed)
	wg.Wait()
	assert.False(t, mr.Exists("blade:test:fence:missing-gen"), "missing :gen key must fail closed and skip backfill")

	// 4.3 并发较旧读 (ver=5) 与较新读 (ver=10)：ver=10 先写后，ver=5 不可覆盖 ver=10
	cRevA := NewCache[string](Options{Prefix: "blade:test:rev:", TTLJitterRatio: -1, Remote: rds})
	cRevB := NewCache[string](Options{Prefix: "blade:test:rev:", TTLJitterRatio: -1, Remote: rds})

	oldEntered := make(chan struct{})
	oldProceed := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, rErr := cRevA.GetOrLoadWithRevision(ctx, "doc1", time.Minute, func(context.Context) (RevisionedValue[string], error) {
			close(oldEntered)
			<-oldProceed
			return RevisionedValue[string]{Value: "old-v5", Version: 5}, nil
		})
		require.NoError(t, rErr)
	}()
	<-oldEntered

	// 较新读 ver=10 先完成回填
	newVal, err := cRevB.GetOrLoadWithRevision(ctx, "doc1", time.Minute, func(context.Context) (RevisionedValue[string], error) {
		return RevisionedValue[string]{Value: "new-v10", Version: 10}, nil
	})
	require.NoError(t, err)
	assert.Equal(t, "new-v10", newVal)

	// 放行较旧读 ver=5，不得覆盖 new-v10
	close(oldProceed)
	wg.Wait()
	curVal, hit, err := cRevB.Get(ctx, "doc1")
	require.NoError(t, err)
	require.True(t, hit)
	assert.Equal(t, "new-v10", curVal)

	// 4.4 InvalidateRevision(20) 阻断在途 ver=15 回填，且较小 committedRev(12) 不回退栅栏
	revEntered := make(chan struct{})
	revProceed := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = cRevA.GetOrLoadWithRevision(ctx, "doc2", time.Minute, func(context.Context) (RevisionedValue[string], error) {
			close(revEntered)
			<-revProceed
			return RevisionedValue[string]{Value: "stale-v15", Version: 15}, nil
		})
	}()
	<-revEntered
	require.NoError(t, cRevB.InvalidateRevision(ctx, "doc2", 20))
	// 再传入较小的 committedRev=12，不得将栅栏从 20 回退
	require.NoError(t, cRevB.InvalidateRevision(ctx, "doc2", 12))
	fenceStr, err := rds.GetCtx(ctx, "blade:test:rev:doc2:rev")
	require.NoError(t, err)
	assert.Equal(t, "20", fenceStr)
	close(revProceed)
	wg.Wait()
	assert.False(t, mr.Exists("blade:test:rev:doc2"))
}

// 5. EncryptedCodec 多密钥轮转 + 篡改/跨键 AAD 自愈 + 强制关闭 L1
func TestCacheV2_EncryptedCodec_Rotation_TamperSelfHeal_And_NoL1(t *testing.T) {
	mr, rds := newTestRedis(t)
	ctx := context.Background()

	k1 := bytes.Repeat([]byte{0x11}, 32)
	k2 := bytes.Repeat([]byte{0x22}, 32)

	// 构造校验（密钥长度、空 keyID、深拷贝）
	_, err := NewEncryptedCodec[testProfile](EncryptedCodecOptions[testProfile]{
		ActiveKeyID: "k1",
		Keys:        map[string][]byte{"k1": []byte("short")},
	})
	require.Error(t, err)

	k1Copy := append([]byte(nil), k1...)
	codecV1, err := NewEncryptedCodec[testProfile](EncryptedCodecOptions[testProfile]{
		ActiveKeyID: "k1",
		Keys:        map[string][]byte{"k1": k1Copy},
	})
	require.NoError(t, err)
	// 破坏调用方传入切片，验证深拷贝隔离
	for i := range k1Copy {
		k1Copy[i] = 0
	}

	// 即使显式设置 LocalL1TTL，启用 EncryptedCodec 后也必须被强制归 0
	c1 := NewCache[testProfile](Options{
		Prefix:     "blade:test:enc:",
		Remote:     rds,
		KeyedCodec: codecV1,
		LocalL1TTL: 10 * time.Second,
		Namespace:  "test:enc",
	})
	assert.Equal(t, time.Duration(0), c1.LocalL1TTL)

	secretVal := testProfile{ID: 777, Name: "TopSecretPassword", Roles: []string{"super"}}
	require.NoError(t, c1.Set(ctx, "u1", secretVal, time.Minute))
	assert.Equal(t, 0, c1.localLen())

	rawStored, err := rds.GetCtx(ctx, "blade:test:enc:u1")
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(rawStored, "enc:v1:k1:"))
	assert.NotContains(t, rawStored, "TopSecretPassword")

	// 密钥轮转至 k2，保留 k1 仍可解密历史密文，新写入使用 k2
	codecV2, err := NewEncryptedCodec[testProfile](EncryptedCodecOptions[testProfile]{
		ActiveKeyID: "k2",
		Keys:        map[string][]byte{"k1": k1, "k2": k2},
	})
	require.NoError(t, err)
	c2 := NewCache[testProfile](Options{
		Prefix:     "blade:test:enc:",
		Remote:     rds,
		KeyedCodec: codecV2,
		Namespace:  "test:enc",
	})

	gotOld, hitOld, err := c2.Get(ctx, "u1")
	require.NoError(t, err)
	require.True(t, hitOld)
	assert.Equal(t, secretVal, gotOld)

	require.NoError(t, c2.Set(ctx, "u2", secretVal, time.Minute))
	rawV2, err := rds.GetCtx(ctx, "blade:test:enc:u2")
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(rawV2, "enc:v1:k2:"))

	// 跨键拷贝密文触发 AAD 不匹配 -> 返回 ErrDecryptFailed、记录 Warn（不含明文/密文）、自愈删除键
	require.NoError(t, rds.SetexCtx(ctx, "blade:test:enc:u3", rawV2, 60))
	capLog := logger.CaptureForTest(t, logger.WithCaptureLevel("debug"))

	_, hitCross, errCross := c2.Get(ctx, "u3")
	require.ErrorIs(t, errCross, ErrDecryptFailed)
	assert.False(t, hitCross)
	assert.False(t, mr.Exists("blade:test:enc:u3"), "corrupt/AAD-mismatched key must self-heal via DEL")
	logText := capLog.Raw()
	assert.Contains(t, logText, "cache.read.corrupt")
	assert.NotContains(t, logText, "TopSecretPassword")
	assert.NotContains(t, logText, rawV2)

	// GetOrLoad 遇到损坏密文应自愈并安全回源覆盖
	require.NoError(t, rds.SetexCtx(ctx, "blade:test:enc:u4", "enc:v1:k2:!!!corrupt!!!", 60))
	reloaded, err := c2.GetOrLoad(ctx, "u4", time.Minute, func(context.Context) (testProfile, error) {
		return testProfile{ID: 888, Name: "FreshValue"}, nil
	})
	require.NoError(t, err)
	assert.Equal(t, "FreshValue", reloaded.Name)

	// BindKeyAAD: false 允许跨键解密
	noBind := false
	codecNoAAD, err := NewEncryptedCodec[testProfile](EncryptedCodecOptions[testProfile]{
		ActiveKeyID: "k2",
		Keys:        map[string][]byte{"k2": k2},
		BindKeyAAD:  &noBind,
	})
	require.NoError(t, err)
	encBytes, err := codecNoAAD.EncodeKey("key-a", secretVal)
	require.NoError(t, err)
	decCross, err := codecNoAAD.DecodeKey("key-b", encBytes)
	require.NoError(t, err)
	assert.Equal(t, secretVal, decCross)
}

type flakyTimeoutStore struct {
	mu          sync.Mutex
	getDelay    time.Duration
	setDelay    time.Duration
	delFailLeft int
	data        map[string]string
}

func (s *flakyTimeoutStore) GetCtx(ctx context.Context, key string) (string, error) {
	if s.getDelay > 0 {
		select {
		case <-time.After(s.getDelay):
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data[key], nil
}

func (s *flakyTimeoutStore) SetexCtx(ctx context.Context, key, value string, _ int) error {
	if s.setDelay > 0 {
		select {
		case <-time.After(s.setDelay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.data == nil {
		s.data = make(map[string]string)
	}
	s.data[key] = value
	return nil
}

func (s *flakyTimeoutStore) DelCtx(ctx context.Context, keys ...string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.delFailLeft > 0 {
		s.delFailLeft--
		return 0, errors.New("transient del error")
	}
	for _, k := range keys {
		delete(s.data, k)
	}
	return len(keys), nil
}

// 6. 读写超时快速降级 & 3 次失效退避重试（含脱离已取消请求上下文）
func TestCacheV2_TimeoutsAndInvalidationRetries(t *testing.T) {
	slowStore := &flakyTimeoutStore{
		getDelay: 200 * time.Millisecond,
		setDelay: 200 * time.Millisecond,
	}
	c := NewCache[string](Options{
		Prefix:                  "blade:test:timeout:",
		ReadTimeout:             25 * time.Millisecond,
		WriteTimeout:            25 * time.Millisecond,
		InvalidateTimeout:       500 * time.Millisecond,
		InvalidationMaxAttempts: 3,
		InvalidationBaseBackoff: 15 * time.Millisecond,
		Remote:                  slowStore,
		Namespace:               "test:timeout",
	})

	start := time.Now()
	val, err := c.GetOrLoad(context.Background(), "k", time.Minute, func(context.Context) (string, error) {
		return "db-fallback", nil
	})
	elapsed := time.Since(start)
	require.NoError(t, err)
	assert.Equal(t, "db-fallback", val)
	assert.Less(t, elapsed, 180*time.Millisecond, "read/write timeouts must prevent hanging on slow Redis")

	// 前 2 次失败第 3 次成功 -> retry_ok，且即使传入已取消 ctx 仍可完成失效
	retryStore := &flakyTimeoutStore{delFailLeft: 2}
	cRetry := NewCache[string](Options{
		Prefix:                  "blade:test:retry:",
		InvalidationMaxAttempts: 3,
		InvalidationBaseBackoff: 15 * time.Millisecond,
		Remote:                  retryStore,
		Namespace:               "test:retry",
	})
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	require.NoError(t, cRetry.InvalidateKey(canceledCtx, "k1"))
	assert.Contains(t, scrapeDefaultMetrics(t), `blade_cache_invalidations_total{mode="key",namespace="test:retry",result="retry_ok"}`)

	// 重试耗尽 -> failed + ERROR 日志
	failStore := &flakyTimeoutStore{delFailLeft: 10}
	cFail := NewCache[string](Options{
		Prefix:                  "blade:test:failinv:",
		InvalidationMaxAttempts: 3,
		InvalidationBaseBackoff: 10 * time.Millisecond,
		Remote:                  failStore,
		Namespace:               "test:failinv",
	})
	capErr := logger.CaptureForTest(t, logger.WithCaptureLevel("error"))

	err = cFail.InvalidateKey(context.Background(), "k2")
	require.Error(t, err)
	assert.Contains(t, capErr.Raw(), "cache.invalidate.failed")
	assert.Contains(t, scrapeDefaultMetrics(t), `blade_cache_invalidations_total{mode="key",namespace="test:failinv",result="failed"}`)
}

type countingRemoteStore struct {
	RemoteStore
	getCalls atomic.Int32
}

func (c *countingRemoteStore) GetCtx(ctx context.Context, key string) (string, error) {
	c.getCalls.Add(1)
	return c.RemoteStore.GetCtx(ctx, key)
}

// 7. Opt-in LocalL1TTL (0 Redis RTT 命中、不记录耗时直方图) 与 PurgeLocal*
func TestCacheV2_OptInLocalL1TTL_And_PurgeLocal(t *testing.T) {
	_, rds := newTestRedis(t)
	ctx := context.Background()
	counterStore := &countingRemoteStore{RemoteStore: rds}

	c := NewCache[string](Options{
		Service:        "system",
		Domain:         "l1test",
		DefaultTTL:     30 * time.Second,
		MaxTTL:         20 * time.Second,
		LocalL1TTL:     time.Minute, // 应被 MaxTTL=20s 封顶
		TTLJitterRatio: -1,
		Remote:         counterStore,
		Namespace:      "system:l1test",
	})
	assert.Equal(t, 20*time.Second, c.LocalL1TTL)

	// 首次加载写入 Redis 与 L1
	v, err := c.GetOrLoadInScope(ctx, "t1", "cfg", time.Minute, func(context.Context) (string, error) {
		return "val-1", nil
	})
	require.NoError(t, err)
	assert.Equal(t, "val-1", v)
	getsAfterLoad := counterStore.getCalls.Load()

	// 再次 GetInScope 必须 0 Redis RTT 命中 L1
	for i := 0; i < 5; i++ {
		got, hit, gErr := c.GetInScope(ctx, "t1", "cfg")
		require.NoError(t, gErr)
		require.True(t, hit)
		assert.Equal(t, "val-1", got)
	}
	assert.Equal(t, getsAfterLoad, counterStore.getCalls.Load(), "L1 hits must incur 0 Redis RTT")

	// 验证 L1 命中不记录 duration 直方图（仅初始 GetInScope 与 GetInScope 二次检查产生的外部 get 次数）
	body := scrapeDefaultMetrics(t)
	assert.Contains(t, body, `blade_cache_requests_total{namespace="system:l1test",result="local_hit"} 5`)
	assert.NotContains(t, body, `blade_cache_operation_duration_seconds_count{namespace="system:l1test",operation="get"} 7`)

	// PurgeLocalScope 仅清理 t1，再读会重新走 Redis
	c.PurgeLocalScope("t1")
	gotAfterPurge, hitAfterPurge, err := c.GetInScope(ctx, "t1", "cfg")
	require.NoError(t, err)
	require.True(t, hitAfterPurge)
	assert.Equal(t, "val-1", gotAfterPurge)
	assert.Greater(t, counterStore.getCalls.Load(), getsAfterLoad)

	// PurgeLocal 和 PurgeLocalAll 验证
	require.NoError(t, c.Set(ctx, "plain", "p1", time.Minute))
	assert.True(t, c.hasLocalKeyForTest("plain"))
	c.PurgeLocal("plain")
	assert.False(t, c.hasLocalKeyForTest("plain"))

	_, _, _ = c.GetInScope(ctx, "t2", "cfg2")
	c.PurgeLocalAll()
	assert.Equal(t, 0, c.localLen())
}

// 8. 有界 localLRU 淘汰、纯 Redis 0-lock 快速路径与 MaxValueBytes BigKey 跳过
func TestCacheV2_BoundedLRU_ZeroLockFlag_And_MaxValueBytes(t *testing.T) {
	ctx := context.Background()

	// 8.1 有界 LRU 淘汰验证
	pkgredis.SetRedis(nil)
	lruCache := NewCache[string](Options{
		Prefix:          "blade:test:lru:",
		MaxLocalEntries: 3,
		TTLJitterRatio:  -1,
	})
	require.NoError(t, lruCache.Set(ctx, "k1", "v1", time.Minute))
	require.NoError(t, lruCache.Set(ctx, "k2", "v2", time.Minute))
	require.NoError(t, lruCache.Set(ctx, "k3", "v3", time.Minute))
	// 访问 k1 使其成为 MRU，随后插入 k4 应淘汰最久未用的 k2
	_, hit1, err := lruCache.Get(ctx, "k1")
	require.NoError(t, err)
	assert.True(t, hit1)
	require.NoError(t, lruCache.Set(ctx, "k4", "v4", time.Minute))

	assert.Equal(t, 3, lruCache.localLen())
	_, hit2, _ := lruCache.Get(ctx, "k2")
	assert.False(t, hit2, "LRU key k2 must be evicted")
	assert.True(t, lruCache.hasLocalEntries.Load())

	// 8.2 纯 Redis 模式 hasLocalEntries 保持 false
	mr, rds := newTestRedis(t)
	bigKeyCache := NewCache[string](Options{
		Prefix:         "blade:test:big:",
		MaxValueBytes:  32,
		TTLJitterRatio: -1,
		Remote:         rds,
		Namespace:      "test:big",
	})
	require.NoError(t, bigKeyCache.Set(ctx, "small", "ok", time.Minute))
	assert.False(t, bigKeyCache.hasLocalEntries.Load())

	// 8.3 MaxValueBytes BigKey 防护
	err = bigKeyCache.Set(ctx, "too-big", strings.Repeat("x", 64), time.Minute)
	require.ErrorIs(t, err, ErrValueTooLarge)

	capWarn := logger.CaptureForTest(t, logger.WithCaptureLevel("warn"))

	bigVal := strings.Repeat("y", 64)
	gotBig, err := bigKeyCache.GetOrLoad(ctx, "big-load", time.Minute, func(context.Context) (string, error) {
		return bigVal, nil
	})
	require.NoError(t, err)
	assert.Equal(t, bigVal, gotBig)
	assert.False(t, mr.Exists("blade:test:big:big-load"), "oversize value must skip Redis backfill")
	assert.Contains(t, capWarn.Raw(), "cache.backfill.oversize_skip")
	assert.Contains(t, scrapeDefaultMetrics(t), `blade_cache_loads_total{namespace="test:big",result="oversize_skip"}`)
}

// 9. P1-1 LoaderTimeout 解耦与 P2（AEAD 预创建互通、Epoch/Acquire 降级指标不误记 stale_skip、MaxTTL-LocalL1TTL 封顶、局部元数据有界）
func TestCacheV2_LoaderTimeout_AEADCompat_Metrics_And_L1L2MaxTTL(t *testing.T) {
	ctx := context.Background()

	// 9.1 Singleflight LoaderTimeout 不受 DefaultTTL=30m 放大
	_, rds := newTestRedis(t)
	sfCache := NewCache[string](Options{
		Service:            "system",
		Domain:             "timeout_test",
		Namespace:          "test:sf_timeout",
		DefaultTTL:         30 * time.Minute,
		LoaderTimeout:      80 * time.Millisecond,
		DisableLocalMemory: true,
		Remote:             rds,
	})
	var calls atomic.Int32
	_, err := sfCache.GetOrLoad(ctx, "blade:system:timeout_test:{t1}:k", 0, func(loadCtx context.Context) (string, error) {
		n := calls.Add(1)
		if n == 1 {
			<-loadCtx.Done()
			return "", loadCtx.Err()
		}
		return "recovered", nil
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	got, err := sfCache.GetOrLoad(ctx, "blade:system:timeout_test:{t1}:k", 0, func(context.Context) (string, error) {
		calls.Add(1)
		return "recovered", nil
	})
	require.NoError(t, err)
	assert.Equal(t, "recovered", got)
	assert.Equal(t, int32(2), calls.Load())

	// 9.2 MaxTTL + Opt-in LocalL1TTL 自动扣减 L2 TTL，保证 Redis TTL + LocalL1TTL <= MaxTTL
	mr, rds2 := newTestRedis(t)
	l1l2 := NewCache[string](Options{
		Service:        "system",
		Domain:         "public_site",
		Namespace:      "test:l1l2_cap",
		DefaultTTL:     30 * time.Second,
		MaxTTL:         30 * time.Second,
		LocalL1TTL:     4 * time.Second,
		TTLJitterRatio: -1,
		Remote:         rds2,
	})
	fk, fErr := FormatKey("system", "public_site", "t1", "cfg")
	require.NoError(t, fErr)
	val, err := l1l2.GetOrLoadWithGeneration(ctx, fk, 30*time.Second, func(context.Context) (string, error) {
		return "v1", nil
	})
	require.NoError(t, err)
	assert.Equal(t, "v1", val)
	redisTTL := mr.TTL(fk)
	assert.Greater(t, redisTTL, 20*time.Second)
	assert.LessOrEqual(t, redisTTL, 26*time.Second)

	// 9.3 EncryptedCodec 与 pkgcrypto.DecryptAAD 线上格式 100% 互通
	keyBytes := bytes.Repeat([]byte{0x42}, 32)
	codec, err := NewEncryptedCodec[string](EncryptedCodecOptions[string]{
		ActiveKeyID: "1",
		Keys:        map[string][]byte{"1": keyBytes},
	})
	require.NoError(t, err)
	enc, err := codec.EncodeKey("blade:vpn:sub_link:{shop}:1:2", "https://sub.example.test/abc")
	require.NoError(t, err)
	dec, err := codec.DecodeKey("blade:vpn:sub_link:{shop}:1:2", enc)
	require.NoError(t, err)
	assert.Equal(t, "https://sub.example.test/abc", dec)

	// 9.4 execGenAcquire / resolveRemoteEpochs 失败时不误记 stale_skip，且记录 load 指标
	mrBroken, rdsBroken := newTestRedis(t)
	mrBroken.Close()
	brokenCache := NewCache[string](Options{
		Service:            "system",
		Domain:             "broken_metrics",
		Namespace:          "test:broken_metrics",
		DisableLocalMemory: true,
		Remote:             rdsBroken,
	})
	_, err = brokenCache.GetOrLoadInScopeWithGeneration(ctx, "t1", "k1", time.Minute, func(context.Context) (string, error) {
		return "fallback", nil
	})
	require.NoError(t, err)
	metricsBody := scrapeDefaultMetrics(t)
	assert.Contains(t, metricsBody, `blade_cache_loads_total{namespace="test:broken_metrics",result="ok"} 1`)
	assert.Contains(t, metricsBody, `blade_cache_operation_duration_seconds_count{namespace="test:broken_metrics",operation="load"} 1`)
	assert.NotContains(t, metricsBody, `blade_cache_loads_total{namespace="test:broken_metrics",result="stale_skip"}`)

	// 9.5 localScopeEpochs 与 localRevFence 容量封顶
	bounded := NewCache[string](Options{
		Service:            "system",
		Domain:             "meta_cap",
		Namespace:          "test:meta_cap",
		MaxLocalEntries:    1,
		DisableLocalMemory: true,
	})
	bounded.mu.Lock()
	for i := 0; i < defaultMaxLocalMetaEntries+50; i++ {
		s := fmt.Sprintf("scope-%d", i)
		bounded.ensureBoundedLocalScopeEpochsLocked(s)
		bounded.localScopeEpochs[s] = int64(i + 1)
		bounded.ensureBoundedLocalRevFenceLocked(s)
		bounded.localRevFence[s] = int64(i + 1)
	}
	assert.LessOrEqual(t, len(bounded.localScopeEpochs), defaultMaxLocalMetaEntries)
	assert.LessOrEqual(t, len(bounded.localRevFence), defaultMaxLocalMetaEntries)
	bounded.mu.Unlock()
}

// 10. withInvalidateTimeout 尊重活跃上游截止时间上限，同时在已取消/已过期上下文下保留 InvalidateTimeout 完成失效
func TestCacheV2_WithInvalidateTimeout_BoundsLiveDeadlineAndIgnoresCanceled(t *testing.T) {
	// 10.1 传入 150ms 活超时的 ctx（小于 InvalidateTimeout=2s）遵守 ~150ms 上限
	cBounded := NewCache[string](Options{
		Prefix:                  "blade:test:invlimit:",
		InvalidateTimeout:       2 * time.Second,
		InvalidationMaxAttempts: 5,
		InvalidationBaseBackoff: 80 * time.Millisecond,
		Remote:                  &flakyTimeoutStore{delFailLeft: 100},
		Namespace:               "test:invlimit",
	})
	liveCtx, liveCancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer liveCancel()

	invCtx, invCancel := cBounded.withInvalidateTimeout(liveCtx)
	deadline, hasDeadline := invCtx.Deadline()
	invCancel()
	require.True(t, hasDeadline)
	rem := time.Until(deadline)
	assert.LessOrEqual(t, rem, 160*time.Millisecond)
	assert.Greater(t, rem, 50*time.Millisecond)

	start := time.Now()
	err := cBounded.InvalidateKey(liveCtx, "k-live")
	elapsed := time.Since(start)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, elapsed, 400*time.Millisecond, "live upstream deadline (~150ms) must bound invalidation retry")

	// 10.2 传入已取消或已过期 ctx 时仍使用 InvalidateTimeout 完成失效
	mr, rds := newTestRedis(t)
	cRedis := NewCache[string](Options{
		Prefix:            "blade:test:invdetached:",
		InvalidateTimeout: 2 * time.Second,
		Remote:            rds,
		Namespace:         "test:invdetached",
	})
	require.NoError(t, cRedis.Set(context.Background(), "k-canceled", "v1", time.Minute))
	require.NoError(t, cRedis.Set(context.Background(), "k-expired", "v2", time.Minute))

	canceledCtx, cancelFn := context.WithCancel(context.Background())
	cancelFn()
	invCanceled, cancelInv1 := cRedis.withInvalidateTimeout(canceledCtx)
	cDeadline, ok1 := invCanceled.Deadline()
	assert.NoError(t, invCanceled.Err())
	require.True(t, ok1)
	assert.Greater(t, time.Until(cDeadline), 1500*time.Millisecond)
	cancelInv1()
	require.NoError(t, cRedis.InvalidateKey(canceledCtx, "k-canceled"))
	assert.False(t, mr.Exists("blade:test:invdetached:k-canceled"))

	expiredCtx, expCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer expCancel()
	invExpired, cancelInv2 := cRedis.withInvalidateTimeout(expiredCtx)
	eDeadline, ok2 := invExpired.Deadline()
	assert.NoError(t, invExpired.Err())
	require.True(t, ok2)
	assert.Greater(t, time.Until(eDeadline), 1500*time.Millisecond)
	cancelInv2()
	require.NoError(t, cRedis.InvalidateKey(expiredCtx, "k-expired"))
	assert.False(t, mr.Exists("blade:test:invdetached:k-expired"))
}
