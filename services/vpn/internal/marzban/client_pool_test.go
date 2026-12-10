package marzban

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestClientTransportPoolHardening 验证 Marzban HTTP 传输连接池配置为 MaxIdleConnsPerHost=64 与 MaxConnsPerHost=64。
func TestClientTransportPoolHardening(t *testing.T) {
	client := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	})
	tr, ok := client.raw.Transport.(*http.Transport)
	require.True(t, ok)
	require.Equal(t, 64, tr.MaxIdleConnsPerHost)
	require.Equal(t, 64, tr.MaxConnsPerHost)
}

// TestClientConcurrentTokenRefreshAndCallerCancelIsolation 验证并发登录归并、调用方取消隔离、30s 冷却与指针比较失效语义。
func TestClientConcurrentTokenRefreshAndCallerCancelIsolation(t *testing.T) {
	var logins atomic.Int32
	loginStarted := make(chan struct{})
	releaseLogin := make(chan struct{})
	start := time.Unix(1700000000, 0)

	client := mockPanel(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/admin/token":
			n := logins.Add(1)
			if n == 1 {
				close(loginStarted)
				select {
				case <-releaseLogin:
				case <-r.Context().Done():
					return
				}
			}
			emitToken(w, "admin", start.Add(time.Duration(n)*10*time.Minute).Unix())
		case "/api/system":
			fmt.Fprint(w, `{"version":"0.8.4"}`)
		default:
			http.NotFound(w, r)
		}
	})
	now := start
	var nowMu sync.Mutex
	client.now = func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}

	// 1. 首个调用触发 Singleflight 登录，其自身上下文提前取消不影响其他并发等待方。
	cancelCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	canceledErrCh := make(chan error, 1)
	go func() {
		_, err := client.Version(cancelCtx)
		canceledErrCh <- err
	}()

	<-loginStarted

	const callers = 24
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ver, err := client.Version(t.Context())
			if err != nil {
				errs <- err
				return
			}
			if ver != "0.8.4" {
				errs <- fmt.Errorf("unexpected version %q", ver)
			}
		}()
	}

	// 在登录完成前取消首个调用方：其必须隔离返回 ErrUnavailable，同时后台登录继续服务其余 24 个并发调用方。
	cancel()
	require.ErrorIs(t, <-canceledErrCh, ErrUnavailable)

	close(releaseLogin)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.EqualValues(t, 1, logins.Load(), "并发 25 路请求应只触发一次面板登录")

	// 2. 验证指针比较 invalidate 语义及 30s nextLogin 冷却保护。
	tok1, err := client.accessToken(t.Context())
	require.NoError(t, err)
	staleTok := &cachedToken{value: tok1.value, expires: tok1.expires}

	// 不同指针的 staleTok 不应清掉当前有效令牌。
	require.NoError(t, client.invalidate(t.Context(), staleTok))
	tokAfterStale, err := client.accessToken(t.Context())
	require.NoError(t, err)
	require.Same(t, tok1, tokAfterStale)

	// 匹配指针的 invalidate 立即清掉令牌，且 30s 冷却期内直接返回 ErrAuthentication。
	require.NoError(t, client.invalidate(t.Context(), tok1))
	_, err = client.accessToken(t.Context())
	require.True(t, errors.Is(err, ErrAuthentication))
	require.EqualValues(t, 1, logins.Load(), "30s 冷却期内不得重登")

	// 越过 30s 冷却期后再次请求触发新登录获取新指针令牌。
	nowMu.Lock()
	now = start.Add(loginInterval + time.Second)
	nowMu.Unlock()
	tok2, err := client.accessToken(t.Context())
	require.NoError(t, err)
	require.NotSame(t, tok1, tok2)
	require.EqualValues(t, 2, logins.Load())

	// 旧 tok1 的延迟 invalidate 不得误伤新令牌 tok2。
	require.NoError(t, client.invalidate(t.Context(), tok1))
	tok2Again, err := client.accessToken(t.Context())
	require.NoError(t, err)
	require.Same(t, tok2, tok2Again)
}
