package httputil

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIsBlockedRemoteIP_AlwaysBlocksMetadataAndSpecialRanges(t *testing.T) {
	alwaysBlocked := []string{
		"169.254.169.254",
		"169.254.0.1",
		"100.100.100.200",
		"0.0.0.0",
		"224.0.0.1",
		"240.0.0.1",
		"255.255.255.255",
		"fe80::1",
		"fe80::1%eth0",
		"::",
		"ff02::1",
		"::ffff:169.254.169.254",
	}
	for _, raw := range alwaysBlocked {
		addr := netip.MustParseAddr(raw)
		require.True(t, IsAlwaysBlockedIP(addr), "expected always blocked: %s", raw)
		require.True(t, IsBlockedRemoteIP(addr, false), "expected blocked (private=false): %s", raw)
		require.True(t, IsBlockedRemoteIP(addr, true), "expected blocked (private=true): %s", raw)
	}

	privateOrLoopback := []string{"127.0.0.1", "::1", "10.0.0.1", "172.16.0.1", "192.168.1.1", "fc00::1"}
	for _, raw := range privateOrLoopback {
		addr := netip.MustParseAddr(raw)
		require.False(t, IsAlwaysBlockedIP(addr), "should not be always blocked: %s", raw)
		require.True(t, IsBlockedRemoteIP(addr, false), "expected private/loopback blocked by default: %s", raw)
		require.False(t, IsBlockedRemoteIP(addr, true), "expected private/loopback allowed when allowPrivate=true: %s", raw)
	}

	public := []string{"8.8.8.8", "1.1.1.1", "2606:4700:4700::1111"}
	for _, raw := range public {
		addr := netip.MustParseAddr(raw)
		require.False(t, IsBlockedRemoteIP(addr, false), "expected public allowed: %s", raw)
	}
}

func TestValidateRemoteEndpoint_PolicyAndAllowlist(t *testing.T) {
	ctx := t.Context()

	// 默认拒绝回环、内网、云元数据与非 HTTP(S) 协议
	for _, bad := range []string{
		"",
		"file:///etc/passwd",
		"ftp://example.com",
		"http://user:pass@example.com",
		"https://example.com?q=1",
		"https://example.com#frag",
		"http://127.0.0.1:9000",
		"http://localhost:9000",
		"http://10.0.0.5:9000",
		"http://169.254.169.254/latest/meta-data",
		"http://[fe80::1]:9000",
		"http://100.100.100.200:80",
	} {
		require.Error(t, ValidateRemoteEndpoint(ctx, bad, RemoteEndpointOptions{}), "expected rejected: %s", bad)
	}

	// 允许自托管 minio:9000 白名单，但仅限匹配主机与端口，且仍硬阻断元数据地址
	minioLookup := func(_ context.Context, host string) ([]netip.Addr, error) {
		switch host {
		case "minio":
			return []netip.Addr{netip.MustParseAddr("172.18.0.5")}, nil
		case "evil-meta":
			return []netip.Addr{netip.MustParseAddr("169.254.169.254")}, nil
		default:
			return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
		}
	}
	opts := RemoteEndpointOptions{
		AllowedEndpointHosts: []string{"minio:9000", "evil-meta:9000"},
		Lookup:               minioLookup,
	}
	require.NoError(t, ValidateRemoteEndpoint(ctx, "http://minio:9000", opts))
	require.Error(t, ValidateRemoteEndpoint(ctx, "http://minio:9001", opts), "port mismatch must be blocked")
	require.Error(t, ValidateRemoteEndpoint(ctx, "http://evil-meta:9000", opts), "metadata IP must stay blocked even if host allowlisted")
	require.Error(t, ValidateRemoteEndpoint(ctx, "http://169.254.169.254", RemoteEndpointOptions{AllowPrivateEndpoint: true}), "metadata IP must stay blocked even with AllowPrivateEndpoint")
	require.NoError(t, ValidateRemoteEndpoint(ctx, "https://s3.example.com", RemoteEndpointOptions{Lookup: minioLookup}))
}

func TestSafeDialContext_BlocksDNSRebindingAndAllowsDirectAllowlistedConn(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	require.NoError(t, err)

	// 1. 模拟 DNS Rebinding：保存期返回公网 IP，建连瞬间返回 169.254.169.254 或 127.0.0.1
	var phase atomic.Int32
	rebindLookup := func(_ context.Context, host string) ([]netip.Addr, error) {
		if phase.Add(1) == 1 {
			return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
		}
		return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
	}
	require.NoError(t, ValidateRemoteEndpoint(t.Context(), "http://rebind.test:"+port, RemoteEndpointOptions{Lookup: rebindLookup}))
	dial := SafeDialContext(RemoteEndpointOptions{Lookup: rebindLookup})
	_, dialErr := dial(t.Context(), "tcp", "rebind.test:"+port)
	require.Error(t, dialErr, "DNS rebinding to 127.0.0.1 must be blocked at dial time")

	// 2. 放行回环测试端点时可真实拨通
	allowDial := SafeDialContext(RemoteEndpointOptions{AllowPrivateEndpoint: true})
	conn, err := allowDial(t.Context(), "tcp", "127.0.0.1:"+port)
	require.NoError(t, err)
	require.NoError(t, conn.Close())
}

func TestValidateRemoteEndpoint_SkipDNSLookup(t *testing.T) {
	ctx := t.Context()
	failingLookup := func(_ context.Context, _ string) ([]netip.Addr, error) {
		return nil, errors.New("dns lookup should be skipped")
	}

	opts := RemoteEndpointOptions{
		SkipDNSLookup: true,
		Lookup:        failingLookup,
	}

	// 跳过本地 DNS 解析时允许不可本地解析的域名通过（如走显式出站代理）
	require.NoError(t, ValidateRemoteEndpoint(ctx, "https://unresolvable.internal.invalid:8443", opts))

	// 仍必须执行 URL 格式、localhost 与 IP 字面量 SSRF 校验
	for _, blocked := range []string{
		"http://localhost:8080",
		"http://sub.localhost:8080",
		"http://127.0.0.1:8080",
		"http://10.0.0.1:8080",
		"http://169.254.169.254/latest/meta-data",
		"ftp://example.com",
	} {
		require.Error(t, ValidateRemoteEndpoint(ctx, blocked, opts), "expected blocked even with SkipDNSLookup: %s", blocked)
	}
}

func TestValidateRemoteEndpoint_EndpointName(t *testing.T) {
	ctx := t.Context()
	failingLookup := func(_ context.Context, _ string) ([]netip.Addr, error) {
		return nil, errors.New("lookup failed")
	}
	privateLookup := func(_ context.Context, _ string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("10.0.0.8")}, nil
	}

	cases := []struct {
		name     string
		endpoint string
		opts     RemoteEndpointOptions
	}{
		{name: "empty", endpoint: "", opts: RemoteEndpointOptions{EndpointName: "面板源站"}},
		{name: "bad scheme", endpoint: "ftp://panel.example.com", opts: RemoteEndpointOptions{EndpointName: "面板源站"}},
		{name: "localhost", endpoint: "http://localhost:8080", opts: RemoteEndpointOptions{EndpointName: "面板源站"}},
		{name: "blocked ip", endpoint: "http://127.0.0.1:8080", opts: RemoteEndpointOptions{EndpointName: "面板源站"}},
		{name: "dns fail", endpoint: "https://panel.example.com", opts: RemoteEndpointOptions{EndpointName: "面板源站", Lookup: failingLookup}},
		{name: "dns private ip", endpoint: "https://panel.example.com", opts: RemoteEndpointOptions{EndpointName: "面板源站", Lookup: privateLookup}},
	}
	for _, tc := range cases {
		err := ValidateRemoteEndpoint(ctx, tc.endpoint, tc.opts)
		require.Error(t, err, tc.name)
		require.Contains(t, err.Error(), "面板源站", tc.name)
		require.NotContains(t, err.Error(), "存储端点", tc.name)
	}

	// 未指定 EndpointName 时默认使用 "远程端点"
	defaultCases := []string{
		"",
		"ftp://example.com",
		"http://localhost:8080",
		"http://127.0.0.1:8080",
	}
	for _, endpoint := range defaultCases {
		err := ValidateRemoteEndpoint(ctx, endpoint, RemoteEndpointOptions{})
		require.Error(t, err, endpoint)
		require.Contains(t, err.Error(), "远程端点", endpoint)
		require.NotContains(t, err.Error(), "存储端点", endpoint)
	}
}
