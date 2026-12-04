package config

import (
	"context"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestIsPrivateOrLoopbackIP_StrictBoundaries(t *testing.T) {
	allowed := []string{
		"127.0.0.1",
		"127.255.255.254",
		"::1",
		"10.0.0.1",
		"172.16.0.1",
		"172.31.255.254",
		"192.168.0.1",
		"fc00::1",
		"fd12:3456:789a::1",
		"::ffff:127.0.0.1",
		"::ffff:10.0.0.5",
		"::ffff:192.168.1.10",
	}
	for _, raw := range allowed {
		addr := netip.MustParseAddr(raw)
		require.True(t, IsPrivateOrLoopbackIP(addr), "expected %s to be allowed", raw)
	}

	denied := []string{
		"0.0.0.0",
		"::",
		"8.8.8.8",
		"1.1.1.1",
		"169.254.169.254",
		"100.64.0.1",
		"172.15.255.255",
		"172.32.0.1",
		"224.0.0.1",
		"fe80::1",
		"fe80::1%eth0",
		"2001:4860:4860::8888",
		"::ffff:169.254.169.254",
		"::ffff:8.8.8.8",
		"::ffff:100.64.0.1",
		"::ffff:0.0.0.0",
	}
	for _, raw := range denied {
		addr := netip.MustParseAddr(raw)
		require.False(t, IsPrivateOrLoopbackIP(addr), "expected %s to be denied", raw)
	}
	require.False(t, IsPrivateOrLoopbackIP(netip.Addr{}))
}

func TestValidateDevPlaintextHost_MappedAndLinkLocalIPs(t *testing.T) {
	require.NoError(t, ValidateDevPlaintextHost(t.Context(), "[::ffff:10.0.0.1]"))
	require.NoError(t, ValidateDevPlaintextHost(t.Context(), "[::ffff:127.0.0.1]"))
	require.NoError(t, ValidateDevPlaintextHost(t.Context(), "localhost."))

	for _, bad := range []string{
		"",
		"   ",
		"[::ffff:169.254.169.254]",
		"::ffff:8.8.8.8",
		"[fe80::1]",
		"fe80::1%eth0",
		"0.0.0.0",
		"::",
		"100.64.0.1",
	} {
		require.Error(t, ValidateDevPlaintextHost(t.Context(), bad), "expected %q to be rejected", bad)
	}
}

func TestNewDevPrivateDialContext_BlocksDNSRebindingAndNonPrivateIPs(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = lis.Close() })
	go func() {
		for {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}
			_ = conn.Close()
		}
	}()

	_, port, err := net.SplitHostPort(lis.Addr().String())
	require.NoError(t, err)

	origLookup := lookupNetIP
	t.Cleanup(func() { lookupNetIP = origLookup })

	var step atomic.Int32
	lookupNetIP = func(_ context.Context, host string) ([]netip.Addr, error) {
		if host != "rebind.internal" {
			return nil, &net.DNSError{Name: host, Err: "no such host"}
		}
		if step.Add(1) == 1 {
			return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
		}
		// 第二次解析重绑定至公网或云元数据链路本地地址，必须在建连前被阻断。
		return []netip.Addr{netip.MustParseAddr("::ffff:169.254.169.254")}, nil
	}

	dial := NewDevPrivateDialContext(&net.Dialer{Timeout: 500 * time.Millisecond})

	conn, err := dial(t.Context(), "tcp", net.JoinHostPort("rebind.internal", port))
	require.NoError(t, err)
	_ = conn.Close()

	_, err = dial(t.Context(), "tcp", net.JoinHostPort("rebind.internal", port))
	require.Error(t, err)
	require.Contains(t, err.Error(), "公网")

	// 字面量链路本地与 IPv4-mapped 公网地址在拨号前即拒绝
	for _, blocked := range []string{
		net.JoinHostPort("fe80::1", port),
		net.JoinHostPort("::ffff:8.8.8.8", port),
		net.JoinHostPort("169.254.169.254", port),
	} {
		_, err = dial(t.Context(), "tcp", blocked)
		require.Error(t, err, "expected dial to %s to fail", blocked)
	}
}
