package mail

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"sync/atomic"
	"testing"

	"github.com/go-blade/pkg/xerr"
	"github.com/stretchr/testify/require"
)

func assertSSRFBlocked(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	var ce *xerr.CodeError
	require.True(t, errors.As(err, &ce), "expected *xerr.CodeError in chain, got %T: %v", err, err)
	require.Equal(t, xerr.MailSSRFBlocked, ce.GetCode())
}

func TestIsBlockedIP_StrictBoundaries(t *testing.T) {
	blocked := []string{
		"127.0.0.1",
		"127.255.255.254",
		"::1",
		"::ffff:127.0.0.1",
		"10.0.0.1",
		"172.16.0.1",
		"172.31.255.254",
		"192.168.1.1",
		"::ffff:10.0.0.1",
		"fc00::1",
		"fd12:3456::1",
		"169.254.169.254",
		"::ffff:169.254.169.254",
		"fe80::1",
		"fe80::1%eth0",
		"100.64.0.1",
		"100.127.255.254",
		"0.0.0.0",
		"0.1.2.3",
		"::",
		"224.0.0.1",
		"ff02::1",
		"255.255.255.255",
		"240.0.0.1",
		"64:ff9b::127.0.0.1",
	}
	for _, raw := range blocked {
		addr := netip.MustParseAddr(raw)
		require.True(t, IsBlockedIP(addr), "expected %s to be blocked", raw)
	}
	require.True(t, IsBlockedIP(netip.Addr{}))

	allowed := []string{
		"93.184.216.34",
		"1.1.1.1",
		"8.8.8.8",
		"2606:2800:220:1:248:1893:25c8:1946",
	}
	for _, raw := range allowed {
		addr := netip.MustParseAddr(raw)
		require.False(t, IsBlockedIP(addr), "expected public IP %s to be allowed", raw)
	}

	// AllowLocalDebugHost 仅放行本机回环，仍必须阻断云元数据与私有内网。
	require.False(t, IsBlockedIPWithOptions(netip.MustParseAddr("127.0.0.1"), true))
	require.False(t, IsBlockedIPWithOptions(netip.MustParseAddr("::1"), true))
	require.False(t, IsBlockedIPWithOptions(netip.MustParseAddr("::ffff:127.0.0.1"), true))
	require.True(t, IsBlockedIPWithOptions(netip.MustParseAddr("169.254.169.254"), true))
	require.True(t, IsBlockedIPWithOptions(netip.MustParseAddr("10.0.0.1"), true))
	require.True(t, IsBlockedIPWithOptions(netip.MustParseAddr("100.64.0.1"), true))
}

func TestValidateRemoteHost_And_DNSRebindingBlockedAtDial(t *testing.T) {
	ctx := t.Context()

	// 1. 直接阻断内网/元数据 IP 字面量与 localhost。
	for _, host := range []string{
		"127.0.0.1",
		"[::1]",
		"localhost",
		"mail.localhost",
		"169.254.169.254",
		"https://169.254.169.254/latest/meta-data",
		"10.0.0.1",
		"192.168.0.10",
		"100.64.10.20",
	} {
		err := ValidateRemoteHost(ctx, host, DialOptions{})
		assertSSRFBlocked(t, err)
	}

	// 2. 混合公网 + 内网解析记录必须整体拒绝。
	mixedLookup := func(_ context.Context, _ string) ([]netip.Addr, error) {
		return []netip.Addr{
			netip.MustParseAddr("93.184.216.34"),
			netip.MustParseAddr("10.0.0.5"),
		}, nil
	}
	assertSSRFBlocked(t, ValidateRemoteHost(ctx, "smtp.mixed.example", DialOptions{Lookup: mixedLookup}))

	// 3. 模拟 DNS Rebinding：保存校验时解析为公网 IP 通过，实际拨号时二次解析指向 169.254.169.254 被 SafeDialContext 拦截。
	var calls atomic.Int32
	rebindingLookup := func(_ context.Context, _ string) ([]netip.Addr, error) {
		if calls.Add(1) == 1 {
			return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
		}
		return []netip.Addr{netip.MustParseAddr("169.254.169.254")}, nil
	}
	opts := DialOptions{Lookup: rebindingLookup}
	require.NoError(t, ValidateRemoteHost(ctx, "rebind.attacker.example", opts))

	dial := SafeDialContext(opts)
	conn, err := dial(ctx, "tcp", "rebind.attacker.example:587")
	require.Nil(t, conn)
	assertSSRFBlocked(t, err)
	de, ok := AsDeliveryError(err)
	require.True(t, ok)
	require.Equal(t, ErrStageSSRF, de.Stage)
	require.Equal(t, "SSRF_BLOCKED", de.ErrorCode)
}

func TestResendTransportCache_CaseNormalizationAndSingleLRU(t *testing.T) {
	resendTransportMu.Lock()
	clear(resendTransportCache)
	resendTransportMu.Unlock()
	t.Cleanup(func() {
		resendTransportMu.Lock()
		for k, entry := range resendTransportCache {
			if entry != nil && entry.tr != nil {
				entry.tr.CloseIdleConnections()
			}
			delete(resendTransportCache, k)
		}
		resendTransportMu.Unlock()
	})

	trUpper, _ := getOrCreateResendTransport("API.Resend.COM", DialOptions{})
	trLower, _ := getOrCreateResendTransport(" api.resend.com ", DialOptions{})
	require.Same(t, trUpper, trLower, "大小写不同的同主机应归一化命中同一 Transport")

	for i := 0; i < maxResendTransportCache+5; i++ {
		_, _ = getOrCreateResendTransport(fmt.Sprintf("host-%d.example.com", i), DialOptions{})
	}
	resendTransportMu.Lock()
	cacheLen := len(resendTransportCache)
	resendTransportMu.Unlock()
	require.Equal(t, maxResendTransportCache, cacheLen, "满容量时应逐条淘汰最久未使用条目而非全量清空")
}
