package server

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/httputil"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/config"
	"github.com/go-blade/services/vpn/internal/marzban"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type stubPanelAccess struct{}

func (stubPanelAccess) ResolveBusinessAccess(_ context.Context, _ *systemv1.ResolveBusinessAccessRequest, _ ...grpc.CallOption) (*systemv1.ResolveBusinessAccessResponse, error) {
	return &systemv1.ResolveBusinessAccessResponse{Allowed: true, AllData: true, UserId: 7, DeptId: 9}, nil
}

func panelAdminContext() context.Context {
	ctx := jwt.WithClaims(tenant.WithTenant(context.Background(), tenant.DefaultTenantID), &jwt.BladeClaims{
		TenantID: tenant.DefaultTenantID, UserID: 7,
	})
	return metadata.NewIncomingContext(ctx, metadata.Pairs(
		rpc.MetadataTenantID, tenant.DefaultTenantID,
		rpc.MetadataUserID, "7",
	))
}

func newTestPanelRegistry(cfg config.PanelStoreConfig, lookup httputil.LookupNetIPFunc) *panelRegistry {
	return &panelRegistry{
		config: cfg,
		keys:   panelKeyring{active: 1, keys: map[int][]byte{1: bytes.Repeat([]byte{3}, 32)}},
		lookup: lookup,
		cache:  make(map[snowflake.ID]panelClientEntry),
	}
}

func assertInvalidArgumentNoLeak(t *testing.T, err error, wantSubstr string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected InvalidArgument containing %q, got nil", wantSubstr)
	}
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v (%v)", status.Code(err), err)
	}
	msg := status.Convert(err).Message()
	if strings.Contains(msg, "存储端点") || strings.Contains(msg, "ErrCode:") {
		t.Fatalf("error message leaked internal prefix: %q", msg)
	}
	if wantSubstr != "" && !strings.Contains(msg, wantSubstr) {
		t.Fatalf("error message = %q, want substring %q", msg, wantSubstr)
	}
}

// TestPanelRegistryValidateOriginSSRF 验证空/非空 AllowedOrigins 与显式代理模式下的源站 SSRF 校验边界。
func TestPanelRegistryValidateOriginSSRF(t *testing.T) {
	ctx := t.Context()

	t.Run("empty_allowlist", func(t *testing.T) {
		reg := newTestPanelRegistry(config.PanelStoreConfig{}, func(_ context.Context, host string) ([]netip.Addr, error) {
			switch host {
			case "public.example.test":
				return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
			case "private-dns.example.test":
				return []netip.Addr{netip.MustParseAddr("10.0.0.8")}, nil
			default:
				return nil, errors.New("unknown host")
			}
		})

		if err := reg.validateOrigin(ctx, "https://public.example.test"); err != nil {
			t.Fatalf("expected public domain allowed with empty allowlist, got %v", err)
		}
		for _, blocked := range []string{
			"https://127.0.0.1",
			"https://localhost",
			"https://10.0.0.1",
			"https://169.254.169.254",
			"https://private-dns.example.test",
		} {
			assertInvalidArgumentNoLeak(t, reg.validateOrigin(ctx, blocked), "面板源站")
		}
	})

	t.Run("non_empty_allowlist", func(t *testing.T) {
		reg := newTestPanelRegistry(config.PanelStoreConfig{
			AllowedOrigins: []string{
				"https://10.0.0.5:8443",
				"https://intranet.example.test",
				"https://169.254.169.254",
				"https://meta-dns.example.test",
			},
		}, func(_ context.Context, host string) ([]netip.Addr, error) {
			switch host {
			case "intranet.example.test":
				return []netip.Addr{netip.MustParseAddr("10.0.0.6")}, nil
			case "meta-dns.example.test":
				return []netip.Addr{netip.MustParseAddr("169.254.169.254")}, nil
			default:
				return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
			}
		})

		assertInvalidArgumentNoLeak(t, reg.validateOrigin(ctx, "https://unlisted.example.test"), "面板源站不在部署允许列表中")
		if err := reg.validateOrigin(ctx, "https://10.0.0.5:8443"); err != nil {
			t.Fatalf("expected allowlisted private IP allowed, got %v", err)
		}
		if err := reg.validateOrigin(ctx, "https://intranet.example.test"); err != nil {
			t.Fatalf("expected allowlisted intranet domain allowed, got %v", err)
		}
		assertInvalidArgumentNoLeak(t, reg.validateOrigin(ctx, "https://169.254.169.254"), "面板源站")
		assertInvalidArgumentNoLeak(t, reg.validateOrigin(ctx, "https://meta-dns.example.test"), "面板源站")
	})

	t.Run("proxy_mode_skips_dns_but_blocks_literals", func(t *testing.T) {
		var dnsCalled atomic.Bool
		reg := newTestPanelRegistry(config.PanelStoreConfig{
			ProxyURL: "http://127.0.0.1:7890",
		}, func(context.Context, string) ([]netip.Addr, error) {
			dnsCalled.Store(true)
			return nil, errors.New("dns should not be called in proxy mode")
		})

		if err := reg.validateOrigin(ctx, "https://remote-panel.example.test"); err != nil {
			t.Fatalf("expected domain allowed in proxy mode without DNS lookup, got %v", err)
		}
		if dnsCalled.Load() {
			t.Fatal("expected DNS lookup to be skipped in proxy mode")
		}
		for _, blocked := range []string{
			"https://127.0.0.1",
			"https://localhost",
			"https://10.0.0.1",
			"https://169.254.169.254",
		} {
			assertInvalidArgumentNoLeak(t, reg.validateOrigin(ctx, blocked), "面板源站")
		}
	})
}

// TestSavePanelErrorMessages 验证 SavePanel 返回四类清晰中文错误且不泄露内部错误前缀。
func TestSavePanelErrorMessages(t *testing.T) {
	ctx := panelAdminContext()
	reg := newTestPanelRegistry(config.PanelStoreConfig{
		AllowedOrigins: []string{"https://allowed.example.test", "https://10.0.0.1"},
	}, func(_ context.Context, host string) ([]netip.Addr, error) {
		if host == "allowed.example.test" {
			return []netip.Addr{netip.MustParseAddr("169.254.169.254")}, nil
		}
		return nil, errors.New("dns lookup failed")
	})
	srv := &Server{access: stubPanelAccess{}, panels: reg}

	t.Run("invalid_fields", func(t *testing.T) {
		_, err := srv.SavePanel(ctx, &v1.SavePanelRequest{
			Key: "BAD_KEY", Name: "面板", Origin: "https://allowed.example.test", Username: "u", Password: "p",
		})
		assertInvalidArgumentNoLeak(t, err, "面板标识、名称、凭据或协议无效")
	})

	t.Run("invalid_origin_format", func(t *testing.T) {
		for _, badOrigin := range []string{
			"http://allowed.example.test",
			"https://allowed.example.test/api",
			"https://user:pass@allowed.example.test",
			"https://" + strings.Repeat("a", 250) + ".test",
		} {
			_, err := srv.SavePanel(ctx, &v1.SavePanelRequest{
				Key: "hk", Name: "面板", Origin: badOrigin, Username: "u", Password: "p",
			})
			assertInvalidArgumentNoLeak(t, err, "面板源站须为不含路径或凭据的 HTTPS 地址")
		}
	})

	t.Run("not_in_allowlist", func(t *testing.T) {
		_, err := srv.SavePanel(ctx, &v1.SavePanelRequest{
			Key: "hk", Name: "面板", Origin: "https://other.example.test", Username: "u", Password: "p",
		})
		assertInvalidArgumentNoLeak(t, err, "面板源站不在部署允许列表中")
	})

	t.Run("ssrf_or_dns_blocked", func(t *testing.T) {
		_, err := srv.SavePanel(ctx, &v1.SavePanelRequest{
			Key: "hk", Name: "面板", Origin: "https://allowed.example.test", Username: "u", Password: "p",
		})
		assertInvalidArgumentNoLeak(t, err, "面板源站解析结果包含受限内网或元数据地址")

		srvNoAllowlist := &Server{
			access: stubPanelAccess{},
			panels: newTestPanelRegistry(config.PanelStoreConfig{}, nil),
		}
		_, err = srvNoAllowlist.SavePanel(ctx, &v1.SavePanelRequest{
			Key: "hk", Name: "面板", Origin: "https://127.0.0.1", Username: "u", Password: "p",
		})
		assertInvalidArgumentNoLeak(t, err, "面板源站 IP 被安全策略拦截")
	})
}

// TestPanelRegistryFreshSSRFAndDNSRebinding 验证 fresh() 拦截非法源站并在建连阶段阻断 DNS 重绑定。
func TestPanelRegistryFreshSSRFAndDNSRebinding(t *testing.T) {
	keys := panelKeyring{active: 1, keys: map[int][]byte{1: bytes.Repeat([]byte{3}, 32)}}
	rowID := snowflake.ID(1001)
	sealedUser, err := keys.seal(rowID, "username", "admin")
	if err != nil {
		t.Fatal(err)
	}
	sealedPass, err := keys.seal(rowID, "password", "secret")
	if err != nil {
		t.Fatal(err)
	}

	reg := &panelRegistry{
		config: config.PanelStoreConfig{Timeout: 500 * time.Millisecond},
		keys:   keys,
		cache:  make(map[snowflake.ID]panelClientEntry),
	}

	for _, invalidOrigin := range []string{
		"http://panel.example.test",
		"https://127.0.0.1",
		"https://localhost",
		"https://10.0.0.1",
		"https://169.254.169.254",
	} {
		if _, err := reg.fresh(panelRow{
			ID: rowID, Origin: invalidOrigin, AdminUsername: sealedUser, AdminPassword: sealedPass,
		}); !errors.Is(err, marzban.ErrUnavailable) {
			t.Fatalf("fresh(%q) = %v, want ErrUnavailable", invalidOrigin, err)
		}
	}

	restricted := &panelRegistry{
		config: config.PanelStoreConfig{AllowedOrigins: []string{"https://allowed.example.test"}},
		keys:   keys,
		cache:  make(map[snowflake.ID]panelClientEntry),
	}
	if _, err := restricted.fresh(panelRow{
		ID: rowID, Origin: "https://unlisted.example.test", AdminUsername: sealedUser, AdminPassword: sealedPass,
	}); !errors.Is(err, marzban.ErrUnavailable) {
		t.Fatalf("fresh unlisted = %v, want ErrUnavailable", err)
	}

	var hits atomic.Int32
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.NotFound(w, r)
	}))
	t.Cleanup(upstream.Close)
	u, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}

	rebindReg := &panelRegistry{
		config: config.PanelStoreConfig{Timeout: time.Second},
		keys:   keys,
		lookup: func(context.Context, string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
		},
		cache: make(map[snowflake.ID]panelClientEntry),
	}
	client, err := rebindReg.fresh(panelRow{
		ID:            rowID,
		Origin:        "https://rebind.example.test:" + u.Port(),
		AdminUsername: sealedUser,
		AdminPassword: sealedPass,
	})
	if err != nil {
		t.Fatalf("expected fresh() to construct client without blocking on DNS, got %v", err)
	}
	defer client.Close()
	if _, err := client.Version(t.Context()); !errors.Is(err, marzban.ErrUnavailable) {
		t.Fatalf("expected dial-time DNS rebinding block (ErrUnavailable), got %v", err)
	}
	if hits.Load() != 0 {
		t.Fatalf("expected loopback upstream untouched, got %d hits", hits.Load())
	}
}
