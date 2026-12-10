// Package recharge 验证收款通道只读连通性诊断接口的完整四段检查、安全隔离与凭据脱敏红线。
package recharge

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type diagnosticStubAdapter struct {
	channel.Adapter
	queryFn func(ctx context.Context, orderNo string) (channel.Payment, error)
}

func (a diagnosticStubAdapter) QueryPayment(ctx context.Context, orderNo string) (channel.Payment, error) {
	return a.queryFn(ctx, orderNo)
}

type armedDeadlineContext struct {
	context.Context
	done    chan struct{}
	expired atomic.Bool
	once    sync.Once
}

func newArmedDeadlineContext(parent context.Context) *armedDeadlineContext {
	return &armedDeadlineContext{
		Context: parent,
		done:    make(chan struct{}),
	}
}

func (c *armedDeadlineContext) Deadline() (time.Time, bool) {
	if c.expired.Load() {
		return time.Now().Add(-time.Second), true
	}
	return c.Context.Deadline()
}

func (c *armedDeadlineContext) Done() <-chan struct{} {
	return c.done
}

func (c *armedDeadlineContext) Err() error {
	if c.expired.Load() {
		return context.DeadlineExceeded
	}
	return c.Context.Err()
}

func (c *armedDeadlineContext) expire() {
	c.expired.Store(true)
	c.once.Do(func() {
		close(c.done)
	})
}

func newDiagnosticTestEnv(t *testing.T, notifyOrigin string) (Service, *gorm.DB, context.Context) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })

	ddls := []string{
		`CREATE TABLE blade_commerce_payment_merchant (
			id INTEGER PRIMARY KEY,
			channel TEXT NOT NULL,
			merchant_ref TEXT NOT NULL,
			app_ref TEXT NOT NULL DEFAULT '',
			gateway_url TEXT NOT NULL DEFAULT '',
			notify_url TEXT NOT NULL DEFAULT '',
			allow_refund BOOLEAN NOT NULL DEFAULT 0,
			allow_user_refund BOOLEAN NOT NULL DEFAULT 0,
			name TEXT NOT NULL,
			revision INTEGER NOT NULL DEFAULT 1,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL DEFAULT 1,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE blade_commerce_payment_credential (
			id INTEGER PRIMARY KEY,
			merchant_id INTEGER NOT NULL,
			channel TEXT NOT NULL,
			version INTEGER NOT NULL,
			key_id TEXT NOT NULL,
			ciphertext BLOB NOT NULL,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			UNIQUE (tenant_id, merchant_id, version)
		)`,
		`CREATE TABLE blade_commerce_payment_address (
			id INTEGER PRIMARY KEY,
			notify_origin TEXT NOT NULL,
			return_url TEXT NOT NULL,
			revision INTEGER NOT NULL,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL DEFAULT 1,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE blade_commerce_recharge_order (
			id INTEGER PRIMARY KEY,
			tenant_id TEXT NOT NULL
		)`,
		`CREATE TABLE blade_commerce_payment_order (
			id INTEGER PRIMARY KEY,
			merchant_id INTEGER NOT NULL DEFAULT 0,
			reconciled_at DATETIME,
			tenant_id TEXT NOT NULL
		)`,
		`CREATE TABLE blade_commerce_payment_discrepancy (
			id INTEGER PRIMARY KEY,
			merchant_id INTEGER NOT NULL DEFAULT 0,
			tenant_id TEXT NOT NULL
		)`,
	}
	for _, ddl := range ddls {
		require.NoError(t, db.Exec(ddl).Error)
	}

	keyFile := filepath.Join(t.TempDir(), "diagnostic-keys.yaml")
	require.NoError(t, os.WriteFile(keyFile, []byte("Active: k1\nKeys:\n  k1: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\n"), 0o600))
	keys, err := configuration.LoadKeyring(keyFile)
	require.NoError(t, err)

	svc := Service{
		Configuration: configuration.Service{
			DB:                  db,
			Tenant:              "shop",
			Keys:                keys,
			DefaultNotifyOrigin: notifyOrigin,
			Supports:            channel.Supports,
			ValidateCredentials: func(string, string, string, map[string]string) error { return nil },
		},
	}
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 1, DeptID: 1})
	return svc, db, ctx
}

func assertDiagnosticOrderTablesEmpty(t *testing.T, db *gorm.DB) {
	t.Helper()
	var rechargeCount, paymentCount int64
	require.NoError(t, db.Table("blade_commerce_recharge_order").Count(&rechargeCount).Error)
	require.NoError(t, db.Table("blade_commerce_payment_order").Count(&paymentCount).Error)
	require.Zero(t, rechargeCount, "只读诊断不得写入充值订单表")
	require.Zero(t, paymentCount, "只读诊断不得写入支付订单表")
}

func assertDiagnosticChecksOrder(t *testing.T, diag *v1.PaymentMerchantDiagnostic) map[string]*v1.DiagnosticCheck {
	t.Helper()
	require.Len(t, diag.Checks, 4)
	wantOrder := []string{"CREDENTIAL", "GATEWAY", "WEBHOOK", "PROTOCOL"}
	byCode := make(map[string]*v1.DiagnosticCheck, 4)
	for i, code := range wantOrder {
		require.Equal(t, code, diag.Checks[i].Code)
		byCode[code] = diag.Checks[i]
	}
	return byCode
}

// TestDiagnoseMerchantHealthyAndNoSideEffects 验证全链路通过（PaymentNotFound 视为握手成功）、零写库且响应不含密钥明文。
func TestDiagnoseMerchantHealthyAndNoSideEffects(t *testing.T) {
	const (
		secretKey = "super-secret-merchant-key"
		secretPEM = "-----BEGIN RSA PRIVATE KEY-----SECRET_MATERIAL"
	)
	probeOrderPattern := regexp.MustCompile(`^PROBE[0-9]{1,27}$`)

	cases := []struct {
		name         string
		provider     string
		merchantRef  string
		appRef       string
		gatewayURL   string
		enabled      bool
		creds        map[string]string
		wantEndpoint string
		wantHost     string
	}{
		{
			name:         "alipay_disabled_merchant",
			provider:     channel.Alipay,
			merchantRef:  "20881001",
			appRef:       "20260001",
			enabled:      false,
			creds:        map[string]string{"private_key": secretPEM, "public_key": "pub"},
			wantEndpoint: "https://openapi.alipay.com",
			wantHost:     "openapi.alipay.com",
		},
		{
			name:         "wechat",
			provider:     channel.WeChat,
			merchantRef:  "19000001",
			appRef:       "wx123456",
			enabled:      true,
			creds:        map[string]string{"private_key": secretPEM, "api_v3_key": secretKey},
			wantEndpoint: "https://api.mch.weixin.qq.com",
			wantHost:     "api.mch.weixin.qq.com",
		},
		{
			name:         "allinpay",
			provider:     channel.Allinpay,
			merchantRef:  "55000001",
			appRef:       "00000001",
			enabled:      true,
			creds:        map[string]string{"private_key": secretPEM},
			wantEndpoint: "https://vsp.allinpay.com",
			wantHost:     "vsp.allinpay.com",
		},
		{
			name:         "epay",
			provider:     channel.Epay,
			merchantRef:  "10086",
			gatewayURL:   "https://PAY.Example.com/epay/",
			enabled:      true,
			creds:        map[string]string{"merchant_key": secretKey},
			wantEndpoint: "https://pay.example.com/epay",
			wantHost:     "pay.example.com",
		},
		{
			name:         "epay_v2",
			provider:     channel.EpayV2,
			merchantRef:  "20086",
			gatewayURL:   "https://V2.Example.com/epay/",
			enabled:      true,
			creds:        map[string]string{"private_key": secretPEM, "public_key": secretKey},
			wantEndpoint: "https://v2.example.com/epay",
			wantHost:     "v2.example.com",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, db, ctx := newDiagnosticTestEnv(t, "https://notify.example.com/")
			saved, err := svc.Configuration.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
				Channel:          tc.provider,
				MerchantRef:      tc.merchantRef,
				AppRef:           tc.appRef,
				GatewayUrl:       tc.gatewayURL,
				Name:             "诊断商户-" + tc.name,
				Enabled:          tc.enabled,
				Revision:         "0",
				CredentialFields: tc.creds,
			})
			require.NoError(t, err)

			var capturedFields map[string]string
			var probedOrderNo string
			svc.NewAdapter = func(m channel.Merchant) (channel.Adapter, error) {
				capturedFields = m.Fields
				return diagnosticStubAdapter{
					queryFn: func(qCtx context.Context, orderNo string) (channel.Payment, error) {
						_, hasDeadline := qCtx.Deadline()
						require.True(t, hasDeadline, "协议查单探针必须携带独立超时上限")
						probedOrderNo = orderNo
						return channel.Payment{State: channel.PaymentNotFound, OrderNo: orderNo}, nil
					},
				}, nil
			}

			var probedEndpoint string
			diag, err := svc.diagnoseMerchant(ctx, saved.Id, func(gwCtx context.Context, rawURL string) error {
				_, hasDeadline := gwCtx.Deadline()
				require.True(t, hasDeadline, "网关探针必须携带独立超时上限")
				probedEndpoint = rawURL
				return nil
			})
			require.NoError(t, err)
			require.Equal(t, saved.Id, diag.MerchantId)
			require.Equal(t, tc.provider, diag.Channel)
			require.True(t, diag.Healthy)
			require.GreaterOrEqual(t, diag.LatencyMs, int64(0))
			require.Equal(t, tc.wantEndpoint, probedEndpoint)
			require.Regexp(t, probeOrderPattern, probedOrderNo)

			checks := assertDiagnosticChecksOrder(t, diag)
			require.True(t, checks["CREDENTIAL"].Ok)
			require.Contains(t, checks["CREDENTIAL"].Detail, "v1")
			require.True(t, checks["GATEWAY"].Ok)
			require.Contains(t, checks["GATEWAY"].Detail, tc.wantHost)
			require.True(t, checks["WEBHOOK"].Ok)
			require.Contains(t, checks["WEBHOOK"].Detail, "https://notify.example.com/blade-commerce/payment/notify/"+tc.provider+"/"+saved.Id)
			require.True(t, checks["PROTOCOL"].Ok)

			// 内存凭据已在诊断结束后被立即清理，且响应中绝不含任何密钥明文。
			require.Empty(t, capturedFields)
			serialized := diag.String()
			require.NotContains(t, serialized, secretKey)
			require.NotContains(t, serialized, secretPEM)
			require.NotContains(t, serialized, "SECRET_MATERIAL")
			assertDiagnosticOrderTablesEmpty(t, db)
		})
	}

	// 验证凭据轮换后诊断报告正确输出最新凭据版本号（v2）。
	t.Run("rotated_credential_version_v2", func(t *testing.T) {
		svc, db, ctx := newDiagnosticTestEnv(t, "https://notify.example.com")
		saved, err := svc.Configuration.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
			Channel: channel.Epay, MerchantRef: "10087", GatewayUrl: "https://pay.example.com",
			Name: "轮换商户", Revision: "0", CredentialFields: map[string]string{"merchant_key": secretKey},
		})
		require.NoError(t, err)
		_, err = svc.Configuration.ReplacePaymentCredential(ctx, &v1.ReplacePaymentCredentialRequest{
			Id: saved.Id, Revision: saved.Revision, CredentialFields: map[string]string{"merchant_key": secretKey + "-v2"},
		})
		require.NoError(t, err)

		svc.NewAdapter = func(channel.Merchant) (channel.Adapter, error) {
			return diagnosticStubAdapter{
				queryFn: func(_ context.Context, orderNo string) (channel.Payment, error) {
					return channel.Payment{State: channel.PaymentNotFound, OrderNo: orderNo}, nil
				},
			}, nil
		}
		diag, err := svc.diagnoseMerchant(ctx, saved.Id, func(context.Context, string) error { return nil })
		require.NoError(t, err)
		require.True(t, diag.Healthy)
		checks := assertDiagnosticChecksOrder(t, diag)
		require.True(t, checks["CREDENTIAL"].Ok)
		require.Contains(t, checks["CREDENTIAL"].Detail, "v2")
		require.NotContains(t, diag.String(), secretKey)
		assertDiagnosticOrderTablesEmpty(t, db)
	})
}

// TestDiagnoseMerchantCredentialAndKeyringFailures 验证缺少凭据、缺少密钥环与解密/校验失败场景。
func TestDiagnoseMerchantCredentialAndKeyringFailures(t *testing.T) {
	t.Run("missing_credentials", func(t *testing.T) {
		svc, db, ctx := newDiagnosticTestEnv(t, "https://notify.example.com")
		saved, err := svc.Configuration.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
			Channel: channel.Alipay, MerchantRef: "2088001", AppRef: "2026001", Name: "未配凭据", Revision: "0",
		})
		require.NoError(t, err)

		adapterCalled := false
		svc.NewAdapter = func(channel.Merchant) (channel.Adapter, error) {
			adapterCalled = true
			return nil, errors.New("should not construct adapter")
		}

		diag, err := svc.diagnoseMerchant(ctx, saved.Id, func(context.Context, string) error { return nil })
		require.NoError(t, err)
		require.False(t, diag.Healthy)
		require.Zero(t, diag.LatencyMs)
		require.False(t, adapterCalled)

		checks := assertDiagnosticChecksOrder(t, diag)
		require.False(t, checks["CREDENTIAL"].Ok)
		require.Contains(t, checks["CREDENTIAL"].Detail, "尚未配置商户凭据")
		require.True(t, checks["GATEWAY"].Ok)
		require.True(t, checks["WEBHOOK"].Ok)
		require.False(t, checks["PROTOCOL"].Ok)
		require.Contains(t, checks["PROTOCOL"].Detail, "跳过")
		assertDiagnosticOrderTablesEmpty(t, db)
	})

	t.Run("missing_keyring", func(t *testing.T) {
		svc, db, ctx := newDiagnosticTestEnv(t, "https://notify.example.com")
		saved, err := svc.Configuration.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
			Channel: channel.Epay, MerchantRef: "1001", GatewayUrl: "https://pay.example.com",
			Name: "易支付", Revision: "0", CredentialFields: map[string]string{"merchant_key": "super-secret-merchant-key"},
		})
		require.NoError(t, err)

		svc.Configuration.Keys = nil
		diag, err := svc.diagnoseMerchant(ctx, saved.Id, func(context.Context, string) error { return nil })
		require.NoError(t, err)
		require.False(t, diag.Healthy)
		require.Zero(t, diag.LatencyMs)

		checks := assertDiagnosticChecksOrder(t, diag)
		require.False(t, checks["CREDENTIAL"].Ok)
		require.Contains(t, checks["CREDENTIAL"].Detail, "密钥环")
		require.True(t, checks["GATEWAY"].Ok)
		require.True(t, checks["WEBHOOK"].Ok)
		require.False(t, checks["PROTOCOL"].Ok)
		require.NotContains(t, diag.String(), "super-secret-merchant-key")
		assertDiagnosticOrderTablesEmpty(t, db)
	})

	t.Run("corrupted_ciphertext_or_validation_failure", func(t *testing.T) {
		svc, db, ctx := newDiagnosticTestEnv(t, "https://notify.example.com")
		saved, err := svc.Configuration.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
			Channel: channel.Epay, MerchantRef: "1002", GatewayUrl: "https://pay.example.com",
			Name: "坏密文商户", Revision: "0", CredentialFields: map[string]string{"merchant_key": "super-secret-merchant-key"},
		})
		require.NoError(t, err)
		require.NoError(t, db.Exec("UPDATE blade_commerce_payment_credential SET ciphertext = X'deadbeef'").Error)

		diag, err := svc.diagnoseMerchant(ctx, saved.Id, func(context.Context, string) error { return nil })
		require.NoError(t, err)
		require.False(t, diag.Healthy)
		checks := assertDiagnosticChecksOrder(t, diag)
		require.False(t, checks["CREDENTIAL"].Ok)
		require.Contains(t, checks["CREDENTIAL"].Detail, "解密或格式校验失败")
		require.False(t, checks["PROTOCOL"].Ok)
		require.NotContains(t, diag.String(), "super-secret-merchant-key")
		assertDiagnosticOrderTablesEmpty(t, db)
	})
}

// TestDiagnoseMerchantMissingNotifyOrigin 验证缺少公网回调域名时 WEBHOOK 失败且其他三段仍如实汇报。
func TestDiagnoseMerchantMissingNotifyOrigin(t *testing.T) {
	svc, db, ctx := newDiagnosticTestEnv(t, "")
	saved, err := svc.Configuration.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Alipay, MerchantRef: "2088002", AppRef: "2026002", Name: "无回调域名", Revision: "0",
		CredentialFields: map[string]string{"private_key": "super-secret-merchant-key"},
	})
	require.NoError(t, err)

	svc.NewAdapter = func(channel.Merchant) (channel.Adapter, error) {
		return diagnosticStubAdapter{
			queryFn: func(_ context.Context, orderNo string) (channel.Payment, error) {
				return channel.Payment{State: channel.PaymentNotFound, OrderNo: orderNo}, nil
			},
		}, nil
	}

	diag, err := svc.diagnoseMerchant(ctx, saved.Id, func(context.Context, string) error { return nil })
	require.NoError(t, err)
	require.False(t, diag.Healthy)

	checks := assertDiagnosticChecksOrder(t, diag)
	require.True(t, checks["CREDENTIAL"].Ok)
	require.True(t, checks["GATEWAY"].Ok)
	require.False(t, checks["WEBHOOK"].Ok)
	require.Contains(t, checks["WEBHOOK"].Detail, "notify_origin")
	require.True(t, checks["PROTOCOL"].Ok)
	require.NotContains(t, diag.String(), "super-secret-merchant-key")
	assertDiagnosticOrderTablesEmpty(t, db)
}

// TestDiagnoseMerchantGatewayBlockedAndFailures 验证 SSRF 拦截、非法网关地址与 TLS 握手超时/失败。
func TestDiagnoseMerchantGatewayBlockedAndFailures(t *testing.T) {
	t.Run("ssrf_blocked_by_probe", func(t *testing.T) {
		svc, db, ctx := newDiagnosticTestEnv(t, "https://notify.example.com")
		saved, err := svc.Configuration.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
			Channel: channel.Epay, MerchantRef: "1003", GatewayUrl: "https://internal.example.com",
			Name: "SSRF商户", Revision: "0", CredentialFields: map[string]string{"merchant_key": "super-secret-merchant-key"},
		})
		require.NoError(t, err)

		adapterCalled := false
		svc.NewAdapter = func(channel.Merchant) (channel.Adapter, error) {
			adapterCalled = true
			return nil, errors.New("should not run")
		}

		diag, err := svc.diagnoseMerchant(ctx, saved.Id, func(context.Context, string) error {
			return channel.ErrRequest
		})
		require.NoError(t, err)
		require.False(t, diag.Healthy)
		require.Zero(t, diag.LatencyMs)
		require.False(t, adapterCalled)

		checks := assertDiagnosticChecksOrder(t, diag)
		require.True(t, checks["CREDENTIAL"].Ok)
		require.False(t, checks["GATEWAY"].Ok)
		require.Contains(t, checks["GATEWAY"].Detail, "SSRF")
		require.True(t, checks["WEBHOOK"].Ok)
		require.False(t, checks["PROTOCOL"].Ok)
		require.Contains(t, checks["PROTOCOL"].Detail, "跳过")
		require.NotContains(t, diag.String(), "super-secret-merchant-key")
		assertDiagnosticOrderTablesEmpty(t, db)
	})

	t.Run("corrupted_non_public_epay_url_via_default_probe", func(t *testing.T) {
		svc, db, ctx := newDiagnosticTestEnv(t, "https://notify.example.com")
		now := domain.Now()
		require.NoError(t, db.Table("blade_commerce_payment_merchant").Create(map[string]any{
			"id": 90001, "channel": channel.Epay, "merchant_ref": "1009", "app_ref": "app",
			"gateway_url": "https://127.0.0.1", "name": "私网易支付", "revision": 1,
			"tenant_id": "shop", "create_time": now, "update_time": now, "status": 1, "is_deleted": 0,
		}).Error)

		diag, err := svc.DiagnoseMerchant(ctx, "90001")
		require.NoError(t, err)
		require.False(t, diag.Healthy)
		checks := assertDiagnosticChecksOrder(t, diag)
		require.False(t, checks["GATEWAY"].Ok)
		require.Contains(t, checks["GATEWAY"].Detail, "不符合安全规范")
		assertDiagnosticOrderTablesEmpty(t, db)
	})

	t.Run("gateway_timeout_and_tls_error", func(t *testing.T) {
		svc, db, ctx := newDiagnosticTestEnv(t, "https://notify.example.com")
		saved, err := svc.Configuration.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
			Channel: channel.Alipay, MerchantRef: "2088003", AppRef: "2026003", Name: "超时商户", Revision: "0",
			CredentialFields: map[string]string{"private_key": "super-secret-merchant-key"},
		})
		require.NoError(t, err)

		diag, err := svc.diagnoseMerchant(ctx, saved.Id, func(context.Context, string) error {
			return context.DeadlineExceeded
		})
		require.NoError(t, err)
		require.False(t, diag.Healthy)
		checks := assertDiagnosticChecksOrder(t, diag)
		require.False(t, checks["GATEWAY"].Ok)
		require.Contains(t, checks["GATEWAY"].Detail, "超时")
		require.False(t, checks["PROTOCOL"].Ok)

		diag, err = svc.diagnoseMerchant(ctx, saved.Id, func(context.Context, string) error {
			return channel.ErrUnknown
		})
		require.NoError(t, err)
		checks = assertDiagnosticChecksOrder(t, diag)
		require.False(t, checks["GATEWAY"].Ok)
		require.Contains(t, checks["GATEWAY"].Detail, "TLS 握手失败")
		assertDiagnosticOrderTablesEmpty(t, db)
	})
}

// TestDiagnoseMerchantProtocolErrorClassifications 验证协议查单探针各类错误归类且绝不透出上游原始密钥或响应体。
func TestDiagnoseMerchantProtocolErrorClassifications(t *testing.T) {
	cases := []struct {
		name       string
		queryFn    func(ctx context.Context, orderNo string) (channel.Payment, error)
		wantDetail string
	}{
		{
			name: "timeout_direct",
			queryFn: func(context.Context, string) (channel.Payment, error) {
				return channel.Payment{}, context.DeadlineExceeded
			},
			wantDetail: "超时",
		},
		{
			name: "timeout_wrapped_as_unknown",
			queryFn: func(qCtx context.Context, _ string) (channel.Payment, error) {
				<-qCtx.Done()
				return channel.Payment{}, channel.ErrUnknown
			},
			wantDetail: "超时",
		},
		{
			name: "signature_error",
			queryFn: func(context.Context, string) (channel.Payment, error) {
				return channel.Payment{}, channel.ErrSignature
			},
			wantDetail: "验签失败",
		},
		{
			name: "credentials_error",
			queryFn: func(context.Context, string) (channel.Payment, error) {
				return channel.Payment{}, channel.ErrCredentials
			},
			wantDetail: "认证失败",
		},
		{
			name: "mismatch_error",
			queryFn: func(context.Context, string) (channel.Payment, error) {
				return channel.Payment{}, channel.ErrMismatch
			},
			wantDetail: "商户身份",
		},
		{
			name: "unexpected_paid_state",
			queryFn: func(_ context.Context, orderNo string) (channel.Payment, error) {
				return channel.Payment{State: channel.PaymentPaid, OrderNo: orderNo}, nil
			},
			wantDetail: "非预期状态",
		},
		{
			name: "unknown_error_sanitized",
			queryFn: func(context.Context, string) (channel.Payment, error) {
				return channel.Payment{}, errors.New("raw upstream body with super-secret-merchant-key and PEM")
			},
			wantDetail: "渠道查单调用失败",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, db, ctx := newDiagnosticTestEnv(t, "https://notify.example.com")
			saved, err := svc.Configuration.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
				Channel: channel.WeChat, MerchantRef: "19001001", AppRef: "wx9001", Name: "探针分类", Revision: "0",
				CredentialFields: map[string]string{"api_v3_key": "super-secret-merchant-key"},
			})
			require.NoError(t, err)

			runCtx := ctx
			var armedCtx *armedDeadlineContext
			if tc.name == "timeout_wrapped_as_unknown" {
				armedCtx = newArmedDeadlineContext(ctx)
				runCtx = armedCtx
			}
			svc.NewAdapter = func(channel.Merchant) (channel.Adapter, error) {
				if armedCtx != nil {
					// 在全部前置 DB/网关/Webhook 校验通过后、进入协议探针前确定性触发超时，消除 -race 下的墙钟抖动。
					armedCtx.expire()
				}
				return diagnosticStubAdapter{queryFn: tc.queryFn}, nil
			}

			diag, err := svc.diagnoseMerchant(runCtx, saved.Id, func(context.Context, string) error { return nil })
			require.NoError(t, err)
			require.False(t, diag.Healthy)
			checks := assertDiagnosticChecksOrder(t, diag)
			require.True(t, checks["CREDENTIAL"].Ok)
			require.True(t, checks["GATEWAY"].Ok)
			require.True(t, checks["WEBHOOK"].Ok)
			require.False(t, checks["PROTOCOL"].Ok)
			require.Contains(t, checks["PROTOCOL"].Detail, tc.wantDetail)
			require.NotContains(t, diag.String(), "super-secret-merchant-key")
			require.NotContains(t, diag.String(), "raw upstream body")
			assertDiagnosticOrderTablesEmpty(t, db)
		})
	}
}

// TestDiagnoseMerchantTenantAndInputBoundaries 验证跨租户商户、已删除商户、跨租户身份和非法参数均被严格拒绝。
func TestDiagnoseMerchantTenantAndInputBoundaries(t *testing.T) {
	svc, db, ctx := newDiagnosticTestEnv(t, "https://notify.example.com")
	now := domain.Now()

	// 另一租户的商户不得被当前租户读取。
	require.NoError(t, db.Table("blade_commerce_payment_merchant").Create(map[string]any{
		"id": 88001, "channel": channel.Alipay, "merchant_ref": "2088999", "app_ref": "2026999",
		"gateway_url": "", "name": "他租户商户", "revision": 1,
		"tenant_id": "other-tenant", "create_time": now, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	// 本租户已逻辑删除的商户不得被诊断。
	require.NoError(t, db.Table("blade_commerce_payment_merchant").Create(map[string]any{
		"id": 88002, "channel": channel.Alipay, "merchant_ref": "2088998", "app_ref": "2026998",
		"gateway_url": "", "name": "已删除商户", "revision": 1,
		"tenant_id": "shop", "create_time": now, "update_time": now, "status": 1, "is_deleted": 1,
	}).Error)

	_, err := svc.DiagnoseMerchant(ctx, "88001")
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)

	_, err = svc.DiagnoseMerchant(ctx, "88002")
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)

	_, err = svc.DiagnoseMerchant(ctx, "99999999")
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)

	for _, badID := range []string{"", "0", "-1", "abc", "0123"} {
		_, err = svc.DiagnoseMerchant(ctx, badID)
		var ce *xerr.CodeError
		require.ErrorAs(t, err, &ce, badID)
		require.Equal(t, xerr.RequestParamError, ce.Code, badID)
	}

	// 跨租户上下文被 domain.Open 拒绝。
	otherTenantCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "other-tenant"), &jwt.BladeClaims{
		TenantID: "other-tenant", UserID: 1, DeptID: 1,
	})
	_, err = svc.DiagnoseMerchant(otherTenantCtx, "88001")
	var ce *xerr.CodeError
	require.ErrorAs(t, err, &ce)
	require.Equal(t, xerr.Unauthorized, ce.Code)

	// 即使主流程返回上下文取消，亦不会输出敏感内容。
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = svc.DiagnoseMerchant(canceledCtx, "88001")
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, strings.Contains(err.Error(), "secret"))
}

// TestDiagnoseMerchantCustomNotifyURLWithoutOrigin 验证未配置全局 notify_origin 时，配置了自定义 notify_url 的商户诊断仍可通过 WEBHOOK 检查。
func TestDiagnoseMerchantCustomNotifyURLWithoutOrigin(t *testing.T) {
	svc, _, ctx := newDiagnosticTestEnv(t, "")
	saved, err := svc.Configuration.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel:          channel.Epay,
		MerchantRef:      "10089",
		GatewayUrl:       "https://pay.example.com",
		NotifyUrl:        "https://callback.example.com/pay/epay",
		Name:             "自定义回调诊断商户",
		Enabled:          true,
		Revision:         "0",
		CredentialFields: map[string]string{"merchant_key": "epay-diag-secret"},
	})
	require.NoError(t, err)

	svc.NewAdapter = func(channel.Merchant) (channel.Adapter, error) {
		return diagnosticStubAdapter{
			queryFn: func(_ context.Context, orderNo string) (channel.Payment, error) {
				return channel.Payment{State: channel.PaymentNotFound, OrderNo: orderNo}, nil
			},
		}, nil
	}

	diag, err := svc.diagnoseMerchant(ctx, saved.Id, func(context.Context, string) error { return nil })
	require.NoError(t, err)
	require.True(t, diag.Healthy)
	checks := assertDiagnosticChecksOrder(t, diag)
	require.True(t, checks["WEBHOOK"].Ok)
	require.Contains(t, checks["WEBHOOK"].Detail, "https://callback.example.com/pay/epay")
}
