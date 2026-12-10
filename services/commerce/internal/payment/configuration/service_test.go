// Package configuration 验证支付地址校验、数据权限穿透、档位上下限、缺省保护与共享锁策略。
package configuration

import (
	"bytes"
	"context"
	"encoding/base64"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

type stubSettings struct {
	val settings.BoolResult
	err error
}

func (s stubSettings) GetBool(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error) {
	return s.val, s.err
}

func (s stubSettings) GetManagedBool(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error) {
	return s.val, s.err
}

func (s stubSettings) UpdateManagedBool(context.Context, settings.Definition, bool, int64) (settings.BoolResult, error) {
	return s.val, s.err
}

func openTestSQLite(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: logger.Discard, TranslateError: true})
	require.NoError(t, err)
	require.NoError(t, db.Use(database.NewDataScopePlugin()))
	ddl := []string{
		`CREATE TABLE blade_commerce_payment_address (
			id INTEGER PRIMARY KEY,
			notify_origin TEXT NOT NULL,
			return_url TEXT NOT NULL,
			revision INTEGER NOT NULL,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL,
			create_dept INTEGER NOT NULL,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE blade_commerce_recharge_package (
			id INTEGER PRIMARY KEY,
			name TEXT NOT NULL,
			amount_fen INTEGER NOT NULL,
			points INTEGER NOT NULL,
			sort INTEGER NOT NULL,
			badge TEXT NOT NULL DEFAULT '',
			revision INTEGER NOT NULL,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL,
			create_dept INTEGER NOT NULL,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE blade_commerce_custom_recharge_policy (
			id INTEGER PRIMARY KEY,
			points_per_yuan INTEGER NOT NULL,
			min_amount_fen INTEGER NOT NULL,
			max_amount_fen INTEGER NOT NULL,
			integer_yuan_only BOOLEAN NOT NULL DEFAULT 1,
			apply_tier_bonus BOOLEAN NOT NULL DEFAULT 1,
			quick_amounts_fen TEXT NOT NULL DEFAULT '[2000,5000,20000]',
			revision INTEGER NOT NULL,
			tenant_id TEXT NOT NULL UNIQUE,
			create_user INTEGER NOT NULL,
			create_dept INTEGER NOT NULL,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE blade_commerce_payment_merchant (
			id INTEGER PRIMARY KEY,
			channel TEXT NOT NULL,
			merchant_ref TEXT NOT NULL,
			app_ref TEXT NOT NULL,
			name TEXT NOT NULL,
			gateway_url TEXT NOT NULL DEFAULT '',
			notify_url TEXT NOT NULL DEFAULT '',
			allow_refund BOOLEAN NOT NULL DEFAULT 0,
			allow_user_refund BOOLEAN NOT NULL DEFAULT 0,
			revision INTEGER NOT NULL,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL,
			create_dept INTEGER NOT NULL,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL,
			is_deleted INTEGER NOT NULL DEFAULT 0,
			UNIQUE (tenant_id, channel, merchant_ref, app_ref)
		)`,
		`CREATE TABLE blade_commerce_payment_binding (
			id INTEGER PRIMARY KEY,
			method TEXT NOT NULL,
			merchant_id INTEGER NOT NULL,
			channel TEXT NOT NULL,
			sort INTEGER NOT NULL DEFAULT 0,
			revision INTEGER NOT NULL,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL,
			create_dept INTEGER NOT NULL,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL,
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
			create_user INTEGER NOT NULL,
			create_time DATETIME NOT NULL
		)`,
		`CREATE TABLE blade_commerce_payment_order (
			id INTEGER PRIMARY KEY,
			merchant_id INTEGER NOT NULL,
			reconciled_at DATETIME,
			tenant_id TEXT NOT NULL
		)`,
		`CREATE TABLE blade_commerce_payment_discrepancy (
			id INTEGER PRIMARY KEY,
			merchant_id INTEGER NOT NULL,
			tenant_id TEXT NOT NULL
		)`,
		`CREATE TABLE blade_commerce_payment_policy (
			id INTEGER PRIMARY KEY,
			balance_pay_enabled BOOLEAN NOT NULL DEFAULT 1,
			balance_pay_sort INTEGER NOT NULL DEFAULT 0,
			combo_pay_enabled BOOLEAN NOT NULL DEFAULT 1,
			default_method TEXT NOT NULL DEFAULT 'AUTO',
			revision INTEGER NOT NULL DEFAULT 1,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL,
			create_dept INTEGER NOT NULL,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE UNIQUE INDEX uq_c_payment_policy_tenant ON blade_commerce_payment_policy (tenant_id) WHERE is_deleted = 0`,
	}
	for _, stmt := range ddl {
		require.NoError(t, db.Exec(stmt).Error)
	}
	return db
}

func unitAuthContext(ctx context.Context, tid string, user, dept int64) context.Context {
	return jwt.WithClaims(tenant.WithTenant(ctx, tid), &jwt.BladeClaims{TenantID: tid, UserID: user, DeptID: dept})
}

func assertCodeError(t *testing.T, err error, expected int) {
	t.Helper()
	var ce *xerr.CodeError
	require.ErrorAs(t, err, &ce)
	require.Equal(t, expected, ce.Code)
}

// TestValidateAddresses 验证回调源站与结果页地址的端口、裸 IP、单标签主机及长度限制。
func TestValidateAddresses(t *testing.T) {
	exact192 := "https://" + strings.Repeat("a", 192-len("https://.example.com")) + ".example.com"
	require.Len(t, exact192, 192)
	over192 := "https://" + strings.Repeat("a", 193-len("https://.example.com")) + ".example.com"
	require.Len(t, over192, 193)

	require.NoError(t, ValidateAddresses("", ""))
	require.NoError(t, ValidateAddresses("https://pay.example.com", "https://shop.example.com/commerce/result?tab=1"))
	require.NoError(t, ValidateAddresses("https://gateway.example.test/", ""))
	require.NoError(t, ValidateAddresses(exact192, ""))

	invalidOrigins := []string{
		"http://pay.example.com",
		"https://pay.example.com:443",
		"https://pay.example.com:8443",
		"https://pay.example.com:",
		"https://127.0.0.1",
		"https://1.1.1.1",
		"https://[::1]",
		"https://localhost",
		"https://gateway",
		"https://pay.example.com.",
		"https://.example.com",
		"https://pay..example.com",
		"https://user:pass@pay.example.com",
		"https://pay.example.com/path",
		"https://pay.example.com?a=1",
		"https://pay.example.com#frag",
		"https://pay.example.com\\evil",
		over192,
	}
	for _, origin := range invalidOrigins {
		require.Error(t, ValidateAddresses(origin, ""), "origin=%s", origin)
	}

	invalidReturns := []string{
		"http://shop.example.com/paid",
		"https://shop.example.com:443/paid",
		"https://shop.example.com:8443/paid",
		"https://shop.example.com:/paid",
		"https://127.0.0.1/paid",
		"https://192.168.1.10/paid",
		"https://[::1]/paid",
		"https://localhost/paid",
		"https://saber/paid",
		"https://shop.example.com./paid",
		"https://shop.example.com/paid#frag",
		"https://shop.example.com/paid\\evil",
		"https://shop.example.com/" + strings.Repeat("x", 1020),
	}
	for _, target := range invalidReturns {
		require.Error(t, ValidateAddresses("", target), "returnURL=%s", target)
	}
}

// TestAddressesPreservesDataScopeAllAndSensitiveSQL 验证普通买家携带受限 DataScope 时仍能读取管理员保存的地址，并保留敏感 SQL 上下文。
func TestAddressesPreservesDataScopeAllAndSensitiveSQL(t *testing.T) {
	db := openTestSQLite(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	adminRow := addressRecord{
		ConfigRecord: ConfigRecord{
			ID: 1001, Revision: 3, TenantID: "shop",
			CreateUser: 1, CreateDept: 1, CreateTime: now,
			UpdateUser: 1, UpdateTime: now, Status: statusEnabled,
		},
		NotifyOrigin: "https://gateway.example.com",
		ReturnURL:    "https://shop.example.com/commerce/result",
	}
	require.NoError(t, db.Table("blade_commerce_payment_address").Create(&adminRow).Error)

	var capturedCtx context.Context
	require.NoError(t, db.Callback().Query().Before("blade:datascope_query").Register("test:capture_address_ctx", func(tx *gorm.DB) {
		if tx.Statement != nil && tx.Statement.Table == "blade_commerce_payment_address" {
			capturedCtx = tx.Statement.Context
		}
	}))

	svc := Service{
		DB:                  db,
		Tenant:              "shop",
		DefaultNotifyOrigin: "https://fallback.example.com/",
		DefaultReturnURL:    "https://fallback.example.com/return",
	}

	scopes := []struct {
		name  string
		scope database.DataScope
	}{
		{name: "DataScopeSelf", scope: database.DataScope{Type: database.DataScopeSelf, UserID: 202}},
		{name: "DataScopeUnion", scope: database.DataScope{Type: database.DataScopeUnion, DeptIDs: []int64{99}, IncludeSelf: true, UserID: 202}},
	}
	for _, tc := range scopes {
		t.Run(tc.name, func(t *testing.T) {
			capturedCtx = nil
			buyerCtx := database.WithDataScope(unitAuthContext(t.Context(), "shop", 202, 99), tc.scope)
			session, err := domain.Open(buyerCtx, db, "shop")
			require.NoError(t, err)

			got, err := svc.Addresses(buyerCtx, session)
			require.NoError(t, err)
			require.Equal(t, "https://gateway.example.com", got.NotifyOrigin)
			require.Equal(t, "https://shop.example.com/commerce/result", got.ReturnUrl)
			require.Equal(t, "3", got.Revision)

			require.NotNil(t, capturedCtx)
			require.Equal(t, session.DB.Statement.Context, capturedCtx, "必须沿用 session.DB 的敏感 SQL 与数据权限上下文")
			scope, ok := database.FromDataScope(capturedCtx)
			require.True(t, ok)
			require.Equal(t, database.DataScopeAll, scope.Type)
		})
	}

	// 验证取消的上下文仍被及时感知。
	canceled, cancel := context.WithCancel(unitAuthContext(t.Context(), "shop", 202, 99))
	session, err := domain.Open(canceled, db, "shop")
	require.NoError(t, err)
	cancel()
	_, err = svc.Addresses(canceled, session)
	require.ErrorIs(t, err, context.Canceled)

	// 验证无记录时回退部署初始地址。
	require.NoError(t, db.Exec("DELETE FROM blade_commerce_payment_address").Error)
	buyerCtx := database.WithDataScope(unitAuthContext(t.Context(), "shop", 202, 99), database.DataScope{Type: database.DataScopeSelf, UserID: 202})
	session, err = domain.Open(buyerCtx, db, "shop")
	require.NoError(t, err)
	fallback, err := svc.Addresses(buyerCtx, session)
	require.NoError(t, err)
	require.Equal(t, "https://fallback.example.com", fallback.NotifyOrigin)
	require.Equal(t, "https://fallback.example.com/return", fallback.ReturnUrl)
	require.Equal(t, "0", fallback.Revision)
}

// TestSaveRechargePackageBounds 验证充值档位金额、积分、排序、名称和版本边界。
func TestSaveRechargePackageBounds(t *testing.T) {
	db := openTestSQLite(t)
	svc := Service{DB: db, Tenant: "shop"}
	ctx := unitAuthContext(t.Context(), "shop", 1, 1)

	// 允许大于 2^53 的精确积分及业务上限边界。
	prec, err := svc.SaveRechargePackage(ctx, &v1.SaveRechargePackageRequest{
		Name: "精确积分", AmountFen: "100", Points: "9007199254740993", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	require.Equal(t, "9007199254740993", prec.Points)

	maxOK, err := svc.SaveRechargePackage(ctx, &v1.SaveRechargePackageRequest{
		Name: "上限档位", AmountFen: "100000000", Points: "10000000000000000", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	require.Equal(t, "100000000", maxOK.AmountFen)
	require.Equal(t, "10000000000000000", maxOK.Points)

	invalidReqs := []*v1.SaveRechargePackageRequest{
		{Name: "零金额", AmountFen: "0", Points: "100", Revision: "0"},
		{Name: "负金额", AmountFen: "-10", Points: "100", Revision: "0"},
		{Name: "金额超上限", AmountFen: "100000001", Points: "100", Revision: "0"},
		{Name: "金额超大", AmountFen: "1000000000000000", Points: "100", Revision: "0"},
		{Name: "零积分", AmountFen: "100", Points: "0", Revision: "0"},
		{Name: "到账少于实付", AmountFen: "1000", Points: "999", Revision: "0"},
		{Name: "积分超上限", AmountFen: "100", Points: "10000000000000001", Revision: "0"},
		{Name: "积分近溢出", AmountFen: "100", Points: "9223372036854775807", Revision: "0"},
		{Name: "负排序", AmountFen: "100", Points: "100", Sort: -1, Revision: "0"},
		{Name: "", AmountFen: "100", Points: "100", Revision: "0"},
		{Name: " 带空格 ", AmountFen: "100", Points: "100", Revision: "0"},
		{Name: "含控制字符\n名", AmountFen: "100", Points: "100", Revision: "0"},
	}
	for _, req := range invalidReqs {
		_, err := svc.SaveRechargePackage(ctx, req)
		assertCodeError(t, err, xerr.RequestParamError)
	}

	_, err = svc.SaveRechargePackage(ctx, &v1.SaveRechargePackageRequest{
		Name: "版本冲突", AmountFen: "100", Points: "100", Revision: "1",
	})
	assertCodeError(t, err, xerr.CommerceConflict)
}

// TestKeysNilAndSettingsNilFailClosed 验证缺少密钥环或设置客户端时的 fail-closed 行为。
func TestKeysNilAndSettingsNilFailClosed(t *testing.T) {
	db := openTestSQLite(t)
	ctx := unitAuthContext(t.Context(), "shop", 1, 1)
	keys, err := newKeyring("k1", map[string]string{
		"k1": base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32)),
	})
	require.NoError(t, err)

	// Keys == nil 时 fail-closed。
	noKeys := Service{
		DB: db, Tenant: "shop", Settings: stubSettings{val: settings.BoolResult{Value: true, Version: 1}},
		Supports: channel.Supports, ValidateCredentials: channel.ValidateCredentials,
	}
	enabled, err := noKeys.CheckoutEnabled(ctx)
	require.NoError(t, err)
	require.False(t, enabled)

	view, err := noKeys.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.False(t, view.EncryptionReady)
	require.Contains(t, view.ReadinessIssues, "ENCRYPTION")

	_, err = noKeys.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{Enabled: true, Revision: "1"})
	assertCodeError(t, err, xerr.SettingsUnavailable)

	_, err = noKeys.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Epay, MerchantRef: "1001", GatewayUrl: "https://pay.example.com",
		Name: "商户", Revision: "0", CredentialFields: map[string]string{"merchant_key": "secret"},
	})
	assertCodeError(t, err, xerr.SettingsUnavailable)

	_, err = noKeys.ReplacePaymentCredential(ctx, &v1.ReplacePaymentCredentialRequest{
		Id: "1", Revision: "1", CredentialFields: map[string]string{"merchant_key": "secret"},
	})
	assertCodeError(t, err, xerr.SettingsUnavailable)

	// Settings == nil 时保存地址和总开关均返回 SettingsUnavailable，非法组合字段仍返回 RequestParamError。
	noSettings := Service{DB: db, Tenant: "shop", Keys: keys}
	_, err = noSettings.CheckoutEnabled(ctx)
	assertCodeError(t, err, xerr.SettingsUnavailable)

	_, err = noSettings.GetPaymentSettings(ctx)
	assertCodeError(t, err, xerr.SettingsUnavailable)

	_, err = noSettings.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Addresses: &v1.PaymentAddresses{NotifyOrigin: "https://pay.example.com", Revision: "0"},
	})
	assertCodeError(t, err, xerr.SettingsUnavailable)

	_, err = noSettings.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Addresses: &v1.PaymentAddresses{NotifyOrigin: "https://pay.example.com", Revision: "0"},
		Enabled:   true,
	})
	assertCodeError(t, err, xerr.RequestParamError)

	_, err = noSettings.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Addresses: &v1.PaymentAddresses{NotifyOrigin: "https://pay.example.com", Revision: "0"},
		Revision:  "1",
	})
	assertCodeError(t, err, xerr.RequestParamError)
}

// TestCheckoutReadLocksUseForShare 验证买家下单路径使用 FOR SHARE，管理端修改路径保持 FOR UPDATE。
func TestCheckoutReadLocksUseForShare(t *testing.T) {
	db := openTestSQLite(t)
	type lockEvent struct {
		table    string
		strength string
	}
	var events []lockEvent
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:record_lock", func(tx *gorm.DB) {
		if tx.Statement == nil {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if locking, ok := c.Expression.(clause.Locking); ok {
				events = append(events, lockEvent{table: tx.Statement.Table, strength: locking.Strength})
			}
		}
	}))

	keys, err := newKeyring("k1", map[string]string{
		"k1": base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{3}, 32)),
	})
	require.NoError(t, err)

	ctx := unitAuthContext(t.Context(), "shop", 1, 1)
	svc := Service{
		DB:                  db,
		Tenant:              "shop",
		Keys:                keys,
		Supports:            channel.Supports,
		ValidateCredentials: channel.ValidateCredentials,
	}

	merchant, err := svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Epay, MerchantRef: "1001", GatewayUrl: "https://pay.example.com",
		Name: "易支付商户", Revision: "0", Enabled: true,
		CredentialFields: map[string]string{"merchant_key": "secret-key"},
	})
	require.NoError(t, err)

	events = nil
	binding, err := svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.Alipay, MerchantId: merchant.Id, Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	require.Equal(t, []lockEvent{
		{table: "blade_commerce_payment_binding", strength: "UPDATE"},
		{table: "blade_commerce_payment_merchant", strength: "UPDATE"},
	}, events)

	pkg, err := svc.SaveRechargePackage(ctx, &v1.SaveRechargePackageRequest{
		Name: "基础档位", AmountFen: "500", Points: "500", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)

	// 验证管理端更新档位、商户与轮换凭据均使用 FOR UPDATE。
	events = nil
	pkg, err = svc.SaveRechargePackage(ctx, &v1.SaveRechargePackageRequest{
		Id: pkg.Id, Name: "基础档位", AmountFen: "600", Points: "600", Enabled: true, Revision: pkg.Revision,
	})
	require.NoError(t, err)
	require.Equal(t, []lockEvent{{table: "blade_commerce_recharge_package", strength: "UPDATE"}}, events)

	events = nil
	merchant, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: merchant.Id, Channel: channel.Epay, MerchantRef: "1001", GatewayUrl: "https://pay.example.com",
		Name: "易支付商户更新", Revision: merchant.Revision, Enabled: true,
	})
	require.NoError(t, err)
	require.Equal(t, []lockEvent{{table: "blade_commerce_payment_merchant", strength: "UPDATE"}}, events)

	events = nil
	merchant, err = svc.ReplacePaymentCredential(ctx, &v1.ReplacePaymentCredentialRequest{
		Id: merchant.Id, Revision: merchant.Revision, CredentialFields: map[string]string{"merchant_key": "rotated-key"},
	})
	require.NoError(t, err)
	require.Equal(t, []lockEvent{{table: "blade_commerce_payment_merchant", strength: "UPDATE"}}, events)
	require.Equal(t, "1", binding.Revision)

	// 验证买家下单路径 LockPackage 和 ResolveRoute 均使用 FOR SHARE 共享行锁。
	session, err := domain.Open(ctx, db, "shop")
	require.NoError(t, err)
	pkgID, err := domain.ID(pkg.Id)
	require.NoError(t, err)

	events = nil
	lockedPkg, err := svc.LockPackage(ctx, session, pkgID, 2)
	require.NoError(t, err)
	require.Equal(t, pkg.Id, lockedPkg.Id)
	require.Equal(t, []lockEvent{{table: "blade_commerce_recharge_package", strength: "SHARE"}}, events)

	events = nil
	route, err := svc.ResolveRoute(ctx, session, channel.Alipay, channel.Desktop)
	require.NoError(t, err)
	require.Equal(t, merchant.Id, route.MerchantID.String())
	require.Equal(t, "rotated-key", route.Fields["merchant_key"])
	require.Equal(t, []lockEvent{
		{table: "blade_commerce_payment_binding", strength: "SHARE"},
		{table: "blade_commerce_payment_merchant", strength: "SHARE"},
	}, events)
}

// TestCustomRechargePolicyValidationAndReadiness 验证自定义充值规则默认视图、边界校验、乐观锁、就绪度与排序角标。
func TestCustomRechargePolicyValidationAndReadiness(t *testing.T) {
	db := openTestSQLite(t)
	keys, err := newKeyring("k1", map[string]string{
		"k1": base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32)),
	})
	require.NoError(t, err)
	ctx := unitAuthContext(t.Context(), "shop", 1, 1)
	svc := Service{
		DB:                  db,
		Tenant:              "shop",
		Keys:                keys,
		Settings:            stubSettings{val: settings.BoolResult{Value: true, Version: 1}},
		DefaultNotifyOrigin: "https://pay.example.com",
		Supports:            channel.Supports,
		ValidateCredentials: func(_, _, _ string, fields map[string]string) error {
			if len(fields) == 0 {
				return domain.Invalid()
			}
			return nil
		},
	}

	// 1. 默认视图。
	session, err := domain.Open(ctx, db, "shop")
	require.NoError(t, err)
	def, err := svc.CustomPolicy(ctx, session)
	require.NoError(t, err)
	require.False(t, def.Enabled)
	require.Equal(t, "100", def.PointsPerYuan)
	require.Equal(t, "500", def.MinAmountFen)
	require.Equal(t, "500000", def.MaxAmountFen)
	require.True(t, def.IntegerYuanOnly)
	require.True(t, def.ApplyTierBonus)
	require.Equal(t, []string{"2000", "5000", "20000"}, def.QuickAmountsFen)
	require.Equal(t, "0", def.Revision)

	// 2. 边界值校验。
	invalidPolicies := []*v1.SaveCustomRechargePolicyRequest{
		{Enabled: true, PointsPerYuan: "0", MinAmountFen: "500", MaxAmountFen: "5000", IntegerYuanOnly: true, Revision: "0"},
		{Enabled: true, PointsPerYuan: "120", MinAmountFen: "500", MaxAmountFen: "5000", IntegerYuanOnly: true, Revision: "0"},
		{Enabled: true, PointsPerYuan: "10000001", MinAmountFen: "500", MaxAmountFen: "5000", IntegerYuanOnly: true, Revision: "0"},
		{Enabled: true, PointsPerYuan: "100", MinAmountFen: "50", MaxAmountFen: "5000", IntegerYuanOnly: false, Revision: "0"},
		{Enabled: true, PointsPerYuan: "100", MinAmountFen: "5000", MaxAmountFen: "1000", IntegerYuanOnly: true, Revision: "0"},
		{Enabled: true, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "100000001", IntegerYuanOnly: true, Revision: "0"},
		{Enabled: true, PointsPerYuan: "100", MinAmountFen: "550", MaxAmountFen: "5000", IntegerYuanOnly: true, Revision: "0"},
		{Enabled: true, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "5050", IntegerYuanOnly: true, Revision: "0"},
		{Enabled: true, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "5000", IntegerYuanOnly: true, QuickAmountsFen: []string{"1050"}, Revision: "0"},
		{Enabled: true, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "5000", IntegerYuanOnly: true, QuickAmountsFen: []string{"400"}, Revision: "0"},
		{Enabled: true, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "5000", IntegerYuanOnly: true, QuickAmountsFen: []string{"6000"}, Revision: "0"},
		{Enabled: true, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "50000", IntegerYuanOnly: true, QuickAmountsFen: []string{"1000", "2000", "3000", "4000", "5000", "6000", "7000"}, Revision: "0"},
	}
	for _, req := range invalidPolicies {
		_, err := svc.SaveCustomRechargePolicy(ctx, req)
		assertCodeError(t, err, xerr.RequestParamError)
	}
	// 首次保存携带非零 revision 触发冲突。
	_, err = svc.SaveCustomRechargePolicy(ctx, &v1.SaveCustomRechargePolicyRequest{
		Enabled: true, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "50000", IntegerYuanOnly: true, Revision: "1",
	})
	assertCodeError(t, err, xerr.CommerceConflict)

	// 3. 首次保存成功（去重升序 quick_amounts_fen）+ 乐观锁冲突。
	saved, err := svc.SaveCustomRechargePolicy(ctx, &v1.SaveCustomRechargePolicyRequest{
		Enabled: true, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "50000",
		IntegerYuanOnly: true, ApplyTierBonus: true, QuickAmountsFen: []string{"20000", "2000", "5000", "2000"}, Revision: "0",
	})
	require.NoError(t, err)
	require.True(t, saved.Enabled)
	require.Equal(t, "1", saved.Revision)
	require.Equal(t, []string{"2000", "5000", "20000"}, saved.QuickAmountsFen)

	_, err = svc.SaveCustomRechargePolicy(ctx, &v1.SaveCustomRechargePolicyRequest{
		Enabled: false, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "50000", IntegerYuanOnly: true, Revision: "0",
	})
	assertCodeError(t, err, xerr.CommerceConflict)

	// 4. 商户 credential_version/wap_enabled + 支付方式排序 + 档位角标 + 就绪度三态。
	alipayMerchant, err := svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Alipay, MerchantRef: "208811", AppRef: "2021001", Name: "支付宝", Revision: "0", Enabled: true,
		CredentialFields: map[string]string{"private_key": "k", "wap_enabled": "true"},
	})
	require.NoError(t, err)
	require.Equal(t, "1", alipayMerchant.CredentialVersion)
	require.True(t, alipayMerchant.WapEnabled)

	epayMerchant, err := svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Epay, MerchantRef: "1001", GatewayUrl: "https://pay.example.com", Name: "易支付", Revision: "0", Enabled: true,
		CredentialFields: map[string]string{"merchant_key": "secret"},
	})
	require.NoError(t, err)
	require.Equal(t, "1", epayMerchant.CredentialVersion)
	require.False(t, epayMerchant.WapEnabled)

	// 负排序拒绝。
	_, err = svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.Alipay, MerchantId: alipayMerchant.Id, Enabled: true, Revision: "0", Sort: -1,
	})
	assertCodeError(t, err, xerr.RequestParamError)

	// WECHAT sort=1 排在 ALIPAY sort=10 前面。
	_, err = svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.Alipay, MerchantId: alipayMerchant.Id, Enabled: true, Revision: "0", Sort: 10,
	})
	require.NoError(t, err)
	_, err = svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.WeChat, MerchantId: epayMerchant.Id, Enabled: true, Revision: "0", Sort: 1,
	})
	require.NoError(t, err)

	// 仅开启自定义充值、无档位时就绪！
	view, err := svc.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.Empty(t, view.ReadinessIssues)
	require.True(t, view.CustomPolicy.Enabled)
	require.Equal(t, []string{channel.WeChat, channel.Alipay}, []string{view.Bindings[0].Method, view.Bindings[1].Method})
	require.Equal(t, "1", view.Merchants[0].CredentialVersion)
	require.True(t, view.Merchants[0].WapEnabled)

	opts, err := svc.ListRechargeOptions(ctx, &v1.RechargeOptionsRequest{Terminal: channel.Desktop})
	require.NoError(t, err)
	require.True(t, opts.Enabled)
	require.Equal(t, []string{channel.WeChat, channel.Alipay}, opts.Methods)
	require.True(t, opts.CustomPolicy.Enabled)

	// 关闭自定义且无启用档位 -> 出现 RECHARGE_PACKAGE。
	saved, err = svc.SaveCustomRechargePolicy(ctx, &v1.SaveCustomRechargePolicyRequest{
		Enabled: false, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "50000", IntegerYuanOnly: true, Revision: saved.Revision,
	})
	require.NoError(t, err)
	view, err = svc.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.Contains(t, view.ReadinessIssues, "RECHARGE_PACKAGE")

	// 开启一个带角标档位 -> 再次就绪，并校验角标边界。
	_, err = svc.SaveRechargePackage(ctx, &v1.SaveRechargePackageRequest{
		Name: "角标过长", AmountFen: "1000", Points: "1000", Enabled: true, Revision: "0", Badge: "这是一个超过十二个汉字的超长角标",
	})
	assertCodeError(t, err, xerr.RequestParamError)
	_, err = svc.SaveRechargePackage(ctx, &v1.SaveRechargePackageRequest{
		Name: "角标含控制字符", AmountFen: "1000", Points: "1000", Enabled: true, Revision: "0", Badge: "热门\n推荐",
	})
	assertCodeError(t, err, xerr.RequestParamError)

	pkg, err := svc.SaveRechargePackage(ctx, &v1.SaveRechargePackageRequest{
		Name: "推荐档位", AmountFen: "5000", Points: "5500", Enabled: true, Revision: "0", Badge: " 热门 ",
	})
	require.NoError(t, err)
	require.Equal(t, "热门", pkg.Badge)

	view, err = svc.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.Empty(t, view.ReadinessIssues)

	// LockCustomPolicy 在停用时返回 CommerceConflict，启用且版本匹配时成功并读取已启用档位。
	_, err = svc.LockCustomPolicy(ctx, session, 2)
	assertCodeError(t, err, xerr.CommerceConflict)
	saved, err = svc.SaveCustomRechargePolicy(ctx, &v1.SaveCustomRechargePolicyRequest{
		Enabled: true, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "50000", IntegerYuanOnly: true, ApplyTierBonus: true, Revision: saved.Revision,
	})
	require.NoError(t, err)
	lockedPolicy, err := svc.LockCustomPolicy(ctx, session, 3)
	require.NoError(t, err)
	require.Equal(t, "3", lockedPolicy.Revision)
	lockedPkgs, err := svc.LockEnabledPackages(ctx, session)
	require.NoError(t, err)
	require.Len(t, lockedPkgs, 1)
	require.Equal(t, "热门", lockedPkgs[0].Badge)
}

// TestCustomRechargePolicyLegacyRateLockedTo100 验证存量非 100 汇率记录在读路径与报价路径均强制按 100（1:1）生效。
func TestCustomRechargePolicyLegacyRateLockedTo100(t *testing.T) {
	db := openTestSQLite(t)
	keys, err := newKeyring("k1", map[string]string{
		"k1": base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32)),
	})
	require.NoError(t, err)
	ctx := unitAuthContext(t.Context(), "shop", 1, 1)
	svc := Service{
		DB:                  db,
		Tenant:              "shop",
		Keys:                keys,
		Settings:            stubSettings{val: settings.BoolResult{Value: true, Version: 1}},
		DefaultNotifyOrigin: "https://pay.example.com",
		Supports:            channel.Supports,
		ValidateCredentials: func(_, _, _ string, _ map[string]string) error { return nil },
	}

	now := time.Now().UTC().Truncate(time.Millisecond)
	for _, legacyRate := range []int64{1, 120} {
		require.NoError(t, db.Exec("DELETE FROM blade_commerce_custom_recharge_policy").Error)
		require.NoError(t, db.Exec(
			`INSERT INTO blade_commerce_custom_recharge_policy
			(id, points_per_yuan, min_amount_fen, max_amount_fen, integer_yuan_only, apply_tier_bonus, quick_amounts_fen, revision, tenant_id, create_user, create_dept, create_time, update_user, update_time, status, is_deleted)
			VALUES (?, ?, 100, 500000, 0, 1, '[2000,5000]', 3, 'shop', 1, 1, ?, 1, ?, 1, 0)`,
			1000+legacyRate, legacyRate, now, now,
		).Error)

		session, err := domain.Open(ctx, db, "shop")
		require.NoError(t, err)

		got, err := svc.CustomPolicy(ctx, session)
		require.NoError(t, err)
		require.Equal(t, "100", got.PointsPerYuan)

		locked, err := svc.LockCustomPolicy(ctx, session, 3)
		require.NoError(t, err)
		require.Equal(t, "100", locked.PointsPerYuan)

		settingsView, err := svc.GetPaymentSettings(ctx)
		require.NoError(t, err)
		require.Equal(t, "100", settingsView.CustomPolicy.PointsPerYuan)

		options, err := svc.ListRechargeOptions(ctx, &v1.RechargeOptionsRequest{Terminal: channel.Desktop})
		require.NoError(t, err)
		require.Equal(t, "100", options.CustomPolicy.PointsPerYuan)

		q, err := CalculateCustomQuote(5000, locked, nil)
		require.NoError(t, err)
		require.Equal(t, CustomQuote{BasePoints: 5000, BonusPoints: 0, TotalPoints: 5000}, q)
	}
}

// TestPaymentMerchantIdentityUpdateAndDelete 验证无交易前允许修正身份与网关、有交易或差异后自动锁定以及安全删除。
func TestPaymentMerchantIdentityUpdateAndDelete(t *testing.T) {
	db := openTestSQLite(t)
	keys, err := newKeyring("k1", map[string]string{
		"k1": base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32)),
	})
	require.NoError(t, err)
	ctx := unitAuthContext(t.Context(), "shop", 1, 1)
	svc := Service{
		DB:                  db,
		Tenant:              "shop",
		Keys:                keys,
		Settings:            stubSettings{val: settings.BoolResult{Value: false, Version: 0}},
		Supports:            channel.Supports,
		ValidateCredentials: channel.ValidateCredentials,
	}

	// 1. 未产生交易的 EPAY 与 ALIPAY 商户可修改 merchant_ref / app_ref / gateway_url，且已有凭据仍可正常解密。
	epay, err := svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Epay, MerchantRef: "1001", GatewayUrl: "https://old.example.com/api/",
		Name: "易支付商户", Revision: "0", Enabled: true,
		CredentialFields: map[string]string{"merchant_key": "epay-secret"},
	})
	require.NoError(t, err)
	require.False(t, epay.IdentityLocked)
	oldDigest := epay.AppRef

	epay, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: epay.Id, Channel: channel.Epay, MerchantRef: "2002", GatewayUrl: "https://new.example.com/v2/",
		Name: "易支付商户已修正", Revision: epay.Revision, Enabled: true,
	})
	require.NoError(t, err)
	require.False(t, epay.IdentityLocked)
	require.Equal(t, "2002", epay.MerchantRef)
	require.Equal(t, "https://new.example.com/v2", epay.GatewayUrl)
	require.NotEqual(t, oldDigest, epay.AppRef)

	session, err := domain.Open(ctx, db, "shop")
	require.NoError(t, err)
	epayID, err := domain.ID(epay.Id)
	require.NoError(t, err)
	route, err := svc.ReadMerchantCredential(ctx, session, epayID, 0)
	require.NoError(t, err)
	require.Equal(t, "2002", route.MerchantRef)
	require.Equal(t, "https://new.example.com/v2", route.GatewayURL)
	require.Equal(t, "epay-secret", route.Fields["merchant_key"])

	// 2. 渠道变更始终拒绝，同一租户重复身份返回 CommerceConflict。
	_, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: epay.Id, Channel: channel.Alipay, MerchantRef: "2002", AppRef: "app-x",
		Name: "切换渠道", Revision: epay.Revision, Enabled: true,
	})
	assertCodeError(t, err, xerr.RequestParamError)

	secondEpay, err := svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Epay, MerchantRef: "3003", GatewayUrl: "https://other.example.com",
		Name: "另一易支付", Revision: "0", Enabled: false,
	})
	require.NoError(t, err)
	_, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: secondEpay.Id, Channel: channel.Epay, MerchantRef: "2002", GatewayUrl: "https://new.example.com/v2",
		Name: "撞车商户", Revision: secondEpay.Revision, Enabled: false,
	})
	assertCodeError(t, err, xerr.CommerceConflict)

	// 3. 启用中绑定引用禁止删除；切为停用绑定后允许删除并清理停用绑定与凭据。
	_, err = svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.Alipay, MerchantId: epay.Id, Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	_, err = svc.DeletePaymentMerchant(ctx, &v1.DeletePaymentMerchantRequest{Id: epay.Id, Revision: epay.Revision})
	assertCodeError(t, err, xerr.CommerceDeleteForbidden)

	_, err = svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.Alipay, MerchantId: epay.Id, Enabled: false, Revision: "1",
	})
	require.NoError(t, err)
	_, err = svc.DeletePaymentMerchant(ctx, &v1.DeletePaymentMerchantRequest{Id: epay.Id, Revision: "99"})
	assertCodeError(t, err, xerr.CommerceConflict)

	deleted, err := svc.DeletePaymentMerchant(ctx, &v1.DeletePaymentMerchantRequest{Id: epay.Id, Revision: epay.Revision})
	require.NoError(t, err)
	require.Equal(t, epay.Id, deleted.Id)

	var remainingMerchants, remainingCreds, remainingBindings int64
	require.NoError(t, db.Table("blade_commerce_payment_merchant").Where("id = ?", epay.Id).Count(&remainingMerchants).Error)
	require.NoError(t, db.Table("blade_commerce_payment_credential").Where("merchant_id = ?", epay.Id).Count(&remainingCreds).Error)
	require.NoError(t, db.Table("blade_commerce_payment_binding").Where("merchant_id = ?", epay.Id).Count(&remainingBindings).Error)
	require.Zero(t, remainingMerchants)
	require.Zero(t, remainingCreds)
	require.Zero(t, remainingBindings)

	_, err = svc.DeletePaymentMerchant(ctx, &v1.DeletePaymentMerchantRequest{Id: epay.Id, Revision: epay.Revision})
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)

	// 4. 产生支付单后自动锁定身份：不可改身份、不可删除，但允许改名称与启停并持续返回 identity_locked=true。
	require.NoError(t, db.Exec("INSERT INTO blade_commerce_payment_order (id, merchant_id, tenant_id) VALUES (9001, ?, 'shop')", secondEpay.Id).Error)
	settingsView, err := svc.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.Len(t, settingsView.Merchants, 1)
	require.True(t, settingsView.Merchants[0].IdentityLocked)

	_, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: secondEpay.Id, Channel: channel.Epay, MerchantRef: "3004", GatewayUrl: "https://other.example.com",
		Name: "尝试改PID", Revision: secondEpay.Revision, Enabled: false,
	})
	assertCodeError(t, err, xerr.CommerceConflict)

	secondEpay, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: secondEpay.Id, Channel: channel.Epay, MerchantRef: "3003", GatewayUrl: "https://other.example.com",
		Name: "仅改名称", Revision: secondEpay.Revision, Enabled: false,
	})
	require.NoError(t, err)
	require.True(t, secondEpay.IdentityLocked)
	require.Equal(t, "仅改名称", secondEpay.Name)

	_, err = svc.DeletePaymentMerchant(ctx, &v1.DeletePaymentMerchantRequest{Id: secondEpay.Id, Revision: secondEpay.Revision})
	assertCodeError(t, err, xerr.CommerceDeleteForbidden)

	// 5. 仅存在对账差异记录同样锁定身份并禁止删除，且跨租户调用被拒绝。
	thirdEpay, err := svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Epay, MerchantRef: "4004", GatewayUrl: "https://disc.example.com",
		Name: "差异锁定商户", Revision: "0", Enabled: false,
	})
	require.NoError(t, err)
	require.NoError(t, db.Exec("INSERT INTO blade_commerce_payment_discrepancy (id, merchant_id, tenant_id) VALUES (9002, ?, 'shop')", thirdEpay.Id).Error)

	_, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: thirdEpay.Id, Channel: channel.Epay, MerchantRef: "4005", GatewayUrl: "https://disc.example.com",
		Name: "尝试改PID", Revision: thirdEpay.Revision, Enabled: false,
	})
	assertCodeError(t, err, xerr.CommerceConflict)
	_, err = svc.DeletePaymentMerchant(ctx, &v1.DeletePaymentMerchantRequest{Id: thirdEpay.Id, Revision: thirdEpay.Revision})
	assertCodeError(t, err, xerr.CommerceDeleteForbidden)

	otherCtx := unitAuthContext(t.Context(), "other", 2, 1)
	_, err = svc.DeletePaymentMerchant(otherCtx, &v1.DeletePaymentMerchantRequest{Id: thirdEpay.Id, Revision: thirdEpay.Revision})
	assertCodeError(t, err, xerr.Unauthorized)
}

// TestMerchantNotifyURLAndReadiness 验证商户自定义异步通知地址的校验、锁定后可修改性、就绪度与收银选项放行规则。
func TestMerchantNotifyURLAndReadiness(t *testing.T) {
	db := openTestSQLite(t)
	keys, err := newKeyring("k1", map[string]string{
		"k1": base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32)),
	})
	require.NoError(t, err)
	ctx := unitAuthContext(t.Context(), "shop", 1, 1)
	svc := Service{
		DB:                  db,
		Tenant:              "shop",
		Keys:                keys,
		Settings:            stubSettings{val: settings.BoolResult{Value: true, Version: 1}},
		Supports:            channel.Supports,
		ValidateCredentials: channel.ValidateCredentials,
	}

	// 非法通知地址（HTTP、IP、带端口、带查询参数、超长）全部拒绝。
	tooLong := "https://hook.example.com/" + strings.Repeat("a", 240)
	for _, bad := range []string{
		"http://hook.example.com/notify",
		"https://127.0.0.1/notify",
		"https://hook.example.com:8443/notify",
		"https://hook.example.com/notify?token=1",
		tooLong,
	} {
		_, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
			Channel: channel.Epay, MerchantRef: "5001", GatewayUrl: "https://epay.example.com",
			Name: "非法回调", Revision: "0", Enabled: false, NotifyUrl: bad,
		})
		assertCodeError(t, err, xerr.RequestParamError)
	}

	// 创建携带自定义 HTTPS notify_url 且启用凭据的商户。
	merchant, err := svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Epay, MerchantRef: "5001", GatewayUrl: "https://epay.example.com",
		Name: "自定义回调商户", Revision: "0", Enabled: true,
		NotifyUrl:        "  https://custom.example.com/pay/notify  ",
		CredentialFields: map[string]string{"merchant_key": "epay-secret-key"},
	})
	require.NoError(t, err)
	require.Equal(t, "https://custom.example.com/pay/notify", merchant.NotifyUrl)

	_, err = svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.Alipay, MerchantId: merchant.Id, Enabled: true, Revision: "0", Sort: 1,
	})
	require.NoError(t, err)
	_, err = svc.SaveRechargePackage(ctx, &v1.SaveRechargePackageRequest{
		Name: "基础档位", AmountFen: "1000", Points: "1000", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)

	// 全局 notify_origin 为空但所有已启用绑定商户均已配置自定义 notify_url：就绪检查通过且买家端选项可用。
	settingsView, err := svc.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.Empty(t, settingsView.ReadinessIssues)

	options, err := svc.ListRechargeOptions(ctx, &v1.RechargeOptionsRequest{Terminal: channel.Desktop})
	require.NoError(t, err)
	require.True(t, options.Enabled)
	require.Equal(t, []string{channel.Alipay}, options.Methods)

	// 若再绑定第二个未配置自定义 notify_url 的已启用商户，则缺少全局 notify_origin 应触发 NOTIFY_ORIGIN 就绪告警，且买家仅见前者。
	second, err := svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Epay, MerchantRef: "5002", GatewayUrl: "https://epay2.example.com",
		Name: "无自定义回调商户", Revision: "0", Enabled: true,
		CredentialFields: map[string]string{"merchant_key": "epay-secret-key-2"},
	})
	require.NoError(t, err)
	_, err = svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.WeChat, MerchantId: second.Id, Enabled: true, Revision: "0", Sort: 2,
	})
	require.NoError(t, err)

	settingsView, err = svc.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.Contains(t, settingsView.ReadinessIssues, "NOTIFY_ORIGIN")

	options, err = svc.ListRechargeOptions(ctx, &v1.RechargeOptionsRequest{Terminal: channel.Desktop})
	require.NoError(t, err)
	require.True(t, options.Enabled)
	require.Equal(t, []string{channel.Alipay}, options.Methods)

	// 即使商户已产生支付单进入 identity_locked，依然允许修改或清空 notify_url。
	require.NoError(t, db.Exec("INSERT INTO blade_commerce_payment_order (id, merchant_id, tenant_id) VALUES (9101, ?, 'shop')", merchant.Id).Error)
	merchant, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: merchant.Id, Channel: channel.Epay, MerchantRef: "5001", GatewayUrl: "https://epay.example.com",
		Name: "自定义回调商户", Revision: merchant.Revision, Enabled: true,
		NotifyUrl: "https://updated.example.com/hook",
	})
	require.NoError(t, err)
	require.True(t, merchant.IdentityLocked)
	require.Equal(t, "https://updated.example.com/hook", merchant.NotifyUrl)

	merchant, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: merchant.Id, Channel: channel.Epay, MerchantRef: "5001", GatewayUrl: "https://epay.example.com",
		Name: "自定义回调商户", Revision: merchant.Revision, Enabled: true,
		NotifyUrl: "",
	})
	require.NoError(t, err)
	require.Equal(t, "", merchant.NotifyUrl)

	// 当全球回调域名与自定义回调均为空时，买家选项不可用。
	_, err = svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.WeChat, MerchantId: second.Id, Enabled: false, Revision: "1", Sort: 2,
	})
	require.NoError(t, err)
	options, err = svc.ListRechargeOptions(ctx, &v1.RechargeOptionsRequest{Terminal: channel.Desktop})
	require.NoError(t, err)
	require.False(t, options.Enabled)
	require.Empty(t, options.Methods)
	require.False(t, options.PromoEnabled)
}

type keyedSettingsStub struct {
	mu     sync.Mutex
	values map[string]settings.BoolResult
	errs   map[string]error
	modes  map[string]settings.ReadMode
}

func (s *keyedSettingsStub) GetBool(_ context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.modes != nil {
		s.modes[def.Key] = mode
	}
	if err := s.errs[def.Key]; err != nil {
		return settings.BoolResult{}, err
	}
	return s.values[def.Key], nil
}

func (s *keyedSettingsStub) GetManagedBool(ctx context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	return s.GetBool(ctx, def, mode)
}

func (s *keyedSettingsStub) UpdateManagedBool(_ context.Context, def settings.Definition, value bool, version int64) (settings.BoolResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur := s.values[def.Key]
	if version != cur.Version {
		return settings.BoolResult{}, settings.ErrVersionConflict
	}
	res := settings.BoolResult{Value: value, Version: version + 1}
	s.values[def.Key] = res
	return res, nil
}

func TestListRechargeOptionsPromoEnabled(t *testing.T) {
	db := openTestSQLite(t)
	keys, err := newKeyring("k1", map[string]string{"k1": base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32))})
	require.NoError(t, err)
	stub := &keyedSettingsStub{
		values: map[string]settings.BoolResult{
			v1.PaymentRechargeEnabled.Key: {Value: true, Version: 1},
			v1.PromoRechargeEnabled.Key:   {Value: true, Version: 1},
		},
		errs:  map[string]error{},
		modes: map[string]settings.ReadMode{},
	}
	svc := Service{
		DB:                  db,
		Tenant:              "shop",
		Keys:                keys,
		Settings:            stub,
		DefaultNotifyOrigin: "https://gateway.example.test",
		Supports:            channel.Supports,
		ValidateCredentials: channel.ValidateCredentials,
	}
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 7, DeptID: 1})

	opts, err := svc.ListRechargeOptions(ctx, &v1.RechargeOptionsRequest{Terminal: channel.Desktop})
	require.NoError(t, err)
	require.True(t, opts.Enabled)
	require.True(t, opts.PromoEnabled)
	require.Equal(t, settings.ReadCached, stub.modes[v1.PromoRechargeEnabled.Key])

	stub.values[v1.PromoRechargeEnabled.Key] = settings.BoolResult{Value: false, Version: 2}
	opts, err = svc.ListRechargeOptions(ctx, &v1.RechargeOptionsRequest{Terminal: channel.Desktop})
	require.NoError(t, err)
	require.True(t, opts.Enabled)
	require.False(t, opts.PromoEnabled)

	// 优惠开关读取故障时 fail-closed 返回 promo_enabled=false，但不阻断正常充值选项。
	stub.errs[v1.PromoRechargeEnabled.Key] = settings.ErrUnavailable
	opts, err = svc.ListRechargeOptions(ctx, &v1.RechargeOptionsRequest{Terminal: channel.Desktop})
	require.NoError(t, err)
	require.True(t, opts.Enabled)
	require.False(t, opts.PromoEnabled)
}

// TestSavePaymentMerchantRefundPolicy 验证商户双开关默认值、EPAY/EPAY_V2 解禁与联动约束、网关归一及启停透传保护。
func TestSavePaymentMerchantRefundPolicy(t *testing.T) {
	db := openTestSQLite(t)
	keys, err := newKeyring("k1", map[string]string{
		"k1": base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{5}, 32)),
	})
	require.NoError(t, err)
	ctx := unitAuthContext(t.Context(), "shop", 1, 1)
	svc := Service{
		DB:                  db,
		Tenant:              "shop",
		Keys:                keys,
		Settings:            stubSettings{val: settings.BoolResult{Value: true, Version: 1}},
		Supports:            channel.Supports,
		ValidateCredentials: func(_, _, _ string, _ map[string]string) error { return nil },
	}

	// 1. 新建未传值默认落盘 false/false（涵盖 WeChat、EPAY 与 EPAY_V2）。
	wx, err := svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.WeChat, MerchantRef: "wx100", AppRef: "app100", Name: "微信默认关", Revision: "0",
		Enabled: true, CredentialFields: map[string]string{"private_key": "k"},
	})
	require.NoError(t, err)
	require.False(t, wx.AllowRefund)
	require.False(t, wx.AllowUserRefund)

	epayDefault, err := svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Epay, MerchantRef: "epay100", GatewayUrl: "https://PAY.Example.com/v1/",
		Name: "易支付V1默认关", Revision: "0",
	})
	require.NoError(t, err)
	require.False(t, epayDefault.AllowRefund)
	require.False(t, epayDefault.AllowUserRefund)
	require.Equal(t, "https://pay.example.com/v1", epayDefault.GatewayUrl)
	require.NotEmpty(t, epayDefault.AppRef)

	epayV2Default, err := svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.EpayV2, MerchantRef: "epay200", GatewayUrl: "https://V2.Example.com/api/",
		Name: "易支付V2默认关", Revision: "0", Enabled: true,
		CredentialFields: map[string]string{"private_key": "k", "public_key": "p"},
	})
	require.NoError(t, err)
	require.Equal(t, channel.EpayV2, epayV2Default.Channel)
	require.False(t, epayV2Default.AllowRefund)
	require.False(t, epayV2Default.AllowUserRefund)
	require.Equal(t, "https://v2.example.com/api", epayV2Default.GatewayUrl)
	require.NotEmpty(t, epayV2Default.AppRef)

	// 2. 任一渠道 allow_refund=false && allow_user_refund=true 均返回参数错误。
	_, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Epay, MerchantRef: "epay101", GatewayUrl: "https://pay.example.com",
		Name: "易支付V1联动违规", Revision: "0", AllowUserRefund: true,
	})
	assertCodeError(t, err, xerr.RequestParamError)
	_, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.EpayV2, MerchantRef: "epay201", GatewayUrl: "https://v2.example.com",
		Name: "易支付V2联动违规", Revision: "0", AllowUserRefund: true,
	})
	assertCodeError(t, err, xerr.RequestParamError)
	_, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.WeChat, MerchantRef: "wx101", AppRef: "app101", Name: "联动违规", Revision: "0",
		AllowRefund: false, AllowUserRefund: true,
	})
	assertCodeError(t, err, xerr.RequestParamError)

	// 3. EPAY 与 EPAY_V2 显式开启 allow_refund / allow_user_refund 成功并完整持久化。
	epayDefault, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: epayDefault.Id, Channel: channel.Epay, MerchantRef: epayDefault.MerchantRef, GatewayUrl: epayDefault.GatewayUrl,
		Name: epayDefault.Name, Revision: epayDefault.Revision, Enabled: false, AllowRefund: true, AllowUserRefund: true,
	})
	require.NoError(t, err)
	require.True(t, epayDefault.AllowRefund)
	require.True(t, epayDefault.AllowUserRefund)

	epayV2Default, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: epayV2Default.Id, Channel: channel.EpayV2, MerchantRef: epayV2Default.MerchantRef, GatewayUrl: epayV2Default.GatewayUrl,
		Name: epayV2Default.Name, Revision: epayV2Default.Revision, Enabled: true, AllowRefund: true, AllowUserRefund: true,
	})
	require.NoError(t, err)
	require.True(t, epayV2Default.AllowRefund)
	require.True(t, epayV2Default.AllowUserRefund)

	// 4. 开启双开关后在 GetPaymentSettings 完整投影，且切换 enabled=false 透传时保持双开关。
	wx, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: wx.Id, Channel: wx.Channel, MerchantRef: wx.MerchantRef, AppRef: wx.AppRef, Name: wx.Name,
		Revision: wx.Revision, Enabled: true, AllowRefund: true, AllowUserRefund: true,
	})
	require.NoError(t, err)
	require.True(t, wx.AllowRefund)
	require.True(t, wx.AllowUserRefund)

	wx, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: wx.Id, Channel: wx.Channel, MerchantRef: wx.MerchantRef, AppRef: wx.AppRef, Name: wx.Name,
		Revision: wx.Revision, Enabled: false, AllowRefund: wx.AllowRefund, AllowUserRefund: wx.AllowUserRefund,
	})
	require.NoError(t, err)
	require.False(t, wx.Enabled)
	require.True(t, wx.AllowRefund)
	require.True(t, wx.AllowUserRefund)

	settingsView, err := svc.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.Len(t, settingsView.Merchants, 3)
	byID := make(map[string]*v1.PaymentMerchant, len(settingsView.Merchants))
	for _, m := range settingsView.Merchants {
		byID[m.Id] = m
	}
	require.True(t, byID[wx.Id].AllowRefund)
	require.True(t, byID[wx.Id].AllowUserRefund)
	require.True(t, byID[epayDefault.Id].AllowRefund)
	require.True(t, byID[epayDefault.Id].AllowUserRefund)
	require.True(t, byID[epayV2Default.Id].AllowRefund)
	require.True(t, byID[epayV2Default.Id].AllowUserRefund)
}

// TestDirectPaySettingsOrthogonalAndOptions 验证直付开关正交保存、独立就绪度（不依赖充值档位）及 GetDirectPayOptions 排序与费率常量。
func TestDirectPaySettingsOrthogonalAndOptions(t *testing.T) {
	db := openTestSQLite(t)
	keys, err := newKeyring("k1", map[string]string{
		"k1": base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{11}, 32)),
	})
	require.NoError(t, err)
	stub := &keyedSettingsStub{
		values: map[string]settings.BoolResult{
			v1.PaymentRechargeEnabled.Key:  {Value: false, Version: 0},
			v1.PaymentDirectPayEnabled.Key: {Value: false, Version: 0},
		},
		errs:  map[string]error{},
		modes: map[string]settings.ReadMode{},
	}
	ctx := unitAuthContext(t.Context(), "shop", 1, 1)
	svc := Service{
		DB:                  db,
		Tenant:              "shop",
		Keys:                keys,
		Settings:            stub,
		DefaultNotifyOrigin: "https://pay.example.com",
		Supports:            channel.Supports,
		ValidateCredentials: func(string, string, string, map[string]string) error { return nil },
	}

	// 1. 尚无可用绑定商户时，直付开启返回 CommerceDirectPayUnavailable (48233)。
	view, err := svc.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.False(t, view.Enabled)
	require.False(t, view.DirectPayEnabled)
	require.Contains(t, view.ReadinessIssues, "PAYMENT_METHOD")
	require.Contains(t, view.ReadinessIssues, "RECHARGE_PACKAGE")
	require.Contains(t, view.DirectPayReadinessIssues, "PAYMENT_METHOD")
	require.NotContains(t, view.DirectPayReadinessIssues, "RECHARGE_PACKAGE")

	_, err = svc.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Scope:             "DIRECT_PAY",
		DirectPayEnabled:  true,
		DirectPayRevision: "0",
	})
	assertCodeError(t, err, xerr.CommerceDirectPayUnavailable)

	// 2. 配置商户并按 sort 绑定 WECHAT (sort=1) 与 ALIPAY (sort=5)，仍不配充值档位或自定义规则。
	wxMerchant, err := svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.WeChat, MerchantRef: "wx1", AppRef: "app1", Name: "微信", Revision: "0", Enabled: true,
		CredentialFields: map[string]string{"private_key": "wx-key"},
	})
	require.NoError(t, err)
	aliMerchant, err := svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Alipay, MerchantRef: "ali1", AppRef: "app2", Name: "支付宝", Revision: "0", Enabled: true,
		CredentialFields: map[string]string{"private_key": "ali-key"},
	})
	require.NoError(t, err)
	_, err = svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.Alipay, MerchantId: aliMerchant.Id, Enabled: true, Revision: "0", Sort: 5,
	})
	require.NoError(t, err)
	_, err = svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.WeChat, MerchantId: wxMerchant.Id, Enabled: true, Revision: "0", Sort: 1,
	})
	require.NoError(t, err)

	view, err = svc.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"RECHARGE_PACKAGE"}, view.ReadinessIssues)
	require.Empty(t, view.DirectPayReadinessIssues)

	// 3. 开启 DIRECT_PAY 成功，充值开关仍保持关闭且版本号不变；随后正交关闭/开启互不覆盖。
	savedDP, err := svc.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Scope:             "DIRECT_PAY",
		DirectPayEnabled:  true,
		DirectPayRevision: "0",
	})
	require.NoError(t, err)
	require.True(t, savedDP.DirectPayEnabled)
	require.Equal(t, "1", savedDP.DirectPayRevision)
	require.False(t, savedDP.Enabled)
	require.Equal(t, "0", savedDP.Revision)

	// 充值开关此时缺少档位仍不可开启，且失败不影响已开启的直付开关。
	_, err = svc.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Scope:    "RECHARGE",
		Enabled:  true,
		Revision: "0",
	})
	assertCodeError(t, err, xerr.CommerceRechargeUnavailable)

	// 新增启用档位后开启 RECHARGE，直付开关仍保持开启且 revision=1。
	_, err = svc.SaveRechargePackage(ctx, &v1.SaveRechargePackageRequest{
		Name: "标准包", AmountFen: "1000", Points: "1000", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	savedRec, err := svc.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Scope:    "RECHARGE",
		Enabled:  true,
		Revision: "0",
	})
	require.NoError(t, err)
	require.True(t, savedRec.Enabled)
	require.Equal(t, "1", savedRec.Revision)
	require.True(t, savedRec.DirectPayEnabled)
	require.Equal(t, "1", savedRec.DirectPayRevision)

	// 4. 越权混合字段与非法 scope 拒绝。
	_, err = svc.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Scope: "DIRECT_PAY", Enabled: true, DirectPayEnabled: true, DirectPayRevision: "1",
	})
	assertCodeError(t, err, xerr.RequestParamError)
	_, err = svc.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Scope: "UNKNOWN",
	})
	assertCodeError(t, err, xerr.RequestParamError)

	// 5. DirectPayEnabled 与 ListDirectPayOptions 按 sort ASC 返回支付方式与固定比率常量。
	dpEnabled, err := svc.DirectPayEnabled(ctx)
	require.NoError(t, err)
	require.True(t, dpEnabled)

	opts, err := svc.ListDirectPayOptions(ctx, &v1.RechargeOptionsRequest{Terminal: channel.Desktop})
	require.NoError(t, err)
	require.True(t, opts.Enabled)
	require.Equal(t, []string{channel.WeChat, channel.Alipay}, opts.Methods)
	require.Equal(t, "1", opts.MinAmountFen)
	require.Equal(t, "100000000", opts.MaxAmountFen)
	require.Equal(t, "100", opts.PointsPerYuan)

	// 仅支持 DESKTOP 不支持 MOBILE 的异常终端拒绝。
	_, err = svc.ListDirectPayOptions(ctx, &v1.RechargeOptionsRequest{Terminal: "TV"})
	assertCodeError(t, err, xerr.RequestParamError)
}

// TestPlatformPolicyAndReorderPaymentMethods 验证统一支付平台策略默认态、保存校验、原子排序锁序及 ListDirectPayOptions 投影。
func TestPlatformPolicyAndReorderPaymentMethods(t *testing.T) {
	db := openTestSQLite(t)
	type lockEvent struct {
		table    string
		strength string
		method   string
	}
	var events []lockEvent
	require.NoError(t, db.Callback().Query().After("gorm:query").Register("test:policy_locks", func(tx *gorm.DB) {
		if tx.Statement == nil {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if locking, ok := c.Expression.(clause.Locking); ok {
				var method string
				if tx.Statement.Table == "blade_commerce_payment_binding" && len(tx.Statement.Vars) > 0 {
					for _, v := range tx.Statement.Vars {
						if s, ok := v.(string); ok && (s == channel.Alipay || s == channel.WeChat) {
							method = s
							break
						}
					}
				}
				events = append(events, lockEvent{table: tx.Statement.Table, strength: locking.Strength, method: method})
			}
		}
	}))

	keys, err := newKeyring("k1", map[string]string{
		"k1": base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{13}, 32)),
	})
	require.NoError(t, err)
	stub := &keyedSettingsStub{
		values: map[string]settings.BoolResult{
			v1.PaymentRechargeEnabled.Key:  {Value: false, Version: 0},
			v1.PaymentDirectPayEnabled.Key: {Value: false, Version: 0},
		},
		errs:  map[string]error{},
		modes: map[string]settings.ReadMode{},
	}
	ctx := unitAuthContext(t.Context(), "shop", 1, 1)
	svc := Service{
		DB:                  db,
		Tenant:              "shop",
		Keys:                keys,
		Settings:            stub,
		DefaultNotifyOrigin: "https://pay.example.com",
		Supports:            channel.Supports,
		ValidateCredentials: func(string, string, string, map[string]string) error { return nil },
	}

	// 1. 无记录时安全返回默认策略且 direct_pay_enabled=false 时 ListDirectPayOptions 仍输出完整策略与 ordered_methods。
	view, err := svc.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.NotNil(t, view.PlatformPolicy)
	require.True(t, view.PlatformPolicy.BalancePayEnabled)
	require.Zero(t, view.PlatformPolicy.BalancePaySort)
	require.True(t, view.PlatformPolicy.ComboPayEnabled)
	require.Equal(t, DefaultMethodAuto, view.PlatformPolicy.DefaultMethod)
	require.Equal(t, "0", view.PlatformPolicy.Revision)

	opts, err := svc.ListDirectPayOptions(ctx, &v1.RechargeOptionsRequest{Terminal: channel.Desktop})
	require.NoError(t, err)
	require.False(t, opts.Enabled)
	require.True(t, opts.BalancePayEnabled)
	require.True(t, opts.ComboPayEnabled)
	require.Equal(t, DefaultMethodAuto, opts.DefaultMethod)
	require.Len(t, opts.OrderedMethods, 1)
	require.Equal(t, &v1.CheckoutPaymentMethod{Method: DefaultMethodBalance, Sort: 0, Enabled: true}, opts.OrderedMethods[0])

	// 2. 策略参数校验、禁止混改无关字段与默认方式可用性校验。
	invalidSaves := []*v1.SavePaymentSettingsRequest{
		{Scope: "PLATFORM_POLICY"},
		{Scope: "PLATFORM_POLICY", Enabled: true, PlatformPolicy: &v1.PaymentPlatformPolicy{BalancePayEnabled: true, DefaultMethod: DefaultMethodAuto, Revision: "0"}},
		{Scope: "PLATFORM_POLICY", PlatformPolicy: &v1.PaymentPlatformPolicy{BalancePayEnabled: true, BalancePaySort: -1, DefaultMethod: DefaultMethodAuto, Revision: "0"}},
		{Scope: "PLATFORM_POLICY", PlatformPolicy: &v1.PaymentPlatformPolicy{BalancePayEnabled: true, DefaultMethod: "CARD", Revision: "0"}},
		{Scope: "PLATFORM_POLICY", PlatformPolicy: &v1.PaymentPlatformPolicy{BalancePayEnabled: false, DefaultMethod: DefaultMethodBalance, Revision: "0"}},
		{Scope: "PLATFORM_POLICY", PlatformPolicy: &v1.PaymentPlatformPolicy{BalancePayEnabled: true, DefaultMethod: DefaultMethodWeChat, Revision: "0"}},
	}
	for _, req := range invalidSaves {
		_, err := svc.SavePaymentSettings(ctx, req)
		assertCodeError(t, err, xerr.RequestParamError)
	}
	_, err = svc.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Scope: "PLATFORM_POLICY",
		PlatformPolicy: &v1.PaymentPlatformPolicy{
			BalancePayEnabled: true, ComboPayEnabled: true, DefaultMethod: DefaultMethodAuto, Revision: "1",
		},
	})
	assertCodeError(t, err, xerr.CommerceConflict)

	// 3. 保存 PLATFORM_POLICY 创建首行并检验乐观锁；正交保留直付/充值开关。
	savedView, err := svc.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Scope: "PLATFORM_POLICY",
		PlatformPolicy: &v1.PaymentPlatformPolicy{
			BalancePayEnabled: false,
			BalancePaySort:    2,
			ComboPayEnabled:   false,
			DefaultMethod:     DefaultMethodAuto,
			Revision:          "0",
		},
	})
	require.NoError(t, err)
	require.False(t, savedView.PlatformPolicy.BalancePayEnabled)
	require.EqualValues(t, 2, savedView.PlatformPolicy.BalancePaySort)
	require.False(t, savedView.PlatformPolicy.ComboPayEnabled)
	require.Equal(t, "1", savedView.PlatformPolicy.Revision)

	// 过时版本触发 48205。
	_, err = svc.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Scope: "PLATFORM_POLICY",
		PlatformPolicy: &v1.PaymentPlatformPolicy{
			BalancePayEnabled: true, BalancePaySort: 0, ComboPayEnabled: true, DefaultMethod: DefaultMethodAuto, Revision: "0",
		},
	})
	assertCodeError(t, err, xerr.CommerceConflict)

	// 4. 配置微信与支付宝绑定后，开启直付并校验 ReorderPaymentMethods 的参数、锁序（payment_policy -> ALIPAY -> WECHAT）与原子回滚。
	wxMerchant, err := svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.WeChat, MerchantRef: "wx-order", AppRef: "app-wx", Name: "微信", Revision: "0", Enabled: true,
		CredentialFields: map[string]string{"private_key": "wx-key"},
	})
	require.NoError(t, err)
	aliMerchant, err := svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Alipay, MerchantRef: "ali-order", AppRef: "app-ali", Name: "支付宝", Revision: "0", Enabled: true,
		CredentialFields: map[string]string{"private_key": "ali-key"},
	})
	require.NoError(t, err)
	aliBinding, err := svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.Alipay, MerchantId: aliMerchant.Id, Enabled: true, Revision: "0", Sort: 0,
	})
	require.NoError(t, err)
	wxBinding, err := svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.WeChat, MerchantId: wxMerchant.Id, Enabled: true, Revision: "0", Sort: 1,
	})
	require.NoError(t, err)

	// 非法排序请求拒绝。
	for _, badReorder := range []*v1.ReorderPaymentMethodsRequest{
		nil,
		{},
		{Items: []*v1.PaymentMethodOrderItem{{Method: "CARD", Sort: 0, Revision: "0"}}},
		{Items: []*v1.PaymentMethodOrderItem{{Method: DefaultMethodBalance, Sort: -1, Revision: "1"}}},
		{Items: []*v1.PaymentMethodOrderItem{
			{Method: DefaultMethodBalance, Sort: 0, Revision: "1"},
			{Method: DefaultMethodBalance, Sort: 1, Revision: "1"},
		}},
	} {
		_, err := svc.ReorderPaymentMethods(ctx, badReorder)
		assertCodeError(t, err, xerr.RequestParamError)
	}

	// 若 WECHAT 版本冲突，BALANCE 与 ALIPAY 的修改也必须整体回滚。
	_, err = svc.ReorderPaymentMethods(ctx, &v1.ReorderPaymentMethodsRequest{
		Items: []*v1.PaymentMethodOrderItem{
			{Method: DefaultMethodWeChat, Sort: 0, Revision: "99"},
			{Method: DefaultMethodBalance, Sort: 5, Revision: savedView.PlatformPolicy.Revision},
			{Method: DefaultMethodAlipay, Sort: 6, Revision: aliBinding.Revision},
		},
	})
	assertCodeError(t, err, xerr.CommerceConflict)
	afterFail, err := svc.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, afterFail.PlatformPolicy.BalancePaySort)
	require.Equal(t, "1", afterFail.PlatformPolicy.Revision)

	// 刻意乱序传入 [WECHAT, BALANCE, ALIPAY]，校验锁序仍严格为 payment_policy -> ALIPAY -> WECHAT。
	events = nil
	reordered, err := svc.ReorderPaymentMethods(ctx, &v1.ReorderPaymentMethodsRequest{
		Items: []*v1.PaymentMethodOrderItem{
			{Method: DefaultMethodWeChat, Sort: 0, Revision: wxBinding.Revision},
			{Method: DefaultMethodBalance, Sort: 1, Revision: savedView.PlatformPolicy.Revision},
			{Method: DefaultMethodAlipay, Sort: 2, Revision: aliBinding.Revision},
		},
	})
	require.NoError(t, err)
	require.Equal(t, []lockEvent{
		{table: "blade_commerce_payment_policy", strength: "UPDATE"},
		{table: "blade_commerce_payment_binding", strength: "UPDATE", method: channel.Alipay},
		{table: "blade_commerce_payment_binding", strength: "UPDATE", method: channel.WeChat},
	}, events)
	require.Equal(t, "2", reordered.PlatformPolicy.Revision)
	require.EqualValues(t, 1, reordered.PlatformPolicy.BalancePaySort)
	require.Len(t, reordered.Bindings, 2)
	require.Equal(t, DefaultMethodWeChat, reordered.Bindings[0].Method)
	require.EqualValues(t, 0, reordered.Bindings[0].Sort)
	require.Equal(t, DefaultMethodAlipay, reordered.Bindings[1].Method)
	require.EqualValues(t, 2, reordered.Bindings[1].Sort)

	// 5. 指定默认推荐方式为 WECHAT 并在直付关闭与开启两种情况下校验 ListDirectPayOptions。
	savedView, err = svc.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Scope: "PLATFORM_POLICY",
		PlatformPolicy: &v1.PaymentPlatformPolicy{
			BalancePayEnabled: true,
			BalancePaySort:    1,
			ComboPayEnabled:   true,
			DefaultMethod:     DefaultMethodWeChat,
			Revision:          reordered.PlatformPolicy.Revision,
		},
	})
	require.NoError(t, err)
	require.Equal(t, DefaultMethodWeChat, savedView.PlatformPolicy.DefaultMethod)

	// 直付未开启时：ordered_methods 保留排序，WECHAT/ALIPAY enabled=false，BALANCE enabled=true。
	optsDisabled, err := svc.ListDirectPayOptions(ctx, &v1.RechargeOptionsRequest{Terminal: channel.Desktop})
	require.NoError(t, err)
	require.False(t, optsDisabled.Enabled)
	require.Equal(t, DefaultMethodWeChat, optsDisabled.DefaultMethod)
	require.Equal(t, []*v1.CheckoutPaymentMethod{
		{Method: DefaultMethodWeChat, Sort: 0, Enabled: false},
		{Method: DefaultMethodBalance, Sort: 1, Enabled: true},
		{Method: DefaultMethodAlipay, Sort: 2, Enabled: false},
	}, optsDisabled.OrderedMethods)

	// 开启直付后：WECHAT -> BALANCE -> ALIPAY 全部就绪。
	_, err = svc.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Scope: "DIRECT_PAY", DirectPayEnabled: true, DirectPayRevision: "0",
	})
	require.NoError(t, err)
	optsEnabled, err := svc.ListDirectPayOptions(ctx, &v1.RechargeOptionsRequest{Terminal: channel.Desktop})
	require.NoError(t, err)
	require.True(t, optsEnabled.Enabled)
	require.Equal(t, []string{DefaultMethodWeChat, DefaultMethodAlipay}, optsEnabled.Methods)
	require.Equal(t, []*v1.CheckoutPaymentMethod{
		{Method: DefaultMethodWeChat, Sort: 0, Enabled: true},
		{Method: DefaultMethodBalance, Sort: 1, Enabled: true},
		{Method: DefaultMethodAlipay, Sort: 2, Enabled: true},
	}, optsEnabled.OrderedMethods)
}

func TestDefaultMethodFallbackOnDisableBindingOrMerchant(t *testing.T) {
	db := openTestSQLite(t)
	keys, err := newKeyring("k1", map[string]string{
		"k1": base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{17}, 32)),
	})
	require.NoError(t, err)
	stub := &keyedSettingsStub{
		values: map[string]settings.BoolResult{
			v1.PaymentRechargeEnabled.Key:  {Value: false, Version: 0},
			v1.PaymentDirectPayEnabled.Key: {Value: true, Version: 1},
		},
		errs:  map[string]error{},
		modes: map[string]settings.ReadMode{},
	}
	svc := Service{
		DB:                  db,
		Tenant:              "shop",
		Keys:                keys,
		Settings:            stub,
		DefaultNotifyOrigin: "https://notify.example.com",
		Supports:            channel.Supports,
		ValidateCredentials: func(string, string, string, map[string]string) error { return nil },
	}
	ctx := unitAuthContext(t.Context(), "shop", 1, 1)

	wxMerchant, err := svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.WeChat, MerchantRef: "wx-m3", AppRef: "app-wx-m3", Name: "微信M3", Revision: "0", Enabled: true,
		CredentialFields: map[string]string{"private_key": "wx-key"},
	})
	require.NoError(t, err)
	aliMerchant, err := svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Alipay, MerchantRef: "ali-m3", AppRef: "app-ali-m3", Name: "支付宝M3", Revision: "0", Enabled: true,
		CredentialFields: map[string]string{"private_key": "ali-key"},
	})
	require.NoError(t, err)
	wxBinding, err := svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.WeChat, MerchantId: wxMerchant.Id, Enabled: true, Revision: "0", Sort: 0,
	})
	require.NoError(t, err)
	aliBinding, err := svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.Alipay, MerchantId: aliMerchant.Id, Enabled: true, Revision: "0", Sort: 1,
	})
	require.NoError(t, err)

	// 1. 设置 default_method=WECHAT，停用 WECHAT 绑定时同事务自动回落为 AUTO 且 revision 递增。
	settingsView, err := svc.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Scope: "PLATFORM_POLICY",
		PlatformPolicy: &v1.PaymentPlatformPolicy{
			BalancePayEnabled: true, ComboPayEnabled: true, DefaultMethod: DefaultMethodWeChat, Revision: "0",
		},
	})
	require.NoError(t, err)
	require.Equal(t, DefaultMethodWeChat, settingsView.PlatformPolicy.DefaultMethod)
	require.Equal(t, "1", settingsView.PlatformPolicy.Revision)

	wxBinding, err = svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.WeChat, MerchantId: wxMerchant.Id, Enabled: false, Revision: wxBinding.Revision, Sort: 0,
	})
	require.NoError(t, err)
	afterDisableBinding, err := svc.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.Equal(t, DefaultMethodAuto, afterDisableBinding.PlatformPolicy.DefaultMethod)
	require.Equal(t, "2", afterDisableBinding.PlatformPolicy.Revision)

	// 2. 重新启用 WECHAT 并设为默认方式，停用 ALIPAY 绑定不误伤 WECHAT 默认方式。
	wxBinding, err = svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.WeChat, MerchantId: wxMerchant.Id, Enabled: true, Revision: wxBinding.Revision, Sort: 0,
	})
	require.NoError(t, err)
	settingsView, err = svc.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Scope: "PLATFORM_POLICY",
		PlatformPolicy: &v1.PaymentPlatformPolicy{
			BalancePayEnabled: true, ComboPayEnabled: true, DefaultMethod: DefaultMethodWeChat, Revision: afterDisableBinding.PlatformPolicy.Revision,
		},
	})
	require.NoError(t, err)
	require.Equal(t, "3", settingsView.PlatformPolicy.Revision)

	_, err = svc.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.Alipay, MerchantId: aliMerchant.Id, Enabled: false, Revision: aliBinding.Revision, Sort: 1,
	})
	require.NoError(t, err)
	afterDisableOther, err := svc.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.Equal(t, DefaultMethodWeChat, afterDisableOther.PlatformPolicy.DefaultMethod)
	require.Equal(t, "3", afterDisableOther.PlatformPolicy.Revision)

	// 3. 停用 WECHAT 关联商户时同事务自动将 default_method 收敛为 AUTO 并递增 revision。
	_, err = svc.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: wxMerchant.Id, Channel: channel.WeChat, MerchantRef: "wx-m3", AppRef: "app-wx-m3", Name: "微信M3",
		Revision: wxMerchant.Revision, Enabled: false,
	})
	require.NoError(t, err)
	afterDisableMerchant, err := svc.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.Equal(t, DefaultMethodAuto, afterDisableMerchant.PlatformPolicy.DefaultMethod)
	require.Equal(t, "4", afterDisableMerchant.PlatformPolicy.Revision)
}
