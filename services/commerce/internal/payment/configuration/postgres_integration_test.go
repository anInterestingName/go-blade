//go:build integration

// Package configuration 在 PostgreSQL 中验证多副本支付配置和历史密钥恢复。
package configuration

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/schema"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestPostgreSQLPaymentConfiguration 验证并发、改绑、租户、终端和历史凭据。
func TestPostgreSQLPaymentConfiguration(t *testing.T) {
	firstDB, secondDB := paymentConfigurationDB(t)
	keys, err := newKeyring("k1", map[string]string{"k1": base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32))})
	require.NoError(t, err)
	shared := &settingsFixture{}
	first := Service{DB: firstDB, Tenant: "shop", Keys: keys, Settings: shared, Supports: channel.Supports, ValidateCredentials: func(_, _, _ string, fields map[string]string) error {
		if fields["private_key"] == "" {
			return errors.New("missing secret")
		}
		return nil
	}}
	second := first
	second.DB = secondDB
	ctx := paymentContext(t.Context(), "shop", 7)
	options, err := first.ListRechargeOptions(ctx, &v1.RechargeOptionsRequest{Terminal: "DESKTOP"})
	require.NoError(t, err)
	require.False(t, options.Enabled)
	settingsView, err := first.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.Equal(t, "0", settingsView.Revision)
	_, err = first.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{Enabled: true, Revision: "0"})
	require.Equal(t, xerr.CommerceRechargeUnavailable, paymentCode(t, err))
	initial := createEnabledMerchant(t, ctx, first, "ALIPAY", "old")
	newMerchant := createEnabledMerchant(t, ctx, first, "ALLINPAY", "new")
	wechat := createEnabledMerchant(t, ctx, first, "WECHAT", "wx")
	bind := func(s Service, method, merchant, revision string) error {
		_, err := s.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{Method: method, MerchantId: merchant, Enabled: true, Revision: revision})
		return err
	}
	require.NoError(t, bind(first, "ALIPAY", initial.Id, "0"))
	_, err = first.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{Method: "WECHAT", MerchantId: initial.Id, Enabled: true, Revision: "0"})
	require.Equal(t, xerr.RequestParamError, paymentCode(t, err))
	require.NoError(t, bind(first, "WECHAT", wechat.Id, "0"))
	pkg, err := first.SaveRechargePackage(ctx, &v1.SaveRechargePackageRequest{Name: "精确积分", AmountFen: "100", Points: "9007199254740993", Enabled: true, Revision: "0"})
	require.NoError(t, err)
	address := &v1.PaymentAddresses{NotifyOrigin: "https://gateway.example.test/", ReturnUrl: "https://shop.example.test/commerce/my-assets", Revision: "0"}
	view, err := first.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{Addresses: address})
	require.NoError(t, err)
	require.Equal(t, "1", view.Addresses.Revision)
	require.Equal(t, "https://gateway.example.test", view.Addresses.NotifyOrigin)
	require.Empty(t, view.ReadinessIssues)
	_, err = second.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{Addresses: address})
	require.Equal(t, xerr.CommerceConflict, paymentCode(t, err))
	_, err = first.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{Enabled: true, Revision: "0"})
	require.NoError(t, err)
	_, err = second.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{Revision: "0"})
	require.Equal(t, xerr.SettingsConflict, paymentCode(t, err))
	mobile, err := second.ListRechargeOptions(ctx, &v1.RechargeOptionsRequest{Terminal: "MOBILE"})
	require.NoError(t, err)
	require.Equal(t, []string{"ALIPAY"}, mobile.GetMethods())
	require.Len(t, mobile.GetPackages(), 1)
	require.Equal(t, "9007199254740993", mobile.Packages[0].Points)
	original := resolveFixtureRoute(t, ctx, first, "ALIPAY")
	require.Equal(t, initial.Id, original.MerchantID.String())
	require.NoError(t, bind(second, "ALIPAY", newMerchant.Id, "1"))
	rebound := resolveFixtureRoute(t, ctx, first, "ALIPAY")
	require.Equal(t, newMerchant.Id, rebound.MerchantID.String())
	require.Equal(t, wechat.Id, resolveFixtureRoute(t, ctx, first, "WECHAT").MerchantID.String())
	mobile, err = second.ListRechargeOptions(ctx, &v1.RechargeOptionsRequest{Terminal: "MOBILE"})
	require.NoError(t, err)
	require.Empty(t, mobile.GetMethods())
	_, err = first.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{Id: initial.Id, Channel: channel.WeChat, MerchantRef: initial.MerchantRef, AppRef: initial.AppRef,
		Name: "渠道变更", Revision: initial.Revision})
	require.Equal(t, xerr.RequestParamError, paymentCode(t, err))
	updated, err := first.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{Id: initial.Id, Channel: initial.Channel, MerchantRef: initial.MerchantRef, AppRef: initial.AppRef,
		Name: "历史商户", Revision: initial.Revision})
	require.NoError(t, err)
	_, err = first.ReplacePaymentCredential(ctx, &v1.ReplacePaymentCredentialRequest{Id: initial.Id, Revision: updated.Revision,
		CredentialFields: map[string]string{"private_key": "rotated-fixture"}})
	require.NoError(t, err)
	session, err := domain.Open(ctx, second.DB, second.Tenant)
	require.NoError(t, err)
	old, err := second.ReadMerchantCredential(ctx, session, original.MerchantID, original.CredentialVersion)
	require.NoError(t, err)
	require.Equal(t, original.Fields, old.Fields)
	latest, err := second.ReadMerchantCredential(ctx, session, original.MerchantID, 0)
	require.NoError(t, err)
	require.Equal(t, "rotated-fixture", latest.Fields["private_key"])
	require.NotEqual(t, original.CredentialVersion, latest.CredentialVersion)
	var raw []credentialRecord
	require.NoError(t, session.Table("payment_credential").Where("merchant_id = ?", original.MerchantID).Find(&raw).Error)
	require.Len(t, raw, 2)
	for _, row := range raw {
		require.NotContains(t, string(row.Ciphertext), "fixture")
		require.Equal(t, "k1", row.KeyID)
	}
	settingsView, err = second.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.Len(t, settingsView.GetMerchants(), 3)
	require.True(t, settingsView.Merchants[0].CredentialConfigured)
	require.NotContains(t, settingsView.String(), "rotated-fixture")
	require.Equal(t, view.Addresses.NotifyOrigin, settingsView.Addresses.NotifyOrigin)

	epay := second
	epay.ValidateCredentials = channel.ValidateCredentials
	epayInput := &v1.SavePaymentMerchantRequest{Channel: channel.Epay, MerchantRef: "12345", GatewayUrl: "https://pay.example.test/api/",
		Name: "聚合商户", Revision: "0", Enabled: true, CredentialFields: map[string]string{"merchant_key": "fixture-merchant-key"}}
	epayMerchant, err := epay.SavePaymentMerchant(ctx, epayInput)
	require.NoError(t, err)
	require.True(t, epayMerchant.Enabled && epayMerchant.CredentialConfigured)
	require.Equal(t, "https://pay.example.test/api", epayMerchant.GatewayUrl)
	require.NotContains(t, epayMerchant.String(), "fixture-merchant-key")
	require.NoError(t, bind(epay, channel.Alipay, epayMerchant.Id, "2"))
	require.Equal(t, epayMerchant.GatewayUrl, resolveFixtureRoute(t, ctx, epay, channel.Alipay).GatewayURL)
	epayInput.Id, epayInput.Revision, epayInput.GatewayUrl = epayMerchant.Id, epayMerchant.Revision, "https://changed.example.test"
	epayMerchant, err = epay.SavePaymentMerchant(ctx, epayInput)
	require.NoError(t, err)
	require.False(t, epayMerchant.IdentityLocked)
	require.Equal(t, "https://changed.example.test", epayMerchant.GatewayUrl)
	require.Equal(t, "https://changed.example.test", resolveFixtureRoute(t, ctx, epay, channel.Alipay).GatewayURL)

	foreignService := second
	foreignService.Tenant = "other"
	foreignCtx := paymentContext(t.Context(), "other", 8)
	foreign := createEnabledMerchant(t, foreignCtx, foreignService, "ALIPAY", "outside")
	require.ErrorIs(t, bind(first, "ALIPAY", foreign.Id, "3"), gorm.ErrRecordNotFound)
	_, err = first.GetPaymentSettings(foreignCtx)
	require.Equal(t, xerr.Unauthorized, paymentCode(t, err))

	type attempt struct {
		view *v1.RechargePackage
		err  error
	}
	start := make(chan struct{})
	results := make(chan attempt, 2)
	for i, svc := range []Service{first, second} {
		go func() {
			<-start
			view, err := svc.SaveRechargePackage(ctx, &v1.SaveRechargePackageRequest{
				Id: pkg.Id, Name: "精确积分", AmountFen: strconv.Itoa(200 + i), Points: pkg.Points, Enabled: true, Revision: pkg.Revision,
			})
			results <- attempt{view, err}
		}()
	}
	close(start)
	var successes int
	for range 2 {
		result := <-results
		if result.err == nil {
			successes++
			require.Equal(t, "2", result.view.Revision)
		} else {
			require.Equal(t, xerr.CommerceConflict, paymentCode(t, result.err))
		}
	}
	require.Equal(t, 1, successes)

	// Payment UX v2：自定义规则并发乐观锁、角标、排序及只读能力位验证。
	policy, err := first.SaveCustomRechargePolicy(ctx, &v1.SaveCustomRechargePolicyRequest{
		Enabled: true, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "500000",
		IntegerYuanOnly: true, ApplyTierBonus: true, QuickAmountsFen: []string{"20000", "2000", "5000"}, Revision: "0",
	})
	require.NoError(t, err)
	require.Equal(t, "1", policy.Revision)
	require.Equal(t, []string{"2000", "5000", "20000"}, policy.QuickAmountsFen)

	type policyAttempt struct {
		view *v1.CustomRechargePolicy
		err  error
	}
	policyStart := make(chan struct{})
	policyResults := make(chan policyAttempt, 2)
	for _, svc := range []Service{first, second} {
		go func() {
			<-policyStart
			v, e := svc.SaveCustomRechargePolicy(ctx, &v1.SaveCustomRechargePolicyRequest{
				Enabled: true, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "500000",
				IntegerYuanOnly: true, ApplyTierBonus: true, QuickAmountsFen: []string{"5000"}, Revision: policy.Revision,
			})
			policyResults <- policyAttempt{v, e}
		}()
	}
	close(policyStart)
	policySuccesses := 0
	for range 2 {
		res := <-policyResults
		if res.err == nil {
			policySuccesses++
			require.Equal(t, "2", res.view.Revision)
		} else {
			require.Equal(t, xerr.CommerceConflict, paymentCode(t, res.err))
		}
	}
	require.Equal(t, 1, policySuccesses)

	// 验证微信排前（sort=1 < 支付宝 sort=5）与商户 credential_version/wap_enabled 投影。
	settingsView, err = second.GetPaymentSettings(ctx)
	require.NoError(t, err)
	var alipayRev, wechatRev string
	for _, b := range settingsView.Bindings {
		if b.Method == channel.Alipay {
			alipayRev = b.Revision
		} else if b.Method == channel.WeChat {
			wechatRev = b.Revision
		}
	}
	_, err = first.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{Method: channel.Alipay, MerchantId: epayMerchant.Id, Enabled: true, Revision: alipayRev, Sort: 5})
	require.NoError(t, err)
	_, err = first.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{Method: channel.WeChat, MerchantId: wechat.Id, Enabled: true, Revision: wechatRev, Sort: 1})
	require.NoError(t, err)
	desktopOpts, err := second.ListRechargeOptions(ctx, &v1.RechargeOptionsRequest{Terminal: channel.Desktop})
	require.NoError(t, err)
	require.Equal(t, []string{channel.WeChat, channel.Alipay}, desktopOpts.Methods)
	require.True(t, desktopOpts.CustomPolicy.Enabled)
	require.True(t, desktopOpts.PromoEnabled)

	settingsView, err = second.GetPaymentSettings(ctx)
	require.NoError(t, err)
	require.NotEqual(t, "0", settingsView.Merchants[0].CredentialVersion)
	require.False(t, settingsView.Merchants[0].WapEnabled) // 轮换后的凭据未带 wap_enabled=true

	// 验证分阶段身份锁定与删除：启用中绑定拒绝删除，停用绑定清理后可删除；存在支付单/差异后永久锁定。
	_, err = first.DeletePaymentMerchant(ctx, &v1.DeletePaymentMerchantRequest{Id: epayMerchant.Id, Revision: epayMerchant.Revision})
	require.Equal(t, xerr.CommerceDeleteForbidden, paymentCode(t, err))

	_, err = first.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{Method: channel.Alipay, MerchantId: epayMerchant.Id, Enabled: false, Revision: "4"})
	require.NoError(t, err)
	_, err = first.DeletePaymentMerchant(ctx, &v1.DeletePaymentMerchantRequest{Id: epayMerchant.Id, Revision: epayMerchant.Revision})
	require.NoError(t, err)

	// 为 initial 插入一笔支付单，验证 PostgreSQL 触发器与服务层共同锁定身份与禁止删除。
	require.NoError(t, firstDB.Exec(`INSERT INTO blade_commerce_recharge_package
		(id,name,amount_fen,points,tenant_id,create_time,update_time)
		VALUES (7101,'锁定测试档位',100,100,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error)
	require.NoError(t, firstDB.Exec(`INSERT INTO blade_commerce_asset_account
		(id,owner_id,asset_type,available,lock_version,tenant_id,create_time,update_time)
		VALUES (7102,7,'POINTS',0,0,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error)
	require.NoError(t, firstDB.Exec(`INSERT INTO blade_commerce_recharge_order
		(id,buyer_id,account_id,request_id,request_hash,package_id,package_revision,package_name,amount_fen,original_amount_fen,points,tenant_id,create_time,update_time)
		VALUES (7103,7,7102,'lock_test_req_00001',decode(repeat('03',32),'hex'),7101,1,'锁定测试档位',100,100,100,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`).Error)
	require.NoError(t, firstDB.Exec(`INSERT INTO blade_commerce_payment_order
		(id,recharge_id,merchant_id,channel,merchant_revision,credential_version,method,terminal,merchant_order_no,state,expires_at,tenant_id,create_time,update_time)
		VALUES (7104,7103,?,'ALIPAY',?,?,'ALIPAY','DESKTOP','LOCK7104','PENDING',LOCALTIMESTAMP,'shop',LOCALTIMESTAMP,LOCALTIMESTAMP)`, initial.Id, original.MerchantRevision, original.CredentialVersion).Error)

	settingsView, err = second.GetPaymentSettings(ctx)
	require.NoError(t, err)
	var lockedView *v1.PaymentMerchant
	for _, m := range settingsView.Merchants {
		if m.Id == initial.Id {
			lockedView = m
			break
		}
	}
	require.NotNil(t, lockedView)
	require.True(t, lockedView.IdentityLocked)

	_, err = first.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: lockedView.Id, Channel: lockedView.Channel, MerchantRef: "changed-after-order", AppRef: lockedView.AppRef,
		Name: lockedView.Name, Revision: lockedView.Revision, Enabled: lockedView.Enabled,
	})
	require.Equal(t, xerr.CommerceConflict, paymentCode(t, err))
	_, err = first.DeletePaymentMerchant(ctx, &v1.DeletePaymentMerchantRequest{Id: lockedView.Id, Revision: lockedView.Revision})
	require.Equal(t, xerr.CommerceDeleteForbidden, paymentCode(t, err))

	// 即使商户已因支付单进入 identity_locked，依然允许修改与清空 notify_url。
	updatedNotify, err := first.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: lockedView.Id, Channel: lockedView.Channel, MerchantRef: lockedView.MerchantRef, AppRef: lockedView.AppRef,
		GatewayUrl: lockedView.GatewayUrl, Name: lockedView.Name, Revision: lockedView.Revision, Enabled: lockedView.Enabled,
		NotifyUrl: "https://hook.example.com/pay/notify",
	})
	require.NoError(t, err)
	require.Equal(t, "https://hook.example.com/pay/notify", updatedNotify.NotifyUrl)

	clearedNotify, err := second.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: updatedNotify.Id, Channel: updatedNotify.Channel, MerchantRef: updatedNotify.MerchantRef, AppRef: updatedNotify.AppRef,
		GatewayUrl: updatedNotify.GatewayUrl, Name: updatedNotify.Name, Revision: updatedNotify.Revision, Enabled: updatedNotify.Enabled,
		NotifyUrl: "",
	})
	require.NoError(t, err)
	require.Equal(t, "", clearedNotify.NotifyUrl)

	// 验证 PostgreSQL 上商户退款双开关默认 false、EPAY/EPAY_V2 解禁与联动约束及持久化投影。
	require.False(t, clearedNotify.AllowRefund)
	require.False(t, clearedNotify.AllowUserRefund)
	epayRefundOn, err := first.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Epay, MerchantRef: "epay-refund-enabled", GatewayUrl: "https://epay.example.test",
		Name: "EPAY开启退款", Revision: "0", AllowRefund: true, AllowUserRefund: true,
	})
	require.NoError(t, err)
	require.True(t, epayRefundOn.AllowRefund)
	require.True(t, epayRefundOn.AllowUserRefund)

	_, err = first.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Epay, MerchantRef: "epay-refund-invalid", GatewayUrl: "https://epay.example.test",
		Name: "EPAY联动违规", Revision: "0", AllowRefund: false, AllowUserRefund: true,
	})
	require.Equal(t, xerr.RequestParamError, paymentCode(t, err))

	// 验证 EPAY_V2 商户完整配置（RSA2 真实 2048 位密钥校验、网关归一、绑定及双开关投影）。
	v2Priv, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	v2PrivPEM := string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(v2Priv)}))
	v2PubDER, err := x509.MarshalPKIXPublicKey(&v2Priv.PublicKey)
	require.NoError(t, err)
	v2PubPEM := string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: v2PubDER}))
	realValidated := first
	realValidated.ValidateCredentials = channel.ValidateCredentials
	epayV2, err := realValidated.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel: channel.EpayV2, MerchantRef: "epay-v2-1001", GatewayUrl: "https://V2.Example.test/pay/",
		Name: "易支付V2商户", Revision: "0", Enabled: true, AllowRefund: true, AllowUserRefund: true,
		CredentialFields: map[string]string{"private_key": v2PrivPEM, "public_key": v2PubPEM},
	})
	require.NoError(t, err)
	require.Equal(t, channel.EpayV2, epayV2.Channel)
	require.Equal(t, "https://v2.example.test/pay", epayV2.GatewayUrl)
	require.Equal(t, domain.Digest("https://v2.example.test/pay"), epayV2.AppRef)
	require.True(t, epayV2.CredentialConfigured)
	require.True(t, epayV2.AllowRefund)
	require.True(t, epayV2.AllowUserRefund)

	_, err = first.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: clearedNotify.Id, Channel: clearedNotify.Channel, MerchantRef: clearedNotify.MerchantRef, AppRef: clearedNotify.AppRef,
		Name: clearedNotify.Name, Revision: clearedNotify.Revision, Enabled: clearedNotify.Enabled,
		AllowRefund: false, AllowUserRefund: true,
	})
	require.Equal(t, xerr.RequestParamError, paymentCode(t, err))
	policyOn, err := first.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Id: clearedNotify.Id, Channel: clearedNotify.Channel, MerchantRef: clearedNotify.MerchantRef, AppRef: clearedNotify.AppRef,
		Name: clearedNotify.Name, Revision: clearedNotify.Revision, Enabled: clearedNotify.Enabled,
		AllowRefund: true, AllowUserRefund: true,
	})
	require.NoError(t, err)
	require.True(t, policyOn.AllowRefund)
	require.True(t, policyOn.AllowUserRefund)
	settingsView, err = second.GetPaymentSettings(ctx)
	require.NoError(t, err)
	byID := make(map[string]*v1.PaymentMerchant, len(settingsView.Merchants))
	for _, m := range settingsView.Merchants {
		byID[m.Id] = m
	}
	require.NotNil(t, byID[policyOn.Id])
	require.True(t, byID[policyOn.Id].AllowRefund)
	require.True(t, byID[policyOn.Id].AllowUserRefund)
	require.NotNil(t, byID[epayRefundOn.Id])
	require.True(t, byID[epayRefundOn.Id].AllowRefund)
	require.True(t, byID[epayRefundOn.Id].AllowUserRefund)
	require.NotNil(t, byID[epayV2.Id])
	require.Equal(t, channel.EpayV2, byID[epayV2.Id].Channel)
	require.True(t, byID[epayV2.Id].AllowRefund)
	require.True(t, byID[epayV2.Id].AllowUserRefund)
}

func paymentConfigurationDB(t *testing.T) (*gorm.DB, *gorm.DB) {
	t.Helper()
	raw := os.Getenv("BLADE_TEST_POSTGRES_DSN")
	if raw == "" {
		t.Skip("需要可创建隔离数据库的 BLADE_TEST_POSTGRES_DSN")
	}
	dsn, err := url.Parse(raw)
	require.NoError(t, err)
	dbName := "blade_payment_config_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	root := openPaymentDB(t, dsn.String())
	require.NoError(t, root.Exec("CREATE DATABASE "+dbName+" TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'").Error)
	t.Cleanup(func() { require.NoError(t, root.Exec("DROP DATABASE "+dbName).Error) })
	dsn.Path, dsn.RawPath = "/"+dbName, ""
	first := openPaymentDB(t, dsn.String())
	require.NoError(t, schema.ApplyPostgreSQL(t.Context(), first, filepath.Join("..", "..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")))
	return first, openPaymentDB(t, dsn.String())
}

func openPaymentDB(t *testing.T, dsn string) *gorm.DB {
	t.Helper()
	db, err := database.InitGorm(database.Config{Driver: database.DriverPostgres, DSN: dsn, LogLevel: "silent"})
	require.NoError(t, err)
	pool, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pool.Close()) })
	return db
}

func paymentContext(ctx context.Context, tid string, user int64) context.Context {
	return jwt.WithClaims(tenant.WithTenant(ctx, tid), &jwt.BladeClaims{TenantID: tid, UserID: user, DeptID: 8})
}

func paymentCode(t *testing.T, err error) int {
	t.Helper()
	var ce *xerr.CodeError
	require.ErrorAs(t, err, &ce)
	return ce.Code
}

func createEnabledMerchant(t *testing.T, ctx context.Context, svc Service, channel, ref string) *v1.PaymentMerchant {
	t.Helper()
	req := &v1.SavePaymentMerchantRequest{Channel: channel, MerchantRef: ref, AppRef: "app", Name: ref, Revision: "0"}
	merchant, err := svc.SavePaymentMerchant(ctx, req)
	require.NoError(t, err)
	fields := map[string]string{"private_key": ref + "-fixture"}
	if channel == "ALIPAY" {
		fields["wap_enabled"] = "true"
	}
	merchant, err = svc.ReplacePaymentCredential(ctx, &v1.ReplacePaymentCredentialRequest{Id: merchant.Id, Revision: merchant.Revision, CredentialFields: fields})
	require.NoError(t, err)
	req.Id, req.Revision, req.Enabled = merchant.Id, merchant.Revision, true
	merchant, err = svc.SavePaymentMerchant(ctx, req)
	require.NoError(t, err)
	return merchant
}

func resolveFixtureRoute(t *testing.T, ctx context.Context, svc Service, method string) Route {
	t.Helper()
	session, err := domain.Open(ctx, svc.DB, svc.Tenant)
	require.NoError(t, err)
	var route Route
	require.NoError(t, session.Transaction(ctx, func(tx *domain.Session) error {
		route, err = svc.ResolveRoute(ctx, tx, method, "DESKTOP")
		return err
	}))
	return route
}

type settingsFixture struct {
	mu     sync.Mutex
	result settings.BoolResult
}

// GetBool 返回共享的权威配置值。
func (f *settingsFixture) GetBool(_ context.Context, _ settings.Definition, _ settings.ReadMode) (settings.BoolResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.result, nil
}

// GetManagedBool 返回当前共享配置值及版本。
func (f *settingsFixture) GetManagedBool(ctx context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	return f.GetBool(ctx, def, mode)
}

// UpdateManagedBool 以当前共享配置版本执行 CAS。
func (f *settingsFixture) UpdateManagedBool(_ context.Context, _ settings.Definition, value bool, version int64) (settings.BoolResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if version != f.result.Version {
		return settings.BoolResult{}, settings.ErrVersionConflict
	}
	f.result = settings.BoolResult{Value: value, Version: version + 1}
	return f.result, nil
}

// TestPostgreSQLPlatformPolicyConcurrency 在真实 PostgreSQL 18 验证统一支付策略首次并发创建与相反锁序并发重排零死锁。
func TestPostgreSQLPlatformPolicyConcurrency(t *testing.T) {
	firstDB, secondDB := paymentConfigurationDB(t)
	keys, err := newKeyring("k1", map[string]string{"k1": base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{3}, 32))})
	require.NoError(t, err)
	shared := &settingsFixture{}
	first := Service{
		DB: firstDB, Tenant: "shop", Keys: keys, Settings: shared, DefaultNotifyOrigin: "https://gateway.example.test",
		Supports: channel.Supports, ValidateCredentials: func(_, _, _ string, _ map[string]string) error { return nil },
	}
	second := first
	second.DB = secondDB
	ctx := paymentContext(t.Context(), "shop", 7)

	// 1. 准备微信与支付宝绑定
	wx := createEnabledMerchant(t, ctx, first, channel.WeChat, "pg-wx")
	ali := createEnabledMerchant(t, ctx, first, channel.Alipay, "pg-ali")
	wxBinding, err := first.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.WeChat, MerchantId: wx.Id, Enabled: true, Revision: "0", Sort: 0,
	})
	require.NoError(t, err)
	aliBinding, err := first.SavePaymentBinding(ctx, &v1.SavePaymentBindingRequest{
		Method: channel.Alipay, MerchantId: ali.Id, Enabled: true, Revision: "0", Sort: 1,
	})
	require.NoError(t, err)

	// 2. 双副本并发首次创建 payment_policy，仅一方成功、另一方收到 48205 冲突
	type saveAttempt struct {
		view *v1.PaymentSettings
		err  error
	}
	startSave := make(chan struct{})
	saveResults := make(chan saveAttempt, 2)
	for i, svc := range []Service{first, second} {
		go func() {
			<-startSave
			v, e := svc.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
				Scope: "PLATFORM_POLICY",
				PlatformPolicy: &v1.PaymentPlatformPolicy{
					BalancePayEnabled: i == 0,
					BalancePaySort:    2,
					ComboPayEnabled:   true,
					DefaultMethod:     DefaultMethodAuto,
					Revision:          "0",
				},
			})
			saveResults <- saveAttempt{v, e}
		}()
	}
	close(startSave)
	var saveSuccess int
	for range 2 {
		res := <-saveResults
		if res.err == nil {
			saveSuccess++
			require.Equal(t, "1", res.view.PlatformPolicy.Revision)
		} else {
			require.Equal(t, xerr.CommerceConflict, paymentCode(t, res.err))
		}
	}
	require.Equal(t, 1, saveSuccess)

	// 3. 双副本以相反输入次序并发 ReorderPaymentMethods，验证零死锁与原子版本控制
	current, err := second.GetPaymentSettings(ctx)
	require.NoError(t, err)
	type reorderAttempt struct {
		reply *v1.ReorderPaymentMethodsReply
		err   error
	}
	orders := [][]*v1.PaymentMethodOrderItem{
		{
			{Method: DefaultMethodWeChat, Sort: 0, Revision: wxBinding.Revision},
			{Method: DefaultMethodBalance, Sort: 1, Revision: current.PlatformPolicy.Revision},
			{Method: DefaultMethodAlipay, Sort: 2, Revision: aliBinding.Revision},
		},
		{
			{Method: DefaultMethodAlipay, Sort: 0, Revision: aliBinding.Revision},
			{Method: DefaultMethodWeChat, Sort: 1, Revision: wxBinding.Revision},
			{Method: DefaultMethodBalance, Sort: 2, Revision: current.PlatformPolicy.Revision},
		},
	}
	startReorder := make(chan struct{})
	reorderResults := make(chan reorderAttempt, 2)
	for idx, svc := range []Service{first, second} {
		items := orders[idx]
		go func() {
			<-startReorder
			rep, e := svc.ReorderPaymentMethods(ctx, &v1.ReorderPaymentMethodsRequest{Items: items})
			reorderResults <- reorderAttempt{rep, e}
		}()
	}
	close(startReorder)
	var reorderSuccess int
	for range 2 {
		res := <-reorderResults
		if res.err == nil {
			reorderSuccess++
			require.Equal(t, "2", res.reply.PlatformPolicy.Revision)
		} else {
			require.Equal(t, xerr.CommerceConflict, paymentCode(t, res.err))
		}
	}
	require.Equal(t, 1, reorderSuccess)

	// 4. SavePaymentSettings(PLATFORM_POLICY) 与 ReorderPaymentMethods 并发争用同一策略版本，零死锁且仅一方胜出
	afterReorder, err := first.GetPaymentSettings(ctx)
	require.NoError(t, err)
	expectedRev := afterReorder.PlatformPolicy.Revision
	require.Equal(t, "2", expectedRev)
	var latestWXRev, latestALiRev string
	for _, b := range afterReorder.Bindings {
		switch b.Method {
		case DefaultMethodWeChat:
			latestWXRev = b.Revision
		case DefaultMethodAlipay:
			latestALiRev = b.Revision
		}
	}

	type crossAttempt struct {
		rev string
		err error
	}
	startCross := make(chan struct{})
	crossResults := make(chan crossAttempt, 2)
	go func() {
		<-startCross
		v, e := first.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
			Scope: "PLATFORM_POLICY",
			PlatformPolicy: &v1.PaymentPlatformPolicy{
				BalancePayEnabled: true,
				BalancePaySort:    0,
				ComboPayEnabled:   false,
				DefaultMethod:     DefaultMethodBalance,
				Revision:          expectedRev,
			},
		})
		rev := ""
		if v != nil && v.PlatformPolicy != nil {
			rev = v.PlatformPolicy.Revision
		}
		crossResults <- crossAttempt{rev, e}
	}()
	go func() {
		<-startCross
		rep, e := second.ReorderPaymentMethods(ctx, &v1.ReorderPaymentMethodsRequest{
			Items: []*v1.PaymentMethodOrderItem{
				{Method: DefaultMethodAlipay, Sort: 0, Revision: latestALiRev},
				{Method: DefaultMethodWeChat, Sort: 1, Revision: latestWXRev},
				{Method: DefaultMethodBalance, Sort: 2, Revision: expectedRev},
			},
		})
		rev := ""
		if rep != nil && rep.PlatformPolicy != nil {
			rev = rep.PlatformPolicy.Revision
		}
		crossResults <- crossAttempt{rev, e}
	}()
	close(startCross)
	var crossSuccess int
	for range 2 {
		res := <-crossResults
		if res.err == nil {
			crossSuccess++
			require.Equal(t, "3", res.rev)
		} else {
			require.Equal(t, xerr.CommerceConflict, paymentCode(t, res.err))
		}
	}
	require.Equal(t, 1, crossSuccess)
}
