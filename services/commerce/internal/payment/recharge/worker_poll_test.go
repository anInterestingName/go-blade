// Package recharge 验证后台待办空探测的 SkipTracing/日志降级与真实业务处理的 Tracing 保留。
package recharge

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type stubPollChannelAdapter struct {
	channel.Adapter
	queryPaymentFn func(context.Context, string) (channel.Payment, error)
	queryRefundFn  func(context.Context, channel.RefundRequest) (channel.Refund, error)
}

func (a stubPollChannelAdapter) QueryPayment(ctx context.Context, orderNo string) (channel.Payment, error) {
	if a.queryPaymentFn != nil {
		return a.queryPaymentFn(ctx, orderNo)
	}
	return channel.Payment{OrderNo: orderNo, State: channel.PaymentPending}, nil
}

func (a stubPollChannelAdapter) QueryRefund(ctx context.Context, req channel.RefundRequest) (channel.Refund, error) {
	if a.queryRefundFn != nil {
		return a.queryRefundFn(ctx, req)
	}
	return channel.Refund{
		OrderNo:  req.OrderNo,
		TradeNo:  req.TradeNo,
		RefundNo: req.RefundNo,
		State:    channel.RefundPending,
	}, nil
}

func newTracingSQLiteRechargeService(t *testing.T, level gormlogger.LogLevel, slowThreshold time.Duration) (Service, *gorm.DB) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{
		Logger: database.NewGormLogger(slowThreshold, level),
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })

	for _, plugin := range []gorm.Plugin{
		tenant.NewTenantPlugin(),
		database.NewAuditPlugin(),
		database.NewDataScopePlugin(),
		database.NewTracingPlugin(),
	} {
		require.NoError(t, db.Use(plugin))
	}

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
		`CREATE TABLE blade_commerce_recharge_order (
			id INTEGER PRIMARY KEY,
			buyer_id INTEGER NOT NULL,
			buyer_dept_id INTEGER NOT NULL DEFAULT 0,
			account_id INTEGER NOT NULL,
			request_id TEXT NOT NULL,
			request_hash BLOB NOT NULL,
			pricing_mode TEXT NOT NULL DEFAULT 'PACKAGE',
			package_id INTEGER,
			package_revision INTEGER NOT NULL DEFAULT 0,
			custom_policy_revision INTEGER NOT NULL DEFAULT 0,
			package_name TEXT NOT NULL,
			amount_fen INTEGER NOT NULL,
			original_amount_fen INTEGER NOT NULL DEFAULT 0,
			discount_amount_fen INTEGER NOT NULL DEFAULT 0,
			currency TEXT NOT NULL DEFAULT 'CNY',
			points INTEGER NOT NULL,
			bonus_points INTEGER NOT NULL DEFAULT 0,
			promo_bonus_points INTEGER NOT NULL DEFAULT 0,
			promo_usage_id INTEGER,
			promo_code_snapshot TEXT NOT NULL DEFAULT '',
			credit_state TEXT NOT NULL DEFAULT 'UNPAID',
			credit_entry_id INTEGER,
			credit_failure_code TEXT NOT NULL DEFAULT '',
			next_credit_at DATETIME,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL DEFAULT 1,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE blade_commerce_payment_order (
			id INTEGER PRIMARY KEY,
			recharge_id INTEGER NOT NULL,
			merchant_id INTEGER NOT NULL,
			channel TEXT NOT NULL,
			merchant_revision INTEGER NOT NULL DEFAULT 1,
			credential_version INTEGER NOT NULL DEFAULT 1,
			method TEXT NOT NULL,
			terminal TEXT NOT NULL,
			merchant_order_no TEXT NOT NULL UNIQUE,
			channel_trade_no TEXT,
			state TEXT NOT NULL,
			paid_at DATETIME,
			expires_at DATETIME NOT NULL,
			next_check_at DATETIME,
			checkout_kind TEXT,
			checkout_value TEXT,
			tenant_id TEXT NOT NULL,
			create_time DATETIME NOT NULL,
			update_time DATETIME NOT NULL
		)`,
		`CREATE TABLE blade_commerce_payment_refund (
			id INTEGER PRIMARY KEY,
			payment_id INTEGER NOT NULL,
			merchant_id INTEGER NOT NULL,
			request_id TEXT NOT NULL,
			reason TEXT NOT NULL,
			merchant_refund_no TEXT NOT NULL UNIQUE,
			channel_refund_no TEXT,
			state TEXT NOT NULL,
			hold_entry_id INTEGER,
			release_entry_id INTEGER,
			failure_code TEXT NOT NULL DEFAULT '',
			initiator_type TEXT NOT NULL DEFAULT 'ADMIN',
			hold_mode TEXT NOT NULL DEFAULT 'NONE',
			revision INTEGER NOT NULL DEFAULT 1,
			reviewed_by INTEGER,
			reviewed_at DATETIME,
			review_note TEXT NOT NULL DEFAULT '',
			manual_resolved_by INTEGER,
			manual_resolved_at DATETIME,
			manual_resolution_note TEXT NOT NULL DEFAULT '',
			cancelled_at DATETIME,
			refunded_at DATETIME,
			next_check_at DATETIME,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL
		)`,
		`CREATE TABLE blade_commerce_asset_account (
			id INTEGER PRIMARY KEY,
			owner_id INTEGER NOT NULL,
			owner_dept_id INTEGER NOT NULL DEFAULT 0,
			asset_type TEXT NOT NULL,
			available INTEGER NOT NULL DEFAULT 0,
			lock_version INTEGER NOT NULL DEFAULT 1,
			state_revision INTEGER NOT NULL DEFAULT 1,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL DEFAULT 1,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE blade_commerce_asset_entry (
			id INTEGER PRIMARY KEY,
			account_id INTEGER NOT NULL,
			account_revision INTEGER NOT NULL,
			delta INTEGER NOT NULL,
			before_value INTEGER NOT NULL,
			after_value INTEGER NOT NULL,
			source_type TEXT NOT NULL,
			source_id INTEGER NOT NULL,
			reason TEXT NOT NULL,
			reversal_of_id INTEGER,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL
		)`,
	}
	for _, ddl := range ddls {
		require.NoError(t, db.Exec(ddl).Error)
	}

	keyFile := filepath.Join(t.TempDir(), "keys.yaml")
	require.NoError(t, os.WriteFile(keyFile, []byte("Active: k1\nKeys:\n  k1: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\n"), 0o600))
	keys, err := configuration.LoadKeyring(keyFile)
	require.NoError(t, err)

	svc := Service{
		Configuration: configuration.Service{
			DB:                  db,
			Tenant:              "shop",
			Keys:                keys,
			Supports:            channel.Supports,
			ValidateCredentials: func(string, string, string, map[string]string) error { return nil },
		},
	}
	return svc, db
}

// TestRechargeIdlePollSkipsTracingAndInfoSQL 验证三路空轮询跳过 OTel Span 与 INFO SQL 日志，不误抬高 Error 日志级别，且不影响 systemSession 正常追踪。
func TestRechargeIdlePollSkipsTracingAndInfoSQL(t *testing.T) {
	var output bytes.Buffer
	prevLog := logx.Reset()
	logx.SetWriter(logx.NewWriter(&output))
	defer logx.SetWriter(prevLog)

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	prevProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	defer func() {
		otel.SetTracerProvider(prevProvider)
		_ = provider.Shutdown(context.Background())
	}()

	// 1. Info 级别 Logger 下，三路空探测均应零新 Span、零 [GORM-SQL] / [GORM-ERR] 输出。
	svc, _ := newTracingSQLiteRechargeService(t, gormlogger.Info, 0)
	ctx, session := svc.systemSession(context.Background())

	output.Reset()
	before := len(recorder.Ended())
	worked, err := svc.runCreditBatch(ctx, session)
	require.NoError(t, err)
	require.False(t, worked)
	worked, err = svc.runPaymentBatch(ctx, session)
	require.NoError(t, err)
	require.False(t, worked)
	worked, err = svc.runRefundBatch(ctx, session)
	require.NoError(t, err)
	require.False(t, worked)

	require.Equal(t, before, len(recorder.Ended()), "空轮询探测不应产生任何 Tracing Span")
	logged := output.String()
	require.NotContains(t, logged, "[GORM-SQL]")
	require.NotContains(t, logged, "[GORM-ERR]")

	// 原 systemSession 的 Logger 级别必须保持为 Info，且直接使用 systemSession 执行查询必须保留正常 Tracing（保护 Notify/对账）。
	gl, ok := session.DB.Logger.(*database.GormLogger)
	require.True(t, ok)
	require.Equal(t, gormlogger.Info, gl.LogLevel)
	var cnt int64
	require.NoError(t, session.Table("payment_order").Count(&cnt).Error)
	require.Greater(t, len(recorder.Ended()), before, "systemSession 共用路径必须保留正常 Tracing")

	// 2. 模拟生产 DB.LogLevel=error 且极小慢阈值，确认 pollSession 不会把 Error 级误抬高到 Warn（严禁误报 [GORM-SLOW]）。
	errSvc, _ := newTracingSQLiteRechargeService(t, gormlogger.Error, time.Nanosecond)
	errCtx, errSession := errSvc.systemSession(context.Background())
	output.Reset()
	before = len(recorder.Ended())

	worked, err = errSvc.runCreditBatch(errCtx, errSession)
	require.NoError(t, err)
	require.False(t, worked)
	worked, err = errSvc.runPaymentBatch(errCtx, errSession)
	require.NoError(t, err)
	require.False(t, worked)
	worked, err = errSvc.runRefundBatch(errCtx, errSession)
	require.NoError(t, err)
	require.False(t, worked)

	require.Equal(t, before, len(recorder.Ended()), "Error 级别下的空轮询探测不应产生 Tracing Span")
	logged = output.String()
	require.NotContains(t, logged, "[GORM-SLOW]")
	require.NotContains(t, logged, "[GORM-SQL]")
	require.NotContains(t, logged, "[GORM-ERR]")
}

// TestRechargeActiveWorkPreservesTracingContext 验证命中真实待办后 postCredit/checkPayment/processRefund 保留完整 Tracing 与慢 SQL 记录。
func TestRechargeActiveWorkPreservesTracingContext(t *testing.T) {
	var output bytes.Buffer
	prevLog := logx.Reset()
	logx.SetWriter(logx.NewWriter(&output))
	defer logx.SetWriter(prevLog)

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	prevProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	defer func() {
		otel.SetTracerProvider(prevProvider)
		_ = provider.Shutdown(context.Background())
	}()

	svc, db := newTracingSQLiteRechargeService(t, gormlogger.Info, time.Nanosecond)
	svc.NewAdapter = func(channel.Merchant) (channel.Adapter, error) {
		return stubPollChannelAdapter{}, nil
	}

	now := domain.Now()
	due := now.Add(-time.Minute)
	future := now.Add(30 * time.Minute)
	merchantID := snowflake.ID(31001)
	accountID := snowflake.ID(32001)
	creditOrderID := snowflake.ID(33001)
	payOrderID := snowflake.ID(33002)
	paymentID := snowflake.ID(34002)
	refundOrderID := snowflake.ID(33003)
	refundPaymentID := snowflake.ID(34003)
	refundID := snowflake.ID(35003)

	// 准备商户及加密凭据。
	require.NoError(t, db.Table("blade_commerce_payment_merchant").Create(map[string]any{
		"id": merchantID, "channel": channel.Alipay, "merchant_ref": "2088001", "app_ref": "2026001",
		"name": "测试商户", "revision": 1, "tenant_id": "shop", "create_time": now, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	aad, err := json.Marshal([]any{"commerce-payment-credential/v1", "shop", merchantID.String(), channel.Alipay, int64(1), "k1"})
	require.NoError(t, err)
	plain, err := json.Marshal(map[string]string{"key": "v1"})
	require.NoError(t, err)
	cipher, err := crypto.EncryptAAD(make([]byte, 32), plain, aad)
	require.NoError(t, err)
	require.NoError(t, db.Table("blade_commerce_payment_credential").Create(map[string]any{
		"id": 31002, "merchant_id": merchantID, "channel": channel.Alipay, "version": 1,
		"key_id": "k1", "ciphertext": cipher, "tenant_id": "shop", "create_user": 1, "create_time": now,
	}).Error)

	// 准备资产账户和待入账订单。
	require.NoError(t, db.Table("blade_commerce_asset_account").Create(map[string]any{
		"id": accountID, "owner_id": 701, "owner_dept_id": 8, "asset_type": "POINTS",
		"available": 0, "lock_version": 1, "state_revision": 1, "tenant_id": "shop",
		"create_time": now, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": creditOrderID, "buyer_id": 701, "buyer_dept_id": 8, "account_id": accountID,
		"request_id": "req-credit-trace-01", "request_hash": make([]byte, 32),
		"package_name": "百点包", "amount_fen": 1000, "currency": channel.CNY, "points": 100,
		"credit_state": "PENDING", "next_credit_at": due, "tenant_id": "shop",
		"create_time": now, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)

	// 准备待查单支付订单。
	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": payOrderID, "buyer_id": 701, "buyer_dept_id": 8, "account_id": accountID,
		"request_id": "req-pay-trace-01", "request_hash": make([]byte, 32),
		"package_name": "百点包", "amount_fen": 1000, "currency": channel.CNY, "points": 100,
		"credit_state": "UNPAID", "tenant_id": "shop",
		"create_time": now, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
		"id": paymentID, "recharge_id": payOrderID, "merchant_id": merchantID, "channel": channel.Alipay,
		"merchant_revision": 1, "credential_version": 1, "method": channel.Alipay, "terminal": "WEB",
		"merchant_order_no": "ORDTRACE0001", "state": "CREATED", "expires_at": future, "next_check_at": due,
		"tenant_id": "shop", "create_time": now, "update_time": now,
	}).Error)

	// 准备待处理退款订单。
	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": refundOrderID, "buyer_id": 701, "buyer_dept_id": 8, "account_id": accountID,
		"request_id": "req-refund-trace-01", "request_hash": make([]byte, 32),
		"package_name": "百点包", "amount_fen": 1000, "currency": channel.CNY, "points": 100,
		"credit_state": "CREDITED", "tenant_id": "shop",
		"create_time": now, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
		"id": refundPaymentID, "recharge_id": refundOrderID, "merchant_id": merchantID, "channel": channel.Alipay,
		"merchant_revision": 1, "credential_version": 1, "method": channel.Alipay, "terminal": "WEB",
		"merchant_order_no": "ORDTRACE0002", "channel_trade_no": "TRTRACE0002", "state": "PAID", "paid_at": due,
		"expires_at": future, "tenant_id": "shop", "create_time": now, "update_time": now,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_refund").Create(map[string]any{
		"id": refundID, "payment_id": refundPaymentID, "merchant_id": merchantID,
		"request_id": "req-refund-0001", "reason": "test", "merchant_refund_no": "REFTRACE0002",
		"state": "PENDING", "next_check_at": due, "tenant_id": "shop",
		"create_time": now, "update_time": now,
	}).Error)

	// Windows 下内存 SQLite 单条语句可能在单个时钟滴答内完成导致 time.Since(begin)==0；
	// 注入极短更新回调延迟以稳定覆盖真实待办慢 SQL 保留分支。
	require.NoError(t, db.Callback().Update().Before("gorm:update").Register("test:slow_update_tick", func(*gorm.DB) {
		time.Sleep(time.Millisecond)
	}))

	assertActiveTrace := func(name string, run func(context.Context, *domain.Session) (bool, error), wantTable string) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			output.Reset()
			parentCtx, rootSpan := otel.Tracer("test").Start(context.Background(), "root-"+name)
			rootTraceID := rootSpan.SpanContext().TraceID()
			before := len(recorder.Ended())

			callCtx, session := svc.systemSession(parentCtx)
			worked, err := run(callCtx, session)
			rootSpan.End()

			require.NoError(t, err)
			require.True(t, worked)

			ended := recorder.Ended()[before:]
			var matched int
			for _, sp := range ended {
				if sp.SpanContext().TraceID() == rootTraceID && strings.Contains(sp.Name(), wantTable) {
					matched++
				}
			}
			require.Greater(t, matched, 0, "命中真实待办后必须保留归属同一 TraceID 的 %s 业务 SQL Span", wantTable)
			require.Contains(t, output.String(), "[GORM-SLOW]", "命中真实待办后必须保留慢 SQL 记录")
		})
	}

	assertActiveTrace("credit_postCredit", svc.runCreditBatch, "blade_commerce_recharge_order")
	assertActiveTrace("payment_checkPayment", svc.runPaymentBatch, "blade_commerce_payment_order")
	assertActiveTrace("refund_processRefund", svc.runRefundBatch, "blade_commerce_payment_refund")
}
