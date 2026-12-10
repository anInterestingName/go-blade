// Package recharge 对充值引擎、后台轮询、退避策略、对账逻辑与日志脱敏执行常规单元测试。
package recharge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// TestRefundBackoff 验证退款状态未确认时的渐进退避区间与边界值。
func TestRefundBackoff(t *testing.T) {
	cases := []struct {
		name    string
		elapsed time.Duration
		want    time.Duration
	}{
		{name: "negative", elapsed: -time.Minute, want: checkLeaseDuration},
		{name: "zero", elapsed: 0, want: checkLeaseDuration},
		{name: "under_5m", elapsed: 4*time.Minute + 59*time.Second, want: checkLeaseDuration},
		{name: "at_5m", elapsed: 5 * time.Minute, want: 2 * time.Minute},
		{name: "under_30m", elapsed: 29*time.Minute + 59*time.Second, want: 2 * time.Minute},
		{name: "at_30m", elapsed: 30 * time.Minute, want: 10 * time.Minute},
		{name: "under_2h", elapsed: 2*time.Hour - time.Second, want: 10 * time.Minute},
		{name: "at_2h", elapsed: 2 * time.Hour, want: 30 * time.Minute},
		{name: "under_24h", elapsed: 24*time.Hour - time.Second, want: 30 * time.Minute},
		{name: "at_24h", elapsed: 24 * time.Hour, want: time.Hour},
		{name: "over_24h", elapsed: 48 * time.Hour, want: time.Hour},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, refundBackoff(tc.elapsed))
		})
	}
}

// TestCreditRetryBackoff 验证积分入账失败时的渐进退避区间与边界值。
func TestCreditRetryBackoff(t *testing.T) {
	cases := []struct {
		name    string
		elapsed time.Duration
		want    time.Duration
	}{
		{name: "negative", elapsed: -time.Second, want: creditRetryDelay},
		{name: "zero", elapsed: 0, want: creditRetryDelay},
		{name: "under_5m", elapsed: 4*time.Minute + 59*time.Second, want: creditRetryDelay},
		{name: "at_5m", elapsed: 5 * time.Minute, want: 2 * time.Minute},
		{name: "under_30m", elapsed: 29*time.Minute + 59*time.Second, want: 2 * time.Minute},
		{name: "at_30m", elapsed: 30 * time.Minute, want: 10 * time.Minute},
		{name: "under_2h", elapsed: 2*time.Hour - time.Second, want: 10 * time.Minute},
		{name: "at_2h", elapsed: 2 * time.Hour, want: 30 * time.Minute},
		{name: "over_2h", elapsed: 12 * time.Hour, want: 30 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, creditRetryBackoff(tc.elapsed))
		})
	}
}

// TestValidRefundFact 验证渠道退款事实字段一致性与成功态完整性校验。
func TestValidRefundFact(t *testing.T) {
	req := channel.RefundRequest{
		OrderNo:   "ORDER1001",
		TradeNo:   "TRADE2001",
		RefundNo:  "R3001",
		AmountFen: 500,
	}
	now := time.Now().UTC()

	require.True(t, validRefundFact(req, channel.Refund{
		State:         channel.RefundSucceeded,
		OrderNo:       "ORDER1001",
		TradeNo:       "TRADE2001",
		RefundNo:      "R3001",
		ChannelNumber: "CHREF001",
		AmountFen:     500,
		Currency:      channel.CNY,
		RefundedAt:    now,
	}))
	require.True(t, validRefundFact(req, channel.Refund{
		State:    channel.RefundPending,
		OrderNo:  "ORDER1001",
		RefundNo: "R3001",
	}))
	require.True(t, validRefundFact(req, channel.Refund{
		State:    channel.RefundFailed,
		OrderNo:  "ORDER1001",
		RefundNo: "R3001",
	}))

	// 关键标识不一致或包含非法字符必须拒绝。
	require.False(t, validRefundFact(req, channel.Refund{State: channel.RefundPending, OrderNo: "OTHER", RefundNo: "R3001"}))
	require.False(t, validRefundFact(req, channel.Refund{State: channel.RefundPending, OrderNo: "ORDER1001", RefundNo: "OTHER"}))
	require.False(t, validRefundFact(req, channel.Refund{State: channel.RefundPending, OrderNo: "ORDER1001", TradeNo: "OTHER", RefundNo: "R3001"}))
	require.False(t, validRefundFact(req, channel.Refund{State: channel.RefundPending, OrderNo: "ORDER1001", RefundNo: "R3001", Currency: "USD"}))
	require.False(t, validRefundFact(req, channel.Refund{State: channel.RefundPending, OrderNo: "ORDER1001", RefundNo: "R3001", AmountFen: 499}))
	require.False(t, validRefundFact(req, channel.Refund{State: channel.RefundPending, OrderNo: "ORDER1001", RefundNo: "R3001", ChannelNumber: " CHREF001"}))
	require.False(t, validRefundFact(req, channel.Refund{State: channel.RefundPending, OrderNo: "ORDER1001", RefundNo: "R3001", ChannelNumber: "CH\x00REF"}))
	require.False(t, validRefundFact(req, channel.Refund{State: channel.RefundPending, OrderNo: "ORDER1001", RefundNo: "R3001", ChannelNumber: strings.Repeat("A", 129)}))

	// 成功态必须具备完整金额、CNY 币种和非零退款时间。
	require.False(t, validRefundFact(req, channel.Refund{State: channel.RefundSucceeded, OrderNo: "ORDER1001", RefundNo: "R3001", Currency: channel.CNY, RefundedAt: now}))
	require.False(t, validRefundFact(req, channel.Refund{State: channel.RefundSucceeded, OrderNo: "ORDER1001", RefundNo: "R3001", AmountFen: 500, RefundedAt: now}))
	require.False(t, validRefundFact(req, channel.Refund{State: channel.RefundSucceeded, OrderNo: "ORDER1001", RefundNo: "R3001", AmountFen: 500, Currency: channel.CNY}))
}

// TestReturnTo 验证支付回跳地址校验与 recharge_id 参数规范化拼装。
func TestReturnTo(t *testing.T) {
	id := snowflake.ID(1234567890)
	require.Equal(t, "", returnTo("", id))
	require.Equal(t, "", returnTo("http://example.test/return", id))
	require.Equal(t, "", returnTo("https:///missing-host", id))
	require.Equal(t, "", returnTo("https://user:pass@example.test/return", id))
	require.Equal(t, "", returnTo("https://example.test/return#frag", id))
	require.Equal(t, "", returnTo("https://example.test/return?bad=%ZZ", id))
	require.Equal(t, "https://example.test/return?recharge_id=1234567890", returnTo("https://example.test/return", id))
	require.Equal(t, "https://example.test/return?recharge_id=1234567890&tab=points", returnTo("https://example.test/return?tab=points&recharge_id=old", id))
}

// TestNotificationHeaderWhitelist 验证渠道回调载荷大小及签名头白名单校验。
func TestNotificationHeaderWhitelist(t *testing.T) {
	// 空载荷、超大载荷、超长 Content-Type、超量 Header 均拒绝。
	_, ok := notification(&v1.PaymentNotificationRequest{Channel: channel.WeChat, Body: nil})
	require.False(t, ok)
	_, ok = notification(&v1.PaymentNotificationRequest{Channel: channel.WeChat, Body: make([]byte, notificationBodyLimit+1)})
	require.False(t, ok)
	_, ok = notification(&v1.PaymentNotificationRequest{Channel: channel.WeChat, Body: []byte("{}"), ContentType: strings.Repeat("a", 257)})
	require.False(t, ok)
	_, ok = notification(&v1.PaymentNotificationRequest{
		Channel: channel.WeChat,
		Body:    []byte("{}"),
		Headers: []*v1.PaymentNotificationHeader{
			{Name: "Wechatpay-Serial", Values: []string{"1"}},
			{Name: "Wechatpay-Signature", Values: []string{"2"}},
			{Name: "Wechatpay-Timestamp", Values: []string{"3"}},
			{Name: "Wechatpay-Nonce", Values: []string{"4"}},
			{Name: "X-Extra", Values: []string{"5"}},
		},
	})
	require.False(t, ok)

	// 微信白名单签名头（含非规范大小写）应通过并规范化。
	notice, ok := notification(&v1.PaymentNotificationRequest{
		Channel:     channel.WeChat,
		ContentType: "application/json",
		Body:        []byte(`{"id":"1"}`),
		Headers: []*v1.PaymentNotificationHeader{
			{Name: "wechatpay-serial", Values: []string{"SER-001"}},
			{Name: "WECHATPAY-SIGNATURE", Values: []string{"SIG-001"}},
			{Name: "Wechatpay-Timestamp", Values: []string{"1700000000"}},
			{Name: "Wechatpay-Nonce", Values: []string{"NONCE-001"}},
		},
	})
	require.True(t, ok)
	require.Equal(t, "application/json", notice.Header.Get("Content-Type"))
	require.Equal(t, "SER-001", notice.Header.Get("Wechatpay-Serial"))
	require.Equal(t, "SIG-001", notice.Header.Get("Wechatpay-Signature"))

	// 重复白名单头、非白名单头、多值头、超长头值均拒绝。
	_, ok = notification(&v1.PaymentNotificationRequest{
		Channel: channel.WeChat,
		Body:    []byte("{}"),
		Headers: []*v1.PaymentNotificationHeader{
			{Name: "Wechatpay-Serial", Values: []string{"1"}},
			{Name: "wechatpay-serial", Values: []string{"2"}},
		},
	})
	require.False(t, ok)
	_, ok = notification(&v1.PaymentNotificationRequest{
		Channel: channel.WeChat,
		Body:    []byte("{}"),
		Headers: []*v1.PaymentNotificationHeader{{Name: "X-Forwarded-For", Values: []string{"1.2.3.4"}}},
	})
	require.False(t, ok)
	_, ok = notification(&v1.PaymentNotificationRequest{
		Channel: channel.WeChat,
		Body:    []byte("{}"),
		Headers: []*v1.PaymentNotificationHeader{{Name: "Wechatpay-Serial", Values: []string{"1", "2"}}},
	})
	require.False(t, ok)
	_, ok = notification(&v1.PaymentNotificationRequest{
		Channel: channel.WeChat,
		Body:    []byte("{}"),
		Headers: []*v1.PaymentNotificationHeader{{Name: "Wechatpay-Serial", Values: []string{strings.Repeat("x", 2049)}}},
	})
	require.False(t, ok)

	// 支付宝不允许透传自定义签名头，仅允许无附加头的表单通知。
	_, ok = notification(&v1.PaymentNotificationRequest{
		Channel:     channel.Alipay,
		ContentType: "application/x-www-form-urlencoded",
		Body:        []byte("out_trade_no=1"),
		Headers:     []*v1.PaymentNotificationHeader{{Name: "Wechatpay-Serial", Values: []string{"1"}}},
	})
	require.False(t, ok)
	_, ok = notification(&v1.PaymentNotificationRequest{
		Channel:     channel.Alipay,
		ContentType: "application/x-www-form-urlencoded",
		Body:        []byte("out_trade_no=1"),
	})
	require.True(t, ok)
}

type unitSQLStateError struct {
	state string
	msg   string
}

func (e unitSQLStateError) Error() string    { return e.msg }
func (e unitSQLStateError) SQLState() string { return e.state }

type unitNetError struct {
	timeout bool
	msg     string
}

func (e unitNetError) Error() string   { return e.msg }
func (e unitNetError) Timeout() bool   { return e.timeout }
func (e unitNetError) Temporary() bool { return false }

// TestErrorCategorySanitization 验证日志错误分类仅输出哨兵名或错误码，绝不泄露敏感原文。
func TestErrorCategorySanitization(t *testing.T) {
	require.Equal(t, "none", errorCategory(nil))
	require.Equal(t, "context_deadline_exceeded", errorCategory(fmt.Errorf("upstream call: %w", context.DeadlineExceeded)))
	require.Equal(t, "context_canceled", errorCategory(context.Canceled))
	require.Equal(t, "channel_credentials", errorCategory(channel.ErrCredentials))
	require.Equal(t, "channel_unsupported", errorCategory(channel.ErrUnsupported))
	require.Equal(t, "channel_request", errorCategory(channel.ErrRequest))
	require.Equal(t, "channel_unknown", errorCategory(fmt.Errorf("wrap secret=abc: %w", channel.ErrUnknown)))
	require.Equal(t, "channel_signature", errorCategory(channel.ErrSignature))
	require.Equal(t, "channel_mismatch", errorCategory(channel.ErrMismatch))
	require.Equal(t, "db_not_found", errorCategory(gorm.ErrRecordNotFound))
	require.Equal(t, "biz_code_409003", errorCategory(xerr.NewCodeError(409003, "sensitive private payload")))
	require.Equal(t, "db_duplicate_key", errorCategory(unitSQLStateError{state: "23505", msg: "duplicate key value checkout_value=secret"}))
	require.Equal(t, "db_deadlock", errorCategory(unitSQLStateError{state: "40P01", msg: "deadlock"}))
	require.Equal(t, "db_serialization", errorCategory(unitSQLStateError{state: "40001", msg: "serialization"}))
	require.Equal(t, "db_lock_unavailable", errorCategory(unitSQLStateError{state: "55P03", msg: "lock unavailable"}))
	require.Equal(t, "db_sqlstate_57014", errorCategory(unitSQLStateError{state: "57014", msg: "SELECT private_key FROM secret"}))
	require.Equal(t, "db_error", errorCategory(unitSQLStateError{state: "invalid state", msg: "raw sql"}))
	require.Equal(t, "network_timeout", errorCategory(unitNetError{timeout: true, msg: "dial tcp 10.0.0.1:443 i/o timeout"}))
	require.Equal(t, "network_error", errorCategory(unitNetError{timeout: false, msg: "connection refused"}))

	secretErr := errors.New("raw SQL SELECT ciphertext='TOPSECRET' rsa_private_key=-----BEGIN")
	category := errorCategory(secretErr)
	require.Equal(t, "internal_error", category)
	require.NotContains(t, category, "TOPSECRET")
	require.NotContains(t, category, "BEGIN")
}

// TestMatchesMerchantIdentity 验证已验签通知的商户归属核对逻辑。
func TestMatchesMerchantIdentity(t *testing.T) {
	row := orderRow{
		MerchantID:      101,
		Channel:         channel.Alipay,
		Method:          channel.Alipay,
		MerchantOrderNo: "ORD1001",
	}
	route := configuration.Route{
		MerchantID:  101,
		Channel:     channel.Alipay,
		MerchantRef: "208800001",
		AppRef:      "202600001",
	}
	fact := channel.Payment{
		OrderNo:     "ORD1001",
		MerchantRef: "208800001",
		AppRef:      "202600001",
	}
	require.True(t, matchesMerchantIdentity(row, route, fact))

	fact.Method = channel.Alipay
	require.True(t, matchesMerchantIdentity(row, route, fact))

	fact.Method = channel.WeChat
	require.False(t, matchesMerchantIdentity(row, route, fact))

	fact.Method = ""
	fact.MerchantRef = "208899999"
	require.False(t, matchesMerchantIdentity(row, route, fact))

	fact.MerchantRef = "208800001"
	fact.AppRef = "202699999"
	require.False(t, matchesMerchantIdentity(row, route, fact))

	fact.AppRef = "202600001"
	fact.OrderNo = "ORD9999"
	require.False(t, matchesMerchantIdentity(row, route, fact))
}

// TestTransactionDiscrepancyKind 验证逐笔对账各种差异映射，含上游仍为 PENDING 的异常。
func TestTransactionDiscrepancyKind(t *testing.T) {
	row := orderRow{
		AmountFen:      1000,
		Currency:       channel.CNY,
		ChannelTradeNo: "TR1001",
		RefundState:    "",
	}
	require.Equal(t, "UNMATCHED_PAYMENT", transactionDiscrepancyKind(row, channel.Payment{State: channel.PaymentPending}))
	require.Equal(t, "UNMATCHED_PAYMENT", transactionDiscrepancyKind(row, channel.Payment{State: channel.PaymentClosed}))
	require.Equal(t, "UNMATCHED_PAYMENT", transactionDiscrepancyKind(row, channel.Payment{State: channel.PaymentNotFound}))
	require.Equal(t, "AMOUNT_MISMATCH", transactionDiscrepancyKind(row, channel.Payment{State: channel.PaymentPaid, AmountFen: 999, Currency: channel.CNY, TradeNo: "TR1001"}))
	require.Equal(t, "AMOUNT_MISMATCH", transactionDiscrepancyKind(row, channel.Payment{State: channel.PaymentPaid, AmountFen: 1000, Currency: "USD", TradeNo: "TR1001"}))
	require.Equal(t, "DUPLICATE_TRADE", transactionDiscrepancyKind(row, channel.Payment{State: channel.PaymentPaid, AmountFen: 1000, Currency: channel.CNY, TradeNo: "TR2002"}))
	require.Equal(t, "REFUND_MISMATCH", transactionDiscrepancyKind(row, channel.Payment{State: channel.PaymentPaid, AmountFen: 1000, Currency: channel.CNY, TradeNo: "TR1001", HasRefund: true}))
	require.Equal(t, "", transactionDiscrepancyKind(row, channel.Payment{State: channel.PaymentPaid, AmountFen: 1000, Currency: channel.CNY, TradeNo: "TR1001"}))

	row.RefundState = "SUCCEEDED"
	require.Equal(t, "", transactionDiscrepancyKind(row, channel.Payment{State: channel.PaymentPaid, AmountFen: 1000, Currency: channel.CNY, TradeNo: "TR1001", HasRefund: true}))
}

// TestEpayExpiredUpdates 验证易支付过期订单在 7 天窗口内外对查单计划与支付载荷的更新策略。
func TestEpayExpiredUpdates(t *testing.T) {
	now := time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)

	within := epayExpiredUpdates(now, now.Add(-6*24*time.Hour))
	nextPtr, ok := within["next_check_at"].(*time.Time)
	require.True(t, ok)
	require.NotNil(t, nextPtr)
	require.Equal(t, now.Add(epayExpiredCheckInterval), *nextPtr)
	_, hasKind := within["checkout_kind"]
	_, hasVal := within["checkout_value"]
	require.False(t, hasKind)
	require.False(t, hasVal)

	exceeded := epayExpiredUpdates(now, now.Add(-epayCheckPeriod))
	require.Nil(t, exceeded["next_check_at"])
	kind, hasKind := exceeded["checkout_kind"]
	val, hasVal := exceeded["checkout_value"]
	require.True(t, hasKind)
	require.True(t, hasVal)
	require.Nil(t, kind)
	require.Nil(t, val)
}

// TestReconcileOnceAndRiverArgs 验证无状态对账前提守护与支付对账/退款补偿 River 作业 Kind 标识。
func TestReconcileOnceAndRiverArgs(t *testing.T) {
	require.Equal(t, "commerce_payment_reconcile", (PaymentReconcileArgs{}).Kind())
	require.Equal(t, "commerce_refund_notify_compensate", (RefundNotifyCompensateArgs{}).Kind())

	var empty Service
	require.False(t, empty.ReconcileReady())
	require.False(t, empty.RefundNotifyCompensateReady())
	require.NoError(t, empty.ReconcileOnce(context.Background()))
	require.NoError(t, empty.CompensatePendingRefundNotifications(context.Background()))

	ok, err := empty.RegisterPaymentReconcileWorker(nil, 0)
	require.NoError(t, err)
	require.False(t, ok)

	ok, err = empty.RegisterRefundNotifyCompensateWorker(nil, 0)
	require.NoError(t, err)
	require.False(t, ok)
}

// TestBillRefundIndex 验证账单退款行索引匹配与无交易日空索引行为。
func TestBillRefundIndex(t *testing.T) {
	empty := newBillRefundIndex()
	require.False(t, empty.matches("R1", "CH1", "ORD1"))

	idx := newBillRefundIndex()
	idx.add(channel.BillLine{IsRefund: true, OrderNo: "ORD1", RefundNo: "R1", ChannelRefundNo: "CH1"})
	idx.add(channel.BillLine{IsRefund: true, OrderNo: "ORD2"})
	require.True(t, idx.matches("R1", "", "ORD1"))
	require.True(t, idx.matches("OTHER", "CH1", "ORD1"))
	// 账单带明确退款单号时，同订单不匹配的假退款号不可误走 OrderNo 兜底。
	require.False(t, idx.matches("R_FAKE", "CH_FAKE", "ORD1"))
	// 账单退款行无退款单号与渠道退款单号时，允许按原商户订单号兜底匹配整笔退款。
	require.True(t, idx.matches("R2", "", "ORD2"))
	require.False(t, idx.matches("R3", "", "ORD3"))
}

// TestHasAllDataScope 验证全租户数据范围判断。
func TestHasAllDataScope(t *testing.T) {
	base := context.Background()
	require.False(t, hasAllDataScope(base))
	require.True(t, hasAllDataScope(database.WithDataScope(base, database.DataScope{Type: database.DataScopeAll})))
	require.False(t, hasAllDataScope(database.WithDataScope(base, database.DataScope{Type: database.DataScopeDept, DeptID: 9})))
	require.False(t, hasAllDataScope(database.WithDataScope(base, database.DataScope{Type: database.DataScopeSelf, UserID: 7})))
	require.False(t, hasAllDataScope(database.WithDataScope(base, database.DataScope{Type: database.DataScopeUnion, DeptIDs: []int64{9}, IncludeSelf: true})))
}

func unitSQLiteService(t *testing.T) (Service, *gorm.DB) {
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
			order_scene TEXT NOT NULL DEFAULT 'RECHARGE',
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
			reconciled_at DATETIME,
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
			reconciled_at DATETIME,
			next_check_at DATETIME,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL
		)`,
		`CREATE TABLE blade_commerce_payment_discrepancy (
			id INTEGER PRIMARY KEY,
			merchant_id INTEGER NOT NULL,
			channel TEXT NOT NULL,
			payment_id INTEGER,
			kind TEXT NOT NULL,
			reference TEXT NOT NULL,
			state TEXT NOT NULL DEFAULT 'OPEN',
			resolution TEXT NOT NULL DEFAULT '',
			tenant_id TEXT NOT NULL,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			UNIQUE (tenant_id, merchant_id, kind, reference)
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

type unitNotifyAdapter struct {
	channel.Adapter
	provider string
	verify   func(channel.Notice) (channel.Payment, error)
}

func (a unitNotifyAdapter) VerifyPaymentNotice(_ context.Context, n channel.Notice) (channel.Payment, error) {
	return a.verify(n)
}

func (a unitNotifyAdapter) AcknowledgePayment(persisted bool) channel.Acknowledgement {
	return channel.PaymentAcknowledgement(a.provider, persisted)
}

// TestNotifyCredentialIndexNoDuplicateVerifyAndNonPaidAck 验证通知从凭据表查版本、不重复验签、非 PAID 合法通知返回成功 ACK 且拒绝旧密钥跨版本伪造。
func TestNotifyCredentialIndexNoDuplicateVerifyAndNonPaidAck(t *testing.T) {
	svc, db := unitSQLiteService(t)
	now := domain.Now()
	adminCtx := jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 1, DeptID: 1})

	m, err := svc.Configuration.SavePaymentMerchant(adminCtx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Alipay, Name: "ali", MerchantRef: "2088001", AppRef: "2026001", Revision: "0",
		CredentialFields: map[string]string{"key": "v1"},
	})
	require.NoError(t, err)
	merchantID, err := domain.ID(m.Id)
	require.NoError(t, err)
	// 追加第 2 版加密凭据（模拟密钥轮换后产生 [2, 1] 两个凭据版本），用于验证不重复验签与旧密钥防伪造新单。
	aadV2, err := json.Marshal([]any{"commerce-payment-credential/v1", "shop", merchantID.String(), channel.Alipay, int64(2), "k1"})
	require.NoError(t, err)
	plainV2, err := json.Marshal(map[string]string{"key": "v2"})
	require.NoError(t, err)
	cipherV2, err := crypto.EncryptAAD(make([]byte, 32), plainV2, aadV2)
	require.NoError(t, err)
	require.NoError(t, db.Table("blade_commerce_payment_credential").Create(map[string]any{
		"id": 99002, "merchant_id": merchantID, "channel": channel.Alipay, "version": 2,
		"key_id": "k1", "ciphertext": cipherV2, "tenant_id": "shop", "create_user": 1, "create_time": now,
	}).Error)

	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": 1001, "buyer_id": 701, "buyer_dept_id": 8, "account_id": 2001,
		"request_id": "req-notify-unit-0001", "request_hash": make([]byte, 32),
		"package_id": 3001, "package_revision": 1, "package_name": "测试档",
		"amount_fen": 100, "currency": channel.CNY, "points": 100,
		"credit_state": "UNPAID", "tenant_id": "shop",
		"create_user": 701, "create_dept": 8, "create_time": now, "update_user": 701, "update_time": now,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
		"id": 4001, "recharge_id": 1001, "merchant_id": merchantID, "channel": channel.Alipay,
		"merchant_revision": 1, "credential_version": 1, "method": channel.Alipay, "terminal": channel.Desktop,
		"merchant_order_no": "4001", "state": "PENDING", "expires_at": now.Add(15 * time.Minute),
		"tenant_id": "shop", "create_time": now, "update_time": now,
	}).Error)
	// 新版凭据（version=2）创建的订单，用于验证旧密钥（version=1）无法伪造其通知。
	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": 1002, "buyer_id": 701, "buyer_dept_id": 8, "account_id": 2001,
		"request_id": "req-notify-unit-0002", "request_hash": make([]byte, 32),
		"package_id": 3001, "package_revision": 1, "package_name": "测试档",
		"amount_fen": 100, "currency": channel.CNY, "points": 100,
		"credit_state": "UNPAID", "tenant_id": "shop",
		"create_user": 701, "create_dept": 8, "create_time": now, "update_user": 701, "update_time": now,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
		"id": 4002, "recharge_id": 1002, "merchant_id": merchantID, "channel": channel.Alipay,
		"merchant_revision": 2, "credential_version": 2, "method": channel.Alipay, "terminal": channel.Desktop,
		"merchant_order_no": "4002", "state": "PENDING", "expires_at": now.Add(15 * time.Minute),
		"tenant_id": "shop", "create_time": now, "update_time": now,
	}).Error)

	var seenKeys []string
	var verifyCalls atomic.Int32
	currentFact := channel.Payment{
		State:       channel.PaymentPending,
		OrderNo:     "4001",
		MerchantRef: "2088001",
		AppRef:      "2026001",
	}
	svc.NewAdapter = func(mc channel.Merchant) (channel.Adapter, error) {
		keyVal := mc.Fields["key"]
		seenKeys = append(seenKeys, keyVal)
		return unitNotifyAdapter{
			provider: channel.Alipay,
			verify: func(n channel.Notice) (channel.Payment, error) {
				verifyCalls.Add(1)
				if strings.Contains(string(n.Body), "sig=v1") && keyVal == "v1" {
					return currentFact, nil
				}
				if strings.Contains(string(n.Body), "sig=v2") && keyVal == "v2" {
					return currentFact, nil
				}
				return channel.Payment{}, channel.ErrSignature
			},
		}, nil
	}

	reqV2 := &v1.PaymentNotificationRequest{
		Channel:     channel.Alipay,
		MerchantId:  m.Id,
		ContentType: "application/x-www-form-urlencoded",
		Body:        []byte("out_trade_no=4001&trade_status=WAIT_BUYER_PAY&sig=v2"),
	}
	// 1. 最新凭据（v2）已验签 WAIT_BUYER_PAY (PaymentPending)：可验证旧单、仅验签一次、不写 PAID、返回 success ACK。
	reply, err := svc.Notify(context.Background(), reqV2)
	require.NoError(t, err)
	require.EqualValues(t, http.StatusOK, reply.Status)
	require.Equal(t, "success", string(reply.Body))
	require.EqualValues(t, 1, verifyCalls.Load())
	require.Equal(t, []string{"v2"}, seenKeys)
	var state string
	require.NoError(t, db.Table("blade_commerce_payment_order").Where("id = 4001").Pluck("state", &state).Error)
	require.Equal(t, "PENDING", state)

	// 2. 已验签无支付时间的 TRADE_CLOSED (PaymentClosed)：不写 PAID、返回 success ACK。
	verifyCalls.Store(0)
	seenKeys = nil
	currentFact.State = channel.PaymentClosed
	reply, err = svc.Notify(context.Background(), reqV2)
	require.NoError(t, err)
	require.Equal(t, "success", string(reply.Body))
	require.EqualValues(t, 1, verifyCalls.Load())
	require.NoError(t, db.Table("blade_commerce_payment_order").Where("id = 4001").Pluck("state", &state).Error)
	require.Equal(t, "PENDING", state)

	// 3. 商户身份不匹配的非 PAID 通知必须返回 failure ACK。
	currentFact.MerchantRef = "2088-WRONG"
	reply, err = svc.Notify(context.Background(), reqV2)
	require.NoError(t, err)
	require.Equal(t, "failure", string(reply.Body))
	currentFact.MerchantRef = "2088001"

	// 4. 旧密钥（v1）可以验证 v1 订单（先尝试 v2 一次，再尝试 v1 一次，总共 2 次，绝不重复验签 v2）。
	verifyCalls.Store(0)
	seenKeys = nil
	reqV1 := &v1.PaymentNotificationRequest{
		Channel:     channel.Alipay,
		MerchantId:  m.Id,
		ContentType: "application/x-www-form-urlencoded",
		Body:        []byte("out_trade_no=4001&trade_status=WAIT_BUYER_PAY&sig=v1"),
	}
	reply, err = svc.Notify(context.Background(), reqV1)
	require.NoError(t, err)
	require.Equal(t, "success", string(reply.Body))
	require.EqualValues(t, 2, verifyCalls.Load())
	require.Equal(t, []string{"v2", "v1"}, seenKeys)

	// 5. 安全规则：旧密钥（v1）绝对不允许验证 v2 订单（防旧密钥伪造新单）。
	verifyCalls.Store(0)
	seenKeys = nil
	currentFact.OrderNo = "4002"
	reply, err = svc.Notify(context.Background(), reqV1)
	require.NoError(t, err)
	require.Equal(t, "failure", string(reply.Body))
	require.Equal(t, []string{"v2", "v1"}, seenKeys)

	// 6. 验签全部失败时，2 个版本仅按降序各验签 1 次（v2, v1），不再因拼装 0 导致最新凭据重复验签。
	verifyCalls.Store(0)
	seenKeys = nil
	reqBad := &v1.PaymentNotificationRequest{
		Channel:     channel.Alipay,
		MerchantId:  m.Id,
		ContentType: "application/x-www-form-urlencoded",
		Body:        []byte("out_trade_no=4002&sig=bad"),
	}
	reply, err = svc.Notify(context.Background(), reqBad)
	require.NoError(t, err)
	require.Equal(t, "failure", string(reply.Body))
	require.EqualValues(t, 2, verifyCalls.Load())
	require.Equal(t, []string{"v2", "v1"}, seenKeys)
}

type unitBillAdapter struct {
	channel.Adapter
	raw []byte
	err error
}

func (a unitBillAdapter) TradeBill(context.Context, time.Time) ([]byte, error) {
	return a.raw, a.err
}

// TestReconcileBillEmptyDayAndLocalRefundReverseCheck 验证无交易日空账单不中断并补齐本地 SUCCEEDED 退款反向核对。
func TestReconcileBillEmptyDayAndLocalRefundReverseCheck(t *testing.T) {
	svc, db := unitSQLiteService(t)
	ctx, session := svc.systemSession(context.Background())
	day := time.Date(2026, 5, 10, 0, 0, 0, 0, billZone)
	paidAt := day.Add(2 * time.Hour).UTC()
	refundedAt := day.Add(3 * time.Hour).UTC()
	now := domain.Now()

	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": 1101, "buyer_id": 701, "buyer_dept_id": 8, "account_id": 2101,
		"request_id": "req-reconcile-bill-001", "request_hash": make([]byte, 32),
		"package_id": 3101, "package_revision": 1, "package_name": "对账档",
		"amount_fen": 500, "currency": channel.CNY, "points": 500,
		"credit_state": "CREDITED", "tenant_id": "shop",
		"create_user": 701, "create_dept": 8, "create_time": now, "update_user": 701, "update_time": now,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
		"id": 4101, "recharge_id": 1101, "merchant_id": 9101, "channel": channel.WeChat,
		"merchant_revision": 1, "credential_version": 1, "method": channel.WeChat, "terminal": channel.Desktop,
		"merchant_order_no": "ORD4101", "channel_trade_no": "WX4101", "state": "PAID",
		"paid_at": paidAt, "expires_at": paidAt.Add(15 * time.Minute),
		"tenant_id": "shop", "create_time": now, "update_time": now,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_refund").Create(map[string]any{
		"id": 5101, "payment_id": 4101, "merchant_id": 9101,
		"request_id": "ref-reconcile-bill-001", "reason": "测试退款",
		"merchant_refund_no": "R5101", "channel_refund_no": "WXR5101",
		"state": "SUCCEEDED", "refunded_at": refundedAt,
		"tenant_id": "shop", "create_user": 1, "create_time": now, "update_user": 1, "update_time": now,
	}).Error)

	route := configuration.Route{MerchantID: 9101, Channel: channel.WeChat, MerchantRef: "mch1", AppRef: "app1"}
	// 无交易日返回 (nil, nil) 不得报错中断，并应检出缺失支付单与缺失退款单。
	err := reconcileBill(ctx, session, route, unitBillAdapter{raw: nil, err: nil}, day)
	require.NoError(t, err)

	var kinds []struct {
		Kind      string
		Reference string
	}
	require.NoError(t, db.Table("blade_commerce_payment_discrepancy").Order("kind").Select("kind, reference").Find(&kinds).Error)
	require.Len(t, kinds, 2)
	require.Equal(t, "REFUND_MISMATCH", kinds[0].Kind)
	require.Equal(t, "R5101", kinds[0].Reference)
	require.Equal(t, "UNMATCHED_PAYMENT", kinds[1].Kind)
	require.Equal(t, "ORD4101", kinds[1].Reference)

	// 再验证非空账单：已有退款匹配时不误报，缺失的另一笔本地 SUCCEEDED 退款报 REFUND_MISMATCH。
	require.NoError(t, db.Exec("DELETE FROM blade_commerce_payment_discrepancy").Error)
	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": 1102, "buyer_id": 702, "buyer_dept_id": 8, "account_id": 2102,
		"request_id": "req-reconcile-bill-002", "request_hash": make([]byte, 32),
		"package_id": 3101, "package_revision": 1, "package_name": "对账档",
		"amount_fen": 600, "currency": channel.CNY, "points": 600,
		"credit_state": "CREDITED", "tenant_id": "shop",
		"create_user": 702, "create_dept": 8, "create_time": now, "update_user": 702, "update_time": now,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
		"id": 4102, "recharge_id": 1102, "merchant_id": 9101, "channel": channel.WeChat,
		"merchant_revision": 1, "credential_version": 1, "method": channel.WeChat, "terminal": channel.Desktop,
		"merchant_order_no": "ORD4102", "channel_trade_no": "WX4102", "state": "PAID",
		"paid_at": paidAt, "expires_at": paidAt.Add(15 * time.Minute),
		"tenant_id": "shop", "create_time": now, "update_time": now,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_refund").Create(map[string]any{
		"id": 5102, "payment_id": 4102, "merchant_id": 9101,
		"request_id": "ref-reconcile-bill-002", "reason": "缺失退款",
		"merchant_refund_no": "R5102", "channel_refund_no": "WXR5102",
		"state": "SUCCEEDED", "refunded_at": refundedAt,
		"tenant_id": "shop", "create_user": 1, "create_time": now, "update_user": 1, "update_time": now,
	}).Error)
	billCSV := strings.Join([]string{
		"公众账号ID,商户号,微信订单号,商户订单号,交易状态,总金额,微信退款单号,商户退款单号,退款金额,退款状态",
		"`app1,`mch1,`WX4101,`ORD4101,`SUCCESS,`5.00,`0,`0,`0.00,`",
		"`app1,`mch1,`WX4102,`ORD4102,`SUCCESS,`6.00,`0,`0,`0.00,`",
		"`app1,`mch1,`WX4101,`ORD4101,`REFUND,`5.00,`WXR5101,`R5101,`5.00,`SUCCESS",
		"总交易单数,应结订单总金额",
	}, "\n")
	require.NoError(t, reconcileBill(ctx, session, route, unitBillAdapter{raw: []byte(billCSV)}, day))

	kinds = nil
	require.NoError(t, db.Table("blade_commerce_payment_discrepancy").Order("kind").Select("kind, reference").Find(&kinds).Error)
	require.Len(t, kinds, 1)
	require.Equal(t, "REFUND_MISMATCH", kinds[0].Kind)
	require.Equal(t, "R5102", kinds[0].Reference)
}

type unitTxAdapter struct {
	channel.Adapter
	queried atomic.Int32
}

func (a *unitTxAdapter) QueryPayment(_ context.Context, orderNo string) (channel.Payment, error) {
	a.queried.Add(1)
	if orderNo == "ORD_PENDING" {
		return channel.Payment{State: channel.PaymentPending, OrderNo: orderNo}, nil
	}
	return channel.Payment{
		State:     channel.PaymentPaid,
		OrderNo:   orderNo,
		TradeNo:   "TR_" + orderNo,
		AmountFen: 100,
		Currency:  channel.CNY,
		PaidAt:    domain.Now(),
	}, nil
}

// TestReconcileTransactionsCursorPaginationAndPending 验证逐笔对账游标分页跨页覆盖与上游 PENDING 记入 UNMATCHED_PAYMENT。
func TestReconcileTransactionsCursorPaginationAndPending(t *testing.T) {
	svc, db := unitSQLiteService(t)
	ctx, session := svc.systemSession(context.Background())
	now := domain.Now()
	since := now.Add(-time.Hour)

	const totalOrders = 105
	for i := 1; i <= totalOrders; i++ {
		orderNo := fmt.Sprintf("ORD_%03d", i)
		if i == totalOrders {
			orderNo = "ORD_PENDING"
		}
		require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
			"id": 10000 + i, "buyer_id": 701, "buyer_dept_id": 8, "account_id": 20000 + i,
			"request_id": fmt.Sprintf("req-page-unit-%06d", i), "request_hash": make([]byte, 32),
			"package_id": 3001, "package_revision": 1, "package_name": "分页档",
			"amount_fen": 100, "currency": channel.CNY, "points": 100,
			"credit_state": "CREDITED", "tenant_id": "shop",
			"create_user": 701, "create_dept": 8, "create_time": now, "update_user": 701, "update_time": now,
		}).Error)
		require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
			"id": 40000 + i, "recharge_id": 10000 + i, "merchant_id": 9201, "channel": channel.Allinpay,
			"merchant_revision": 1, "credential_version": 1, "method": channel.Alipay, "terminal": channel.Desktop,
			"merchant_order_no": orderNo, "channel_trade_no": "TR_" + orderNo, "state": "PAID",
			"paid_at": now, "expires_at": now.Add(15 * time.Minute),
			"tenant_id": "shop", "create_time": now, "update_time": now,
		}).Error)
	}

	adapter := &unitTxAdapter{}
	route := configuration.Route{MerchantID: 9201, Channel: channel.Allinpay}
	err := reconcileTransactions(ctx, session, route, adapter, since)
	require.NoError(t, err)
	require.EqualValues(t, totalOrders, adapter.queried.Load())

	var rows []struct {
		Kind      string
		Reference string
	}
	require.NoError(t, db.Table("blade_commerce_payment_discrepancy").Select("kind, reference").Find(&rows).Error)
	require.Len(t, rows, 1)
	require.Equal(t, "UNMATCHED_PAYMENT", rows[0].Kind)
	require.Equal(t, "ORD_PENDING", rows[0].Reference)
}

// TestDiscrepanciesOrphanFilterSQL 验证受限范围核销查询禁止匹配孤儿差异，列表查询保留已有契约。
func TestDiscrepanciesOrphanFilterSQL(t *testing.T) {
	svc, db := unitSQLiteService(t)
	now := domain.Now()
	limited := database.WithDataScope(
		jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 712, DeptID: 9}),
		database.DataScope{Type: database.DataScopeDept, DeptID: 9},
	)
	ops := database.WithDataScope(
		jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 712, DeptID: 9}),
		database.DataScope{Type: database.DataScopeAll},
	)

	require.NoError(t, db.Table("blade_commerce_payment_discrepancy").Create(map[string]any{
		"id": 8001, "merchant_id": 9301, "channel": channel.WeChat, "payment_id": nil,
		"kind": "UNMATCHED_PAYMENT", "reference": "EXT-ORPHAN-1", "state": "OPEN",
		"resolution": "", "tenant_id": "shop", "create_time": now, "update_user": 0, "update_time": now,
	}).Error)

	// 列表视图保留已有契约（受限部门可见同租户未匹配商户差异）。
	list, err := svc.ListDiscrepancies(limited, &v1.RechargeDiscrepancyListRequest{State: "OPEN"})
	require.NoError(t, err)
	require.Len(t, list.Records, 1)

	// 核销路径按 hasAllDataScope 控制：受限部门不允许命中孤儿差异，全租户范围允许命中。
	session, err := svc.open(limited)
	require.NoError(t, err)
	var rows []discrepancyRow
	require.NoError(t, discrepancies(limited, session, hasAllDataScope(limited)).Find(&rows).Error)
	require.Empty(t, rows)

	allSession, err := svc.open(ops)
	require.NoError(t, err)
	require.NoError(t, discrepancies(ops, allSession, hasAllDataScope(ops)).Find(&rows).Error)
	require.Len(t, rows, 1)
	require.Equal(t, snowflake.ID(8001), rows[0].ID)
}

// TestRecordCreditRetryAndRefundUnknownBackoff 验证首次冻结保留 30s 短重试，后续与退款 UNKNOWN 按耗时渐进退避。
func TestRecordCreditRetryAndRefundUnknownBackoff(t *testing.T) {
	svc, db := unitSQLiteService(t)
	ctx, session := svc.systemSession(context.Background())
	now := domain.Now()
	oldPaidAt := now.Add(-3 * time.Hour)

	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": 1501, "buyer_id": 701, "buyer_dept_id": 8, "account_id": 2501,
		"request_id": "req-backoff-unit-0001", "request_hash": make([]byte, 32),
		"package_id": 3501, "package_revision": 1, "package_name": "退避档",
		"amount_fen": 100, "currency": channel.CNY, "points": 100,
		"credit_state": "PENDING", "credit_failure_code": "", "next_credit_at": now.Add(-time.Second),
		"tenant_id": "shop", "create_user": 701, "create_dept": 8, "create_time": oldPaidAt, "update_user": 701, "update_time": now,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
		"id": 4501, "recharge_id": 1501, "merchant_id": 9501, "channel": channel.WeChat,
		"merchant_revision": 1, "credential_version": 1, "method": channel.WeChat, "terminal": channel.Desktop,
		"merchant_order_no": "ORD4501", "channel_trade_no": "TR4501", "state": "PAID",
		"paid_at": oldPaidAt, "expires_at": oldPaidAt.Add(15 * time.Minute),
		"tenant_id": "shop", "create_time": oldPaidAt, "update_time": now,
	}).Error)

	// 首次遇到 ACCOUNT_FROZEN：保留 30s 短退避。
	recordCreditRetry(ctx, session, 1501, domain.Fail(xerr.CommerceAccountFrozen))
	var nextCredit time.Time
	var failureCode string
	require.NoError(t, db.Table("blade_commerce_recharge_order").Where("id = 1501").Pluck("next_credit_at", &nextCredit).Error)
	require.NoError(t, db.Table("blade_commerce_recharge_order").Where("id = 1501").Pluck("credit_failure_code", &failureCode).Error)
	require.Equal(t, "ACCOUNT_FROZEN", failureCode)
	require.WithinDuration(t, now.Add(creditRetryDelay), nextCredit, 5*time.Second)

	// 再次失败（已非首次，且距支付超过 2 小时）：退避至 30m。
	require.NoError(t, db.Table("blade_commerce_recharge_order").Where("id = 1501").Update("next_credit_at", now.Add(-time.Second)).Error)
	recordCreditRetry(ctx, session, 1501, domain.Fail(xerr.CommerceAccountFrozen))
	require.NoError(t, db.Table("blade_commerce_recharge_order").Where("id = 1501").Pluck("next_credit_at", &nextCredit).Error)
	require.WithinDuration(t, now.Add(30*time.Minute), nextCredit, 5*time.Second)

	// 退款 UNKNOWN 超过 24 小时：按 1h 退避更新 next_check_at（仅持有租约时推进）。
	lease := now.Add(checkLeaseDuration)
	oldCreate := now.Add(-25 * time.Hour)
	require.NoError(t, db.Table("blade_commerce_payment_refund").Create(map[string]any{
		"id": 5501, "payment_id": 4501, "merchant_id": 9501,
		"request_id": "ref-backoff-unit-0001", "reason": "退避测试",
		"merchant_refund_no": "R5501", "state": "PENDING", "next_check_at": lease,
		"tenant_id": "shop", "create_user": 1, "create_time": oldCreate, "update_user": 1, "update_time": now,
	}).Error)
	require.NoError(t, markRefundUnknown(session, 5501, lease, oldCreate))
	var refundNext time.Time
	var refundState string
	require.NoError(t, db.Table("blade_commerce_payment_refund").Where("id = 5501").Pluck("next_check_at", &refundNext).Error)
	require.NoError(t, db.Table("blade_commerce_payment_refund").Where("id = 5501").Pluck("state", &refundState).Error)
	require.Equal(t, "UNKNOWN", refundState)
	require.WithinDuration(t, now.Add(time.Hour), refundNext, 5*time.Second)
}

// TestWorkerRunGracefulShutdown 验证拆分后的三条独立 Worker 通道可在上下文取消时协调优雅退出。
func TestWorkerRunGracefulShutdown(t *testing.T) {
	svc, _ := unitSQLiteService(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		svc.Run(ctx)
		close(done)
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Service.Run 未在上下文取消后及时退出")
	}
}

// TestCalculateCustomQuote 验证纯整数计价、小数元/整数元边界、多档位最高加赠比例交叉乘法与大额防溢出。
func TestCalculateCustomQuote(t *testing.T) {
	assertBizCode := func(err error, code int) {
		t.Helper()
		var ce *xerr.CodeError
		require.ErrorAs(t, err, &ce)
		require.Equal(t, code, ce.Code)
	}

	// 策略未启用或为空返回 CommerceSaleChanged。
	_, err := CalculateCustomQuote(5000, nil, nil)
	assertBizCode(err, xerr.CommerceSaleChanged)
	_, err = CalculateCustomQuote(5000, &v1.CustomRechargePolicy{Enabled: false, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "50000"}, nil)
	assertBizCode(err, xerr.CommerceSaleChanged)

	policy := &v1.CustomRechargePolicy{
		Enabled: true, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "500000",
		IntegerYuanOnly: true, ApplyTierBonus: true, Revision: "1",
	}
	// 越界与非整数元校验。
	for _, amt := range []int64{0, -100, 400, 500001, 550} {
		_, err := CalculateCustomQuote(amt, policy, nil)
		assertBizCode(err, xerr.RequestParamError)
	}

	// 允许小数元时按固定 1:1 比例计价（199 分 -> 199 积分），忽略历史浮动 points_per_yuan。
	fracPolicy := &v1.CustomRechargePolicy{
		Enabled: true, PointsPerYuan: "1", MinAmountFen: "100", MaxAmountFen: "50000",
		IntegerYuanOnly: false, ApplyTierBonus: false, Revision: "1",
	}
	q, err := CalculateCustomQuote(199, fracPolicy, nil)
	require.NoError(t, err)
	require.Equal(t, CustomQuote{BasePoints: 199, BonusPoints: 0, TotalPoints: 199}, q)

	// 多档位满额阶梯加赠：命中最高比例（即使更高门槛档位加赠率更低）。
	pkgs := []*v1.RechargePackage{
		{Id: "1", AmountFen: "5000", Points: "5500", Enabled: true},   // +10% (500/5000)
		{Id: "2", AmountFen: "10000", Points: "12000", Enabled: true}, // +20% (2000/10000)
		{Id: "3", AmountFen: "20000", Points: "23000", Enabled: true}, // +15% (3000/20000)
		{Id: "4", AmountFen: "5000", Points: "9000", Enabled: false},  // 已停用，必须忽略
		{Id: "5", AmountFen: "30000", Points: "60000", Enabled: true}, // 未达门槛
		{Id: "6", AmountFen: "1000", Points: "900", Enabled: true},    // 低于基准无加赠，忽略
	}
	// 金额 ¥40：未达任何加赠档位。
	q, err = CalculateCustomQuote(4000, policy, pkgs)
	require.NoError(t, err)
	require.Equal(t, CustomQuote{BasePoints: 4000, BonusPoints: 0, TotalPoints: 4000}, q)

	// 金额 ¥50：命中 +10%。
	q, err = CalculateCustomQuote(5000, policy, pkgs)
	require.NoError(t, err)
	require.Equal(t, CustomQuote{BasePoints: 5000, BonusPoints: 500, TotalPoints: 5500}, q)

	// 金额 ¥250：同时满足 ¥50(+10%)、¥100(+20%)、¥200(+15%)，命中最高比例 +20%。
	q, err = CalculateCustomQuote(25000, policy, pkgs)
	require.NoError(t, err)
	require.Equal(t, CustomQuote{BasePoints: 25000, BonusPoints: 5000, TotalPoints: 30000}, q)

	// 关闭满额加赠后不附加 bonus。
	noBonusPolicy := &v1.CustomRechargePolicy{
		Enabled: true, PointsPerYuan: "100", MinAmountFen: "500", MaxAmountFen: "500000",
		IntegerYuanOnly: true, ApplyTierBonus: false, Revision: "1",
	}
	q, err = CalculateCustomQuote(25000, noBonusPolicy, pkgs)
	require.NoError(t, err)
	require.Equal(t, CustomQuote{BasePoints: 25000, BonusPoints: 0, TotalPoints: 25000}, q)

	// 极近分数比较（1/3 vs 3334/10000）：交叉乘法无浮点误差。
	closePkgs := []*v1.RechargePackage{
		{Id: "11", AmountFen: "300", Points: "400", Enabled: true},     // 1/3 = 33.3333...%
		{Id: "12", AmountFen: "10000", Points: "13334", Enabled: true}, // 3334/10000 = 33.34%
	}
	q, err = CalculateCustomQuote(10000, policy, closePkgs)
	require.NoError(t, err)
	require.Equal(t, CustomQuote{BasePoints: 10000, BonusPoints: 3334, TotalPoints: 13334}, q)

	// 大额防 int64 溢出与 maxCustomTotalPoints 边界拦截（固定 1:1 比例，100_000_000 分 -> 100_000_000 基础积分）。
	bigPolicy := &v1.CustomRechargePolicy{
		Enabled: true, PointsPerYuan: "10000000", MinAmountFen: "100", MaxAmountFen: "100000000",
		IntegerYuanOnly: true, ApplyTierBonus: true, Revision: "1",
	}
	q, err = CalculateCustomQuote(100_000_000, bigPolicy, []*v1.RechargePackage{
		{Id: "21", AmountFen: "100", Points: "150", Enabled: true}, // +50%
	})
	require.NoError(t, err)
	require.Equal(t, CustomQuote{BasePoints: 100_000_000, BonusPoints: 50_000_000, TotalPoints: 150_000_000}, q)

	// 超过 maxCustomTotalPoints (10^16) 拒绝。
	_, err = CalculateCustomQuote(100_000_000, bigPolicy, []*v1.RechargePackage{
		{Id: "22", AmountFen: "100", Points: "10000000000000000", Enabled: true},
	})
	assertBizCode(err, xerr.RequestParamError)
}

// TestFlagStalledExcludesReviewAndTerminalStates 验证对账滞留扫描显式仅扫描执行态，排除 PENDING_REVIEW/REJECTED/CANCELLED。
func TestFlagStalledExcludesReviewAndTerminalStates(t *testing.T) {
	svc, db := unitSQLiteService(t)
	now := domain.Now()
	old := now.Add(-3 * time.Hour)
	ctx := t.Context()
	_, session := svc.systemSession(ctx)

	require.NoError(t, db.Table("blade_commerce_payment_merchant").Create(map[string]any{
		"id": 9101, "channel": channel.WeChat, "merchant_ref": "mch-stalled", "name": "对账商户",
		"tenant_id": "shop", "create_time": old, "update_time": old,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": 9102, "buyer_id": 1001, "account_id": 2001, "request_id": "stalled-req-0001", "request_hash": []byte{1},
		"package_name": "包", "amount_fen": 100, "points": 100, "credit_state": "CREDITED",
		"tenant_id": "shop", "create_time": old, "update_time": old,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
		"id": 9103, "recharge_id": 9102, "merchant_id": 9101, "channel": channel.WeChat,
		"method": channel.WeChat, "terminal": channel.Desktop, "merchant_order_no": "ORD9103",
		"state": "PAID", "paid_at": old, "expires_at": now, "tenant_id": "shop", "create_time": old, "update_time": old,
	}).Error)

	// 1. 插入超时 3h 的 PENDING_REVIEW / REJECTED / CANCELLED / SUCCEEDED / FAILED 记录，不应产生 REFUND_STALLED。
	for i, st := range []string{"PENDING_REVIEW", "REJECTED", "CANCELLED", "SUCCEEDED", "FAILED"} {
		id := int64(9200 + i)
		row := map[string]any{
			"id": id, "payment_id": 9103, "merchant_id": 9101,
			"request_id": fmt.Sprintf("req-excl-%d", i), "reason": "test",
			"merchant_refund_no": fmt.Sprintf("REXCL%d", i), "state": st,
			"initiator_type": "USER", "hold_mode": "NONE", "revision": 1,
			"tenant_id": "shop", "create_time": old, "update_time": old,
		}
		if st == "SUCCEEDED" {
			row["refunded_at"] = old
		}
		if st == "CANCELLED" {
			row["cancelled_at"] = old
		}
		require.NoError(t, db.Table("blade_commerce_payment_refund").Create(row).Error)
	}
	require.NoError(t, flagStalled(session, now.Add(-time.Hour)))
	var cnt int64
	require.NoError(t, db.Table("blade_commerce_payment_discrepancy").Where("kind = 'REFUND_STALLED'").Count(&cnt).Error)
	require.EqualValues(t, 0, cnt, "PENDING_REVIEW/REJECTED/CANCELLED 不得被 flagStalled 误报")

	// 2. 插入超时 3h 的 PENDING 与 MANUAL_CONFIRM 记录，均必须被 flagStalled 捕获为 REFUND_STALLED。
	require.NoError(t, db.Table("blade_commerce_payment_refund").Create(map[string]any{
		"id": 9301, "payment_id": 9103, "merchant_id": 9101,
		"request_id": "req-stalled-pending", "reason": "test",
		"merchant_refund_no": "RSTALL1", "state": "PENDING",
		"initiator_type": "ADMIN", "hold_mode": "NONE", "revision": 1,
		"tenant_id": "shop", "create_time": old, "update_time": old,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_refund").Create(map[string]any{
		"id": 9302, "payment_id": 9103, "merchant_id": 9101,
		"request_id": "req-stalled-manual", "reason": "test",
		"merchant_refund_no": "RSTALL2", "state": "MANUAL_CONFIRM",
		"failure_code":   "EPAY_MANUAL_CONFIRM_REQUIRED",
		"initiator_type": "ADMIN", "hold_mode": "POINTS", "revision": 2,
		"tenant_id": "shop", "create_time": old, "update_time": old,
	}).Error)
	require.NoError(t, flagStalled(session, now.Add(-time.Hour)))
	require.NoError(t, db.Table("blade_commerce_payment_discrepancy").Where("kind = 'REFUND_STALLED'").Count(&cnt).Error)
	require.EqualValues(t, 2, cnt)
}

type unitReconcileRefundAdapter struct {
	channel.Adapter
	queryRefundCalls int
	fact             channel.Refund
	err              error
}

func (a *unitReconcileRefundAdapter) QueryRefund(_ context.Context, _ channel.RefundRequest) (channel.Refund, error) {
	a.queryRefundCalls++
	return a.fact, a.err
}

// TestReconcileRefundFactsSkipsUnsupportedChannels 验证对账跳过不支持查退的 EPAY V1，并对 EPAY_V2 正常核对退款事实。
func TestReconcileRefundFactsSkipsUnsupportedChannels(t *testing.T) {
	svc, db := unitSQLiteService(t)
	now := domain.Now()
	_, session := svc.systemSession(t.Context())

	seed := func(merchantID, rechargeID, paymentID, refundID int64, provider, orderNo, refundNo, channelRefundNo string) {
		require.NoError(t, db.Table("blade_commerce_payment_merchant").Create(map[string]any{
			"id": merchantID, "channel": provider, "merchant_ref": fmt.Sprintf("pid-%d", merchantID), "name": provider,
			"tenant_id": "shop", "create_time": now, "update_time": now,
		}).Error)
		require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
			"id": rechargeID, "buyer_id": 1001, "account_id": 2001, "request_id": "rec-" + orderNo, "request_hash": []byte{1},
			"package_name": "包", "amount_fen": 500, "points": 500, "credit_state": "CREDITED",
			"tenant_id": "shop", "create_time": now, "update_time": now,
		}).Error)
		require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
			"id": paymentID, "recharge_id": rechargeID, "merchant_id": merchantID, "channel": provider,
			"method": channel.Alipay, "terminal": channel.Desktop, "merchant_order_no": orderNo,
			"channel_trade_no": "T" + orderNo, "state": "PAID", "paid_at": now, "expires_at": now.Add(time.Hour),
			"tenant_id": "shop", "create_time": now, "update_time": now,
		}).Error)
		require.NoError(t, db.Table("blade_commerce_payment_refund").Create(map[string]any{
			"id": refundID, "payment_id": paymentID, "merchant_id": merchantID,
			"request_id": "rrec-" + refundNo, "reason": "对账验证",
			"merchant_refund_no": refundNo, "channel_refund_no": channelRefundNo,
			"state": "SUCCEEDED", "refunded_at": now, "initiator_type": "ADMIN", "hold_mode": "POINTS",
			"revision": 2, "tenant_id": "shop", "create_time": now, "update_time": now,
		}).Error)
	}

	seed(9401, 9402, 9403, 9404, channel.Epay, "ORDV1", "RV1", "")
	v1Adapter := &unitReconcileRefundAdapter{err: channel.ErrUnsupported}
	err := reconcileRefundFacts(t.Context(), session, configuration.Route{
		MerchantID: 9401, Channel: channel.Epay,
	}, v1Adapter, now.Add(-time.Hour))
	require.NoError(t, err)
	require.Zero(t, v1Adapter.queryRefundCalls, "EPAY V1 不支持 QueryRefund，对账必须直接跳过而非误报异常")

	seed(9501, 9502, 9503, 9504, channel.EpayV2, "ORDV2", "RV2", "V2RF999")
	v2Adapter := &unitReconcileRefundAdapter{
		fact: channel.Refund{
			OrderNo: "ORDV2", TradeNo: "TORDV2", RefundNo: "RV2", ChannelNumber: "V2RF999",
			AmountFen: 500, Currency: channel.CNY, State: channel.RefundSucceeded, RefundedAt: now,
		},
	}
	err = reconcileRefundFacts(t.Context(), session, configuration.Route{
		MerchantID: 9501, Channel: channel.EpayV2,
	}, v2Adapter, now.Add(-time.Hour))
	require.NoError(t, err)
	require.Equal(t, 1, v2Adapter.queryRefundCalls)
	var discCount int64
	require.NoError(t, db.Table("blade_commerce_payment_discrepancy").Count(&discCount).Error)
	require.Zero(t, discCount)
}

// TestManualConfirmViewAndUserSanitization 验证运营视图完整透出 MANUAL_CONFIRM 与结案留痕，而买家视图脱敏为 PENDING。
func TestManualConfirmViewAndUserSanitization(t *testing.T) {
	now := domain.Now()
	resolver := snowflake.ID(901)
	row := refundRow{
		ID: 8801, PaymentID: 8802, MerchantID: 8803,
		RequestID: "req_manual_view_01", Reason: "误充",
		State: "MANUAL_CONFIRM", FailureCode: "EPAY_MANUAL_CONFIRM_REQUIRED",
		MerchantRefundNo: "R8801", InitiatorType: "USER", HoldMode: "POINTS",
		Revision: 3, ReviewNote: "初审通过",
		ManualResolvedBy: &resolver, ManualResolvedAt: &now, ManualResolutionNote: "已查易支付后台确认到账",
		CreateTime: now,
	}
	ord := orderRow{ID: 8800, AmountFen: 1000, Points: 1000}
	adminView := row.view(ord)
	require.Equal(t, "MANUAL_CONFIRM", adminView.State)
	require.Equal(t, "EPAY_MANUAL_CONFIRM_REQUIRED", adminView.FailureCode)
	require.Equal(t, "901", adminView.ManualResolvedBy)
	require.NotEmpty(t, adminView.ManualResolvedAt)
	require.Equal(t, "已查易支付后台确认到账", adminView.ManualResolutionNote)

	ticket := row.userTicket()
	require.Equal(t, "PENDING", ticket.State, "面向买家必须将 MANUAL_CONFIRM 脱敏为 PENDING")
	require.Equal(t, "初审通过", ticket.ReviewNote)
}
