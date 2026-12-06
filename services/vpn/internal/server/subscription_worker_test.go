// Package server 验证 VPN 后台订阅与流量 Worker 的脱敏结构化错误日志与 worked 上报语义。
package server

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/vpn/internal/marzban"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/callbacks"
	"gorm.io/gorm/clause"
	gormlogger "gorm.io/gorm/logger"
	"gorm.io/gorm/schema"
)

const (
	vpnTestSecretPassword = "MarzbanAdminPass!9876"
	vpnTestSecretToken    = "Bearer eyJhbGciOiJIUzI1NiJ9.TOP_SECRET_JWT_PAYLOAD"
	vpnTestSecretSubLink  = "vless://550e8400-e29b-41d4-a716-446655440000@panel.internal:443#secret-sub"
	vpnTestSecretBody     = `{"access_token":"raw-panel-token-xyz","subscription_url":"https://panel.internal/sub/secret123"}`
)

type vpnUnitSQLStateErr struct {
	state string
	msg   string
}

func (e vpnUnitSQLStateErr) Error() string    { return e.msg }
func (e vpnUnitSQLStateErr) SQLState() string { return e.state }

type vpnUnitNetErr struct {
	timeout bool
	msg     string
}

func (e vpnUnitNetErr) Error() string   { return e.msg }
func (e vpnUnitNetErr) Timeout() bool   { return e.timeout }
func (e vpnUnitNetErr) Temporary() bool { return false }

func captureVPNLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := logx.Reset()
	logx.SetWriter(logx.NewWriter(&buf))
	t.Cleanup(func() {
		logx.SetWriter(prev)
	})
	return &buf
}

func assertNoVPNSecrets(t *testing.T, logged string) {
	t.Helper()
	for _, secret := range []string{
		vpnTestSecretPassword,
		vpnTestSecretToken,
		"TOP_SECRET_JWT_PAYLOAD",
		vpnTestSecretSubLink,
		"550e8400-e29b-41d4-a716-446655440000",
		"raw-panel-token-xyz",
		"sub/secret123",
	} {
		require.NotContains(t, logged, secret, "日志泄露了敏感内容: %s", secret)
	}
}

type vpnStubRows struct {
	cols []string
	data [][]driver.Value
	idx  int
}

func (r *vpnStubRows) Columns() []string { return r.cols }
func (r *vpnStubRows) Close() error      { return nil }
func (r *vpnStubRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

type vpnStubSQLHandler struct {
	mu      sync.Mutex
	onQuery func(query string, args []driver.NamedValue) (driver.Rows, error)
	onExec  func(query string, args []driver.NamedValue) (driver.Result, error)
}

type vpnStubConnector struct{ handler *vpnStubSQLHandler }

func (c vpnStubConnector) Connect(context.Context) (driver.Conn, error) {
	return vpnStubConn{handler: c.handler}, nil
}
func (c vpnStubConnector) Driver() driver.Driver { return vpnStubDriver{} }

type vpnStubDriver struct{}

func (vpnStubDriver) Open(string) (driver.Conn, error) { return nil, errors.New("unsupported") }

type vpnStubConn struct{ handler *vpnStubSQLHandler }

func (vpnStubConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unsupported") }
func (vpnStubConn) Close() error                        { return nil }
func (vpnStubConn) Begin() (driver.Tx, error)           { return vpnStubTx{}, nil }
func (vpnStubConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return vpnStubTx{}, nil
}
func (c vpnStubConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.handler.mu.Lock()
	fn := c.handler.onQuery
	c.handler.mu.Unlock()
	if fn != nil {
		return fn(query, args)
	}
	return &vpnStubRows{}, nil
}
func (c vpnStubConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.handler.mu.Lock()
	fn := c.handler.onExec
	c.handler.mu.Unlock()
	if fn != nil {
		return fn(query, args)
	}
	return driver.RowsAffected(0), nil
}

type vpnStubTx struct{}

func (vpnStubTx) Commit() error   { return nil }
func (vpnStubTx) Rollback() error { return nil }

type vpnStubDialector struct{ conn gorm.ConnPool }

func (vpnStubDialector) Name() string { return "stub" }
func (d vpnStubDialector) Initialize(db *gorm.DB) error {
	db.ConnPool = d.conn
	callbacks.RegisterDefaultCallbacks(db, &callbacks.Config{})
	return nil
}
func (vpnStubDialector) Migrator(*gorm.DB) gorm.Migrator { return nil }
func (vpnStubDialector) DataTypeOf(*schema.Field) string { return "" }
func (vpnStubDialector) DefaultValueOf(*schema.Field) clause.Expression {
	return clause.Expr{SQL: "DEFAULT"}
}
func (vpnStubDialector) BindVarTo(writer clause.Writer, _ *gorm.Statement, _ any) {
	_ = writer.WriteByte('?')
}
func (vpnStubDialector) QuoteTo(writer clause.Writer, str string) {
	_, _ = writer.WriteString(str)
}
func (vpnStubDialector) Explain(sqlStr string, _ ...any) string { return sqlStr }

func openVPNStubDB(t *testing.T, handler *vpnStubSQLHandler) *gorm.DB {
	t.Helper()
	sqlDB := sql.OpenDB(vpnStubConnector{handler: handler})
	t.Cleanup(func() { _ = sqlDB.Close() })
	db, err := gorm.Open(vpnStubDialector{conn: sqlDB}, &gorm.Config{
		Logger: gormlogger.Discard,
	})
	require.NoError(t, err)
	return db
}

type stubWorkerPanel struct {
	versionFn func(context.Context) (string, error)
	accountFn func(context.Context, string) (marzban.AccountSnapshot, error)
}

func (p stubWorkerPanel) Version(ctx context.Context) (string, error) {
	if p.versionFn != nil {
		return p.versionFn(ctx)
	}
	return "0.8.4", nil
}
func (p stubWorkerPanel) Account(ctx context.Context, username string) (marzban.AccountSnapshot, error) {
	if p.accountFn != nil {
		return p.accountFn(ctx, username)
	}
	return marzban.AccountSnapshot{}, marzban.ErrNotFound
}
func (stubWorkerPanel) Accounts(context.Context, []string) (map[string]marzban.AccountSnapshot, error) {
	return nil, nil
}
func (stubWorkerPanel) SearchUsernames(context.Context, string, int32) ([]string, *int32, error) {
	return nil, nil, nil
}
func (stubWorkerPanel) AccountUsage(context.Context, string, string) (int64, error) {
	return 0, nil
}

type stubWorkerWriter struct {
	createFn func(context.Context, string, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error)
	findFn   func(context.Context, string, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error)
	changeFn func(context.Context, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error)
}

func (w stubWorkerWriter) CreateAccount(ctx context.Context, username, marker, protocol string, change marzban.AccountChange) (marzban.AccountSnapshot, error) {
	if w.createFn != nil {
		return w.createFn(ctx, username, marker, protocol, change)
	}
	return marzban.AccountSnapshot{}, marzban.ErrUnavailable
}
func (w stubWorkerWriter) FindCreatedAccount(ctx context.Context, username, marker, protocol string, change marzban.AccountChange) (marzban.AccountSnapshot, error) {
	if w.findFn != nil {
		return w.findFn(ctx, username, marker, protocol, change)
	}
	return marzban.AccountSnapshot{}, marzban.ErrUnavailable
}
func (w stubWorkerWriter) ChangeAccount(ctx context.Context, username, createdAt string, change marzban.AccountChange) (marzban.AccountSnapshot, error) {
	if w.changeFn != nil {
		return w.changeFn(ctx, username, createdAt, change)
	}
	return marzban.AccountSnapshot{}, marzban.ErrUnavailable
}

// TestVPNWorkerErrorCategorySanitization 验证 VPN 后台错误分类归并准确且绝不透传敏感凭据或订阅秘钥。
func TestVPNWorkerErrorCategorySanitization(t *testing.T) {
	require.Equal(t, "none", vpnWorkerErrorCategory(nil))
	require.Equal(t, "context_deadline_exceeded", vpnWorkerErrorCategory(fmt.Errorf("pass=%s: %w", vpnTestSecretPassword, context.DeadlineExceeded)))
	require.Equal(t, "context_canceled", vpnWorkerErrorCategory(context.Canceled))
	require.Equal(t, "panel_authentication", vpnWorkerErrorCategory(fmt.Errorf("header=%s: %w", vpnTestSecretToken, marzban.ErrAuthentication)))
	require.Equal(t, "panel_unavailable", vpnWorkerErrorCategory(marzban.ErrUnavailable))
	require.Equal(t, "panel_response", vpnWorkerErrorCategory(marzban.ErrResponse))
	require.Equal(t, "panel_not_found", vpnWorkerErrorCategory(marzban.ErrNotFound))
	require.Equal(t, "panel_unsafe_change", vpnWorkerErrorCategory(marzban.ErrUnsafeChange))
	require.Equal(t, "panel_write_rejected", vpnWorkerErrorCategory(marzban.ErrWriteRejected))
	require.Equal(t, "panel_write_not_sent", vpnWorkerErrorCategory(marzban.ErrWriteNotSent))
	require.Equal(t, "panel_write_conflict", vpnWorkerErrorCategory(marzban.ErrWriteConflict))
	require.Equal(t, "db_not_found", vpnWorkerErrorCategory(gorm.ErrRecordNotFound))
	require.Equal(t, "db_duplicate_key", vpnWorkerErrorCategory(vpnUnitSQLStateErr{state: "23505", msg: vpnTestSecretSubLink}))
	require.Equal(t, "db_deadlock", vpnWorkerErrorCategory(vpnUnitSQLStateErr{state: "40P01", msg: vpnTestSecretBody}))
	require.Equal(t, "db_sqlstate_57P01", vpnWorkerErrorCategory(vpnUnitSQLStateErr{state: "57P01", msg: vpnTestSecretPassword}))
	require.Equal(t, "db_error", vpnWorkerErrorCategory(vpnUnitSQLStateErr{state: "bad!", msg: vpnTestSecretToken}))
	require.Equal(t, "grpc_unavailable", vpnWorkerErrorCategory(status.Error(codes.Unavailable, vpnTestSecretPassword)))
	require.Equal(t, "network_timeout", vpnWorkerErrorCategory(vpnUnitNetErr{timeout: true, msg: vpnTestSecretSubLink}))
	require.Equal(t, "network_error", vpnWorkerErrorCategory(vpnUnitNetErr{timeout: false, msg: vpnTestSecretBody}))

	rawSecretErr := errors.New("raw error " + vpnTestSecretPassword + " " + vpnTestSecretToken + " " + vpnTestSecretSubLink + " " + vpnTestSecretBody)
	cat := vpnWorkerErrorCategory(rawSecretErr)
	require.Equal(t, "internal_error", cat)
	assertNoVPNSecrets(t, cat)
}

// TestVPNWorkerDBScanAndClaimErrorsLogSanitized 验证到期扫描与租约认领失败输出脱敏结构化错误日志。
func TestVPNWorkerDBScanAndClaimErrorsLogSanitized(t *testing.T) {
	sensitiveDBErr := vpnUnitSQLStateErr{
		state: "57P01",
		msg:   "pq: password=" + vpnTestSecretPassword + " token=" + vpnTestSecretToken + " sub=" + vpnTestSecretSubLink,
	}

	t.Run("订阅到期扫描失败", func(t *testing.T) {
		logs := captureVPNLogs(t)
		db := openVPNStubDB(t, &vpnStubSQLHandler{
			onQuery: func(string, []driver.NamedValue) (driver.Rows, error) {
				return nil, sensitiveDBErr
			},
		})
		s := New(nil, nil, db)
		worked, err := s.processDueSubscriptions(context.Background())
		require.Error(t, err)
		require.False(t, worked)
		logged := logs.String()
		require.Contains(t, logged, `"stage":"scan_due_subscriptions"`)
		require.Contains(t, logged, `"reason":"db_sqlstate_57P01"`)
		assertNoVPNSecrets(t, logged)
	})

	t.Run("订阅租约认领失败", func(t *testing.T) {
		logs := captureVPNLogs(t)
		db := openVPNStubDB(t, &vpnStubSQLHandler{
			onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
				if strings.Contains(query, "status BETWEEN") {
					return &vpnStubRows{
						cols: []string{"id", "tenant_id", "status"},
						data: [][]driver.Value{{int64(7001), "shop", int64(subscriptionQueued)}},
					}, nil
				}
				return &vpnStubRows{cols: []string{"id", "tenant_id"}}, nil
			},
			onExec: func(string, []driver.NamedValue) (driver.Result, error) {
				return nil, sensitiveDBErr
			},
		})
		s := New(nil, nil, db)
		worked, err := s.processDueSubscriptions(context.Background())
		require.Error(t, err)
		require.False(t, worked)
		logged := logs.String()
		require.Contains(t, logged, `"subscription_id":"7001"`)
		require.Contains(t, logged, `"tenant_id":"shop"`)
		require.Contains(t, logged, `"stage":"claim_subscription"`)
		require.Contains(t, logged, `"reason":"db_sqlstate_57P01"`)
		assertNoVPNSecrets(t, logged)
	})

	t.Run("流量周期扫描与认领失败", func(t *testing.T) {
		logs := captureVPNLogs(t)
		db := openVPNStubDB(t, &vpnStubSQLHandler{
			onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
				if strings.Contains(query, "traffic_next_attempt") {
					return nil, sensitiveDBErr
				}
				return &vpnStubRows{cols: []string{"id", "tenant_id", "status"}}, nil
			},
		})
		s := New(nil, nil, db)
		worked, err := s.processDueSubscriptions(context.Background())
		require.Error(t, err)
		require.False(t, worked)
		logged := logs.String()
		require.Contains(t, logged, `"stage":"scan_due_traffic"`)
		require.Contains(t, logged, `"reason":"db_sqlstate_57P01"`)
		assertNoVPNSecrets(t, logged)

		logs.Reset()
		dbClaimFail := openVPNStubDB(t, &vpnStubSQLHandler{
			onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
				if strings.Contains(query, "traffic_next_attempt") {
					return &vpnStubRows{
						cols: []string{"id", "tenant_id"},
						data: [][]driver.Value{{int64(7002), "shop"}},
					}, nil
				}
				return &vpnStubRows{cols: []string{"id", "tenant_id", "status"}}, nil
			},
			onExec: func(string, []driver.NamedValue) (driver.Result, error) {
				return nil, sensitiveDBErr
			},
		})
		s2 := New(nil, nil, dbClaimFail)
		worked, err = s2.processDueSubscriptions(context.Background())
		require.Error(t, err)
		require.False(t, worked)
		logged = logs.String()
		require.Contains(t, logged, `"subscription_id":"7002"`)
		require.Contains(t, logged, `"tenant_id":"shop"`)
		require.Contains(t, logged, `"stage":"claim_traffic"`)
		require.Contains(t, logged, `"reason":"db_sqlstate_57P01"`)
		assertNoVPNSecrets(t, logged)
	})
}

// TestVPNWorkerPanelAndConfirmFailuresLogSanitized 验证面板调用与确认事务失败均输出脱敏结构化日志且正确上报 worked。
func TestVPNWorkerPanelAndConfirmFailuresLogSanitized(t *testing.T) {
	sensitivePanelErr := func(sentinel error) error {
		return fmt.Errorf("panel error password=%s auth=%s body=%s link=%s: %w",
			vpnTestSecretPassword, vpnTestSecretToken, vpnTestSecretBody, vpnTestSecretSubLink, sentinel)
	}
	now := time.Now().UTC()
	remoteCreated := now.Add(-time.Minute).Format(time.RFC3339Nano)

	makeRowHandler := func(subID int64, st int16, failConfirmTx bool) *vpnStubSQLHandler {
		return &vpnStubSQLHandler{
			onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "status BETWEEN"):
					return &vpnStubRows{
						cols: []string{"id", "tenant_id", "status"},
						data: [][]driver.Value{{subID, "shop", int64(st)}},
					}, nil
				case strings.Contains(query, "traffic_next_attempt"):
					return &vpnStubRows{cols: []string{"id", "tenant_id"}}, nil
				case strings.Contains(query, "lease_token"):
					return &vpnStubRows{
						cols: []string{
							"id", "tenant_id", "panel_key", "panel_id", "protocol",
							"creation_marker", "remote_created_at", "duration_days", "quota_bytes",
							"provisional_expiry", "expires_at", "owner_user_id", "status", "lease_token",
						},
						data: [][]driver.Value{{
							subID, "shop", panelKey, int64(0), "vless",
							"marker-1", remoteCreated, int64(30), int64(1024),
							now.Add(24 * time.Hour).Unix(), now.Add(30 * 24 * time.Hour).Unix(), int64(22), int64(st), int64(1),
						}},
					}, nil
				default:
					return &vpnStubRows{}, nil
				}
			},
			onExec: func(query string, _ []driver.NamedValue) (driver.Result, error) {
				if failConfirmTx && strings.Contains(query, "pg_advisory_xact_lock") {
					return nil, vpnUnitSQLStateErr{state: "40P01", msg: "deadlock " + vpnTestSecretPassword}
				}
				return driver.RowsAffected(1), nil
			},
		}
	}

	t.Run("operationPanel不可用与writer为空", func(t *testing.T) {
		logs := captureVPNLogs(t)
		s := New(nil, nil, openVPNStubDB(t, makeRowHandler(8001, subscriptionQueued, false)))
		worked, err := s.processDueSubscriptions(context.Background())
		require.Error(t, err)
		require.True(t, worked)
		logged := logs.String()
		require.Contains(t, logged, `"subscription_id":"8001"`)
		require.Contains(t, logged, `"tenant_id":"shop"`)
		require.Contains(t, logged, `"panel_key":"hk"`)
		require.Contains(t, logged, `"stage":"operation_panel"`)
		require.Contains(t, logged, `"reason":"panel_unavailable"`)

		logs.Reset()
		sNoWriter := New(nil, stubWorkerPanel{}, openVPNStubDB(t, makeRowHandler(8002, subscriptionQueued, false)))
		worked, err = sNoWriter.processDueSubscriptions(context.Background())
		require.Error(t, err)
		require.True(t, worked)
		logged = logs.String()
		require.Contains(t, logged, `"subscription_id":"8002"`)
		require.Contains(t, logged, `"stage":"operation_panel"`)
		require.Contains(t, logged, `"reason":"writer_unavailable"`)
	})

	t.Run("面板Version失败脱敏", func(t *testing.T) {
		logs := captureVPNLogs(t)
		panel := stubWorkerPanel{
			versionFn: func(context.Context) (string, error) {
				return "", sensitivePanelErr(marzban.ErrAuthentication)
			},
		}
		s := New(nil, panel, openVPNStubDB(t, makeRowHandler(8003, subscriptionQueued, false)))
		s.EnableAccountManagement(stubWorkerWriter{}, "vless")
		worked, err := s.processDueSubscriptions(context.Background())
		require.Error(t, err)
		require.True(t, worked)
		logged := logs.String()
		require.Contains(t, logged, `"subscription_id":"8003"`)
		require.Contains(t, logged, `"panel_key":"hk"`)
		require.Contains(t, logged, `"stage":"panel_version"`)
		require.Contains(t, logged, `"reason":"panel_authentication"`)
		assertNoVPNSecrets(t, logged)
	})

	t.Run("面板CreateAccount失败脱敏", func(t *testing.T) {
		logs := captureVPNLogs(t)
		writer := stubWorkerWriter{
			createFn: func(context.Context, string, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error) {
				return marzban.AccountSnapshot{}, sensitivePanelErr(marzban.ErrWriteNotSent)
			},
		}
		s := New(nil, stubWorkerPanel{}, openVPNStubDB(t, makeRowHandler(8004, subscriptionQueued, false)))
		s.EnableAccountManagement(writer, "vless")
		worked, err := s.processDueSubscriptions(context.Background())
		require.Error(t, err)
		require.True(t, worked)
		logged := logs.String()
		require.Contains(t, logged, `"subscription_id":"8004"`)
		require.Contains(t, logged, `"stage":"panel_create_account"`)
		require.Contains(t, logged, `"reason":"panel_write_not_sent"`)
		assertNoVPNSecrets(t, logged)
	})

	t.Run("面板FindCreatedAccount失败脱敏", func(t *testing.T) {
		logs := captureVPNLogs(t)
		writer := stubWorkerWriter{
			findFn: func(context.Context, string, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error) {
				return marzban.AccountSnapshot{}, sensitivePanelErr(marzban.ErrResponse)
			},
		}
		s := New(nil, stubWorkerPanel{}, openVPNStubDB(t, makeRowHandler(8005, subscriptionUncertain, false)))
		s.EnableAccountManagement(writer, "vless")
		worked, err := s.processDueSubscriptions(context.Background())
		require.Error(t, err)
		require.True(t, worked)
		logged := logs.String()
		require.Contains(t, logged, `"subscription_id":"8005"`)
		require.Contains(t, logged, `"stage":"panel_find_created_account"`)
		require.Contains(t, logged, `"reason":"panel_response"`)
		assertNoVPNSecrets(t, logged)
	})

	t.Run("确认阶段ChangeAccount与事务落盘失败脱敏", func(t *testing.T) {
		logs := captureVPNLogs(t)
		mismatchExpiry := now.Add(time.Hour).Unix()
		writerChangeFail := stubWorkerWriter{
			findFn: func(context.Context, string, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error) {
				return marzban.AccountSnapshot{CreatedAt: remoteCreated, ExpiresAt: &mismatchExpiry}, nil
			},
			changeFn: func(context.Context, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error) {
				return marzban.AccountSnapshot{}, sensitivePanelErr(marzban.ErrUnavailable)
			},
		}
		s := New(nil, stubWorkerPanel{}, openVPNStubDB(t, makeRowHandler(8006, subscriptionConfirming, false)))
		s.EnableAccountManagement(writerChangeFail, "vless")
		worked, err := s.processDueSubscriptions(context.Background())
		require.Error(t, err)
		require.True(t, worked)
		logged := logs.String()
		require.Contains(t, logged, `"subscription_id":"8006"`)
		require.Contains(t, logged, `"stage":"confirm_change_account"`)
		require.Contains(t, logged, `"reason":"panel_unavailable"`)
		assertNoVPNSecrets(t, logged)

		logs.Reset()
		matchedExpiry := now.Add(30 * 24 * time.Hour).Unix()
		writerConfirmOK := stubWorkerWriter{
			findFn: func(context.Context, string, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error) {
				return marzban.AccountSnapshot{CreatedAt: remoteCreated, ExpiresAt: &matchedExpiry}, nil
			},
		}
		sTxFail := New(nil, stubWorkerPanel{}, openVPNStubDB(t, makeRowHandler(8007, subscriptionConfirming, true)))
		sTxFail.EnableAccountManagement(writerConfirmOK, "vless")
		worked, err = sTxFail.processDueSubscriptions(context.Background())
		require.Error(t, err)
		require.True(t, worked)
		logged = logs.String()
		require.Contains(t, logged, `"subscription_id":"8007"`)
		require.Contains(t, logged, `"stage":"confirm_transaction"`)
		require.Contains(t, logged, `"reason":"db_deadlock"`)
		assertNoVPNSecrets(t, logged)
	})

	t.Run("空队列不报错且worked为false，命中流量任务时worked为true", func(t *testing.T) {
		logs := captureVPNLogs(t)
		emptyDB := openVPNStubDB(t, &vpnStubSQLHandler{})
		s := New(nil, stubWorkerPanel{}, emptyDB)
		worked, err := s.processDueSubscriptions(context.Background())
		require.NoError(t, err)
		require.False(t, worked)
		require.Empty(t, logs.String())

		// 仅有流量周期任务到期（订阅队列为空），且已过有效期直接更新为 trafficElapsed。
		expiredAt := now.Add(-time.Hour).Unix()
		trafficDB := openVPNStubDB(t, &vpnStubSQLHandler{
			onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "traffic_next_attempt"):
					return &vpnStubRows{
						cols: []string{"id", "tenant_id"},
						data: [][]driver.Value{{int64(9001), "shop"}},
					}, nil
				case strings.Contains(query, "lease_token"):
					return &vpnStubRows{
						cols: []string{"id", "tenant_id", "panel_key", "traffic_state", "expires_at", "lease_token"},
						data: [][]driver.Value{{int64(9001), "shop", panelKey, int64(trafficPending), expiredAt, int64(1)}},
					}, nil
				default:
					return &vpnStubRows{cols: []string{"id", "tenant_id", "status"}}, nil
				}
			},
			onExec: func(string, []driver.NamedValue) (driver.Result, error) {
				return driver.RowsAffected(1), nil
			},
		})
		sTraffic := New(nil, stubWorkerPanel{}, trafficDB)
		worked, err = sTraffic.processDueSubscriptions(context.Background())
		require.NoError(t, err)
		require.True(t, worked)
		require.Empty(t, logs.String())
	})
}

// TestVPNTrafficPeriodChangeAccountFailureRedacted 验证流量周期切换调用面板 Account/ChangeAccount 失败输出脱敏日志。
func TestVPNTrafficPeriodChangeAccountFailureRedacted(t *testing.T) {
	logs := captureVPNLogs(t)
	now := time.Now().UTC()
	futureExpiry := now.Add(24 * time.Hour).Unix()
	used := int64(100)
	quotaMismatch := int64(50)
	remoteCreated := now.Add(-time.Hour).Format(time.RFC3339Nano)
	accountID := snowflake.ID(9100)

	db := openVPNStubDB(t, &vpnStubSQLHandler{
		onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
			switch {
			case strings.Contains(query, "traffic_next_attempt"):
				return &vpnStubRows{
					cols: []string{"id", "tenant_id"},
					data: [][]driver.Value{{int64(9101), "shop"}},
				}, nil
			case strings.Contains(query, "blade_vpn_account"):
				return &vpnStubRows{
					cols: []string{"id", "panel_key", "username", "remote_created_at", "owner_user_id", "tenant_id", "status"},
					data: [][]driver.Value{{int64(accountID), panelKey, "bladevpn_9100", remoteCreated, int64(22), "shop", int64(1)}},
				}, nil
			case strings.Contains(query, "lease_token"):
				return &vpnStubRows{
					cols: []string{"id", "tenant_id", "panel_key", "vpn_account_id", "owner_user_id", "remote_created_at", "traffic_state", "quota_bytes", "usage_baseline", "expires_at", "lease_token"},
					data: [][]driver.Value{{int64(9101), "shop", panelKey, int64(accountID), int64(22), remoteCreated, int64(trafficPrepared), int64(2048), int64(100), futureExpiry, int64(1)}},
				}, nil
			default:
				return &vpnStubRows{cols: []string{"id", "tenant_id", "status"}}, nil
			}
		},
		onExec: func(string, []driver.NamedValue) (driver.Result, error) {
			return driver.RowsAffected(1), nil
		},
	})

	panel := stubWorkerPanel{
		accountFn: func(context.Context, string) (marzban.AccountSnapshot, error) {
			return marzban.AccountSnapshot{
				Username:      "bladevpn_9100",
				CreatedAt:     remoteCreated,
				Status:        "active",
				UsedBytes:     &used,
				QuotaBytes:    &quotaMismatch,
				ExpiresAt:     &futureExpiry,
				ResetStrategy: "no_reset",
			}, nil
		},
	}
	writer := stubWorkerWriter{
		changeFn: func(context.Context, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error) {
			return marzban.AccountSnapshot{}, fmt.Errorf("secret=%s link=%s: %w", vpnTestSecretPassword, vpnTestSecretSubLink, marzban.ErrResponse)
		},
	}

	s := New(nil, panel, db)
	s.EnableAccountManagement(writer, "vless")
	worked, err := s.processDueSubscriptions(context.Background())
	require.Error(t, err)
	require.True(t, worked)
	logged := logs.String()
	require.Contains(t, logged, `"subscription_id":"9101"`)
	require.Contains(t, logged, `"tenant_id":"shop"`)
	require.Contains(t, logged, `"panel_key":"hk"`)
	require.Contains(t, logged, `"stage":"traffic_change_account"`)
	require.Contains(t, logged, `"reason":"panel_response"`)
	assertNoVPNSecrets(t, logged)
}
