package server

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/marzban"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type sqliteCancelSub struct {
	ID                    snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	TenantID              string
	OrderID               snowflake.ID
	OwnerUserID           snowflake.ID
	VPNAccountID          *snowflake.ID
	RenewalSubscriptionID *snowflake.ID
	PanelID               snowflake.ID
	PanelKey              string
	ProductID             snowflake.ID
	PlanID                snowflake.ID
	VersionID             snowflake.ID
	ChangeType            string
	Status                int16
	TrafficState          int16
	TrafficNextAttempt    *time.Time
	NextAttempt           *time.Time
	CancelNextAttempt     *time.Time
	LeaseToken            snowflake.ID
	StartsAt              int64
	ExpiresAt             int64
	ServiceExpiresAt      int64
	CancelState           int16
	CancelledAt           int64
	CancelReason          string
	FailureCode           string
	CreateUser            snowflake.ID
	CreateDept            snowflake.ID
	CreateTime            time.Time
	UpdateUser            snowflake.ID
	UpdateTime            time.Time
	IsDeleted             int16
}

func (sqliteCancelSub) TableName() string { return "blade_vpn_subscription" }

type sqliteCancelAcct struct {
	ID              snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	TenantID        string
	OwnerUserID     snowflake.ID
	PanelKey        string
	Username        string
	RemoteCreatedAt string
	Status          int16
	IsDeleted       int16
}

func (sqliteCancelAcct) TableName() string { return "blade_vpn_account" }

type sqliteCancelOwner struct {
	OwnerUserID snowflake.ID `gorm:"primaryKey;autoIncrement:false"`
	TenantID    string       `gorm:"primaryKey"`
	UpdateTime  time.Time
}

func (sqliteCancelOwner) TableName() string { return "blade_vpn_account_owner" }

// TestCancelBackoffTrackerBoundedAndSteps 验证 Server 实例内退避阶梯 5->10->20->40->60s、成功清理、4096 条容量上限及多实例隔离。
func TestCancelBackoffTrackerBoundedAndSteps(t *testing.T) {
	srv := &Server{}
	other := New(nil, nil, nil)
	id := snowflake.ID(1001)

	expected := []time.Duration{
		5 * time.Second,
		10 * time.Second,
		20 * time.Second,
		40 * time.Second,
		60 * time.Second,
		60 * time.Second,
	}
	for _, want := range expected {
		require.Equal(t, want, srv.recordCancelFailure(id))
	}

	// 不同 Server 实例间退避状态相互独立，不共享全局锁或计数器。
	require.Equal(t, 5*time.Second, other.recordCancelFailure(id))

	srv.clearCancelFailure(id)
	require.Equal(t, 5*time.Second, srv.recordCancelFailure(id), "清除后再次失败必须从 5s 起步")
	require.Equal(t, 10*time.Second, other.recordCancelFailure(id), "清理 srv 不得影响其他 Server 实例的退避计数")

	for i := range maxCancelBackoffEntries + 256 {
		srv.recordCancelFailure(snowflake.ID(2000 + i))
	}
	tracker := srv.cancelBackoffStore()
	tracker.mu.Lock()
	count := len(tracker.entries)
	tracker.mu.Unlock()
	require.Equal(t, maxCancelBackoffEntries, count)
}

type collateStripConnector struct {
	drv driver.Driver
	dsn string
}

func (c collateStripConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := c.drv.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return collateStripConn{Conn: conn}, nil
}

func (c collateStripConnector) Driver() driver.Driver { return c.drv }

type collateStripConn struct{ driver.Conn }

func sanitizePGTestSQL(query string) string {
	if strings.Contains(query, "pg_advisory_xact_lock") {
		return "SELECT 1"
	}
	return strings.ReplaceAll(query, `COLLATE "C"`, "")
}

func (c collateStripConn) Prepare(query string) (driver.Stmt, error) {
	return c.Conn.Prepare(sanitizePGTestSQL(query))
}

func (c collateStripConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	cleaned := sanitizePGTestSQL(query)
	if pc, ok := c.Conn.(driver.ConnPrepareContext); ok {
		return pc.PrepareContext(ctx, cleaned)
	}
	return c.Conn.Prepare(cleaned)
}

func (c collateStripConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if bt, ok := c.Conn.(driver.ConnBeginTx); ok {
		return bt.BeginTx(ctx, opts)
	}
	return c.Conn.Begin() //nolint:staticcheck
}

func openSQLiteCollateCompatDB(t *testing.T, name string) *gorm.DB {
	t.Helper()
	dsn := filepath.Join(t.TempDir(), name)
	probe, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{Logger: gormlogger.Discard})
	require.NoError(t, err)
	probeSQL, err := probe.DB()
	require.NoError(t, err)
	drv := probeSQL.Driver()
	_ = probeSQL.Close()

	wrappedSQL := sql.OpenDB(collateStripConnector{drv: drv, dsn: dsn})
	wrappedSQL.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = wrappedSQL.Close() })

	db, err := gorm.Open(sqlite.Dialector{Conn: wrappedSQL}, &gorm.Config{Logger: gormlogger.Discard})
	require.NoError(t, err)
	return db
}

// TestCancelBackoffDoesNotStarveHealthyCancellations 验证 Marzban 持续报错时失败取消按退避间隔重试且不阻塞后续可取消订单。
func TestCancelBackoffDoesNotStarveHealthyCancellations(t *testing.T) {
	db := openSQLiteCollateCompatDB(t, "cancel_backoff.db")
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&sqliteCancelSub{}, &sqliteCancelAcct{}, &sqliteCancelOwner{}))

	now := time.Now().UTC().Truncate(time.Second)
	future1 := now.Add(24 * time.Hour).Unix()
	future2 := now.Add(48 * time.Hour).Unix()
	rootA := snowflake.ID(101)
	rootB := snowflake.ID(102)
	rootC := snowflake.ID(103)
	acctA := snowflake.ID(201)
	acctB := snowflake.ID(202)
	acctC := snowflake.ID(203)

	seed := func(ctx context.Context, uid, acctID, rootID, cancelID snowflake.ID, username string) {
		require.NoError(t, db.WithContext(ctx).Create(&sqliteCancelOwner{OwnerUserID: uid, TenantID: "shop", UpdateTime: now}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&sqliteCancelAcct{
			ID: acctID, TenantID: "shop", OwnerUserID: uid, PanelKey: panelKey, Username: username, RemoteCreatedAt: "2026-12-01T00:00:00Z", Status: 1,
		}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&sqliteCancelSub{
			ID: rootID, TenantID: "shop", OrderID: rootID + 1000, OwnerUserID: uid, VPNAccountID: &acctID,
			PanelID: 1, PanelKey: panelKey, ProductID: 1, PlanID: 1, VersionID: 1,
			ChangeType: "activate", Status: subscriptionDelivered, StartsAt: now.Unix() - 100, ExpiresAt: future1, ServiceExpiresAt: future2,
			CreateTime: now, UpdateTime: now,
		}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&sqliteCancelSub{
			ID: cancelID, TenantID: "shop", OrderID: cancelID + 1000, OwnerUserID: uid, VPNAccountID: &acctID, RenewalSubscriptionID: &rootID,
			PanelID: 1, PanelKey: panelKey, ProductID: 1, PlanID: 1, VersionID: 1,
			ChangeType: "renew", Status: subscriptionDelivered, TrafficState: trafficPending, StartsAt: future1, ExpiresAt: future2,
			CancelState: cancelCancelling, CreateTime: now, UpdateTime: now,
		}).Error)
	}

	ctx := tenant.WithTenant(t.Context(), "shop")
	seed(ctx, 11, acctA, rootA, 501, "user_fail_a")
	seed(ctx, 12, acctB, rootB, 502, "user_ok_b")

	var failA atomic.Bool
	failA.Store(true)
	var callsA, callsB, callsC atomic.Int32

	writer := stubWorkerWriter{
		changeFn: func(_ context.Context, username string, _ string, change marzban.AccountChange) (marzban.AccountSnapshot, error) {
			switch username {
			case "user_fail_a":
				callsA.Add(1)
				if failA.Load() {
					return marzban.AccountSnapshot{}, marzban.ErrUnavailable
				}
			case "user_ok_b":
				callsB.Add(1)
			case "user_ok_c":
				callsC.Add(1)
			}
			return marzban.AccountSnapshot{Username: username, CreatedAt: "2026-12-01T00:00:00Z", ExpiresAt: change.ExpiresAt}, nil
		},
	}

	srv := New(nil, stubWorkerPanel{}, db)
	srv.EnableAccountManagement(writer, "vless")

	// 第 1 轮：501 失败进入 5s 退避，同批 502 不受阻塞立即取消成功。
	worked, err := srv.processPendingCancellations(t.Context())
	require.Error(t, err)
	require.True(t, worked)
	require.EqualValues(t, 1, callsA.Load())
	require.EqualValues(t, 1, callsB.Load())

	var rowA, rowB sqliteCancelSub
	require.NoError(t, db.WithContext(ctx).First(&rowA, 501).Error)
	require.Equal(t, cancelCancelling, rowA.CancelState)
	require.Zero(t, rowA.LeaseToken)
	require.NotNil(t, rowA.CancelNextAttempt)
	require.True(t, rowA.CancelNextAttempt.After(time.Now().UTC().Add(3*time.Second)))

	require.NoError(t, db.WithContext(ctx).First(&rowB, 502).Error)
	require.Equal(t, cancelCancelled, rowB.CancelState)
	require.Nil(t, rowB.CancelNextAttempt)

	// 第 2 轮：退避期内新增 503，501 必须被跳过（callsA 仍为 1），503 立即完成。
	seed(ctx, 13, acctC, rootC, 503, "user_ok_c")
	worked, err = srv.processPendingCancellations(t.Context())
	require.NoError(t, err)
	require.True(t, worked)
	require.EqualValues(t, 1, callsA.Load(), "退避期内不得重复击打失败行 501")
	require.EqualValues(t, 1, callsC.Load())

	// 第 3 轮：快进 501 到期并继续报错 -> 退避阶梯升至 10s；随后恢复面板并快进 -> 成功且清理 cancel_next_attempt 与退避计数。
	require.NoError(t, db.WithContext(ctx).Model(&sqliteCancelSub{}).Where("id = ?", 501).
		Update("cancel_next_attempt", time.Now().UTC().Add(-time.Second)).Error)
	_, err = srv.processPendingCancellations(t.Context())
	require.Error(t, err)
	require.EqualValues(t, 2, callsA.Load())
	require.NoError(t, db.WithContext(ctx).First(&rowA, 501).Error)
	require.NotNil(t, rowA.CancelNextAttempt)
	require.True(t, rowA.CancelNextAttempt.After(time.Now().UTC().Add(8*time.Second)))

	failA.Store(false)
	require.NoError(t, db.WithContext(ctx).Model(&sqliteCancelSub{}).Where("id = ?", 501).
		Update("cancel_next_attempt", time.Now().UTC().Add(-time.Second)).Error)
	worked, err = srv.processPendingCancellations(t.Context())
	require.NoError(t, err)
	require.True(t, worked)
	require.EqualValues(t, 3, callsA.Load())

	var finalRowA sqliteCancelSub
	require.NoError(t, db.WithContext(ctx).First(&finalRowA, 501).Error)
	require.Equal(t, cancelCancelled, finalRowA.CancelState)
	require.Nil(t, finalRowA.CancelNextAttempt)
}

// TestProcessPendingCancellationsPGFailedSeenSkipsRepeatedClaim 验证 PG 批次内 failedSeen 在退避未落库兜底时也绝不重复执行同一失败行。
func TestProcessPendingCancellationsPGFailedSeenSkipsRepeatedClaim(t *testing.T) {
	var claimQueries atomic.Int32
	var marzbanCalls atomic.Int32
	var releasedSeen atomic.Bool
	var capturedClaimSQLs []string

	db := openVPNPostgresStubDB(t, &vpnStubSQLHandler{
		onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
			switch {
			case strings.Contains(query, "WITH candidate AS"):
				capturedClaimSQLs = append(capturedClaimSQLs, query)
				n := claimQueries.Add(1)
				if n <= 2 {
					return &vpnStubRows{
						cols: []string{"id", "tenant_id", "lease_token"},
						data: [][]driver.Value{{int64(501), "shop", int64(999)}},
					}, nil
				}
				return &vpnStubRows{}, nil
			case strings.Contains(query, "lease_token ="):
				return &vpnStubRows{
					cols: []string{"id", "tenant_id", "owner_user_id", "vpn_account_id", "renewal_subscription_id", "panel_key", "starts_at", "expires_at", "cancel_state", "lease_token"},
					data: [][]driver.Value{{int64(501), "shop", int64(22), int64(201), int64(101), panelKey, int64(1000), int64(2000), int64(cancelCancelling), int64(999)}},
				}, nil
			case strings.Contains(query, "blade_vpn_account"):
				return &vpnStubRows{
					cols: []string{"id", "panel_key", "username", "remote_created_at", "owner_user_id", "tenant_id", "status"},
					data: [][]driver.Value{{int64(201), panelKey, "bladevpn_501", "2026-12-01T00:00:00Z", int64(22), "shop", int64(1)}},
				}, nil
			default:
				return &vpnStubRows{}, nil
			}
		},
		onExec: func(query string, _ []driver.NamedValue) (driver.Result, error) {
			if strings.Contains(query, "lease_token") {
				releasedSeen.Store(true)
			}
			return driver.RowsAffected(1), nil
		},
	})

	writer := stubWorkerWriter{
		changeFn: func(context.Context, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error) {
			marzbanCalls.Add(1)
			return marzban.AccountSnapshot{}, marzban.ErrUnavailable
		},
	}
	srv := New(nil, stubWorkerPanel{}, db)
	srv.EnableAccountManagement(writer, "vless")

	worked, err := srv.processPendingCancellationsPG(t.Context())
	require.Error(t, err)
	require.True(t, worked)
	require.EqualValues(t, 1, marzbanCalls.Load(), "同一批次内 failedSeen 必须拦截对同一失败 ID 的重复 Marzban 调用")
	require.True(t, releasedSeen.Load())
	require.Len(t, capturedClaimSQLs, 2)
	require.Contains(t, capturedClaimSQLs[0], "cancel_next_attempt IS NULL OR cancel_next_attempt <=")
	require.NotContains(t, capturedClaimSQLs[0], "AND id NOT IN")
	require.Contains(t, capturedClaimSQLs[1], "cancel_next_attempt IS NULL OR cancel_next_attempt <=")
	require.Contains(t, capturedClaimSQLs[1], "AND id NOT IN")
}

type vpnPGStubDialector struct{ vpnStubDialector }

func (vpnPGStubDialector) Name() string { return "postgres" }

func openVPNPostgresStubDB(t *testing.T, handler *vpnStubSQLHandler) *gorm.DB {
	t.Helper()
	db := openVPNStubDB(t, handler)
	db.Dialector = vpnPGStubDialector{db.Dialector.(vpnStubDialector)}
	return db
}

type vpnSQLCountLogger struct {
	gormlogger.Interface
	count *atomic.Int32
}

func (l vpnSQLCountLogger) LogMode(level gormlogger.LogLevel) gormlogger.Interface {
	return vpnSQLCountLogger{Interface: l.Interface.LogMode(level), count: l.count}
}

func (l vpnSQLCountLogger) Trace(ctx context.Context, begin time.Time, fc func() (string, int64), err error) {
	l.count.Add(1)
	l.Interface.Trace(ctx, begin, fc, err)
}

// TestHasSubscriptionLifecycleColsCache 验证 HasColumn 仅缓存 exists==true 并按 DB 隔离。
func TestHasSubscriptionLifecycleColsCache(t *testing.T) {
	var q1, q2 atomic.Int32
	db1, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "col1.db")), &gorm.Config{
		Logger: vpnSQLCountLogger{Interface: gormlogger.Discard, count: &q1},
	})
	require.NoError(t, err)
	sql1, _ := db1.DB()
	t.Cleanup(func() { _ = sql1.Close() })
	db2, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "col2.db")), &gorm.Config{
		Logger: vpnSQLCountLogger{Interface: gormlogger.Discard, count: &q2},
	})
	require.NoError(t, err)
	sql2, _ := db2.DB()
	t.Cleanup(func() { _ = sql2.Close() })

	// 非 postgres 方言快速返回 true。
	require.True(t, hasSubscriptionLifecycleCols(db1))

	pgCfg1 := *db1.Config
	pgCfg1.Dialector = pgNamedDialector{Dialector: db1.Dialector}
	pgDB1 := &gorm.DB{Config: &pgCfg1, Statement: db1.Statement}
	pgCfg2 := *db2.Config
	pgCfg2.Dialector = pgNamedDialector{Dialector: db2.Dialector}
	pgDB2 := &gorm.DB{Config: &pgCfg2, Statement: db2.Statement}

	// db1 建表前（false 不缓存），建表后返回 true 并缓存；db2 未建表仍返回 false。
	require.False(t, hasSubscriptionLifecycleCols(pgDB1))
	require.NoError(t, db1.AutoMigrate(&sqliteCancelSub{}))

	q1.Store(0)
	require.True(t, hasSubscriptionLifecycleCols(pgDB1))
	first := q1.Load()
	require.Greater(t, first, int32(0))
	require.True(t, hasSubscriptionLifecycleCols(pgDB1))
	require.Equal(t, first, q1.Load())

	require.False(t, hasSubscriptionLifecycleCols(pgDB2))
}

type pgNamedDialector struct{ gorm.Dialector }

func (pgNamedDialector) Name() string { return "postgres" }
