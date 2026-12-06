package server

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"testing"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/marzban"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

// TestVPNOperationUpdateTime_CST8PersistsUTCAndDoesNotStallReconcile 验证东八区主机下
// AuditPlugin 与 GORM NowFunc 均写入 UTC 时间，不会把 update_time 写偏 +8h 导致 VPN 操作卡死。
func TestVPNOperationUpdateTime_CST8PersistsUTCAndDoesNotStallReconcile(t *testing.T) {
	origLocal := time.Local
	time.Local = time.FixedZone("CST", 8*3600)
	t.Cleanup(func() {
		time.Local = origLocal
	})

	var capturedUpdateTime time.Time
	handler := &vpnStubSQLHandler{
		onExec: func(_ string, args []driver.NamedValue) (driver.Result, error) {
			for _, arg := range args {
				if ts, ok := arg.Value.(time.Time); ok {
					capturedUpdateTime = ts
				}
			}
			return driver.RowsAffected(1), nil
		},
	}

	sqlDB := sql.OpenDB(vpnStubConnector{handler: handler})
	t.Cleanup(func() { _ = sqlDB.Close() })

	db, err := gorm.Open(vpnStubDialector{conn: sqlDB}, &gorm.Config{
		Logger:  gormlogger.Discard,
		NowFunc: func() time.Time { return time.Now().UTC() },
	})
	require.NoError(t, err)
	require.NoError(t, db.Use(database.NewAuditPlugin()))

	ctx := jwt.WithClaims(tenant.WithTenant(context.Background(), "100001"), &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   7,
		DeptID:   22,
	})

	op := accountOperation{
		ID:         snowflake.ID(9001),
		TenantID:   "100001",
		CreateUser: snowflake.ID(7),
		Status:     operationQueued,
	}

	beforeUTC := time.Now().UTC()
	res := updateOperation(ctx, db, op, operationDispatching, "", beforeUTC)
	require.NoError(t, res.Error)
	require.Equal(t, int64(1), res.RowsAffected)
	afterUTC := time.Now().UTC()

	require.False(t, capturedUpdateTime.IsZero(), "expected update_time argument in SQL exec")
	require.Equal(t, time.UTC, capturedUpdateTime.Location(), "AuditPlugin must persist update_time in UTC under CST+8 host")

	// 模拟 PostgreSQL TIMESTAMP WITHOUT TIME ZONE 剥离偏移后按 UTC 读回：
	// 若之前误写了 CST(+8)，则时间会超前 8 小时，导致 time.Since(op.UpdateTime) 为 -8h。
	reloadedFromPG := time.Date(
		capturedUpdateTime.Year(), capturedUpdateTime.Month(), capturedUpdateTime.Day(),
		capturedUpdateTime.Hour(), capturedUpdateTime.Minute(), capturedUpdateTime.Second(),
		capturedUpdateTime.Nanosecond(), time.UTC,
	)
	require.False(t, reloadedFromPG.Before(beforeUTC.Add(-time.Second)))
	require.False(t, reloadedFromPG.After(afterUTC.Add(time.Second)))
	require.Greater(t, time.Since(reloadedFromPG), -time.Second)

	// 验证超过 reconcileAfter 后 advanceOperation 正常推进为 configured，不会因 8 小时偏移卡死在 dispatching。
	panel := &vpnUnitReadbackPanel{
		account: marzban.AccountSnapshot{
			Username:  "bladevpn_9001",
			CreatedAt: "2026-12-01T00:00:00Z",
			Status:    "active",
		},
	}
	srv := New(nil, panel, db)
	srv.EnableAccountManagement(stubWorkerWriter{}, "vless")
	stalledCandidate := accountOperation{
		ID:              snowflake.ID(9001),
		Action:          "state",
		PanelKey:        "hk",
		Username:        "bladevpn_9001",
		RemoteCreatedAt: "2026-12-01T00:00:00Z",
		TenantID:        "100001",
		CreateUser:      snowflake.ID(7),
		Status:          operationDispatching,
		UpdateTime:      reloadedFromPG.Add(-(reconcileAfter + time.Second)),
	}
	view, err := srv.advanceOperation(ctx, stalledCandidate)
	require.NoError(t, err)
	require.Equal(t, "configured", view.GetState())
}

type vpnUnitReadbackPanel struct {
	account marzban.AccountSnapshot
}

func (vpnUnitReadbackPanel) Version(context.Context) (string, error) { return "0.8.4", nil }
func (p *vpnUnitReadbackPanel) Account(context.Context, string) (marzban.AccountSnapshot, error) {
	return p.account, nil
}
func (vpnUnitReadbackPanel) Accounts(context.Context, []string) (map[string]marzban.AccountSnapshot, error) {
	return nil, nil
}
func (vpnUnitReadbackPanel) SearchUsernames(context.Context, string, int32) ([]string, *int32, error) {
	return nil, nil, nil
}
func (vpnUnitReadbackPanel) AccountUsage(context.Context, string, string) (int64, error) {
	return 0, nil
}
