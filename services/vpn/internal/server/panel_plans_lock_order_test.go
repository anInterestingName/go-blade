package server

import (
	"context"
	"strings"
	"testing"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type lockOrderAccess struct{}

func (lockOrderAccess) ResolveBusinessAccess(_ context.Context, _ *systemv1.ResolveBusinessAccessRequest, _ ...grpc.CallOption) (*systemv1.ResolveBusinessAccessResponse, error) {
	return &systemv1.ResolveBusinessAccessResponse{Allowed: true, AllData: true, UserId: 7, DeptId: 9}, nil
}

type capturedVPNLock struct {
	target   string
	strength string
}

// TestPanelPlanLockOrderConsistentBetweenBindingAndProvisioning 验证 SetPanelPlanBinding 与 provisioningRoute 严格遵守先 blade_vpn_plan 后 blade_vpn_panel 的加锁顺序与对应锁强度。
func TestPanelPlanLockOrderConsistentBetweenBindingAndProvisioning(t *testing.T) {
	db := openSQLiteCollateCompatDB(t, "panel_plans_lock_order.db")
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&catalogPlan{}, &catalogVersion{}, &panelRow{}, &panelPlanBinding{}))

	var locks []capturedVPNLock
	require.NoError(t, db.Callback().Query().After("gorm:query").Register("test:capture_vpn_lock_order", func(tx *gorm.DB) {
		if tx.Statement == nil {
			return
		}
		c, ok := tx.Statement.Clauses["FOR"]
		if !ok {
			return
		}
		lk, ok := c.Expression.(clause.Locking)
		if !ok {
			return
		}
		sqlText := tx.Statement.SQL.String()
		switch {
		case tx.Statement.Table == "blade_vpn_plan":
			locks = append(locks, capturedVPNLock{target: "blade_vpn_plan", strength: lk.Strength})
		case tx.Statement.Table == "blade_vpn_panel":
			locks = append(locks, capturedVPNLock{target: "blade_vpn_panel", strength: lk.Strength})
		case strings.Contains(sqlText, "blade_vpn_panel"):
			locks = append(locks, capturedVPNLock{target: "blade_vpn_panel", strength: lk.Strength})
		}
	}))

	now := time.Now().UTC().Truncate(time.Millisecond)
	pubAt := now
	planID := snowflake.ID(3001)
	verID := snowflake.ID(3002)
	panelID := snowflake.ID(4001)

	seedCtx := tenant.WithTenant(t.Context(), "shop")
	require.NoError(t, db.WithContext(seedCtx).Create(&catalogVersion{
		ID: verID, PlanID: planID, VersionNo: 1, Name: "Starter", DurationDays: 30, QuotaBytes: 1024, PoolKey: "hk", Tier: 1,
		PublishedAt: &pubAt, TenantID: "shop", CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, db.WithContext(seedCtx).Create(&catalogPlan{
		ID: planID, Code: "starter", Tier: 1, PublishedVersionID: &verID, Revision: 1,
		TenantID: "shop", CreateTime: now, UpdateTime: now, Status: planPublished,
	}).Error)
	require.NoError(t, db.WithContext(seedCtx).Create(&panelRow{
		ID: panelID, PanelKey: "hk-1", Name: "HK 1", Origin: "https://hk.example.test",
		CreateProtocol: "vless", Revision: 1, CreateTime: now, UpdateTime: now, Status: 1,
	}).Error)

	srv := New(lockOrderAccess{}, nil, db)
	srv.panels = &panelRegistry{}

	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "000000"), &jwt.BladeClaims{
		TenantID: "000000", UserID: 7, DeptID: 9, RoleID: "1",
	})
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(rpc.MetadataTenantID, "000000", rpc.MetadataUserID, "7"))

	// 1. SetPanelPlanBinding：必须严格先锁 blade_vpn_plan(UPDATE) 再锁 blade_vpn_panel(UPDATE)。
	locks = nil
	binding, err := srv.SetPanelPlanBinding(ctx, &v1.SetPanelPlanBindingRequest{
		PanelId:       panelID.Int64(),
		TenantId:      "shop",
		PlanId:        planID.Int64(),
		Enabled:       true,
		DefaultForNew: boolPtr(true),
	})
	require.NoError(t, err)
	require.True(t, binding.GetEnabled())
	require.Equal(t, []capturedVPNLock{
		{target: "blade_vpn_plan", strength: "UPDATE"},
		{target: "blade_vpn_panel", strength: "UPDATE"},
	}, locks)

	// 2. provisioningRoute：必须严格先锁 blade_vpn_plan(SHARE) 再锁 blade_vpn_panel(SHARE)。
	locks = nil
	err = db.WithContext(seedCtx).Transaction(func(tx *gorm.DB) error {
		_, panel, reason, routeErr := provisioningRoute(seedCtx, tx, verID, panelID, "", true)
		require.NoError(t, routeErr)
		require.Empty(t, reason)
		require.Equal(t, panelID, panel.ID)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []capturedVPNLock{
		{target: "blade_vpn_plan", strength: "SHARE"},
		{target: "blade_vpn_panel", strength: "SHARE"},
	}, locks)
}

func boolPtr(v bool) *bool { return &v }
