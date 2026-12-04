//go:build integration

// Package server 验证存量 VPN 预约在真实 PostgreSQL 中的升级与转换。
package server

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/migration"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
)

// TestPostgreSQLVPNDirectRenewalUpgrade 验证历史归属保留、只读核对、续期排入与异商品边界。
func TestPostgreSQLVPNDirectRenewalUpgrade(t *testing.T) {
	source := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	staged := t.TempDir()
	const upgrade = "000008_vpn_direct_renewal.up.sql"
	files, err := filepath.Glob(filepath.Join(source, "*.up.sql"))
	require.NoError(t, err)
	copyFile := func(path string) {
		t.Helper()
		raw, err := os.ReadFile(path)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(staged, filepath.Base(path)), raw, 0600))
	}
	for _, path := range files {
		if filepath.Base(path) < upgrade {
			copyFile(path)
		}
	}
	db := testkit.PostgreSQLDatabase(t, staged)
	ctx := tenant.WithTenant(t.Context(), "shop")
	now := time.Now().UTC().Truncate(time.Second)
	start := now.Add(48 * time.Hour).Unix()
	end := start + 30*86400
	created := now.Format(time.RFC3339)
	require.NoError(t, db.Exec(`INSERT INTO blade_vpn_account
		(id,panel_key,username,remote_created_at,owner_user_id,tenant_id,create_time,update_time)
		VALUES (100,'hk','test-user',?,22,'shop',now(),now())`, created).Error)
	const insert = `INSERT INTO blade_vpn_subscription
		(id,source,request_id,order_id,owner_user_id,vpn_account_id,version_id,plan_id,panel_id,panel_key,remote_created_at,
		starts_at,expires_at,duration_days,quota_bytes,tenant_id,status,next_attempt,create_time,update_time)
		VALUES (?,'commerce',?,?,22,100,81,91,101,'hk',?,?,?,30,1000,'shop',?,?,now(),now())`
	require.NoError(t, db.Exec(insert, 1, "11", 21, created, start-30*86400, start, subscriptionDelivered, nil).Error)
	require.NoError(t, db.Exec(insert, 2, "12", 22, created, start, end, subscriptionQueued, time.Unix(start, 0).UTC()).Error)
	require.NoError(t, db.Exec(insert, 3, "13", 23, created, end, end+30*86400, subscriptionQueued, time.Unix(end, 0).UTC()).Error)
	copyFile(filepath.Join(source, upgrade))
	runner := migration.NewRunner(db, os.DirFS(staged))
	_, err = runner.Up(ctx)
	require.NoError(t, err)
	_, err = runner.Up(ctx)
	require.NoError(t, err)
	proofs := []fulfillment.SettledPurchase{
		{TenantID: "shop", FulfillmentID: "11", OrderID: "21", BuyerID: "22", ProductID: "51", VersionID: "81", ResourceID: "1"},
		{TenantID: "shop", FulfillmentID: "12", OrderID: "22", BuyerID: "22", ProductID: "51", VersionID: "81",
			Reservation: &fv1.Reservation{StartsAt: start, ExpiresAt: end}},
		{TenantID: "shop", FulfillmentID: "13", OrderID: "23", BuyerID: "22", ProductID: "52", VersionID: "81",
			Reservation: &fv1.Reservation{StartsAt: end, ExpiresAt: end + 30*86400}},
	}
	var original, next subscription
	require.NoError(t, subscriptionRows(ctx, db).Where("id = 1").Take(&original).Error)
	require.Zero(t, original.ProductID)
	require.Equal(t, start, original.serviceExpiry())
	dry, err := AuditLegacyRenewal(ctx, db, 22, proofs, false)
	require.NoError(t, err)
	require.Equal(t, end, dry.ConvertibleUntil)
	require.Equal(t, "product_conflict", dry.Reason)
	require.Empty(t, dry.Staged)
	require.NoError(t, subscriptionRows(ctx, db).Where("id = 1").Take(&original).Error)
	require.Zero(t, original.ProductID)
	_, err = AuditLegacyRenewal(tenant.WithTenant(ctx, "other"), db, 22, proofs, true)
	require.Error(t, err)

	applied, err := AuditLegacyRenewal(ctx, db, 22, proofs, true)
	require.NoError(t, err)
	require.Equal(t, "12", applied.Staged)
	again, err := AuditLegacyRenewal(ctx, db, 22, proofs, true)
	require.NoError(t, err)
	require.Equal(t, "account_pending", again.Reason)
	require.Empty(t, again.Staged)
	require.NoError(t, subscriptionRows(ctx, db).Where("id = 1").Take(&original).Error)
	require.Equal(t, snowflake.ID(51), original.ProductID)
	require.Equal(t, start, original.serviceExpiry())
	require.NoError(t, subscriptionRows(ctx, db).Where("id = 2").Take(&next).Error)
	require.NotNil(t, next.RenewalSubscriptionID)
	require.Equal(t, fulfillment.Processing, next.fulfillment().GetStatus())
	require.Nil(t, next.fulfillment().GetReservation())
	var later subscription
	require.NoError(t, subscriptionRows(ctx, db).Where("id = 3").Take(&later).Error)
	require.Nil(t, later.RenewalSubscriptionID)
	require.Equal(t, end, later.StartsAt)
	require.Equal(t, end+30*86400, later.ExpiresAt)

	worker := &Server{db: db}
	worker.rejectDirectRenewal(ctx, next, "panel_rejected")
	require.NoError(t, subscriptionRows(ctx, db).Where("id = 2").Take(&next).Error)
	require.Nil(t, next.RenewalSubscriptionID)
	require.Equal(t, start, next.NextAttempt.Unix())
	require.Equal(t, start, next.fulfillment().GetReservation().GetStartsAt())
	applied, err = AuditLegacyRenewal(ctx, db, 22, proofs, true)
	require.NoError(t, err)
	require.Equal(t, "12", applied.Staged)
	require.NoError(t, subscriptionRows(ctx, db).Where("id = 2").Update("status", subscriptionSending).Error)
	require.NoError(t, subscriptionRows(ctx, db).Where("id = 2").Take(&next).Error)
	// 隔离 HTTP 用例验证面板读回，此处验证收到确认后两条记录在同一事务提交。
	worker.confirmDirectRenewal(ctx, next)
	worker.confirmDirectRenewal(ctx, next)
	require.NoError(t, subscriptionRows(ctx, db).Where("id = 1").Take(&original).Error)
	require.Equal(t, start, original.ExpiresAt)
	require.Equal(t, end, original.serviceExpiry())
	require.NoError(t, subscriptionRows(ctx, db).Where("id = 2").Take(&next).Error)
	require.Equal(t, end, next.fulfillment().GetRenewedExpiresAt())
	require.Equal(t, start, next.TrafficNextAttempt.Unix())
	require.Equal(t, "12", next.fulfillment().GetFulfillmentId())
	again, err = AuditLegacyRenewal(ctx, db, 22, proofs, true)
	require.NoError(t, err)
	require.Equal(t, "product_conflict", again.Reason)
	require.Empty(t, again.Staged)
}
