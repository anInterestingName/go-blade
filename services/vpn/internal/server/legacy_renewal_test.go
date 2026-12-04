// Package server 验证既有预约按原承诺的日期和商品归属转换。
package server

import (
	"testing"
	"time"

	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/snowflake"
	"github.com/stretchr/testify/require"
)

// TestLegacyReservationContinuity 验证同商品 30 天接续及后续异商品保留。
func TestLegacyReservationContinuity(t *testing.T) {
	start := time.Date(2026, time.December, 27, 0, 0, 0, 0, time.UTC)
	expiry := time.Date(2027, time.January, 26, 0, 0, 0, 0, time.UTC)
	next := time.Date(2027, time.February, 25, 0, 0, 0, 0, time.UTC)
	root := subscription{ID: 11, ProductID: 12, PlanID: 13, PanelID: 15, PanelKey: "hk", ExpiresAt: start.Unix()}
	row := subscription{
		Source: subscriptionCommerce, Status: subscriptionQueued, TenantID: "shop", RequestID: "14", OrderID: 21, OwnerUserID: 31,
		VersionID: 41, PlanID: 13, PanelID: 15, PanelKey: "hk", NextAttempt: &start, DurationDays: 30, StartsAt: start.Unix(), ExpiresAt: expiry.Unix(),
	}
	proof := fulfillment.SettledPurchase{TenantID: "shop", FulfillmentID: "14", OrderID: "21", BuyerID: "31", ProductID: "12", VersionID: "41",
		Reservation: &fv1.Reservation{StartsAt: start.Unix(), ExpiresAt: expiry.Unix()}}
	now := start.Add(-time.Hour).Unix()
	require.Empty(t, legacyReservationReason(root, row, proof, root.ProductID, root.serviceExpiry(), now))
	row.ProductID = snowflake.ID(12)
	row.RenewalSubscriptionID = &root.ID
	row.Status = subscriptionDelivered
	result := row.fulfillment()
	require.Equal(t, fulfillment.Delivered, result.GetStatus())
	require.Equal(t, root.ID.String(), result.GetResourceId())
	require.Equal(t, expiry.Unix(), result.GetRenewedExpiresAt())
	require.Nil(t, result.GetReservation())
	row.Status, row.NextAttempt = subscriptionQueued, &expiry
	row.StartsAt, row.ExpiresAt, row.RequestID, row.ProductID = expiry.Unix(), next.Unix(), "15", 0
	proof.FulfillmentID, proof.ProductID = "15", "99"
	proof.Reservation = &fv1.Reservation{StartsAt: row.StartsAt, ExpiresAt: row.ExpiresAt}
	require.Equal(t, "product_conflict", legacyReservationReason(root, row, proof, root.ProductID, expiry.Unix(), now))
	proof.BuyerID = "32"
	require.Equal(t, "reservation_unverified", legacyReservationReason(root, row, proof, root.ProductID, expiry.Unix(), now))
}
