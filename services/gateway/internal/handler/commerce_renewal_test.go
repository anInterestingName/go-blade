// Package handler 验证本人订单的续期展示契约。
package handler

import (
	"net/http"
	"testing"

	cv1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/stretchr/testify/require"
)

// TestCommerceMyOrderRenewal 验证本人订单列表和详情保留实际预约时间及履约状态。
func TestCommerceMyOrderRenewal(t *testing.T) {
	server, _, mock, identity := commerceHTTP(t)
	identity.action = cv1.PermissionMyOrders
	mock.myOrder = &cv1.Order{
		Id: "31", BuyerId: "8", FulfillmentStatus: "PROCESSING", RenewalStatus: "RESERVED",
		Reservation: &fv1.Reservation{StartsAt: 100, ExpiresAt: 200},
	}
	for _, path := range []string{"/blade-commerce/me/orders", "/blade-commerce/me/order?id=31"} {
		out := commerceDo(server, http.MethodGet, path, "", "buyer", "")
		require.Equal(t, http.StatusOK, out.Code)
		require.Contains(t, out.Body.String(), `"fulfillment_status":"PROCESSING"`)
		require.Contains(t, out.Body.String(), `"renewal_status":"RESERVED"`)
		require.Contains(t, out.Body.String(), `"reservation":{"starts_at":100,"expires_at":200}`)
	}
	mock.myOrder.RenewalStatus, mock.myOrder.Reservation = "", nil
	out := commerceDo(server, http.MethodGet, "/blade-commerce/me/order?id=31", "", "buyer", "")
	require.NotContains(t, out.Body.String(), `"reservation"`)
	require.NotContains(t, out.Body.String(), `"renewal_status"`)
	mock.myOrder.FulfillmentStatus, mock.myOrder.RenewalStatus, mock.myOrder.RenewedExpiresAt = "DELIVERED", "RENEWED", 300
	for _, path := range []string{"/blade-commerce/me/orders", "/blade-commerce/me/order?id=31"} {
		out := commerceDo(server, http.MethodGet, path, "", "buyer", "")
		require.Contains(t, out.Body.String(), `"renewal_status":"RENEWED"`)
		require.Contains(t, out.Body.String(), `"renewed_expires_at":300`)
		require.NotContains(t, out.Body.String(), `"reservation"`)
	}
}
