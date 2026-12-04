// Package servicefulfillment 管理业务服务的持久任务、重投与结果核对。
package servicefulfillment

import (
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/model"
)

const reservationField = "reservation"

// RenewalProgress 从 VPN 成交约定和实际预约中投影本人订单的续期进度。
func RenewalProgress(task model.FulfillmentTask) (string, *fv1.Reservation, int64) {
	if task.ProviderCode != config.VPNProviderCode {
		return "", nil, 0
	}
	if task.State == int32(fulfillment.Delivered) {
		var expiry int64
		if err := readTaskSnapshotField(task.DisplayJSON, renewedExpiryField, &expiry); err == nil && expiry > 0 {
			return "RENEWED", nil, expiry
		}
	}
	var period fv1.Reservation
	if err := readTaskSnapshotField(task.DisplayJSON, reservationField, &period); err == nil &&
		period.GetStartsAt() > 0 && period.GetExpiresAt() > period.GetStartsAt() {
		if task.State == int32(fulfillment.Processing) {
			return "RESERVED", &period, 0
		}
		return "", &period, 0
	}
	var terms fv1.PurchaseTerms
	if err := readTaskSnapshotField(task.DisplayJSON, purchaseTermsField, &terms); err == nil && terms.GetAction() == "renew" {
		switch task.State {
		case 0, int32(fulfillment.Processing):
			return "PENDING_CONFIRMATION", nil, 0
		case int32(fulfillment.Uncertain):
			if terms.GetDirectRenewal() != nil {
				return "PENDING_VERIFICATION", nil, 0
			}
		}
	}
	return "", nil, 0
}
