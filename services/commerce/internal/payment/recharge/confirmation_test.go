// Package recharge 验证支付回调凭据版本扫描窗口封顶与密钥轮换期合法回调核销。
package recharge

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/stretchr/testify/require"
)

// TestNotifyBoundedVersionWindowAndKeyRotation 验证多版本凭据下伪造回调受限于窗口上限，同时轮换窗口内合法回调可正常核销入账。
func TestNotifyBoundedVersionWindowAndKeyRotation(t *testing.T) {
	svc, db := unitSQLiteService(t)
	now := domain.Now()
	adminCtx := jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 1, DeptID: 1})

	m, err := svc.Configuration.SavePaymentMerchant(adminCtx, &v1.SavePaymentMerchantRequest{
		Channel: channel.Alipay, Name: "ali-rotation", MerchantRef: "2088001", AppRef: "2026001", Revision: "0",
		CredentialFields: map[string]string{"key": "v1"},
	})
	require.NoError(t, err)
	merchantID, err := domain.ID(m.Id)
	require.NoError(t, err)

	// 写入 v2..v6 共计 6 个历史凭据版本（远超 maxNotifyCredentialVersions=3）。
	for ver := int64(2); ver <= 6; ver++ {
		aad, marshalErr := json.Marshal([]any{"commerce-payment-credential/v1", "shop", merchantID.String(), channel.Alipay, ver, "k1"})
		require.NoError(t, marshalErr)
		plain, marshalErr := json.Marshal(map[string]string{"key": fmt.Sprintf("v%d", ver)})
		require.NoError(t, marshalErr)
		cipher, encErr := crypto.EncryptAAD(make([]byte, 32), plain, aad)
		require.NoError(t, encErr)
		require.NoError(t, db.Table("blade_commerce_payment_credential").Create(map[string]any{
			"id": 99000 + ver, "merchant_id": merchantID, "channel": channel.Alipay, "version": ver,
			"key_id": "k1", "ciphertext": cipher, "tenant_id": "shop", "create_user": 1, "create_time": now,
		}).Error)
	}

	seedOrder := func(rechargeID, paymentID, credVer int64, orderNo string) {
		require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
			"id": rechargeID, "buyer_id": 701, "buyer_dept_id": 8, "account_id": 2001,
			"request_id": "req-" + orderNo, "request_hash": make([]byte, 32),
			"package_id": 3001, "package_revision": 1, "package_name": "测试档",
			"amount_fen": 500, "currency": channel.CNY, "points": 500,
			"credit_state": "UNPAID", "tenant_id": "shop",
			"create_user": 701, "create_dept": 8, "create_time": now, "update_user": 701, "update_time": now,
		}).Error)
		require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
			"id": paymentID, "recharge_id": rechargeID, "merchant_id": merchantID, "channel": channel.Alipay,
			"merchant_revision": 1, "credential_version": credVer, "method": channel.Alipay, "terminal": channel.Desktop,
			"merchant_order_no": orderNo, "state": "PENDING", "expires_at": now.Add(15 * time.Minute),
			"tenant_id": "shop", "create_time": now, "update_time": now,
		}).Error)
	}

	seedOrder(1001, 4001, 1, "ORD_V1")
	seedOrder(1005, 4005, 5, "ORD_V5")
	seedOrder(1006, 4006, 6, "ORD_V6")

	var seenKeys []string
	var verifyCalls atomic.Int32
	paidAt := now.UTC().Truncate(time.Millisecond)
	svc.NewAdapter = func(mc channel.Merchant) (channel.Adapter, error) {
		keyVal := mc.Fields["key"]
		seenKeys = append(seenKeys, keyVal)
		return unitNotifyAdapter{
			provider: channel.Alipay,
			verify: func(n channel.Notice) (channel.Payment, error) {
				verifyCalls.Add(1)
				body := string(n.Body)
				expectedSig := "sig=" + keyVal
				if !strings.Contains(body, expectedSig) {
					return channel.Payment{}, channel.ErrSignature
				}
				var orderNo, tradeNo string
				switch {
				case strings.Contains(body, "out_trade_no=ORD_V1"):
					orderNo, tradeNo = "ORD_V1", "trade-v1"
				case strings.Contains(body, "out_trade_no=ORD_V5"):
					orderNo, tradeNo = "ORD_V5", "trade-v5"
				case strings.Contains(body, "out_trade_no=ORD_V6"):
					orderNo, tradeNo = "ORD_V6", "trade-v6"
				}
				return channel.Payment{
					State:       channel.PaymentPaid,
					OrderNo:     orderNo,
					TradeNo:     tradeNo,
					MerchantRef: "2088001",
					AppRef:      "2026001",
					AmountFen:   500,
					Currency:    channel.CNY,
					PaidAt:      paidAt,
				}, nil
			},
		}, nil
	}

	// 1. 伪造回调最多只扫描 maxNotifyCredentialVersions (3) 个最新版本 [v6, v5, v4]，绝不遍历全部 6 个历史版本。
	forged := &v1.PaymentNotificationRequest{
		Channel: channel.Alipay, MerchantId: m.Id, ContentType: "application/x-www-form-urlencoded",
		Body: []byte("out_trade_no=ORD_V6&sig=forged"),
	}
	reply, err := svc.Notify(context.Background(), forged)
	require.NoError(t, err)
	require.Equal(t, "failure", string(reply.Body))
	require.EqualValues(t, maxNotifyCredentialVersions, verifyCalls.Load())
	require.Equal(t, []string{"v6", "v5", "v4"}, seenKeys)

	// 2. 窗口外极旧历史版本 (v1) 不会被扫描，防止利用极旧历史凭据绕过窗口上限。
	verifyCalls.Store(0)
	seenKeys = nil
	oldOutside := &v1.PaymentNotificationRequest{
		Channel: channel.Alipay, MerchantId: m.Id, ContentType: "application/x-www-form-urlencoded",
		Body: []byte("out_trade_no=ORD_V1&sig=v1"),
	}
	reply, err = svc.Notify(context.Background(), oldOutside)
	require.NoError(t, err)
	require.Equal(t, "failure", string(reply.Body))
	require.EqualValues(t, maxNotifyCredentialVersions, verifyCalls.Load())
	require.Equal(t, []string{"v6", "v5", "v4"}, seenKeys)

	// 3. 轮换窗口内近期历史版本 (v5) 签名的合法在途订单回调必须正常验签并入账。
	verifyCalls.Store(0)
	seenKeys = nil
	rotValid := &v1.PaymentNotificationRequest{
		Channel: channel.Alipay, MerchantId: m.Id, ContentType: "application/x-www-form-urlencoded",
		Body: []byte("out_trade_no=ORD_V5&sig=v5"),
	}
	reply, err = svc.Notify(context.Background(), rotValid)
	require.NoError(t, err)
	require.EqualValues(t, http.StatusOK, reply.Status)
	require.Equal(t, "success", string(reply.Body))
	require.EqualValues(t, 2, verifyCalls.Load())
	require.Equal(t, []string{"v6", "v5"}, seenKeys)

	var payState, creditState string
	require.NoError(t, db.Table("blade_commerce_payment_order").Where("id = 4005").Pluck("state", &payState).Error)
	require.NoError(t, db.Table("blade_commerce_recharge_order").Where("id = 1005").Pluck("credit_state", &creditState).Error)
	require.Equal(t, "PAID", payState)
	require.Equal(t, "PENDING", creditState)

	// 4. 最新版本 (v6) 合法回调一次验签通过并入账。
	verifyCalls.Store(0)
	seenKeys = nil
	latestValid := &v1.PaymentNotificationRequest{
		Channel: channel.Alipay, MerchantId: m.Id, ContentType: "application/x-www-form-urlencoded",
		Body: []byte("out_trade_no=ORD_V6&sig=v6"),
	}
	reply, err = svc.Notify(context.Background(), latestValid)
	require.NoError(t, err)
	require.Equal(t, "success", string(reply.Body))
	require.EqualValues(t, 1, verifyCalls.Load())
	require.Equal(t, []string{"v6"}, seenKeys)
	require.NoError(t, db.Table("blade_commerce_payment_order").Where("id = 4006").Pluck("state", &payState).Error)
	require.Equal(t, "PAID", payState)
}
