// Package server 验证 TestPaymentMerchant RPC 的实时编辑权限校验与安全错误收敛。
package server

import (
	"context"
	"testing"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/go-blade/services/commerce/internal/payment/recharge"
	"github.com/stretchr/testify/require"
)

type recordingPaymentPolicy struct {
	allowAction string
	seenAction  string
	seenActions []string
}

func (p *recordingPaymentPolicy) Authorize(ctx context.Context, action string, _ snowflake.ID) (context.Context, snowflake.ID, error) {
	p.seenAction = action
	p.seenActions = append(p.seenActions, action)
	if action != p.allowAction {
		return ctx, 0, xerr.NewCodeError(xerr.Forbidden, "无操作权限")
	}
	return database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}), 81, nil
}

// TestPaymentServerTestPaymentMerchantAuthorization 验证通道连通性诊断仅允许具备支付设置编辑权限的调用方执行。
func TestPaymentServerTestPaymentMerchantAuthorization(t *testing.T) {
	db := sqliteDB(t)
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
		`CREATE TABLE blade_commerce_payment_binding (
			id INTEGER PRIMARY KEY,
			method TEXT NOT NULL,
			merchant_id INTEGER NOT NULL,
			channel TEXT NOT NULL,
			sort INTEGER NOT NULL DEFAULT 0,
			revision INTEGER NOT NULL DEFAULT 1,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL DEFAULT 2,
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
			create_time DATETIME NOT NULL
		)`,
		`CREATE TABLE blade_commerce_payment_order (
			id INTEGER PRIMARY KEY,
			merchant_id INTEGER NOT NULL DEFAULT 0,
			reconciled_at DATETIME,
			tenant_id TEXT NOT NULL
		)`,
		`CREATE TABLE blade_commerce_payment_discrepancy (
			id INTEGER PRIMARY KEY,
			merchant_id INTEGER NOT NULL DEFAULT 0,
			tenant_id TEXT NOT NULL
		)`,
	}
	for _, ddl := range ddls {
		require.NoError(t, db.Exec(ddl).Error)
	}

	// 1. 仅有查看权限时必须拒绝，不得执行诊断或删除。
	viewOnly := &recordingPaymentPolicy{allowAction: v1.PermissionPaymentSettingsView}
	commerceView := New(db, "shop", nil, &testResource{version: "v1"}, viewOnly)
	paymentView := NewPaymentServer(commerceView, recharge.Service{
		Configuration: configuration.Service{DB: db, Tenant: "shop"},
	})
	_, err := paymentView.TestPaymentMerchant(actor(1), &v1.IDRequest{Id: "1001"})
	require.Equal(t, v1.PermissionPaymentSettingsEdit, viewOnly.seenAction)
	wantCode(t, err, xerr.Forbidden)

	viewOnly.seenAction = ""
	_, err = paymentView.DeletePaymentMerchant(actor(1), &v1.DeletePaymentMerchantRequest{Id: "1001", Revision: "1"})
	require.Equal(t, v1.PermissionPaymentSettingsEdit, viewOnly.seenAction)
	wantCode(t, err, xerr.Forbidden)

	// 2. 具备编辑权限时放行至只读诊断与删除服务，不存在的商户按安全未找到错误收敛，非法 ID 返回参数错误。
	editPolicy := &recordingPaymentPolicy{allowAction: v1.PermissionPaymentSettingsEdit}
	commerceEdit := New(db, "shop", nil, &testResource{version: "v1"}, editPolicy)
	paymentEdit := NewPaymentServer(commerceEdit, recharge.Service{
		Configuration: configuration.Service{DB: db, Tenant: "shop"},
	})
	_, err = paymentEdit.TestPaymentMerchant(actor(1), &v1.IDRequest{Id: "1001"})
	require.Equal(t, v1.PermissionPaymentSettingsEdit, editPolicy.seenAction)
	wantCode(t, err, xerr.CommerceNotFound)

	_, err = paymentEdit.TestPaymentMerchant(actor(1), &v1.IDRequest{Id: "invalid-id"})
	wantCode(t, err, xerr.RequestParamError)

	editPolicy.seenAction = ""
	_, err = paymentEdit.DeletePaymentMerchant(actor(1), &v1.DeletePaymentMerchantRequest{Id: "1001", Revision: "1"})
	require.Equal(t, v1.PermissionPaymentSettingsEdit, editPolicy.seenAction)
	wantCode(t, err, xerr.CommerceNotFound)

	_, err = paymentEdit.DeletePaymentMerchant(actor(1), &v1.DeletePaymentMerchantRequest{Id: "invalid-id", Revision: "1"})
	wantCode(t, err, xerr.RequestParamError)
}

// TestPaymentServerResolveManualRefundAuthorization 验证人工核实结案 RPC 严格要求 commerce:payment:refund 权限并收敛公共错误。
func TestPaymentServerResolveManualRefundAuthorization(t *testing.T) {
	db := sqliteDB(t)
	ddls := []string{
		`CREATE TABLE blade_commerce_recharge_order (
			id INTEGER PRIMARY KEY,
			tenant_id TEXT NOT NULL,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE blade_commerce_payment_order (
			id INTEGER PRIMARY KEY,
			recharge_id INTEGER NOT NULL,
			merchant_id INTEGER NOT NULL,
			reconciled_at DATETIME,
			tenant_id TEXT NOT NULL
		)`,
		`CREATE TABLE blade_commerce_payment_refund (
			id INTEGER PRIMARY KEY,
			payment_id INTEGER NOT NULL,
			merchant_id INTEGER NOT NULL,
			reconciled_at DATETIME,
			tenant_id TEXT NOT NULL
		)`,
	}
	for _, ddl := range ddls {
		require.NoError(t, db.Exec(ddl).Error)
	}

	viewOnly := &recordingPaymentPolicy{allowAction: v1.PermissionRechargeView}
	paymentView := NewPaymentServer(New(db, "shop", nil, &testResource{version: "v1"}, viewOnly), recharge.Service{
		Configuration: configuration.Service{DB: db, Tenant: "shop"},
	})
	_, err := paymentView.ResolveManualRefund(actor(1), &v1.ResolveManualRefundRequest{
		Id: "1001", Revision: "2", Outcome: "CONFIRMED_SUCCEEDED", Note: "核实已退",
	})
	require.Equal(t, v1.PermissionRechargeRefund, viewOnly.seenAction)
	wantCode(t, err, xerr.Forbidden)

	refundPolicy := &recordingPaymentPolicy{allowAction: v1.PermissionRechargeRefund}
	paymentRefund := NewPaymentServer(New(db, "shop", nil, &testResource{version: "v1"}, refundPolicy), recharge.Service{
		Configuration: configuration.Service{DB: db, Tenant: "shop"},
	})
	_, err = paymentRefund.ResolveManualRefund(actor(1), &v1.ResolveManualRefundRequest{
		Id: "1001", Revision: "2", Outcome: "CONFIRMED_FAILED", Note: "核实未退", ChannelRefundNo: "NOT-ALLOWED",
	})
	require.Equal(t, v1.PermissionRechargeRefund, refundPolicy.seenAction)
	wantCode(t, err, xerr.RequestParamError)

	_, err = paymentRefund.ResolveManualRefund(actor(1), &v1.ResolveManualRefundRequest{
		Id: "1001", Revision: "2", Outcome: "CONFIRMED_SUCCEEDED", Note: "核实已退",
	})
	wantCode(t, err, xerr.CommerceNotFound)
}
