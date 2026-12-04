// Package commercev1 定义支付业务使用的运行时配置。
package commercev1

import settingsv1 "github.com/go-blade/api/proto/settings/v1"

// PaymentRechargeEnabled 控制当前租户是否接受新的积分充值。
var PaymentRechargeEnabled = settingsv1.Definition{
	Key:              "commerce.payment.recharge_enabled",
	Namespace:        SettingsNamespace,
	Type:             settingsv1.ValueType_VALUE_TYPE_BOOL,
	Scope:            settingsv1.ScopeTenant,
	AllowedReadModes: []settingsv1.ReadMode{settingsv1.ReadMode_READ_MODE_AUTHORITATIVE},
	DefaultReadMode:  settingsv1.ReadMode_READ_MODE_AUTHORITATIVE,
	ViewPermission:   PermissionPaymentSettingsView,
	EditPermission:   PermissionPaymentSettingsEdit,
	DisplayName:      "允许积分充值",
	Description:      "开启后，买家可使用已启用的方式创建充值订单。关闭时继续处理在途交易。",
}

// IsPaymentSettingsPermission 判断是否为租户共有的支付配置操作。
func IsPaymentSettingsPermission(permission string) bool {
	return permission == PermissionPaymentSettingsView || permission == PermissionPaymentSettingsEdit
}
