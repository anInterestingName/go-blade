// Package commercev1 定义支付业务使用的运行时配置。
package commercev1

import settingsv1 "github.com/go-blade/api/proto/settings/v1"

// PaymentRechargeEnabled 控制当前租户是否接受新的余额充值。
var PaymentRechargeEnabled = settingsv1.Definition{
	Key:              "commerce.payment.recharge_enabled",
	Namespace:        SettingsNamespace,
	Type:             settingsv1.ValueType_VALUE_TYPE_BOOL,
	Scope:            settingsv1.ScopeTenant,
	AllowedReadModes: []settingsv1.ReadMode{settingsv1.ReadMode_READ_MODE_AUTHORITATIVE},
	DefaultReadMode:  settingsv1.ReadMode_READ_MODE_AUTHORITATIVE,
	ViewPermission:   PermissionPaymentSettingsView,
	EditPermission:   PermissionPaymentSettingsEdit,
	DisplayName:      "允许余额充值",
	Description:      "开启后，买家可使用已启用的方式创建余额充值订单。关闭时继续处理在途交易。",
}

// PaymentDirectPayEnabled 控制当前租户是否允许买家在商城在线直付购买商品（含余额组合抵扣）。
var PaymentDirectPayEnabled = settingsv1.Definition{
	Key:              "commerce.payment.direct_pay_enabled",
	Namespace:        SettingsNamespace,
	Type:             settingsv1.ValueType_VALUE_TYPE_BOOL,
	Scope:            settingsv1.ScopeTenant,
	AllowedReadModes: []settingsv1.ReadMode{settingsv1.ReadMode_READ_MODE_AUTHORITATIVE},
	DefaultReadMode:  settingsv1.ReadMode_READ_MODE_AUTHORITATIVE,
	ViewPermission:   PermissionPaymentSettingsView,
	EditPermission:   PermissionPaymentSettingsEdit,
	DisplayName:      "允许商品在线直付",
	Description:      "开启后，买家可在商城使用微信或支付宝直接购买商品（支持余额组合抵扣）。关闭时继续处理在途交易。",
}

// PromoRechargeEnabled 控制当前租户是否启用充值优惠码与营销活动。
var PromoRechargeEnabled = settingsv1.Definition{
	Key:       "commerce.promo.recharge_enabled",
	Namespace: SettingsNamespace,
	Type:      settingsv1.ValueType_VALUE_TYPE_BOOL,
	Scope:     settingsv1.ScopeTenant,
	AllowedReadModes: []settingsv1.ReadMode{
		settingsv1.ReadMode_READ_MODE_CACHED,
		settingsv1.ReadMode_READ_MODE_AUTHORITATIVE,
	},
	DefaultReadMode: settingsv1.ReadMode_READ_MODE_AUTHORITATIVE,
	ViewPermission:  PermissionPromoView,
	EditPermission:  PermissionPromoEdit,
	DisplayName:     "允许充值优惠码",
	Description:     "开启后，买家可在余额充值时试算并使用有效优惠码。关闭时拦截新试算与新带码下单，不影响已建单与在途回调。",
}

// IsPaymentSettingsPermission 判断是否为租户共有的支付配置操作。
func IsPaymentSettingsPermission(permission string) bool {
	return permission == PermissionPaymentSettingsView || permission == PermissionPaymentSettingsEdit
}

// IsPromoPermission 判断是否为充值优惠码域的精确动作权限。
func IsPromoPermission(permission string) bool {
	switch permission {
	case PermissionPromoView, PermissionPromoEdit, PermissionPromoCodeGenerate, PermissionPromoCodeExport:
		return true
	default:
		return false
	}
}
