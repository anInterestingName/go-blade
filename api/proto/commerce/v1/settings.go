// Package commercev1 定义商城运行时配置契约。
package commercev1

import settingsv1 "github.com/go-blade/api/proto/settings/v1"

const (
	// SettingsNamespace 是商城运行时配置的命名空间。
	SettingsNamespace = "commerce"
	// SettingsMenuPath 是 Saber 商城设置页面的菜单路径。
	SettingsMenuPath = "/commerce/settings"
	// PaymentSettingsMenuPath 是 Saber 统一支付平台页面的菜单路径。
	PaymentSettingsMenuPath = "/commerce/payment-settings"
)

// FulfillmentVPNSalesEnabled 控制授权租户的 VPN 交付方销售资格，缺省停售。
var FulfillmentVPNSalesEnabled = settingsv1.Definition{
	Key:              "commerce.fulfillment.vpn.sales_enabled",
	Namespace:        SettingsNamespace,
	Type:             settingsv1.ValueType_VALUE_TYPE_BOOL,
	Scope:            settingsv1.ScopeTenant,
	AllowedReadModes: []settingsv1.ReadMode{settingsv1.ReadMode_READ_MODE_CACHED, settingsv1.ReadMode_READ_MODE_AUTHORITATIVE},
	DefaultReadMode:  settingsv1.ReadMode_READ_MODE_AUTHORITATIVE,
	ViewPermission:   PermissionSettingsView,
	EditPermission:   PermissionSettingsEdit,
	DisplayName:      "允许销售 VPN 商品",
	Description:      "关闭后，买家端将隐藏 VPN 商品并暂停新购买；已支付订单会继续完成开通，草稿仍可编辑。",
}

// SettingsDefinitions 返回商城业务域的受管配置定义。
func SettingsDefinitions() []settingsv1.Definition {
	return []settingsv1.Definition{FulfillmentVPNSalesEnabled}
}
