// Package v1 声明 VPN 业务域的运行时配置定义与共享授权常量。
package v1

import (
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
)

const (
	// SettingsNamespace 表示 VPN 业务域在运行时配置中心占用的命名空间。
	SettingsNamespace = "vpn"
	// KeyOperatorGrantEnabled 控制当前租户是否受理新的 VPN 运营发放请求。
	KeyOperatorGrantEnabled = "vpn.subscription.operator_grant_enabled"
	// KeyCommerceFulfillmentEnabled 控制当前租户是否受理新的商城履约。
	KeyCommerceFulfillmentEnabled = "vpn.subscription.commerce_fulfillment_enabled"
	// KeySelfLinkEnabled 控制当前租户用户能否获取原生订阅链接。
	KeySelfLinkEnabled = "vpn.subscription.self_link_enabled"
	// KeyAccountManualWriteEnabled 控制当前租户是否受理新的人工账户操作。
	KeyAccountManualWriteEnabled = "vpn.account.manual_write_enabled"
	// PermissionSettingsView 允许当前租户管理员查看 VPN 运行时设置。
	PermissionSettingsView = "vpn:settings:view"
	// PermissionSettingsEdit 允许当前租户管理员修改 VPN 运行时设置。
	PermissionSettingsEdit = "vpn:settings:edit"
	// SettingsMenuPath 是 Saber VPN 设置页面的菜单路径。
	SettingsMenuPath = "/vpn/settings"
)

// OperatorGrantEnabled 声明「允许运营发放 VPN 订阅」租户开关的完整元数据与默认行为。
// 运行期新发放校验默认采用权威读取；若权威源确认无显式记录，缺省取 true 以延续已启用部署的现有发放行为。
var OperatorGrantEnabled = tenantSwitch(KeyOperatorGrantEnabled, "允许后台手动开通订阅",
	"关闭后将暂停后台手动开通新订阅；已提交的开通任务、用户查看订阅与商城兑换开通不受影响。", false)

// CommerceFulfillmentEnabled 控制销售资格检查和新的商城履约受理。
var CommerceFulfillmentEnabled = tenantSwitch(KeyCommerceFulfillmentEnabled, "允许商城兑换自动开通",
	"关闭后将暂停受理新的商城兑换开通请求；已提交的订单会继续处理，未能开通的订单将自动退还积分。如需隐藏商品，请在商城设置中关闭销售。", true)

// SelfLinkEnabled 控制用户获取本人的 VPN 原生订阅链接。
var SelfLinkEnabled = tenantSwitch(KeySelfLinkEnabled, "允许用户获取订阅链接",
	"关闭后用户将无法获取新的订阅链接；已获取的链接在有效期内仍可继续使用。", false)

// AccountManualWriteEnabled 控制新的 VPN 人工账户创建、配额与到期时间变更请求（不包含冻结/解冻、吊销订阅与受控删除）。
var AccountManualWriteEnabled = tenantSwitch(KeyAccountManualWriteEnabled, "允许后台手动管理账户",
	"关闭后仅暂停后台手动创建账户、调整流量配额（quota）或修改到期时间（expiry）；应急冻结/解冻（state）、吊销订阅链接、受控删除账户、已提交的操作与订阅自动开通不受影响。", false)

func tenantSwitch(key, name, description string, allowService bool) settingsv1.Definition {
	return settingsv1.Definition{
		Key:                   key,
		Namespace:             SettingsNamespace,
		Type:                  settingsv1.ValueType_VALUE_TYPE_BOOL,
		Scope:                 settingsv1.ScopeTenant,
		DefaultBool:           true,
		AllowServicePrincipal: allowService,
		AllowedReadModes:      []settingsv1.ReadMode{settingsv1.ReadMode_READ_MODE_CACHED, settingsv1.ReadMode_READ_MODE_AUTHORITATIVE},
		DefaultReadMode:       settingsv1.ReadMode_READ_MODE_AUTHORITATIVE,
		ViewPermission:        PermissionSettingsView,
		EditPermission:        PermissionSettingsEdit,
		DisplayName:           name,
		Description:           description,
	}
}

// SettingsDefinitions 返回 VPN 业务域全部已声明的运行时配置定义副本。
func SettingsDefinitions() []settingsv1.Definition {
	return []settingsv1.Definition{
		OperatorGrantEnabled,
		CommerceFulfillmentEnabled,
		SelfLinkEnabled,
		AccountManualWriteEnabled,
	}
}
