// Package v1 定义 VPN 服务的 RPC 契约和共享授权标识。
package v1

const (
	// PermissionPanelView 允许平台运营查询面板状态和入站目录。
	PermissionPanelView = "vpn:panel:view"
	// PermissionPanelEdit 允许新增、编辑和删除平台面板。
	PermissionPanelEdit = "vpn:panel:edit"
	// PermissionPanelProbe 允许独立测试面板连通性和刷新入站目录。
	PermissionPanelProbe = "vpn:panel:probe"
	// PermissionPanelPlanView 允许平台运营查看目标租户套餐和面板绑定。
	PermissionPanelPlanView = "vpn:panel:plan-view"
	// PermissionPanelPlanEdit 允许平台运营启用或停用面板与目标租户套餐的绑定。
	PermissionPanelPlanEdit = "vpn:panel:plan-edit"
	// PanelMenuPath 是 Saber 面板状态页的菜单路径。
	PanelMenuPath = "/vpn/panel"
	// PermissionAccountView 允许查询当前数据范围内的 VPN 账户。
	PermissionAccountView = "vpn:account:view"
	// PermissionAccountBind 允许平台预览并绑定固定面板的存量账户。
	PermissionAccountBind = "vpn:account:bind"
	// AccountMenuPath 是 Saber VPN 账户页的菜单路径。
	AccountMenuPath = "/vpn/accounts"
	// PermissionAccountCreate 允许为当前租户的授权用户创建 VPN 账户。
	PermissionAccountCreate = "vpn:account:create"
	// PermissionAccountState 允许停用和恢复 VPN 账户。
	PermissionAccountState = "vpn:account:state"
	// PermissionAccountQuota 允许调整账户流量配额。
	PermissionAccountQuota = "vpn:account:quota"
	// PermissionAccountExpiry 允许调整账户到期时间。
	PermissionAccountExpiry = "vpn:account:expiry"
	// PermissionAccountDelete 允许在满足前置守卫条件后删除账户及清理幽灵记录。
	PermissionAccountDelete = "vpn:account:delete"
	// PermissionAccountOperations 允许查看和核实自己的操作记录。
	PermissionAccountOperations = "vpn:account:operations"
	// PermissionPlanView 允许读取租户共享的 VPN 套餐目录。
	PermissionPlanView = "vpn:plan:view"
	// PermissionPlanCreate 允许创建 VPN 套餐及首个草稿。
	PermissionPlanCreate = "vpn:plan:create"
	// PermissionPlanEdit 允许保存 VPN 套餐草稿。
	PermissionPlanEdit = "vpn:plan:edit"
	// PermissionPlanPublish 允许发布 VPN 套餐草稿。
	PermissionPlanPublish = "vpn:plan:publish"
	// PermissionPlanRetire 允许停售 VPN 套餐。
	PermissionPlanRetire = "vpn:plan:retire"
	// PlanMenuPath 是 Saber 套餐目录的菜单路径。
	PlanMenuPath = "/vpn/plans"
	// PermissionSubscriptionGrant 允许在当前租户和数据范围内发放套餐。
	PermissionSubscriptionGrant = "vpn:subscription:grant"
	// PermissionSubscriptionView 允许读取本人订阅。
	PermissionSubscriptionView = "vpn:subscription:self"
	// PermissionSubscriptionLink 允许读取本人原生客户端订阅链接。
	PermissionSubscriptionLink = "vpn:subscription:link"
)

// IsSubscriptionPermission 判断动作是否属于订阅精确授权。
func IsSubscriptionPermission(permission string) bool {
	switch permission {
	case PermissionSubscriptionGrant, PermissionSubscriptionView, PermissionSubscriptionLink:
		return true
	default:
		return false
	}
}

// IsSettingsPermission 判断动作是否属于 VPN 运行时设置精确授权。
func IsSettingsPermission(permission string) bool {
	switch permission {
	case PermissionSettingsView, PermissionSettingsEdit:
		return true
	default:
		return false
	}
}

// IsPanelPermission 判断动作是否属于平台面板管理。
func IsPanelPermission(permission string) bool {
	switch permission {
	case PermissionPanelView, PermissionPanelEdit, PermissionPanelProbe, PermissionPanelPlanView, PermissionPanelPlanEdit:
		return true
	default:
		return false
	}
}

// IsPlanPermission 判断动作是否属于租户共享的套餐目录。
func IsPlanPermission(permission string) bool {
	switch permission {
	case PermissionPlanView, PermissionPlanCreate, PermissionPlanEdit, PermissionPlanPublish, PermissionPlanRetire:
		return true
	default:
		return false
	}
}

// IsVPNPermission 判断动作是否属于 VPN 业务授权。
func IsVPNPermission(permission string) bool {
	return permission == PermissionAccountView || permission == PermissionAccountBind ||
		IsAccountManagementPermission(permission) || IsPlanPermission(permission) || IsPanelPermission(permission) ||
		IsSubscriptionPermission(permission) || IsSettingsPermission(permission)
}
