package v1

// AccountChangePermission 将账户动作映射到精确权限。
func AccountChangePermission(action string) string {
	switch action {
	case "create":
		return PermissionAccountCreate
	case "state":
		return PermissionAccountState
	case "quota":
		return PermissionAccountQuota
	case "expiry":
		return PermissionAccountExpiry
	default:
		return ""
	}
}

// AccountChangePermissions 按账户变更动作及请求携带字段动态计算所需精确权限列表。
// 对 "update" 动作按 Enabled、QuotaBytes、ExpiresAt 是否非 nil 依次收集对应权限；
// 若请求为 nil 或 "update" 未携带任何变更字段，返回空切片由网关或服务端拦截。
func AccountChangePermissions(req *AccountChangeRequest) []string {
	if req == nil {
		return nil
	}
	switch req.GetAction() {
	case "create":
		return []string{PermissionAccountCreate}
	case "state":
		return []string{PermissionAccountState}
	case "quota":
		return []string{PermissionAccountQuota}
	case "expiry":
		return []string{PermissionAccountExpiry}
	case "update":
		var perms []string
		if req.Enabled != nil {
			perms = append(perms, PermissionAccountState)
		}
		if req.QuotaBytes != nil {
			perms = append(perms, PermissionAccountQuota)
		}
		if req.ExpiresAt != nil {
			perms = append(perms, PermissionAccountExpiry)
		}
		return perms
	default:
		return nil
	}
}

// IsAccountManagementPermission 识别要求可信内部调用方的账户管理权限。
func IsAccountManagementPermission(permission string) bool {
	switch permission {
	case PermissionAccountCreate, PermissionAccountState, PermissionAccountQuota, PermissionAccountExpiry, PermissionAccountDelete, PermissionAccountOperations:
		return true
	default:
		return false
	}
}
