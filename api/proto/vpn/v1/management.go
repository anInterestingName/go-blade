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

// IsAccountManagementPermission 识别要求可信内部调用方的账户管理权限。
func IsAccountManagementPermission(permission string) bool {
	switch permission {
	case PermissionAccountCreate, PermissionAccountState, PermissionAccountQuota, PermissionAccountExpiry, PermissionAccountOperations:
		return true
	default:
		return false
	}
}
