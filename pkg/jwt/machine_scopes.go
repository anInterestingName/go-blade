// Package jwt 提供用户和机器令牌的验证规则。
package jwt

import "regexp"

const (
	// RPCScopePrefix 保留给内部 RPC 的协议 scope 前缀。
	RPCScopePrefix = "blade.rpc."
	// RPCMachineScope 标记仅向受管机器客户端签发的访问令牌。
	RPCMachineScope = RPCScopePrefix + "machine"
)

var rpcTenantID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,12}$`)

// RPCTenantScope 返回此租户在机器令牌中的签名授权，非法租户返回空字符串。
func RPCTenantScope(tenantID string) string {
	if !rpcTenantID.MatchString(tenantID) {
		return ""
	}
	return RPCScopePrefix + "tenant:" + tenantID
}
