// Package xerr 定义 VPN 服务域的稳定业务错误码。
package xerr

const (
	// VPNAccountFrozen 表示当前 VPN 账户已被冻结，禁止发放订阅、获取或重置订阅链接 (48601)。
	VPNAccountFrozen = 48601
	// VPNAccountDeleteBlocked 表示账户存在未完结管理操作、待履约商城订单或在途订阅变更任务，禁止删除（不可 force 绕过）(48602)。
	VPNAccountDeleteBlocked = 48602
	// VPNLinkRevokeRateLimited 表示用户自助重置订阅链接 24 小时内超过次数上限 (48603)。
	VPNLinkRevokeRateLimited = 48603
	// VPNAccountDeleteConfirmationRequired 表示账户存在生效主订阅、未生效续费或未来预约降档，须管理员强确认（force=true）后方可删除 (48604)。
	VPNAccountDeleteConfirmationRequired = 48604
)
