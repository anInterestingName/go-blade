// Package xerr 定义积分商城的稳定业务错误码。
package xerr

const (
	// CommerceUnavailable 表示商城依赖暂不可用。
	CommerceUnavailable = 48201
	// CommerceMethodUnsupported 表示当前仅支持积分。
	CommerceMethodUnsupported = 48202
	// CommerceNotFound 表示记录不存在或不可访问。
	CommerceNotFound = 48203
	// CommerceCodeDuplicate 表示编码永久占用。
	CommerceCodeDuplicate = 48204
	// CommerceConflict 表示编辑并发冲突。
	CommerceConflict = 48205
	// CommerceSaleChanged 表示成交条件已变化。
	CommerceSaleChanged = 48206
	// CommerceNotSaleable 表示商品当前不可兑换。
	CommerceNotSaleable = 48207
	// CommercePointsInsufficient 表示积分不足。
	CommercePointsInsufficient = 48208
	// CommerceAccountFrozen 表示账户冻结。
	CommerceAccountFrozen = 48209
	// CommerceStockInsufficient 表示库存不足。
	CommerceStockInsufficient = 48210
	// CommerceRequestConflict 表示请求号参数冲突。
	CommerceRequestConflict = 48211
	// CommerceReversalForbidden 表示条目不可冲正。
	CommerceReversalForbidden = 48212
	// CommerceImportInvalid 表示整批导入校验失败。
	CommerceImportInvalid = 48213
	// CommerceKeyUnavailable 表示库存密钥或密文不可用。
	CommerceKeyUnavailable = 48214
	// CommerceFileUnavailable 表示资料暂不可下载。
	CommerceFileUnavailable = 48215
	// CommerceDeleteForbidden 表示存在业务引用。
	CommerceDeleteForbidden = 48216
	// CommerceScopeUnavailable 表示缺少可信数据范围。
	CommerceScopeUnavailable = 48217
	// CommerceArithmeticInvalid 表示积分算术越界。
	CommerceArithmeticInvalid = 48218
	// CommerceVPNPlanConflict 表示买家已有与目标套餐冲突的有效或预约周期。
	CommerceVPNPlanConflict = 48219
	// CommerceMultipleSKUs 表示多规格商品须逐个规格编辑。
	CommerceMultipleSKUs = 48220
	// CommerceRechargeUnavailable 表示当前充值或支付方式已停止接收新单。
	CommerceRechargeUnavailable = 48221
	// CommerceRefundDisabled 表示当前支付服务商未开启退款功能。
	CommerceRefundDisabled = 48222
	// CommerceUserRefundDisabled 表示当前支付渠道暂不支持用户自助申请退款。
	CommerceUserRefundDisabled = 48223
	// CommerceRefundWindowExpired 表示已超过 30 天可申请退款期限。
	CommerceRefundWindowExpired = 48224
	// CommerceRefundLimitReached 表示该订单退款申请已达次数上限。
	CommerceRefundLimitReached = 48225
	// CommerceRefundAlreadyHandled 表示该退款申请已被处理或买家已撤销。
	CommerceRefundAlreadyHandled = 48226
)
