// Package xerr 定义运行时配置与运营发放开关的稳定业务错误码。
package xerr

const (
	// SettingsInvalidData 表示受管运行时配置存储记录损坏或数值类型不合法，不自动触发熔断与重试。
	SettingsInvalidData = 48301
	// SettingsConflict 表示设置已被其他操作并发修改，调用方提供的期望版本已过期。
	SettingsConflict = 48302
	// SettingsUnavailable 表示运行时配置服务或其权威存储暂不可用，调用方应按可重试不可用处理。
	SettingsUnavailable = 48303
	// VPNOperatorGrantDisabled 表示当前租户已暂停受理新的 VPN 运营发放请求。
	VPNOperatorGrantDisabled = 48304
	// VPNSubscriptionLinkDisabled 表示当前租户已暂停获取原生订阅链接。
	VPNSubscriptionLinkDisabled = 48305
	// VPNAccountManualWriteDisabled 表示当前租户已暂停提交新的 VPN 人工账户操作。
	VPNAccountManualWriteDisabled = 48306
	// SettingDocNotFound 表示请求的结构化设置文档组不存在或未声明。
	SettingDocNotFound = 48307
	// SettingDocInvalid 表示结构化设置文档载荷校验未通过（如数值越界、非法协议 URL）。
	SettingDocInvalid = 48308
	// SettingDocConflict 表示结构化设置文档已被其他操作并发修改，调用方提供的期望版本已过期。
	SettingDocConflict = 48309
	// AuthRegisterDisabled 表示当前租户未开放访客自助注册。
	AuthRegisterDisabled = 48310
	// AuthPasswordResetDisabled 表示当前租户未开放访客自助找回密码。
	AuthPasswordResetDisabled = 48311
	// AuthRememberLoginDisabled 表示当前租户未开放保持登录会话。
	AuthRememberLoginDisabled = 48312
)
