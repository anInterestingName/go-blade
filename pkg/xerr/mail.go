// Package xerr 定义邮件服务配置中心与发送模板的稳定业务错误码。
package xerr

const (
	// MailUnavailable 表示当前租户邮件服务未配置或已停用 (48401)。
	MailUnavailable = 48401
	// MailChannelNotFound 表示目标邮件通道不存在或无权访问 (48402)。
	MailChannelNotFound = 48402
	// MailChannelConflict 表示邮件通道配置存在并发版本冲突或名称重复 (48403)。
	MailChannelConflict = 48403
	// MailChannelDeleteForbidden 表示活跃启用中的邮件通道不允许直接删除 (48404)。
	MailChannelDeleteForbidden = 48404
	// MailCredentialRequired 表示新增邮件通道时缺少必填认证凭据 (48405)。
	MailCredentialRequired = 48405
	// MailKeyringUnavailable 表示邮件凭据加密密钥环未就绪或不可用 (48406)。
	MailKeyringUnavailable = 48406
	// MailSSRFBlocked 表示目标邮件主机或解析地址被 SSRF 安全策略拦截 (48407)。
	MailSSRFBlocked = 48407
	// MailTemplateNotFound 表示指定的邮件模板场景不存在 (48408)。
	MailTemplateNotFound = 48408
	// MailTemplateInvalid 表示邮件模板格式、编辑模式或占位变量不合法 (48409)。
	MailTemplateInvalid = 48409
	// MailTemplateConflict 表示邮件模板或品牌配置已被其他操作并发修改 (48410)。
	MailTemplateConflict = 48410
	// MailHeaderInjection 表示邮件头字段包含非法换行或控制字符 (48411)。
	MailHeaderInjection = 48411
	// MailTestRateLimited 表示测试诊断邮件触发每租户频控上限 (48412)。
	MailTestRateLimited = 48412
	// MailDeliveryFailed 表示上游 SMTP 或 HTTP 邮件服务商投递失败 (48413)。
	MailDeliveryFailed = 48413
)
