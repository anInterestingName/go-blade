// Package xerr 定义统一通知触达中台（MSG-BE-04 ~ MSG-BE-10）的稳定业务错误码（48701–48714）。
package xerr

const (
	// NotifEventUnsupported 表示未注册的通知事件编码 (48701)。
	NotifEventUnsupported = 48701
	// NotifIdempotencyConflict 表示相同幂等键对应了不同的事件载荷摘要 (48702)。
	NotifIdempotencyConflict = 48702
	// NotifAudienceEmpty 表示受众参数非法或解析结果为空 (48703)。
	NotifAudienceEmpty = 48703
	// NotifTemplateNotFound 表示指定的通知模板不存在 (48704)。
	NotifTemplateNotFound = 48704
	// NotifTemplateInvalid 表示通知模板格式、变量白名单或 HTML 清洗校验失败 (48705)。
	NotifTemplateInvalid = 48705
	// NotifTemplateConflict 表示通知模板并发版本冲突（lock_version 陈旧）(48706)。
	NotifTemplateConflict = 48706
	// NotifWebhookNotFound 表示 Webhook 通道不存在或无权访问 (48707)。
	NotifWebhookNotFound = 48707
	// NotifWebhookConflict 表示 Webhook 通道名称重复或并发版本冲突 (48708)。
	NotifWebhookConflict = 48708
	// NotifWebhookSSRFBlocked 表示 Webhook 目标地址被 SSRF 安全策略拦截 (48709)。
	NotifWebhookSSRFBlocked = 48709
	// NotifWebhookKeyringUnavailable 表示 Webhook 凭据加密密钥环不可用 (48710)。
	NotifWebhookKeyringUnavailable = 48710
	// NotifWebhookTestFailed 表示 Webhook 连通性测试失败 (48711)。
	NotifWebhookTestFailed = 48711
	// NotifDeliveryNotFound 表示投递审计记录不存在或无权访问 (48712)。
	NotifDeliveryNotFound = 48712
	// NotifDeliveryReplayInvalid 表示仅 FAILED 或 DEAD_LETTER 记录允许重放 (48713)。
	NotifDeliveryReplayInvalid = 48713
	// NotifQuietHoursInvalid 表示免打扰时段或 IANA 时区参数非法 (48714)。
	NotifQuietHoursInvalid = 48714
)
