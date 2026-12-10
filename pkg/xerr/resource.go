// Package xerr 定义资源与附件管理域的稳定业务错误码。
package xerr

const (
	// ResourceUploadSessionNotFound 表示直传上传会话不存在、已删除或不属于当前租户/用户 (48501)。
	ResourceUploadSessionNotFound = 48501
	// ResourceUploadSessionExpired 表示直传上传会话已过期，禁止再确认落库 (48502)。
	ResourceUploadSessionExpired = 48502
	// ResourceUploadSessionStateInvalid 表示直传上传会话状态非法，不允许当前流转操作 (48503)。
	ResourceUploadSessionStateInvalid = 48503
	// ResourceUploadObjectMissing 表示确认直传时远端存储对象尚未上传完成或不存在 (48504)。
	ResourceUploadObjectMissing = 48504
	// ResourceUploadSizeMismatch 表示远端对象实际体积与申报大小不符或超出限制 (48505)。
	ResourceUploadSizeMismatch = 48505
	// ResourceUploadContentInvalid 表示上传文件头魔数或扩展名未通过安全校验 (48506)。
	ResourceUploadContentInvalid = 48506
	// ResourceAttachDisabled 表示目标附件已停用，禁止预览、下载或签发新的预签名链接 (48507)。
	ResourceAttachDisabled = 48507
	// ResourceAttachPurposeImmutable 表示受保护用途附件不允许通过普通附件管理接口读取或修改 (48508)。
	ResourceAttachPurposeImmutable = 48508
	// ResourceStorageChanged 表示直传期间租户存储配置发生变更、停用或指纹漂移 (48509)。
	ResourceStorageChanged = 48509
	// ResourcePublicEndpointInvalid 表示对象存储 public_endpoint 非合法 HTTP(S) 地址或包含非法成分 (48510)。
	ResourcePublicEndpointInvalid = 48510
)
