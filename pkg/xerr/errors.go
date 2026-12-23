// Package xerr 定义全局统一业务异常与错误码规范。
// 对标 SpringBlade 的 ResultCode 体系，为微服务与网关提供标准化的错误码与文案映射。
package xerr

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/go-blade/pkg/i18n"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const grpcBizPrefix = "BIZ_ERR:"

// CodeError 业务异常结构体，用于在业务逻辑中携带错误码与用户可读的提示信息。
// 兼容 SpringBlade 错误响应规范，支持在 Handler 中统一转换为 HTTP 响应。
type CodeError struct {
	// Code 业务错误码（如 200, 400, 500 或 40001 等业务子错误码）
	Code int `json:"code"`
	// Msg 用户可读的业务错误描述信息
	Msg string `json:"msg"`
}

// Error 实现 Go 标准库 error 接口，输出包含错误码与提示文案的格式化字符串。
func (e *CodeError) Error() string {
	return fmt.Sprintf("ErrCode:%d，ErrMsg:%s", e.Code, e.Msg)
}

// GetCode 获取当前异常所携带的业务错误码。
func (e *CodeError) GetCode() int {
	return e.Code
}

// GetMsg 获取当前异常所携带的错误提示文案。
func (e *CodeError) GetMsg() string {
	return e.Msg
}

// NewCodeError 构造并返回一个包含指定错误码和提示文案的 CodeError 实例。
// code: 业务错误码；msg: 错误描述文本。
func NewCodeError(code int, msg string) *CodeError {
	return &CodeError{Code: code, Msg: msg}
}

// NewLocalizedCodeError 按请求语言选择自定义业务文案。
func NewLocalizedCodeError(ctx context.Context, code int, chinese, english string) *CodeError {
	return NewCodeError(code, i18n.Text(ctx, chinese, english))
}

// NewCode 构造使用标准文案的业务错误，响应层可按请求语言翻译文案。
func NewCode(code int) *CodeError {
	return NewCodeError(code, MapErrMsg(code))
}

// NewErrMsg 构造并返回一个默认 500 服务器错误码的 CodeError 实例。
// msg: 自定义错误提示文本。
func NewErrMsg(msg string) *CodeError {
	return &CodeError{Code: ServerCommonError, Msg: msg}
}

// ToGrpcError 将业务错误或系统错误转换为标准 gRPC Status 错误。
// 若 err 为 *CodeError 且属于非 500 业务异常，会在 gRPC status message 中编码业务错误码，以便网关层无损还原；
// 若为 500 系统异常或未知错误，则转换为 codes.Internal。
func ToGrpcError(err error) error {
	if err == nil {
		return nil
	}
	if ce, ok := err.(*CodeError); ok {
		grpcCode := mapBizCodeToGrpc(ce.Code)
		if ce.Code == ServerCommonError {
			return status.Error(codes.Internal, ce.Msg)
		}
		return status.Error(grpcCode, fmt.Sprintf("%s%d:%s", grpcBizPrefix, ce.Code, ce.Msg))
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Internal, err.Error())
}

// ParseGrpcBizError 尝试从 gRPC status message 中解析出编码的业务错误码与消息。
func ParseGrpcBizError(msg string) (int, string, bool) {
	if !strings.HasPrefix(msg, grpcBizPrefix) {
		return 0, "", false
	}
	rest := strings.TrimPrefix(msg, grpcBizPrefix)
	idx := strings.IndexByte(rest, ':')
	if idx <= 0 {
		return 0, "", false
	}
	code, err := strconv.Atoi(rest[:idx])
	if err != nil {
		return 0, "", false
	}
	return code, rest[idx+1:], true
}

func mapBizCodeToGrpc(code int) codes.Code {
	switch code {
	case CommerceMethodUnsupported, CommerceImportInvalid, CommerceArithmeticInvalid, CommercePromoInvalid,
		CommerceBalanceSufficient, CommerceDirectPayAmountInvalid:
		return codes.InvalidArgument
	case CommerceNotFound:
		return codes.NotFound
	case CommerceCodeDuplicate, CommerceRequestConflict:
		return codes.AlreadyExists
	case CommerceConflict, CommerceSaleChanged, CommerceMultipleSKUs, CommerceRefundAlreadyHandled:
		return codes.Aborted
	case CommerceNotSaleable, CommercePointsInsufficient, CommerceAccountFrozen, CommerceStockInsufficient,
		CommerceReversalForbidden, CommerceKeyUnavailable, CommerceFileUnavailable, CommerceDeleteForbidden, CommerceVPNPlanConflict, CommerceRechargeUnavailable,
		CommercePromoUnavailable, CommercePromoIneligible, CommercePromoExhausted, CommercePromoReserveLimit,
		CommerceRefundDisabled, CommerceUserRefundDisabled, CommerceRefundWindowExpired, CommerceRefundLimitReached,
		CommerceDirectPayUnavailable, CommerceDirectOrderRefundBlocked, CommerceBalancePayDisabled, CommerceComboPayDisabled,
		CommerceUpgradeQuoteExpired, CommerceUpgradeCreditRefundBlocked, CommerceVPNPendingRenewalsRequired,
		CommerceVPNDowngradePending, CommerceVPNLIFORequired, CommerceVPNCancelDowngradeFirst, CommerceVPNCancelTooLate,
		CommerceVPNAccountFrozen, CommerceVPNAccountDeleted:
		return codes.FailedPrecondition
	case CommercePromoRateLimited:
		return codes.ResourceExhausted
	case CommerceScopeUnavailable:
		return codes.PermissionDenied
	case CommerceUnavailable:
		return codes.Unavailable
	case MailCredentialRequired, MailSSRFBlocked, MailTemplateInvalid, MailHeaderInjection:
		return codes.InvalidArgument
	case MailChannelNotFound, MailTemplateNotFound:
		return codes.NotFound
	case MailChannelConflict, MailTemplateConflict:
		return codes.Aborted
	case MailUnavailable, MailChannelDeleteForbidden:
		return codes.FailedPrecondition
	case MailTestRateLimited:
		return codes.ResourceExhausted
	case MailKeyringUnavailable, MailDeliveryFailed:
		return codes.Unavailable
	case ResourceUploadSizeMismatch, ResourceUploadContentInvalid, ResourcePublicEndpointInvalid:
		return codes.InvalidArgument
	case ResourceUploadSessionNotFound, ResourceUploadObjectMissing:
		return codes.NotFound
	case ResourceUploadSessionExpired, ResourceUploadSessionStateInvalid,
		ResourceAttachDisabled, ResourceAttachPurposeImmutable, ResourceStorageChanged:
		return codes.FailedPrecondition
	case NotifEventUnsupported, NotifAudienceEmpty, NotifTemplateInvalid,
		NotifWebhookSSRFBlocked, NotifQuietHoursInvalid:
		return codes.InvalidArgument
	case NotifTemplateNotFound, NotifWebhookNotFound, NotifDeliveryNotFound:
		return codes.NotFound
	case NotifIdempotencyConflict, NotifTemplateConflict, NotifWebhookConflict:
		return codes.Aborted
	case NotifDeliveryReplayInvalid:
		return codes.FailedPrecondition
	case NotifWebhookKeyringUnavailable, NotifWebhookTestFailed:
		return codes.Unavailable
	case OK:
		return codes.OK
	case RequestParamError, CaptchaError,
		PromptCodeImmutable, PromptTemplateInvalid, PromptVariableInvalid,
		PromptNotPublished, PromptDisabled, PromptDeleteForbidden, PromptRollbackTargetInvalid,
		PromptTypeInvalid, PromptPublishModeInvalid, PromptPublishModeConflict, PromptAutoPublishNoteRequired,
		PromptSystemPolicyInvalid,
		TagSelectionRuleInvalid, TagImmutableField, TagParentInvalid, TagCycleDetected,
		TagDepthExceeded, TagCategoryNotEmpty, TagHasChildren, TagStatusInvalid, TagCodeInvalid:
		return codes.InvalidArgument
	case Unauthorized, TokenExpired, TokenInvalid, PasswordError:
		return codes.Unauthenticated
	case Forbidden, TenantNotFound, AccountLocked, PromptDataScopeUnavailable, PromptSystemPolicyForbidden:
		return codes.PermissionDenied
	case NotFound, UserNotFound, DataNotExist, PromptNotFound, TagCategoryNotFound, TagNotFound, SettingDocNotFound:
		return codes.NotFound
	case DataAlreadyExist, PromptCodeDuplicate, TagCategoryCodeDuplicate, TagCodeDuplicate:
		return codes.AlreadyExists
	case PromptConflict, TagConflict, SettingsConflict, SettingDocConflict:
		return codes.Aborted
	case SettingDocInvalid:
		return codes.InvalidArgument
	case SettingsInvalidData:
		return codes.DataLoss
	case VPNOperatorGrantDisabled, VPNSubscriptionLinkDisabled, VPNAccountManualWriteDisabled,
		VPNAccountFrozen, VPNAccountDeleteBlocked, VPNAccountDeleteConfirmationRequired,
		AuthRegisterDisabled, AuthPasswordResetDisabled, AuthRememberLoginDisabled:
		return codes.FailedPrecondition
	case VPNLinkRevokeRateLimited:
		return codes.ResourceExhausted
	case ServiceUnavailable, PromptServiceUnavailable, TagRuntimeUnavailable, SettingsUnavailable:
		return codes.Unavailable
	case TooManyRequests:
		return codes.ResourceExhausted
	default:
		return codes.Internal
	}
}

// 常用 HTTP 与通用业务错误码定义（对标 SpringBlade ResultCode）
const (
	// OK 代表操作成功 (200)
	OK = 200
	// RequestParamError 代表请求参数有误或校验未通过 (400)
	RequestParamError = 400
	// Unauthorized 代表未携带身份凭证或登录已失效 (401)
	Unauthorized = 401
	// Forbidden 代表当前用户无权限访问目标资源 (403)
	Forbidden = 403
	// NotFound 代表请求的目标资源或路由不存在 (404)
	NotFound = 404
	// MethodNotAllowed 代表 HTTP 请求方法不支持 (405)
	MethodNotAllowed = 405
	// TooManyRequests 代表请求触发业务限频，需要稍后重试 (429)。
	TooManyRequests = 429
	// ServerCommonError 代表服务端发生未捕获的内部异常 (500)
	ServerCommonError = 500
	// ServiceUnavailable 代表当前能力未启用或暂时不可用 (503)。
	ServiceUnavailable = 503

	// TokenExpired 代表用户访问凭证已过期 (40001)
	TokenExpired = 40001
	// TokenInvalid 代表访问凭证签名无效或格式非法 (40002)
	TokenInvalid = 40002
	// TenantNotFound 代表请求指定的租户不存在或已被禁用 (40003)
	TenantNotFound = 40003
	// UserNotFound 代表指定的用户账号不存在 (40004)
	UserNotFound = 40004
	// PasswordError 代表用户密码输入错误 (40005)
	PasswordError = 40005
	// CaptchaError 代表图形验证码或短信验证码校验失败 (40006)
	CaptchaError = 40006
	// DataNotExist 代表业务查询的主体记录在数据源中不存在 (40007)
	DataNotExist = 40007
	// DataAlreadyExist 代表唯一索引冲突或业务数据重复操作 (40008)
	DataAlreadyExist = 40008
	// AccountLocked 代表账号因连续密码错误触发防暴力破解临时锁定 (40009)
	AccountLocked = 40009

	// PromptNotFound 代表提示词不存在或超出可访问范围 (48001)
	PromptNotFound = 48001
	// PromptCodeDuplicate 代表提示词编码已存在或已被逻辑删除记录占用 (48002)
	PromptCodeDuplicate = 48002
	// PromptCodeImmutable 代表提示词编码创建后不可修改 (48003)
	PromptCodeImmutable = 48003
	// PromptConflict 代表提示词已被其他操作并发修改，lockVersion 陈旧 (48004)
	PromptConflict = 48004
	// PromptTemplateInvalid 代表提示词模板不合法 (48005)
	PromptTemplateInvalid = 48005
	// PromptVariableInvalid 代表提示词变量定义或运行时输入不合法 (48006)
	PromptVariableInvalid = 48006
	// PromptNotPublished 代表提示词尚未发布 (48007)
	PromptNotPublished = 48007
	// PromptDisabled 代表提示词已停用 (48008)
	PromptDisabled = 48008
	// PromptDeleteForbidden 代表存在发布历史的提示词不允许删除 (48009)
	PromptDeleteForbidden = 48009
	// PromptRollbackTargetInvalid 代表回滚目标版本不合法 (48010)
	PromptRollbackTargetInvalid = 48010
	// PromptServiceUnavailable 代表提示词服务暂不可用 (48011)
	PromptServiceUnavailable = 48011
	// PromptTypeInvalid 代表提示词类型无效 (48012)
	PromptTypeInvalid = 48012
	// PromptPublishModeInvalid 代表提示词发布方式无效 (48013)
	PromptPublishModeInvalid = 48013
	// PromptPublishModeConflict 代表当前发布方式不允许执行该操作 (48014)
	PromptPublishModeConflict = 48014
	// PromptAutoPublishNoteRequired 代表自动发布必须填写变更说明 (48015)
	PromptAutoPublishNoteRequired = 48015
	// PromptDataScopeUnavailable 代表提示词数据权限未配置或暂不可用 (48016)
	PromptDataScopeUnavailable = 48016
	// PromptSystemPolicyForbidden 代表无权维护系统提示词策略 (48017)
	PromptSystemPolicyForbidden = 48017
	// PromptSystemPolicyInvalid 代表系统提示词策略配置不合法 (48018)
	PromptSystemPolicyInvalid = 48018

	// TagCategoryNotFound 代表标签分类不存在 (48101)
	TagCategoryNotFound = 48101
	// TagNotFound 代表标签不存在 (48102)
	TagNotFound = 48102
	// TagCategoryCodeDuplicate 代表标签分类编码已存在或被删除记录占用 (48103)
	TagCategoryCodeDuplicate = 48103
	// TagCodeDuplicate 代表分类内标签编码已存在或被删除记录占用 (48104)
	TagCodeDuplicate = 48104
	// TagSelectionRuleInvalid 代表标签分类选择规则不合法 (48105)
	TagSelectionRuleInvalid = 48105
	// TagImmutableField 代表不可变字段不允许修改 (48106)
	TagImmutableField = 48106
	// TagParentInvalid 代表父标签不合法 (48107)
	TagParentInvalid = 48107
	// TagCycleDetected 代表标签层级存在循环 (48108)
	TagCycleDetected = 48108
	// TagDepthExceeded 代表标签层级超过最大深度 (48109)
	TagDepthExceeded = 48109
	// TagCategoryNotEmpty 代表标签分类下仍存在未删除标签 (48110)
	TagCategoryNotEmpty = 48110
	// TagHasChildren 代表标签下仍存在未删除子标签 (48111)
	TagHasChildren = 48111
	// TagConflict 代表标签分类或标签已被其他操作并发修改，lockVersion 陈旧 (48112)
	TagConflict = 48112
	// TagStatusInvalid 代表标签状态不合法 (48113)
	TagStatusInvalid = 48113
	// TagCodeInvalid 代表标签分类或标签编码格式不合法 (48114)
	TagCodeInvalid = 48114
	// TagRuntimeUnavailable 代表标签运行时服务暂不可用 (48115)
	TagRuntimeUnavailable = 48115
)

// codeMsgMap 维护错误码与默认标准中文提示语的映射关系字典
var codeMsgMap = map[int]string{
	OK:                 "操作成功",
	RequestParamError:  "请求参数错误",
	Unauthorized:       "请求未授权",
	Forbidden:          "无权访问当前资源",
	NotFound:           "请求资源不存在",
	MethodNotAllowed:   "请求方法不允许",
	TooManyRequests:    "请求过于频繁，请稍后重试",
	ServerCommonError:  "服务器内部错误",
	ServiceUnavailable: "当前功能不可用",

	TokenExpired:     "Token已过期，请重新登录",
	TokenInvalid:     "无效的访问令牌",
	TenantNotFound:   "租户不存在或已被禁用",
	UserNotFound:     "用户不存在",
	PasswordError:    "用户名或密码错误",
	CaptchaError:     "验证码错误或已失效",
	DataNotExist:     "查询数据不存在",
	DataAlreadyExist: "数据已存在，请勿重复操作",
	AccountLocked:    "密码连续错误次数过多，账号已临时锁定，请稍后再试",

	PromptNotFound:                "提示词不存在",
	PromptCodeDuplicate:           "提示词编码已存在",
	PromptCodeImmutable:           "提示词编码创建后不可修改",
	PromptConflict:                "提示词已被其他操作修改，请刷新后重试",
	PromptTemplateInvalid:         "提示词模板不合法",
	PromptVariableInvalid:         "提示词变量不合法",
	PromptNotPublished:            "提示词尚未发布",
	PromptDisabled:                "提示词已停用",
	PromptDeleteForbidden:         "存在发布历史的提示词不允许删除",
	PromptRollbackTargetInvalid:   "回滚目标版本不合法",
	PromptServiceUnavailable:      "提示词服务暂不可用",
	PromptTypeInvalid:             "提示词类型无效",
	PromptPublishModeInvalid:      "提示词发布方式无效",
	PromptPublishModeConflict:     "当前发布方式不允许执行该操作",
	PromptAutoPublishNoteRequired: "自动发布必须填写变更说明",
	PromptDataScopeUnavailable:    "提示词数据权限未配置或暂不可用",
	PromptSystemPolicyForbidden:   "无权维护系统提示词策略",
	PromptSystemPolicyInvalid:     "系统提示词策略配置不合法",

	TagCategoryNotFound:      "标签分类不存在",
	TagNotFound:              "标签不存在",
	TagCategoryCodeDuplicate: "标签分类编码已存在",
	TagCodeDuplicate:         "标签编码已存在",
	TagSelectionRuleInvalid:  "标签分类选择规则不合法",
	TagImmutableField:        "不可变字段不允许修改",
	TagParentInvalid:         "父标签不合法",
	TagCycleDetected:         "标签层级存在循环",
	TagDepthExceeded:         "标签层级超过最大深度",
	TagCategoryNotEmpty:      "标签分类下仍存在标签",
	TagHasChildren:           "标签下仍存在子标签",
	TagConflict:              "数据已被其他操作修改，请刷新后重试",
	TagStatusInvalid:         "标签状态不合法",
	TagCodeInvalid:           "标签编码格式不合法",
	TagRuntimeUnavailable:    "标签运行时服务暂不可用",

	SettingsInvalidData:           "运行时配置数据无效",
	SettingsConflict:              "设置已被其他操作修改，请刷新最新值后重试",
	SettingsUnavailable:           "设置服务暂不可用，请稍后重试",
	VPNOperatorGrantDisabled:      "当前租户已暂停运营发放新的 VPN 订阅",
	VPNSubscriptionLinkDisabled:   "当前租户已暂停获取原生订阅链接",
	VPNAccountManualWriteDisabled: "当前租户已暂停提交新的 VPN 人工账户操作",
	SettingDocNotFound:            "设置文档组不存在或未声明",
	SettingDocInvalid:             "设置文档参数校验未通过",
	SettingDocConflict:            "设置文档已被其他操作修改，请加载最新内容后重试",
	AuthRegisterDisabled:          "当前租户未开放自助注册",
	AuthPasswordResetDisabled:     "当前租户未开放自助找回密码",
	AuthRememberLoginDisabled:     "当前租户未开放保持登录会话",

	CommerceUnavailable:                "商城暂不可用",
	CommerceMethodUnsupported:          "当前仅支持积分兑换",
	CommerceNotFound:                   "记录不存在或无权访问",
	CommerceCodeDuplicate:              "编码已被占用",
	CommerceConflict:                   "记录已变更，请刷新",
	CommerceSaleChanged:                "成交条件已变化，请重新确认",
	CommerceNotSaleable:                "商品或规格当前不可兑换",
	CommercePointsInsufficient:         "可用积分不足",
	CommerceAccountFrozen:              "积分账户已冻结",
	CommerceStockInsufficient:          "可用库存不足",
	CommerceRequestConflict:            "请求号与原操作参数不一致",
	CommerceReversalForbidden:          "此记录不可撤销或已撤销",
	CommerceImportInvalid:              "整批导入校验失败",
	CommerceKeyUnavailable:             "库存交付暂不可用",
	CommerceFileUnavailable:            "资料暂不可下载，请稍后重试",
	CommerceDeleteForbidden:            "存在业务引用，不能删除",
	CommerceScopeUnavailable:           "无法确认当前数据权限",
	CommerceArithmeticInvalid:          "积分数值超出允许范围",
	CommerceVPNPlanConflict:            "已有套餐，可在已购周期全部结束后更换",
	CommerceMultipleSKUs:               "此商品包含多个规格，请在规格管理中逐个编辑",
	CommerceRechargeUnavailable:        "当前充值或所选支付方式不可用，请刷新后重新选择",
	CommercePromoUnavailable:           "当前暂未开放优惠码活动",
	CommercePromoInvalid:               "优惠码无效或已失效",
	CommercePromoIneligible:            "当前充值金额或方式不满足该优惠码条件",
	CommercePromoExhausted:             "该优惠码已领完或已达到使用上限",
	CommercePromoReserveLimit:          "您有一笔待支付的优惠订单，请先完成支付或取消后再试",
	CommercePromoRateLimited:           "优惠码尝试过于频繁，请稍后再试",
	CommerceRefundDisabled:             "当前支付服务商未开启退款功能",
	CommerceUserRefundDisabled:         "当前支付渠道暂不支持用户自助申请退款",
	CommerceRefundWindowExpired:        "已超过 30 天可申请退款期限",
	CommerceRefundLimitReached:         "该订单退款申请已达次数上限",
	CommerceRefundAlreadyHandled:       "该退款申请已被处理或买家已撤销，请刷新后查看",
	CommerceDirectPayUnavailable:       "商品在线直付暂未开启或当前无可用支付方式",
	CommerceBalanceSufficient:          "当前可用余额已足够全额支付，请直接使用余额购买",
	CommerceDirectPayAmountInvalid:     "直付实付金额须在 ¥0.01 至 ¥1,000,000.00 之间",
	CommerceDirectOrderRefundBlocked:   "该笔直付订单已自动成交，请勿直接申请充值退款",
	CommerceBalancePayDisabled:         "当前已关闭站内余额支付，请使用其他支付方式",
	CommerceComboPayDisabled:           "当前已关闭余额组合抵扣，请使用全额在线支付",
	CommerceUpgradeQuoteExpired:        "升级折抵报价已过期，请刷新页面重新确认",
	CommerceUpgradeCreditRefundBlocked: "当前订阅存在后续关联订单或升级折抵已锁定，暂不支持直接取消",
	CommerceVPNPendingRenewalsRequired: "您有待生效的续期订单，请先取消待生效续期后再变更套餐",
	CommerceVPNDowngradePending:        "您已有待生效的降级预约，请先取消降级预约后再操作",
	CommerceVPNLIFORequired:            "存在更新的待生效周期，请按后进先出顺序先取消后续订单",
	CommerceVPNCancelDowngradeFirst:    "当前存在待生效的降级预约，请先取消降级预约",
	CommerceVPNCancelTooLate:           "当前订阅已生效或超出可取消时限，无法自助取消",
	CommerceVPNAccountFrozen:           "当前 VPN 账户已被冻结，暂不可购买或续期 VPN 商品",
	CommerceVPNAccountDeleted:          "关联 VPN 账户已被管理员强制删除，该订单已终止，无法自助取消退款",

	VPNAccountFrozen:                     "当前 VPN 账户已被冻结，操作已拦截",
	VPNAccountDeleteBlocked:              "存在未完结管理操作、待履约商城订单或在途订阅变更任务，暂不可删除",
	VPNLinkRevokeRateLimited:             "24 小时内重置订阅链接次数已达上限，请稍后再试",
	VPNAccountDeleteConfirmationRequired: "账户存在生效主订阅、未生效续费或未来预约降档，请确认强制删除后重试",

	MailUnavailable:            "当前邮件服务未配置或已停用",
	MailChannelNotFound:        "邮件通道不存在",
	MailChannelConflict:        "邮件通道配置已被修改，请刷新后重试",
	MailChannelDeleteForbidden: "活跃启用中的邮件通道不允许直接删除",
	MailCredentialRequired:     "新增邮件通道必须提供认证凭据",
	MailKeyringUnavailable:     "邮件凭据加密密钥环未就绪",
	MailSSRFBlocked:            "目标邮件地址被安全策略拦截",
	MailTemplateNotFound:       "邮件模板场景不存在",
	MailTemplateInvalid:        "邮件模板格式或变量不合法",
	MailTemplateConflict:       "邮件模板或品牌配置已被修改，请刷新后重试",
	MailHeaderInjection:        "邮件头字段包含非法换行或控制字符",
	MailTestRateLimited:        "测试邮件发送过于频繁，请稍后再试",
	MailDeliveryFailed:         "邮件投递失败，请检查通道诊断信息",

	ResourceUploadSessionNotFound:     "上传会话不存在或无权访问",
	ResourceUploadSessionExpired:      "上传会话已过期，请重新发起上传",
	ResourceUploadSessionStateInvalid: "当前上传会话状态不允许执行该操作",
	ResourceUploadObjectMissing:       "存储中未找到已上传的文件对象，请重新上传",
	ResourceUploadSizeMismatch:        "上传文件实际大小与声明不符或超出限制",
	ResourceUploadContentInvalid:      "上传文件内容类型或扩展名未通过安全校验",
	ResourceAttachDisabled:            "该附件已停用，暂不支持预览、下载或生成临时链接",
	ResourceAttachPurposeImmutable:    "受保护用途附件不允许通过普通管理接口操作",
	ResourceStorageChanged:            "存储配置已变更或停用，请重新发起上传",
	ResourcePublicEndpointInvalid:     "公开访问端点必须是合法的 HTTP(S) 地址且不能包含凭据、查询参数或锚点",

	NotifEventUnsupported:          "不支持的通知事件编码",
	NotifIdempotencyConflict:       "相同幂等键对应的事件载荷摘要不一致",
	NotifAudienceEmpty:             "通知受众参数不合法或为空",
	NotifTemplateNotFound:          "通知模板不存在",
	NotifTemplateInvalid:           "通知模板格式、变量白名单或安全校验未通过",
	NotifTemplateConflict:          "通知模板已被其他操作并发修改，请加载最新内容后重试",
	NotifWebhookNotFound:           "Webhook 通道不存在或无权访问",
	NotifWebhookConflict:           "Webhook 通道名称重复或已被并发修改",
	NotifWebhookSSRFBlocked:        "Webhook 地址被安全策略拦截",
	NotifWebhookKeyringUnavailable: "Webhook 凭据加密密钥环不可用",
	NotifWebhookTestFailed:         "Webhook 连通性测试失败",
	NotifDeliveryNotFound:          "投递审计记录不存在或无权访问",
	NotifDeliveryReplayInvalid:     "仅失败或死信状态的投递记录允许重放",
	NotifQuietHoursInvalid:         "免打扰时段或时区参数不合法",
}

// MapErrMsg 根据错误码获取标准错误提示。
// 如果传入的 errCode 未在字典中注册，则兜底返回友好的默认提示。
func MapErrMsg(errCode int) string {
	if msg, ok := codeMsgMap[errCode]; ok {
		return msg
	}
	return "服务器开小差了，请稍后再试"
}

// MapErrMsgLocale 根据语言和错误码返回标准文案，未知错误码使用对应语种的兜底文案。
func MapErrMsgLocale(locale string, errCode int) string {
	if i18n.NormalizeLocale(locale) == i18n.LocaleEN {
		if msg, ok := codeMsgMapEN[errCode]; ok {
			return msg
		}
		return "Something went wrong. Please try again later."
	}
	return MapErrMsg(errCode)
}

// MapErrMsgCtx 根据请求上下文的语言返回标准错误码文案。
func MapErrMsgCtx(ctx context.Context, errCode int) string {
	return MapErrMsgLocale(i18n.FromLocale(ctx), errCode)
}

// LocalizeErrMsg 翻译空文案或标准中文文案，并保留调用方提供的自定义文案。
func LocalizeErrMsg(ctx context.Context, errCode int, msg string) string {
	if msg == "" || msg == MapErrMsg(errCode) {
		return MapErrMsgCtx(ctx, errCode)
	}
	return msg
}
