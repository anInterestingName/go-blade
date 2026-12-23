package notification

import "github.com/go-blade/services/desk/internal/model"

const (
	// EventCommerceRefundPending 退款待运营审核通知。
	EventCommerceRefundPending = "commerce.refund.pending"
	// EventCommerceRefundResult 退款审批结果通知（强触达）。
	EventCommerceRefundResult = "commerce.refund.result"
	// EventCommerceDirectFallback 直购未成交兜底转余额通知（强触达）。
	EventCommerceDirectFallback = "commerce.direct_purchase.fallback"
	// EventSecurityAccountAlert 安全账号告警（预留 P0 强触达）。
	EventSecurityAccountAlert = "security.account.alert"
	// EventDeskNoticePublished 公告发布通知。
	EventDeskNoticePublished = "desk.notice.published"

	// ChannelInbox 站内个人收件箱通道。
	ChannelInbox = "INBOX"
	// ChannelEmail 邮件通道。
	ChannelEmail = "EMAIL"
	// ChannelWebhook Webhook / IM 机器人通道。
	ChannelWebhook = "WEBHOOK"
	// ChannelNotice 公告读扩散通道。
	ChannelNotice = "NOTICE"

	// LocaleZhCN 简体中文模板语言。
	LocaleZhCN = "zh-CN"
	// LocaleEnUS 英文模板语言。
	LocaleEnUS = "en-US"

	// FormatText 纯文本格式。
	FormatText = "TEXT"
	// FormatMarkdown Markdown 格式。
	FormatMarkdown = "MARKDOWN"
	// FormatHTML 受控 HTML 格式。
	FormatHTML = "HTML"

	// PriorityP0 紧急优先级。
	PriorityP0 = "P0"
	// PriorityP1 高优先级。
	PriorityP1 = "P1"
	// PriorityP2 普通优先级。
	PriorityP2 = "P2"
)

// TemplateVarSpec 描述事件变量白名单与预览示例。
type TemplateVarSpec struct {
	Name     string
	Label    string
	Required bool
	Example  string
}

// EventDefinition 定义单个统一通知事件的目录元数据。
type EventDefinition struct {
	Code            string
	NameZh          string
	NameEn          string
	DefaultPriority string
	Mandatory       bool
	DefaultChannels []string
	SupportsDigest  bool
	LegacyEventType string
	Variables       []TemplateVarSpec
	allowedVars     map[string]TemplateVarSpec
}

// AllowsVar 判断变量名是否在当前事件白名单中。
func (d EventDefinition) AllowsVar(name string) bool {
	_, ok := d.allowedVars[name]
	return ok
}

// HasChannel 判断事件是否声明支持目标通道。
func (d EventDefinition) HasChannel(ch string) bool {
	for _, c := range d.DefaultChannels {
		if c == ch {
			return true
		}
	}
	return false
}

var eventCatalog = buildEventCatalog()
var legacyToEventCode = buildLegacyMap(eventCatalog)

func buildEventCatalog() map[string]EventDefinition {
	defs := []EventDefinition{
		{
			Code:            EventCommerceRefundPending,
			NameZh:          "充值退款待审核",
			NameEn:          "Refund Review Pending",
			DefaultPriority: PriorityP1,
			Mandatory:       false,
			DefaultChannels: []string{ChannelInbox, ChannelEmail, ChannelWebhook},
			SupportsDigest:  true,
			LegacyEventType: model.InboxEventPaymentRefundPending,
			Variables: []TemplateVarSpec{
				{Name: "refund_id", Label: "退款单 ID", Required: true, Example: "1890001002003"},
				{Name: "amount_yuan", Label: "退款金额（元）", Required: true, Example: "100.00"},
				{Name: "points_yuan", Label: "涉及积分折算（元）", Required: false, Example: "0.00"},
				{Name: "manual_confirm", Label: "是否需人工确认", Required: false, Example: "false"},
			},
		},
		{
			Code:            EventCommerceRefundResult,
			NameZh:          "充值退款审批结果",
			NameEn:          "Refund Review Result",
			DefaultPriority: PriorityP1,
			Mandatory:       true,
			DefaultChannels: []string{ChannelInbox, ChannelEmail, ChannelWebhook},
			SupportsDigest:  false,
			LegacyEventType: model.InboxEventPaymentRefundResult,
			Variables: []TemplateVarSpec{
				{Name: "refund_id", Label: "退款单 ID", Required: true, Example: "1890001002003"},
				{Name: "recharge_id", Label: "充值单 ID", Required: false, Example: "1890001001001"},
				{Name: "amount_yuan", Label: "退款金额（元）", Required: true, Example: "100.00"},
				{Name: "points_yuan", Label: "退回积分折算（元）", Required: false, Example: "0.00"},
				{Name: "result", Label: "处理结果", Required: true, Example: "APPROVED"},
				{Name: "review_note", Label: "审核备注", Required: false, Example: "已原路退回"},
			},
		},
		{
			Code:            EventCommerceDirectFallback,
			NameZh:          "直购未成交转余额",
			NameEn:          "Direct Purchase Fallback to Balance",
			DefaultPriority: PriorityP1,
			Mandatory:       true,
			DefaultChannels: []string{ChannelInbox, ChannelEmail, ChannelWebhook},
			SupportsDigest:  false,
			LegacyEventType: model.InboxEventDirectPurchaseFallback,
			Variables: []TemplateVarSpec{
				{Name: "direct_id", Label: "直购单 ID", Required: true, Example: "1890002003004"},
				{Name: "product_name", Label: "商品名称", Required: true, Example: "月卡会员"},
				{Name: "amount_yuan", Label: "实付金额（元）", Required: true, Example: "29.00"},
				{Name: "reason_text", Label: "转余额原因", Required: true, Example: "商品库存不足"},
			},
		},
		{
			Code:            EventSecurityAccountAlert,
			NameZh:          "账号安全告警",
			NameEn:          "Account Security Alert",
			DefaultPriority: PriorityP0,
			Mandatory:       true,
			DefaultChannels: []string{ChannelInbox, ChannelEmail, ChannelWebhook},
			SupportsDigest:  false,
			Variables: []TemplateVarSpec{
				{Name: "action", Label: "安全动作", Required: true, Example: "password_reset"},
				{Name: "ip_masked", Label: "脱敏 IP", Required: false, Example: "203.0.113.*"},
				{Name: "occurred_at", Label: "发生时间", Required: true, Example: "2026-12-23 10:00:00 UTC"},
			},
		},
		{
			Code:            EventDeskNoticePublished,
			NameZh:          "系统公告发布",
			NameEn:          "Announcement Published",
			DefaultPriority: PriorityP2,
			Mandatory:       false,
			DefaultChannels: []string{ChannelNotice, ChannelWebhook},
			SupportsDigest:  false,
			Variables: []TemplateVarSpec{
				{Name: "notice_id", Label: "公告 ID", Required: true, Example: "1890003004005"},
				{Name: "title", Label: "公告标题", Required: true, Example: "系统维护公告"},
				{Name: "category", Label: "公告分类", Required: false, Example: "1"},
			},
		},
	}

	out := make(map[string]EventDefinition, len(defs))
	for _, d := range defs {
		d.allowedVars = make(map[string]TemplateVarSpec, len(d.Variables))
		for _, v := range d.Variables {
			d.allowedVars[v.Name] = v
		}
		out[d.Code] = d
	}
	return out
}

func buildLegacyMap(cat map[string]EventDefinition) map[string]string {
	out := make(map[string]string, len(cat))
	for code, d := range cat {
		if d.LegacyEventType != "" {
			out[d.LegacyEventType] = code
		}
	}
	return out
}

// AllEvents 按稳定顺序返回全部内置通知事件定义。
func AllEvents() []EventDefinition {
	order := []string{
		EventCommerceRefundPending,
		EventCommerceRefundResult,
		EventCommerceDirectFallback,
		EventSecurityAccountAlert,
		EventDeskNoticePublished,
	}
	out := make([]EventDefinition, 0, len(order))
	for _, code := range order {
		if def, ok := eventCatalog[code]; ok {
			out = append(out, def)
		}
	}
	return out
}

// LookupEvent 根据事件编码查询内置事件目录定义。
func LookupEvent(code string) (EventDefinition, bool) {
	def, ok := eventCatalog[code]
	return def, ok
}

// EventCodeFromLegacyType 将历史 Desk event_type 映射为统一 event_code。
func EventCodeFromLegacyType(legacy string) (string, bool) {
	code, ok := legacyToEventCode[legacy]
	return code, ok
}

// IsMandatoryEventCode 判断指定统一事件编码是否属于强触达白名单。
func IsMandatoryEventCode(code string) bool {
	def, ok := eventCatalog[code]
	return ok && def.Mandatory
}

// IsMandatoryLegacyEventType 判断历史 event_type 是否属于强触达白名单。
func IsMandatoryLegacyEventType(legacy string) bool {
	code, ok := legacyToEventCode[legacy]
	return ok && IsMandatoryEventCode(code)
}

// IsValidChannel 校验通知通道编码是否受支持。
func IsValidChannel(ch string) bool {
	return ch == ChannelInbox || ch == ChannelEmail || ch == ChannelWebhook || ch == ChannelNotice
}

// IsValidLocale 校验通知模板语言编码是否受支持。
func IsValidLocale(locale string) bool {
	return locale == LocaleZhCN || locale == LocaleEnUS
}

// IsValidFormat 校验通知模板格式是否受支持。
func IsValidFormat(format string) bool {
	return format == FormatText || format == FormatMarkdown || format == FormatHTML
}
