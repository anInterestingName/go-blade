package notification

import (
	"context"
	"errors"
	"html"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/desk/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

type defaultTemplate struct {
	EventCode    string
	Channel      string
	Locale       string
	TitleTpl     string
	BodyTpl      string
	ActionURLTpl string
	Format       string
}

var (
	placeholderPattern = regexp.MustCompile(`\{\{\s*([a-zA-Z0-9_]+)\s*\}\}`)
)

func builtinTemplates() []defaultTemplate {
	return []defaultTemplate{
		// commerce.refund.pending
		{EventCommerceRefundPending, ChannelInbox, LocaleZhCN, "新的充值退款申请待审核（¥{{amount_yuan}}）", "退款单 {{refund_id}} 待运营审核，金额 ¥{{amount_yuan}}，积分折算 ¥{{points_yuan}}。", "/commerce/orders?tab=refund-review&refund_id={{refund_id}}", FormatText},
		{EventCommerceRefundPending, ChannelInbox, LocaleEnUS, "Refund review pending (¥{{amount_yuan}})", "Refund {{refund_id}} is waiting for review. Amount: ¥{{amount_yuan}}, points value: ¥{{points_yuan}}.", "/commerce/orders?tab=refund-review&refund_id={{refund_id}}", FormatText},
		{EventCommerceRefundPending, ChannelEmail, LocaleZhCN, "【待审核】充值退款申请 {{refund_id}}", "您好，退款单 {{refund_id}} 申请退款 ¥{{amount_yuan}}（积分折算 ¥{{points_yuan}}），请及时前往运营后台审核。", "/commerce/orders?tab=refund-review&refund_id={{refund_id}}", FormatText},
		{EventCommerceRefundPending, ChannelEmail, LocaleEnUS, "[Action Required] Refund review {{refund_id}}", "Refund request {{refund_id}} for ¥{{amount_yuan}} (points value ¥{{points_yuan}}) is pending review.", "/commerce/orders?tab=refund-review&refund_id={{refund_id}}", FormatText},
		{EventCommerceRefundPending, ChannelWebhook, LocaleZhCN, "充值退款待审核：{{refund_id}}", "退款金额：¥{{amount_yuan}} | 积分折算：¥{{points_yuan}} | 人工确认：{{manual_confirm}}", "/commerce/orders?tab=refund-review&refund_id={{refund_id}}", FormatMarkdown},
		{EventCommerceRefundPending, ChannelWebhook, LocaleEnUS, "Refund pending: {{refund_id}}", "Amount: ¥{{amount_yuan}} | Points: ¥{{points_yuan}} | Manual confirm: {{manual_confirm}}", "/commerce/orders?tab=refund-review&refund_id={{refund_id}}", FormatMarkdown},

		// commerce.refund.result
		{EventCommerceRefundResult, ChannelInbox, LocaleZhCN, "充值退款处理结果：{{result}}", "退款单 {{refund_id}}（¥{{amount_yuan}}）已处理：{{result}}。{{review_note}}", "/commerce/my-orders?view=recharge", FormatText},
		{EventCommerceRefundResult, ChannelInbox, LocaleEnUS, "Refund result: {{result}}", "Refund {{refund_id}} (¥{{amount_yuan}}) status: {{result}}. {{review_note}}", "/commerce/my-orders?view=recharge", FormatText},
		{EventCommerceRefundResult, ChannelEmail, LocaleZhCN, "充值退款处理结果通知（{{refund_id}}）", "您的退款单 {{refund_id}}（金额 ¥{{amount_yuan}}）审批结果为：{{result}}。备注：{{review_note}}", "/commerce/my-orders?view=recharge", FormatText},
		{EventCommerceRefundResult, ChannelEmail, LocaleEnUS, "Refund result notification ({{refund_id}})", "Your refund {{refund_id}} (¥{{amount_yuan}}) has been updated to: {{result}}. Note: {{review_note}}", "/commerce/my-orders?view=recharge", FormatText},
		{EventCommerceRefundResult, ChannelWebhook, LocaleZhCN, "充值退款结果：{{result}}", "退款单：{{refund_id}} | 金额：¥{{amount_yuan}} | 备注：{{review_note}}", "/commerce/my-orders?view=recharge", FormatMarkdown},
		{EventCommerceRefundResult, ChannelWebhook, LocaleEnUS, "Refund result: {{result}}", "Refund ID: {{refund_id}} | Amount: ¥{{amount_yuan}} | Note: {{review_note}}", "/commerce/my-orders?view=recharge", FormatMarkdown},

		// commerce.direct_purchase.fallback
		{EventCommerceDirectFallback, ChannelInbox, LocaleZhCN, "下单未成交，实付 ¥{{amount_yuan}} 已转入您的余额", "商品「{{product_name}}」未成交（{{reason_text}}），实付 ¥{{amount_yuan}} 已转入您的余额。", "/commerce/my-orders?view=direct", FormatText},
		{EventCommerceDirectFallback, ChannelInbox, LocaleEnUS, "Order not fulfilled: ¥{{amount_yuan}} credited to balance", "Product \"{{product_name}}\" could not be fulfilled ({{reason_text}}). ¥{{amount_yuan}} has been credited to your balance.", "/commerce/my-orders?view=direct", FormatText},
		{EventCommerceDirectFallback, ChannelEmail, LocaleZhCN, "直购未成交已转余额通知（{{direct_id}}）", "您购买的「{{product_name}}」因 {{reason_text}} 未能成交，实付 ¥{{amount_yuan}} 已自动转入您的账户余额。", "/commerce/my-orders?view=direct", FormatText},
		{EventCommerceDirectFallback, ChannelEmail, LocaleEnUS, "Direct purchase credited to balance ({{direct_id}})", "Your purchase of \"{{product_name}}\" could not be fulfilled ({{reason_text}}). ¥{{amount_yuan}} has been credited to your balance.", "/commerce/my-orders?view=direct", FormatText},
		{EventCommerceDirectFallback, ChannelWebhook, LocaleZhCN, "直购未成交转余额：{{direct_id}}", "商品：{{product_name}} | 金额：¥{{amount_yuan}} | 原因：{{reason_text}}", "/commerce/my-orders?view=direct", FormatMarkdown},
		{EventCommerceDirectFallback, ChannelWebhook, LocaleEnUS, "Direct purchase fallback: {{direct_id}}", "Product: {{product_name}} | Amount: ¥{{amount_yuan}} | Reason: {{reason_text}}", "/commerce/my-orders?view=direct", FormatMarkdown},

		// security.account.alert
		{EventSecurityAccountAlert, ChannelInbox, LocaleZhCN, "账号安全提醒：{{action}}", "检测到您的账号于 {{occurred_at}} 执行了 {{action}}（来源 {{ip_masked}}）。", "/wel/index", FormatText},
		{EventSecurityAccountAlert, ChannelInbox, LocaleEnUS, "Security alert: {{action}}", "Your account performed {{action}} at {{occurred_at}} (source {{ip_masked}}).", "/wel/index", FormatText},
		{EventSecurityAccountAlert, ChannelEmail, LocaleZhCN, "账号安全提醒：{{action}}", "检测到您的账号于 {{occurred_at}} 执行了 {{action}}，来源 IP：{{ip_masked}}。如非本人操作请立即联系管理员。", "/wel/index", FormatText},
		{EventSecurityAccountAlert, ChannelEmail, LocaleEnUS, "Security alert: {{action}}", "Action {{action}} was performed on your account at {{occurred_at}} from {{ip_masked}}. Contact support if this was not you.", "/wel/index", FormatText},
		{EventSecurityAccountAlert, ChannelWebhook, LocaleZhCN, "账号安全告警：{{action}}", "发生时间：{{occurred_at}} | 来源 IP：{{ip_masked}}", "/wel/index", FormatMarkdown},
		{EventSecurityAccountAlert, ChannelWebhook, LocaleEnUS, "Security alert: {{action}}", "Occurred at: {{occurred_at}} | Source IP: {{ip_masked}}", "/wel/index", FormatMarkdown},

		// desk.notice.published
		{EventDeskNoticePublished, ChannelNotice, LocaleZhCN, "{{title}}", "新公告发布：{{title}}（编号 {{notice_id}}）。", "/desk/notice", FormatText},
		{EventDeskNoticePublished, ChannelNotice, LocaleEnUS, "{{title}}", "New announcement published: {{title}} (ID {{notice_id}}).", "/desk/notice", FormatText},
		{EventDeskNoticePublished, ChannelWebhook, LocaleZhCN, "新公告发布：{{title}}", "公告编号：{{notice_id}} | 分类：{{category}}", "/desk/notice", FormatMarkdown},
		{EventDeskNoticePublished, ChannelWebhook, LocaleEnUS, "Announcement published: {{title}}", "Notice ID: {{notice_id}} | Category: {{category}}", "/desk/notice", FormatMarkdown},
	}
}

func defaultTemplateKey(eventCode, channel, locale string) string {
	return eventCode + "|" + channel + "|" + locale
}

var defaultTemplateIndex = func() map[string]defaultTemplate {
	list := builtinTemplates()
	idx := make(map[string]defaultTemplate, len(list))
	for _, tpl := range list {
		idx[defaultTemplateKey(tpl.EventCode, tpl.Channel, tpl.Locale)] = tpl
	}
	return idx
}()

func extractPlaceholders(s string) []string {
	matches := placeholderPattern.FindAllStringSubmatch(s, -1)
	if len(matches) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(matches))
	var out []string
	for _, m := range matches {
		name := m[1]
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

// SanitizeTitleText 去除换行与控制字符，防止邮件头注入与展示错乱。
func SanitizeTitleText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r == '\r' || r == '\n' || unicode.IsControl(r) {
			continue
		}
		b.WriteRune(r)
	}
	return strings.TrimSpace(b.String())
}

// SanitizeActionURL 仅放行站内相对路径（以 "/" 开头且不含 "//"）或 HTTPS 链接。
func SanitizeActionURL(raw string) string {
	u := strings.TrimSpace(raw)
	if u == "" {
		return ""
	}
	if strings.ContainsAny(u, "\r\n\t") {
		return ""
	}
	if strings.HasPrefix(u, "/") && !strings.HasPrefix(u, "//") {
		return u
	}
	if strings.HasPrefix(strings.ToLower(u), "https://") {
		return u
	}
	return ""
}

// SanitizeHTMLFragment 复用 pkg/mail.SanitizeHTML（HTML5 AST 严格白名单）清洗受控 HTML 片段。
func SanitizeHTMLFragment(raw string) string {
	return pkgmail.SanitizeHTML(raw)
}

// validateTemplateDraft 校验模板变量白名单与安全规则，返回缺失必选变量和未知变量。
func validateTemplateDraft(def EventDefinition, titleTpl, bodyTpl, actionURLTpl, format string) (missing []string, unknown []string, err error) {
	if !IsValidFormat(format) {
		return nil, nil, xerr.NewCode(xerr.NotifTemplateInvalid)
	}
	if strings.ContainsAny(titleTpl, "\r\n") {
		return nil, nil, xerr.NewCode(xerr.NotifTemplateInvalid)
	}
	if strings.TrimSpace(actionURLTpl) != "" {
		renderedProbe := placeholderPattern.ReplaceAllString(actionURLTpl, "1")
		if SanitizeActionURL(renderedProbe) == "" {
			return nil, nil, xerr.NewCode(xerr.NotifTemplateInvalid)
		}
	}

	usedSet := make(map[string]struct{})
	for _, name := range append(append(extractPlaceholders(titleTpl), extractPlaceholders(bodyTpl)...), extractPlaceholders(actionURLTpl)...) {
		usedSet[name] = struct{}{}
		if !def.AllowsVar(name) && !slices.Contains(unknown, name) {
			unknown = append(unknown, name)
		}
	}
	slices.Sort(unknown)

	for _, spec := range def.Variables {
		if spec.Required {
			if _, ok := usedSet[spec.Name]; !ok {
				missing = append(missing, spec.Name)
			}
		}
	}
	slices.Sort(missing)
	return missing, unknown, nil
}

// RenderTemplate 渲染模板文本并按格式执行转义与安全清洗。
func RenderTemplate(titleTpl, bodyTpl, actionURLTpl, format string, vars map[string]string) (title, body, actionURL string) {
	replace := func(tpl string, escapeHTML bool) string {
		return placeholderPattern.ReplaceAllStringFunc(tpl, func(match string) string {
			sub := placeholderPattern.FindStringSubmatch(match)
			if len(sub) < 2 {
				return ""
			}
			val := vars[sub[1]]
			if escapeHTML {
				return html.EscapeString(val)
			}
			return val
		})
	}
	title = SanitizeTitleText(replace(titleTpl, false))
	if format == FormatHTML {
		body = SanitizeHTMLFragment(replace(bodyTpl, true))
	} else {
		body = replace(bodyTpl, false)
	}
	actionURL = SanitizeActionURL(replace(actionURLTpl, false))
	return title, body, actionURL
}

// LoadEffectiveTemplate 加载租户生效模板（优先数据库覆写，否则回退内置默认）。
func (s *NotificationServer) LoadEffectiveTemplate(ctx context.Context, tenantID, eventCode, channel, locale string) (titleTpl, bodyTpl, actionURLTpl, format string, customized bool, err error) {
	var db *gorm.DB
	if s != nil && s.svcCtx != nil {
		db = s.svcCtx.DB
	}
	return loadEffectiveTemplateWithDB(ctx, db, tenantID, eventCode, channel, locale)
}

func loadEffectiveTemplateWithDB(ctx context.Context, db *gorm.DB, tenantID, eventCode, channel, locale string) (titleTpl, bodyTpl, actionURLTpl, format string, customized bool, err error) {
	def, ok := LookupEvent(eventCode)
	if !ok {
		return "", "", "", "", false, xerr.NewCode(xerr.NotifEventUnsupported)
	}
	if !IsValidChannel(channel) || !def.HasChannel(channel) {
		return "", "", "", "", false, xerr.NewCode(xerr.NotifTemplateNotFound)
	}
	if !IsValidLocale(locale) {
		locale = LocaleZhCN
	}

	if db != nil && db.Migrator().HasTable(&model.NotifTemplate{}) {
		var row model.NotifTemplate
		findErr := db.WithContext(tenant.WithTenant(ctx, tenantID)).
			Where("tenant_id = ? AND event_code = ? AND channel = ? AND locale = ? AND is_deleted = 0",
				tenantID, eventCode, channel, locale).
			First(&row).Error
		if findErr == nil {
			return row.TitleTpl, row.BodyTpl, row.ActionURLTpl, row.Format, true, nil
		}
		if !errors.Is(findErr, gorm.ErrRecordNotFound) {
			return "", "", "", "", false, findErr
		}
	}

	d, ok := defaultTemplateIndex[defaultTemplateKey(eventCode, channel, locale)]
	if !ok {
		d, ok = defaultTemplateIndex[defaultTemplateKey(eventCode, channel, LocaleZhCN)]
	}
	if !ok {
		return "", "", "", "", false, xerr.NewCode(xerr.NotifTemplateNotFound)
	}
	return d.TitleTpl, d.BodyTpl, d.ActionURLTpl, d.Format, false, nil
}

// ListTemplates 查询当前租户通知模板列表（合并内置默认与租户覆写）。
func (s *NotificationServer) ListTemplates(ctx context.Context, req *notificationv1.ListTemplatesRequest) (*notificationv1.ListTemplatesResponse, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	dbCtx := tenant.WithTenant(ctx, claims.TenantID)

	var filterEvent, filterChannel, filterLocale string
	if req != nil {
		filterEvent = strings.TrimSpace(req.EventCode)
		filterChannel = strings.ToUpper(strings.TrimSpace(req.Channel))
		filterLocale = strings.TrimSpace(req.Locale)
	}

	overrides := make(map[string]model.NotifTemplate)
	if s.svcCtx.DB.Migrator().HasTable(&model.NotifTemplate{}) {
		var rows []model.NotifTemplate
		if err := s.svcCtx.DB.WithContext(dbCtx).
			Where("tenant_id = ? AND is_deleted = 0", claims.TenantID).
			Find(&rows).Error; err != nil {
			return nil, status.Error(codes.Internal, "list notification templates failed")
		}
		for _, r := range rows {
			overrides[defaultTemplateKey(r.EventCode, r.Channel, r.Locale)] = r
		}
	}

	defaults := builtinTemplates()
	records := make([]*notificationv1.NotificationTemplate, 0, len(defaults))
	for _, d := range defaults {
		if filterEvent != "" && d.EventCode != filterEvent {
			continue
		}
		if filterChannel != "" && d.Channel != filterChannel {
			continue
		}
		if filterLocale != "" && d.Locale != filterLocale {
			continue
		}
		def, _ := LookupEvent(d.EventCode)
		row, hasOverride := overrides[defaultTemplateKey(d.EventCode, d.Channel, d.Locale)]
		records = append(records, toProtoNotificationTemplate(def, d, row, hasOverride))
	}
	return &notificationv1.ListTemplatesResponse{Records: records}, nil
}

// SaveTemplate 新增或覆写当前租户通知模板（支持 lock_version 乐观锁）。
func (s *NotificationServer) SaveTemplate(ctx context.Context, req *notificationv1.SaveTemplateRequest) (*notificationv1.NotificationTemplate, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifTemplateInvalid))
	}
	eventCode := strings.TrimSpace(req.EventCode)
	channel := strings.ToUpper(strings.TrimSpace(req.Channel))
	locale := strings.TrimSpace(req.Locale)
	format := strings.ToUpper(strings.TrimSpace(req.Format))

	def, ok := LookupEvent(eventCode)
	if !ok {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifEventUnsupported))
	}
	d, ok := defaultTemplateIndex[defaultTemplateKey(eventCode, channel, locale)]
	if !ok {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifTemplateNotFound))
	}
	titleTpl := strings.TrimSpace(req.TitleTpl)
	bodyTpl := req.BodyTpl
	actionURLTpl := strings.TrimSpace(req.ActionUrlTpl)
	if titleTpl == "" || strings.TrimSpace(bodyTpl) == "" {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifTemplateInvalid))
	}

	missing, unknown, valErr := validateTemplateDraft(def, titleTpl, bodyTpl, actionURLTpl, format)
	if valErr != nil {
		return nil, xerr.ToGrpcError(valErr)
	}
	if len(unknown) > 0 {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.NotifTemplateInvalid, "存在未授权模板变量: "+strings.Join(unknown, ", ")))
	}
	if len(missing) > 0 {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.NotifTemplateInvalid, "缺少必选模板变量: "+strings.Join(missing, ", ")))
	}
	if format == FormatHTML {
		bodyTpl = SanitizeHTMLFragment(bodyTpl)
	}

	dbCtx := tenant.WithTenant(ctx, claims.TenantID)
	now := time.Now().UTC().Truncate(time.Millisecond)
	var saved model.NotifTemplate

	txErr := s.svcCtx.DB.WithContext(dbCtx).Transaction(func(tx *gorm.DB) error {
		var existing model.NotifTemplate
		findErr := tx.Where("tenant_id = ? AND event_code = ? AND channel = ? AND locale = ? AND is_deleted = 0",
			claims.TenantID, eventCode, channel, locale).First(&existing).Error
		if errors.Is(findErr, gorm.ErrRecordNotFound) {
			if req.LockVersion != 0 {
				return xerr.NewCode(xerr.NotifTemplateConflict)
			}
			saved = model.NotifTemplate{
				ID:           snowflake.NextID(),
				EventCode:    eventCode,
				Channel:      channel,
				Locale:       locale,
				TitleTpl:     titleTpl,
				BodyTpl:      bodyTpl,
				ActionURLTpl: actionURLTpl,
				Format:       format,
				LockVersion:  1,
				TenantID:     claims.TenantID,
				CreateUser:   snowflake.ID(claims.UserID),
				CreateDept:   snowflake.ID(claims.DeptID),
				CreateTime:   now,
				UpdateUser:   snowflake.ID(claims.UserID),
				UpdateTime:   now,
				Status:       1,
				IsDeleted:    0,
			}
			if err := tx.Create(&saved).Error; err != nil {
				if database.ClassifyError(err) == database.ErrorDuplicateKey {
					return xerr.NewCode(xerr.NotifTemplateConflict)
				}
				return err
			}
			return nil
		}
		if findErr != nil {
			return findErr
		}
		if req.LockVersion != existing.LockVersion {
			return xerr.NewCode(xerr.NotifTemplateConflict)
		}
		res := tx.Model(&model.NotifTemplate{}).
			Where("id = ? AND tenant_id = ? AND lock_version = ? AND is_deleted = 0",
				existing.ID, claims.TenantID, existing.LockVersion).
			Updates(map[string]any{
				"title_tpl":      titleTpl,
				"body_tpl":       bodyTpl,
				"action_url_tpl": actionURLTpl,
				"format":         format,
				"lock_version":   existing.LockVersion + 1,
				"update_user":    snowflake.ID(claims.UserID),
				"update_time":    now,
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return xerr.NewCode(xerr.NotifTemplateConflict)
		}
		existing.TitleTpl = titleTpl
		existing.BodyTpl = bodyTpl
		existing.ActionURLTpl = actionURLTpl
		existing.Format = format
		existing.LockVersion++
		existing.UpdateTime = now
		saved = existing
		return nil
	})
	if txErr != nil {
		if _, ok := txErr.(*xerr.CodeError); ok {
			return nil, xerr.ToGrpcError(txErr)
		}
		return nil, status.Error(codes.Internal, "save notification template failed")
	}

	return toProtoNotificationTemplate(def, d, saved, true), nil
}

// PreviewTemplate 沙箱渲染与安全清洗模板草稿。
func (s *NotificationServer) PreviewTemplate(ctx context.Context, req *notificationv1.PreviewTemplateRequest) (*notificationv1.PreviewTemplateResponse, error) {
	if _, err := jwt.RequireTenantClaims(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifTemplateInvalid))
	}
	eventCode := strings.TrimSpace(req.EventCode)
	channel := strings.ToUpper(strings.TrimSpace(req.Channel))
	locale := strings.TrimSpace(req.Locale)
	format := strings.ToUpper(strings.TrimSpace(req.Format))

	def, ok := LookupEvent(eventCode)
	if !ok {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifEventUnsupported))
	}
	if _, ok := defaultTemplateIndex[defaultTemplateKey(eventCode, channel, locale)]; !ok {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifTemplateNotFound))
	}
	missing, unknown, valErr := validateTemplateDraft(def, req.TitleTpl, req.BodyTpl, req.ActionUrlTpl, format)
	if valErr != nil {
		return nil, xerr.ToGrpcError(valErr)
	}

	vars := make(map[string]string, len(def.Variables))
	for _, spec := range def.Variables {
		vars[spec.Name] = spec.Example
	}
	for k, v := range req.Variables {
		if def.AllowsVar(k) {
			vars[k] = v
		}
	}

	title, body, actionURL := RenderTemplate(req.TitleTpl, req.BodyTpl, req.ActionUrlTpl, format, vars)
	return &notificationv1.PreviewTemplateResponse{
		Title:                    title,
		Body:                     body,
		ActionUrl:                actionURL,
		Format:                   format,
		MissingRequiredVariables: missing,
		UnknownVariables:         unknown,
	}, nil
}

// ResetTemplate 逻辑删除租户覆写并恢复为内置默认模板。
func (s *NotificationServer) ResetTemplate(ctx context.Context, req *notificationv1.ResetTemplateRequest) (*notificationv1.NotificationTemplate, error) {
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Internal, "desk database not initialized")
	}
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifTemplateInvalid))
	}
	eventCode := strings.TrimSpace(req.EventCode)
	channel := strings.ToUpper(strings.TrimSpace(req.Channel))
	locale := strings.TrimSpace(req.Locale)

	def, ok := LookupEvent(eventCode)
	if !ok {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifEventUnsupported))
	}
	d, ok := defaultTemplateIndex[defaultTemplateKey(eventCode, channel, locale)]
	if !ok {
		return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifTemplateNotFound))
	}

	dbCtx := tenant.WithTenant(ctx, claims.TenantID)
	now := time.Now().UTC().Truncate(time.Millisecond)
	if s.svcCtx.DB.Migrator().HasTable(&model.NotifTemplate{}) {
		var existing model.NotifTemplate
		findErr := s.svcCtx.DB.WithContext(dbCtx).
			Where("tenant_id = ? AND event_code = ? AND channel = ? AND locale = ? AND is_deleted = 0",
				claims.TenantID, eventCode, channel, locale).
			First(&existing).Error
		if findErr == nil {
			if req.LockVersion > 0 && req.LockVersion != existing.LockVersion {
				return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifTemplateConflict))
			}
			expectedVer := existing.LockVersion
			if req.LockVersion > 0 {
				expectedVer = req.LockVersion
			}
			res := s.svcCtx.DB.WithContext(dbCtx).
				Model(&model.NotifTemplate{}).
				Where("id = ? AND tenant_id = ? AND lock_version = ? AND is_deleted = 0", existing.ID, claims.TenantID, expectedVer).
				Updates(map[string]any{
					"is_deleted":  1,
					"update_user": snowflake.ID(claims.UserID),
					"update_time": now,
				})
			if res.Error != nil {
				return nil, status.Error(codes.Internal, "reset notification template failed")
			}
			if res.RowsAffected == 0 {
				return nil, xerr.ToGrpcError(xerr.NewCode(xerr.NotifTemplateConflict))
			}
		} else if !errors.Is(findErr, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.Internal, "query notification template failed")
		}
	}

	return toProtoNotificationTemplate(def, d, model.NotifTemplate{}, false), nil
}

func toProtoNotificationTemplate(def EventDefinition, d defaultTemplate, row model.NotifTemplate, customized bool) *notificationv1.NotificationTemplate {
	vars := make([]*notificationv1.NotificationTemplateVariable, 0, len(def.Variables))
	for _, v := range def.Variables {
		vars = append(vars, &notificationv1.NotificationTemplateVariable{
			Name:     v.Name,
			Label:    v.Label,
			Required: v.Required,
			Example:  v.Example,
		})
	}
	out := &notificationv1.NotificationTemplate{
		EventCode:    d.EventCode,
		EventName:    def.NameZh,
		Channel:      d.Channel,
		Locale:       d.Locale,
		TitleTpl:     d.TitleTpl,
		BodyTpl:      d.BodyTpl,
		ActionUrlTpl: d.ActionURLTpl,
		Format:       d.Format,
		IsCustomized: false,
		Mandatory:    def.Mandatory,
		LockVersion:  0,
		Variables:    vars,
	}
	if customized {
		out.Id = row.ID.Int64()
		out.TitleTpl = row.TitleTpl
		out.BodyTpl = row.BodyTpl
		out.ActionUrlTpl = row.ActionURLTpl
		out.Format = row.Format
		out.IsCustomized = true
		out.LockVersion = row.LockVersion
		if !row.UpdateTime.IsZero() {
			out.UpdateTime = row.UpdateTime.UTC().Format(time.RFC3339)
		}
	}
	return out
}
