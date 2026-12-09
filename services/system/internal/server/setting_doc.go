// Package server 实现租户结构化设置文档存储、强类型边界校验、乐观并发锁、审计落库及 SettingsService 文档/公开站点 RPC。
package server

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/mail"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/config"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	// SettingDocGroupGeneral 表示「通用设置」结构化文档组键。
	SettingDocGroupGeneral = "general"
	// SettingDocGroupLegal 表示「登录条款」结构化文档组键。
	SettingDocGroupLegal = "legal"
	// SettingDocGroupAuthSecurity 表示「安全认证数值策略」结构化文档组键。
	SettingDocGroupAuthSecurity = "auth_security"

	// PermissionSettingsGeneralView / Edit 通用设置精确权限码。
	PermissionSettingsGeneralView = "system:settings:general:view"
	PermissionSettingsGeneralEdit = "system:settings:general:edit"
	// PermissionSettingsLegalView / Edit 登录条款精确权限码。
	PermissionSettingsLegalView = "system:settings:legal:view"
	PermissionSettingsLegalEdit = "system:settings:legal:edit"
	// PermissionSettingsSecurityView / Edit 安全认证精确权限码。
	PermissionSettingsSecurityView = "system:settings:security:view"
	PermissionSettingsSecurityEdit = "system:settings:security:edit"

	settingDocSourceDefault = "default"
	settingDocSourceTenant  = "tenant"

	// AuthSecurityMaxLoginAttemptsMin / Max / Default 登录防爆破连续失败锁定次数硬边界。
	AuthSecurityMaxLoginAttemptsMin     int32 = 3
	AuthSecurityMaxLoginAttemptsMax     int32 = 20
	AuthSecurityMaxLoginAttemptsDefault int32 = 5
	// AuthSecurityLockDurationMin / Max / Default 防爆破锁定时长（分钟）硬边界。
	AuthSecurityLockDurationMin     int32 = 5
	AuthSecurityLockDurationMax     int32 = 120
	AuthSecurityLockDurationDefault int32 = 15
	// AuthSecurityPasswordMinLenMin / Max / Default 密码最小长度硬边界。
	AuthSecurityPasswordMinLenMin     int32 = 8
	AuthSecurityPasswordMinLenMax     int32 = 32
	AuthSecurityPasswordMinLenDefault int32 = 8

	maxGeneralSiteNameRunes      = 40
	maxGeneralHeadlineRunes      = 80
	maxGeneralSubtitleRunes      = 160
	maxGeneralSupportEmailRunes  = 254
	maxGeneralURLRunes           = 512
	maxGeneralCopyrightRunes     = 120
	maxGeneralICPNumberRunes     = 64
	maxLegalTitleRunes           = 80
	maxLegalVersionRunes         = 32
	maxLegalURLRunes             = 1024
	maxLegalContentRunes         = 20000
	maxSettingDocAuditValueRunes = 480
)

var (
	allowedPrimaryColors = map[string]struct{}{
		"#2563eb": {}, // Ocean Blue
		"#4f46e5": {}, // Indigo
		"#18181b": {}, // Graphite
		"#7c3aed": {}, // Violet
		"#0d9488": {}, // Teal
		"#059669": {}, // Emerald
		"#e11d48": {}, // Rose
	}
	allowedThemes        = map[string]struct{}{"light": {}, "dark": {}, "system": {}}
	allowedSidebarThemes = map[string]struct{}{"auto": {}, "dark": {}}
	allowedLayouts       = map[string]struct{}{"side": {}, "top": {}, "mix": {}}
	allowedContentWidths = map[string]struct{}{"fluid": {}, "fixed": {}}
	allowedLegalModes    = map[string]struct{}{"markdown": {}, "url": {}}

	dangerousMarkdownRe = regexp.MustCompile(`(?i)<\s*/?\s*(script|iframe|object|embed|svg)\b|<\s*[a-z][^>]*\bon[a-z]+\s*=|javascript\s*:|vbscript\s*:|data\s*:\s*text/html`)
)

type appearanceDefaultsDoc struct {
	Theme        string `json:"theme"`
	ColorPrimary string `json:"colorPrimary"`
	SidebarTheme string `json:"sidebarTheme"`
	Layout       string `json:"layout"`
	ContentWidth string `json:"contentWidth"`
	Tag          bool   `json:"tag"`
	Collapse     bool   `json:"collapse"`
	Search       bool   `json:"search"`
}

type generalSettingDoc struct {
	SiteName      string                `json:"siteName"`
	LoginHeadline string                `json:"loginHeadline"`
	LoginSubtitle string                `json:"loginSubtitle"`
	LogoURL       string                `json:"logoUrl"`
	SupportEmail  string                `json:"supportEmail"`
	Copyright     string                `json:"copyright"`
	ICPNumber     string                `json:"icpNumber"`
	ICPURL        string                `json:"icpUrl"`
	Appearance    appearanceDefaultsDoc `json:"appearance"`
}

type legalDocumentItemDoc struct {
	Mode    string `json:"mode"`
	Title   string `json:"title"`
	Version string `json:"version"`
	URL     string `json:"url"`
	Content string `json:"content"`
}

type legalSettingDoc struct {
	ShowLinks                 bool                 `json:"showLinks"`
	RequireCheckboxOnRegister bool                 `json:"requireCheckboxOnRegister"`
	ShowLoginImplicitNotice   bool                 `json:"showLoginImplicitNotice"`
	Terms                     legalDocumentItemDoc `json:"terms"`
	Privacy                   legalDocumentItemDoc `json:"privacy"`
}

type authSecuritySettingDoc struct {
	MaxLoginAttempts    int32 `json:"maxLoginAttempts"`
	LockDurationMinutes int32 `json:"lockDurationMinutes"`
	PasswordMinLength   int32 `json:"passwordMinLength"`
}

type settingDocWriteResult struct {
	Record  *settingsv1.SettingDocRecord
	Changed bool
}

type settingDocStore interface {
	Read(ctx context.Context, tenantID, group string, cacheMaxAgeSeconds int32) (*settingsv1.SettingDocRecord, error)
	Update(ctx context.Context, tenantID string, actor settingsActor, group, normalizedJSON string, expectedVersion int64, cacheMaxAgeSeconds int32) (settingDocWriteResult, error)
}

// WithSettingDocStore 注入自定义结构化设置文档持久化存储实现（用于单测或故障注入）。
func WithSettingDocStore(store settingDocStore) SystemServerOption {
	return func(s *SystemServer) {
		if store != nil {
			s.settingDocStore = store
		}
	}
}

// WithSettingDocAllowDevHTTP 显式覆盖登录条款外链是否允许 localhost http:// 调试地址（用于单测验证 dev/prod 边界）。
func WithSettingDocAllowDevHTTP(allow bool) SystemServerOption {
	return func(s *SystemServer) {
		v := allow
		s.settingDocAllowDevHTTP = &v
	}
}

func (s *SystemServer) initSettingDocComponents() {
	if s.settingDocStore == nil && s.svcCtx != nil && s.svcCtx.DB != nil {
		s.settingDocStore = newGormSettingDocStore(s.svcCtx.DB)
	}
	s.settingDocCache = newSettingDocCache(s.settingsRedis, s.settingsTTL, s.settingsInvAttempts, s.settingsInvBackoff)
}

func (s *SystemServer) settingDocAllowDevLocalHTTP() bool {
	if s != nil && s.settingDocAllowDevHTTP != nil {
		return *s.settingDocAllowDevHTTP
	}
	if rawEnv, ok := os.LookupEnv(pkgconfig.EnvAppEnv); ok && strings.TrimSpace(rawEnv) != "" {
		profile, err := pkgconfig.ParseProfile(rawEnv)
		return err == nil && profile == pkgconfig.ProfileDev
	}
	if s != nil && s.svcCtx != nil {
		if rawNacos := strings.TrimSpace(s.svcCtx.Config.Nacos.Profile); rawNacos != "" {
			profile, err := pkgconfig.ParseProfile(rawNacos)
			return err == nil && profile == pkgconfig.ProfileDev
		}
		if strings.EqualFold(strings.TrimSpace(s.svcCtx.Config.Mode), pkgconfig.ProfileDev) {
			return true
		}
	}
	return false
}

func settingDocAuditKey(group string) string {
	return "doc." + group
}

func settingDocPermissions(group string) (viewPerm, editPerm string, ok bool) {
	switch group {
	case SettingDocGroupGeneral:
		return PermissionSettingsGeneralView, PermissionSettingsGeneralEdit, true
	case SettingDocGroupLegal:
		return PermissionSettingsLegalView, PermissionSettingsLegalEdit, true
	case SettingDocGroupAuthSecurity:
		return PermissionSettingsSecurityView, PermissionSettingsSecurityEdit, true
	default:
		return "", "", false
	}
}

func defaultGeneralSettingDoc() generalSettingDoc {
	return generalSettingDoc{
		SiteName:      "staratlas",
		LoginHeadline: "",
		LoginSubtitle: "",
		LogoURL:       "",
		SupportEmail:  "",
		Copyright:     "",
		ICPNumber:     "",
		ICPURL:        "",
		Appearance: appearanceDefaultsDoc{
			Theme:        "system",
			ColorPrimary: "#2563eb",
			SidebarTheme: "auto",
			Layout:       "mix",
			ContentWidth: "fixed",
			Tag:          false,
			Collapse:     true,
			Search:       false,
		},
	}
}

func defaultLegalSettingDoc() legalSettingDoc {
	return legalSettingDoc{
		ShowLinks:                 false,
		RequireCheckboxOnRegister: false,
		ShowLoginImplicitNotice:   false,
		Terms: legalDocumentItemDoc{
			Mode:    "markdown",
			Title:   "服务协议",
			Version: "v1.0",
			URL:     "",
			Content: "",
		},
		Privacy: legalDocumentItemDoc{
			Mode:    "markdown",
			Title:   "隐私政策",
			Version: "v1.0",
			URL:     "",
			Content: "",
		},
	}
}

func defaultAuthSecuritySettingDoc() authSecuritySettingDoc {
	return authSecuritySettingDoc{
		MaxLoginAttempts:    AuthSecurityMaxLoginAttemptsDefault,
		LockDurationMinutes: AuthSecurityLockDurationDefault,
		PasswordMinLength:   AuthSecurityPasswordMinLenDefault,
	}
}

func defaultSettingDocJSON(group string) (string, error) {
	switch group {
	case SettingDocGroupGeneral:
		b, err := json.Marshal(defaultGeneralSettingDoc())
		return string(b), err
	case SettingDocGroupLegal:
		b, err := json.Marshal(defaultLegalSettingDoc())
		return string(b), err
	case SettingDocGroupAuthSecurity:
		b, err := json.Marshal(defaultAuthSecuritySettingDoc())
		return string(b), err
	default:
		return "", xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingDocNotFound, xerr.MapErrMsg(xerr.SettingDocNotFound)))
	}
}

func defaultSettingDocRecord(group string, cacheMaxAgeSeconds int32) (*settingsv1.SettingDocRecord, error) {
	raw, err := defaultSettingDocJSON(group)
	if err != nil {
		return nil, err
	}
	return buildProtoSettingDocRecord(group, settingDocSourceDefault, 0, "", 0, cacheMaxAgeSeconds, raw)
}

func settingDocInvalidErr(msg string) error {
	return xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingDocInvalid, msg))
}

func containsControlChar(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func validateStrictEmail(raw string) error {
	if utf8.RuneCountInString(raw) > maxGeneralSupportEmailRunes || containsControlChar(raw) || strings.ContainsAny(raw, " \t\r\n") {
		return settingDocInvalidErr("支持邮箱格式无效")
	}
	addr, err := mail.ParseAddress(raw)
	if err != nil || addr == nil || addr.Address != raw {
		return settingDocInvalidErr("支持邮箱格式无效")
	}
	local, domain, ok := strings.Cut(raw, "@")
	if !ok || local == "" || domain == "" || !strings.Contains(domain, ".") || strings.HasPrefix(domain, ".") || strings.HasSuffix(domain, ".") {
		return settingDocInvalidErr("支持邮箱格式无效")
	}
	return nil
}

func validatePublicHTTPURL(raw, fieldLabel string) error {
	if utf8.RuneCountInString(raw) > maxGeneralURLRunes || containsControlChar(raw) {
		return settingDocInvalidErr(fieldLabel + "格式或长度无效")
	}
	u, err := url.Parse(raw)
	if err != nil || u == nil {
		return settingDocInvalidErr(fieldLabel + "不是合法链接")
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return settingDocInvalidErr(fieldLabel + "仅支持 http:// 或 https:// 协议")
	}
	if u.Host == "" || u.User != nil {
		return settingDocInvalidErr(fieldLabel + "必须包含有效主机名且不能携带内嵌凭据")
	}
	return nil
}

func validateLegalURL(raw string, allowDevHTTP bool, fieldLabel string) error {
	if utf8.RuneCountInString(raw) > maxLegalURLRunes || containsControlChar(raw) {
		return settingDocInvalidErr(fieldLabel + "链接格式或长度无效")
	}
	u, err := url.Parse(raw)
	if err != nil || u == nil {
		return settingDocInvalidErr(fieldLabel + "链接格式无效")
	}
	if u.Host == "" || u.User != nil {
		return settingDocInvalidErr(fieldLabel + "链接必须包含有效主机名且不能携带内嵌凭据")
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme == "https" {
		return nil
	}
	if allowDevHTTP && scheme == "http" {
		host := strings.ToLower(u.Hostname())
		if host == "localhost" || host == "127.0.0.1" || host == "::1" {
			return nil
		}
	}
	return settingDocInvalidErr(fieldLabel + "外部链接仅支持 https:// 协议")
}

func validateGeneralSettingDoc(in *settingsv1.GeneralSettingDoc) (generalSettingDoc, error) {
	if in == nil {
		return generalSettingDoc{}, settingDocInvalidErr("通用设置载荷不能为空")
	}
	app := in.GetAppearance()
	if app == nil {
		return generalSettingDoc{}, settingDocInvalidErr("默认外观配置不能为空")
	}

	siteName := strings.TrimSpace(in.GetSiteName())
	if siteName == "" || utf8.RuneCountInString(siteName) > maxGeneralSiteNameRunes || containsControlChar(siteName) {
		return generalSettingDoc{}, settingDocInvalidErr("站点名称必填且不能超过 40 个字符")
	}
	headline := strings.TrimSpace(in.GetLoginHeadline())
	if utf8.RuneCountInString(headline) > maxGeneralHeadlineRunes || containsControlChar(headline) {
		return generalSettingDoc{}, settingDocInvalidErr("登录欢迎主标题不能超过 80 个字符")
	}
	subtitle := strings.TrimSpace(in.GetLoginSubtitle())
	if utf8.RuneCountInString(subtitle) > maxGeneralSubtitleRunes || containsControlChar(subtitle) {
		return generalSettingDoc{}, settingDocInvalidErr("登录副标题说明不能超过 160 个字符")
	}
	logoURL := strings.TrimSpace(in.GetLogoUrl())
	if logoURL != "" {
		if err := validatePublicHTTPURL(logoURL, "Logo 链接"); err != nil {
			return generalSettingDoc{}, err
		}
	}
	supportEmail := strings.TrimSpace(in.GetSupportEmail())
	if supportEmail != "" {
		if err := validateStrictEmail(supportEmail); err != nil {
			return generalSettingDoc{}, err
		}
	}
	copyright := strings.TrimSpace(in.GetCopyright())
	if utf8.RuneCountInString(copyright) > maxGeneralCopyrightRunes || containsControlChar(copyright) {
		return generalSettingDoc{}, settingDocInvalidErr("页脚版权文案不能超过 120 个字符")
	}
	icpNumber := strings.TrimSpace(in.GetIcpNumber())
	if utf8.RuneCountInString(icpNumber) > maxGeneralICPNumberRunes || containsControlChar(icpNumber) {
		return generalSettingDoc{}, settingDocInvalidErr("备案号不能超过 64 个字符")
	}
	icpURL := strings.TrimSpace(in.GetIcpUrl())
	if icpURL != "" {
		if err := validatePublicHTTPURL(icpURL, "备案跳转链接"); err != nil {
			return generalSettingDoc{}, err
		}
	}

	theme := strings.TrimSpace(app.GetTheme())
	if _, ok := allowedThemes[theme]; !ok {
		return generalSettingDoc{}, settingDocInvalidErr("默认主题仅支持 light、dark 或 system")
	}
	colorPrimary := strings.ToLower(strings.TrimSpace(app.GetColorPrimary()))
	if _, ok := allowedPrimaryColors[colorPrimary]; !ok {
		return generalSettingDoc{}, settingDocInvalidErr("默认品牌主色必须为受支持的预设色板值")
	}
	sidebarTheme := strings.TrimSpace(app.GetSidebarTheme())
	if _, ok := allowedSidebarThemes[sidebarTheme]; !ok {
		return generalSettingDoc{}, settingDocInvalidErr("默认侧边栏色调仅支持 auto 或 dark")
	}
	layout := strings.TrimSpace(app.GetLayout())
	if _, ok := allowedLayouts[layout]; !ok {
		return generalSettingDoc{}, settingDocInvalidErr("默认布局仅支持 side、top 或 mix")
	}
	contentWidth := strings.TrimSpace(app.GetContentWidth())
	if _, ok := allowedContentWidths[contentWidth]; !ok {
		return generalSettingDoc{}, settingDocInvalidErr("默认内容宽度仅支持 fluid 或 fixed")
	}

	return generalSettingDoc{
		SiteName:      siteName,
		LoginHeadline: headline,
		LoginSubtitle: subtitle,
		LogoURL:       logoURL,
		SupportEmail:  supportEmail,
		Copyright:     copyright,
		ICPNumber:     icpNumber,
		ICPURL:        icpURL,
		Appearance: appearanceDefaultsDoc{
			Theme:        theme,
			ColorPrimary: colorPrimary,
			SidebarTheme: sidebarTheme,
			Layout:       layout,
			ContentWidth: contentWidth,
			Tag:          app.GetTag(),
			Collapse:     app.GetCollapse(),
			Search:       app.GetSearch(),
		},
	}, nil
}

func validateLegalItem(in *settingsv1.LegalDocumentItem, showLinks, allowDevHTTP bool, label string) (legalDocumentItemDoc, error) {
	if in == nil {
		return legalDocumentItemDoc{}, settingDocInvalidErr(label + "配置不能为空")
	}
	mode := strings.TrimSpace(in.GetMode())
	if _, ok := allowedLegalModes[mode]; !ok {
		return legalDocumentItemDoc{}, settingDocInvalidErr(label + "托管模式仅支持 markdown 或 url")
	}
	title := strings.TrimSpace(in.GetTitle())
	if utf8.RuneCountInString(title) > maxLegalTitleRunes || containsControlChar(title) {
		return legalDocumentItemDoc{}, settingDocInvalidErr(label + "标题格式无效或超过 80 个字符")
	}
	if showLinks && title == "" {
		return legalDocumentItemDoc{}, settingDocInvalidErr("开启条款展示时" + label + "标题不能为空")
	}
	version := strings.TrimSpace(in.GetVersion())
	if utf8.RuneCountInString(version) > maxLegalVersionRunes || containsControlChar(version) {
		return legalDocumentItemDoc{}, settingDocInvalidErr(label + "版本号格式无效或超过 32 个字符")
	}
	linkURL := strings.TrimSpace(in.GetUrl())
	if mode == "url" {
		if linkURL == "" {
			return legalDocumentItemDoc{}, settingDocInvalidErr(label + "采用外部链接模式时链接不能为空")
		}
		if err := validateLegalURL(linkURL, allowDevHTTP, label); err != nil {
			return legalDocumentItemDoc{}, err
		}
	} else if linkURL != "" {
		if err := validateLegalURL(linkURL, allowDevHTTP, label); err != nil {
			return legalDocumentItemDoc{}, err
		}
	}

	content := in.GetContent()
	if strings.ContainsRune(content, 0) {
		return legalDocumentItemDoc{}, settingDocInvalidErr(label + "正文包含非法控制字符")
	}
	if utf8.RuneCountInString(content) > maxLegalContentRunes {
		return legalDocumentItemDoc{}, settingDocInvalidErr(label + "正文不能超过 20000 个字符")
	}
	if content != "" && dangerousMarkdownRe.MatchString(content) {
		return legalDocumentItemDoc{}, settingDocInvalidErr(label + "正文包含不安全的脚本或危险标签")
	}

	return legalDocumentItemDoc{
		Mode:    mode,
		Title:   title,
		Version: version,
		URL:     linkURL,
		Content: content,
	}, nil
}

func validateLegalSettingDoc(in *settingsv1.LegalSettingDoc, allowDevHTTP bool) (legalSettingDoc, error) {
	if in == nil {
		return legalSettingDoc{}, settingDocInvalidErr("登录条款载荷不能为空")
	}
	terms, err := validateLegalItem(in.GetTerms(), in.GetShowLinks(), allowDevHTTP, "服务协议")
	if err != nil {
		return legalSettingDoc{}, err
	}
	privacy, err := validateLegalItem(in.GetPrivacy(), in.GetShowLinks(), allowDevHTTP, "隐私政策")
	if err != nil {
		return legalSettingDoc{}, err
	}
	return legalSettingDoc{
		ShowLinks:                 in.GetShowLinks(),
		RequireCheckboxOnRegister: in.GetRequireCheckboxOnRegister(),
		ShowLoginImplicitNotice:   in.GetShowLoginImplicitNotice(),
		Terms:                     terms,
		Privacy:                   privacy,
	}, nil
}

func validateAuthSecuritySettingDoc(in *settingsv1.AuthSecuritySettingDoc) (authSecuritySettingDoc, error) {
	if in == nil {
		return authSecuritySettingDoc{}, settingDocInvalidErr("安全认证策略载荷不能为空")
	}
	attempts := in.GetMaxLoginAttempts()
	if attempts < AuthSecurityMaxLoginAttemptsMin || attempts > AuthSecurityMaxLoginAttemptsMax {
		return authSecuritySettingDoc{}, settingDocInvalidErr("连续登录失败锁定次数必须在 3 至 20 之间")
	}
	lockMinutes := in.GetLockDurationMinutes()
	if lockMinutes < AuthSecurityLockDurationMin || lockMinutes > AuthSecurityLockDurationMax {
		return authSecuritySettingDoc{}, settingDocInvalidErr("账号临时锁定时长必须在 5 至 120 分钟之间")
	}
	minLen := in.GetPasswordMinLength()
	if minLen < AuthSecurityPasswordMinLenMin || minLen > AuthSecurityPasswordMinLenMax {
		return authSecuritySettingDoc{}, settingDocInvalidErr("密码最小长度必须在 8 至 32 位之间")
	}
	return authSecuritySettingDoc{
		MaxLoginAttempts:    attempts,
		LockDurationMinutes: lockMinutes,
		PasswordMinLength:   minLen,
	}, nil
}

func validateAndNormalizeSettingDocRequest(req *settingsv1.UpdateSettingDocRequest, allowDevHTTP bool) (string, error) {
	switch req.GetGroup() {
	case SettingDocGroupGeneral:
		p, ok := req.Payload.(*settingsv1.UpdateSettingDocRequest_General)
		if !ok || p == nil || p.General == nil {
			return "", settingDocInvalidErr("通用设置请求必须提供 general 载荷")
		}
		normalized, err := validateGeneralSettingDoc(p.General)
		if err != nil {
			return "", err
		}
		b, err := json.Marshal(normalized)
		if err != nil {
			return "", settingDocInvalidErr("序列化通用设置失败")
		}
		return string(b), nil

	case SettingDocGroupLegal:
		p, ok := req.Payload.(*settingsv1.UpdateSettingDocRequest_Legal)
		if !ok || p == nil || p.Legal == nil {
			return "", settingDocInvalidErr("登录条款请求必须提供 legal 载荷")
		}
		normalized, err := validateLegalSettingDoc(p.Legal, allowDevHTTP)
		if err != nil {
			return "", err
		}
		b, err := json.Marshal(normalized)
		if err != nil {
			return "", settingDocInvalidErr("序列化登录条款失败")
		}
		return string(b), nil

	case SettingDocGroupAuthSecurity:
		p, ok := req.Payload.(*settingsv1.UpdateSettingDocRequest_AuthSecurity)
		if !ok || p == nil || p.AuthSecurity == nil {
			return "", settingDocInvalidErr("安全认证策略请求必须提供 authSecurity 载荷")
		}
		normalized, err := validateAuthSecuritySettingDoc(p.AuthSecurity)
		if err != nil {
			return "", err
		}
		b, err := json.Marshal(normalized)
		if err != nil {
			return "", settingDocInvalidErr("序列化安全认证策略失败")
		}
		return string(b), nil

	default:
		return "", xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingDocNotFound, xerr.MapErrMsg(xerr.SettingDocNotFound)))
	}
}

func decodeStrictJSON(raw string, dst any) error {
	dec := json.NewDecoder(bytes.NewReader([]byte(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("trailing JSON data")
	}
	return nil
}

func buildProtoSettingDocRecord(
	group string,
	source string,
	version int64,
	updatedAt string,
	updatedBy int64,
	cacheMaxAgeSeconds int32,
	payloadJSON string,
) (*settingsv1.SettingDocRecord, error) {
	rec := &settingsv1.SettingDocRecord{
		Group:              group,
		Source:             source,
		Version:            version,
		UpdatedAt:          updatedAt,
		UpdatedBy:          updatedBy,
		CacheMaxAgeSeconds: cacheMaxAgeSeconds,
	}
	switch group {
	case SettingDocGroupGeneral:
		var doc generalSettingDoc
		if err := decodeStrictJSON(payloadJSON, &doc); err != nil {
			return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsInvalidData, "通用设置文档存储损坏"))
		}
		rec.Payload = &settingsv1.SettingDocRecord_General{General: toProtoGeneralSettingDoc(doc)}
	case SettingDocGroupLegal:
		var doc legalSettingDoc
		if err := decodeStrictJSON(payloadJSON, &doc); err != nil {
			return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsInvalidData, "登录条款文档存储损坏"))
		}
		rec.Payload = &settingsv1.SettingDocRecord_Legal{Legal: toProtoLegalSettingDoc(doc)}
	case SettingDocGroupAuthSecurity:
		var doc authSecuritySettingDoc
		if err := decodeStrictJSON(payloadJSON, &doc); err != nil {
			return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsInvalidData, "安全认证策略文档存储损坏"))
		}
		rec.Payload = &settingsv1.SettingDocRecord_AuthSecurity{AuthSecurity: toProtoAuthSecuritySettingDoc(doc)}
	default:
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingDocNotFound, xerr.MapErrMsg(xerr.SettingDocNotFound)))
	}
	return rec, nil
}

func marshalProtoSettingDocPayload(rec *settingsv1.SettingDocRecord) ([]byte, error) {
	if rec == nil {
		return nil, errors.New("nil setting doc record")
	}
	switch rec.GetGroup() {
	case SettingDocGroupGeneral:
		g := rec.GetGeneral()
		if g == nil {
			return nil, errors.New("missing general payload")
		}
		app := g.GetAppearance()
		return json.Marshal(generalSettingDoc{
			SiteName:      g.GetSiteName(),
			LoginHeadline: g.GetLoginHeadline(),
			LoginSubtitle: g.GetLoginSubtitle(),
			LogoURL:       g.GetLogoUrl(),
			SupportEmail:  g.GetSupportEmail(),
			Copyright:     g.GetCopyright(),
			ICPNumber:     g.GetIcpNumber(),
			ICPURL:        g.GetIcpUrl(),
			Appearance: appearanceDefaultsDoc{
				Theme:        app.GetTheme(),
				ColorPrimary: app.GetColorPrimary(),
				SidebarTheme: app.GetSidebarTheme(),
				Layout:       app.GetLayout(),
				ContentWidth: app.GetContentWidth(),
				Tag:          app.GetTag(),
				Collapse:     app.GetCollapse(),
				Search:       app.GetSearch(),
			},
		})
	case SettingDocGroupLegal:
		l := rec.GetLegal()
		if l == nil {
			return nil, errors.New("missing legal payload")
		}
		return json.Marshal(legalSettingDoc{
			ShowLinks:                 l.GetShowLinks(),
			RequireCheckboxOnRegister: l.GetRequireCheckboxOnRegister(),
			ShowLoginImplicitNotice:   l.GetShowLoginImplicitNotice(),
			Terms: legalDocumentItemDoc{
				Mode:    l.GetTerms().GetMode(),
				Title:   l.GetTerms().GetTitle(),
				Version: l.GetTerms().GetVersion(),
				URL:     l.GetTerms().GetUrl(),
				Content: l.GetTerms().GetContent(),
			},
			Privacy: legalDocumentItemDoc{
				Mode:    l.GetPrivacy().GetMode(),
				Title:   l.GetPrivacy().GetTitle(),
				Version: l.GetPrivacy().GetVersion(),
				URL:     l.GetPrivacy().GetUrl(),
				Content: l.GetPrivacy().GetContent(),
			},
		})
	case SettingDocGroupAuthSecurity:
		a := rec.GetAuthSecurity()
		if a == nil {
			return nil, errors.New("missing auth_security payload")
		}
		return json.Marshal(authSecuritySettingDoc{
			MaxLoginAttempts:    a.GetMaxLoginAttempts(),
			LockDurationMinutes: a.GetLockDurationMinutes(),
			PasswordMinLength:   a.GetPasswordMinLength(),
		})
	default:
		return nil, fmt.Errorf("unknown setting doc group %q", rec.GetGroup())
	}
}

func toProtoGeneralSettingDoc(d generalSettingDoc) *settingsv1.GeneralSettingDoc {
	return &settingsv1.GeneralSettingDoc{
		SiteName:      d.SiteName,
		LoginHeadline: d.LoginHeadline,
		LoginSubtitle: d.LoginSubtitle,
		LogoUrl:       d.LogoURL,
		SupportEmail:  d.SupportEmail,
		Copyright:     d.Copyright,
		IcpNumber:     d.ICPNumber,
		IcpUrl:        d.ICPURL,
		Appearance: &settingsv1.AppearanceDefaults{
			Theme:        d.Appearance.Theme,
			ColorPrimary: d.Appearance.ColorPrimary,
			SidebarTheme: d.Appearance.SidebarTheme,
			Layout:       d.Appearance.Layout,
			ContentWidth: d.Appearance.ContentWidth,
			Tag:          d.Appearance.Tag,
			Collapse:     d.Appearance.Collapse,
			Search:       d.Appearance.Search,
		},
	}
}

func toProtoLegalSettingDoc(d legalSettingDoc) *settingsv1.LegalSettingDoc {
	return &settingsv1.LegalSettingDoc{
		ShowLinks:                 d.ShowLinks,
		RequireCheckboxOnRegister: d.RequireCheckboxOnRegister,
		ShowLoginImplicitNotice:   d.ShowLoginImplicitNotice,
		Terms: &settingsv1.LegalDocumentItem{
			Mode:    d.Terms.Mode,
			Title:   d.Terms.Title,
			Version: d.Terms.Version,
			Url:     d.Terms.URL,
			Content: d.Terms.Content,
		},
		Privacy: &settingsv1.LegalDocumentItem{
			Mode:    d.Privacy.Mode,
			Title:   d.Privacy.Title,
			Version: d.Privacy.Version,
			Url:     d.Privacy.URL,
			Content: d.Privacy.Content,
		},
	}
}

func toProtoAuthSecuritySettingDoc(d authSecuritySettingDoc) *settingsv1.AuthSecuritySettingDoc {
	return &settingsv1.AuthSecuritySettingDoc{
		MaxLoginAttempts:    d.MaxLoginAttempts,
		LockDurationMinutes: d.LockDurationMinutes,
		PasswordMinLength:   d.PasswordMinLength,
	}
}

// summarizeSettingDocForAudit 生成受控长度（<=480 rune）的变更审计摘要，绝不将超长条款正文写入 blade_setting_audit。
func summarizeSettingDocForAudit(group, payloadJSON string) string {
	var raw string
	switch group {
	case SettingDocGroupGeneral:
		var doc generalSettingDoc
		if err := decodeStrictJSON(payloadJSON, &doc); err == nil {
			b, _ := json.Marshal(struct {
				SiteName     string `json:"siteName"`
				Theme        string `json:"theme"`
				ColorPrimary string `json:"colorPrimary"`
				SidebarTheme string `json:"sidebarTheme"`
				Layout       string `json:"layout"`
				ContentWidth string `json:"contentWidth"`
				HasLogo      bool   `json:"hasLogo"`
				HasICP       bool   `json:"hasIcp"`
			}{
				SiteName:     truncateRunes(doc.SiteName, 40),
				Theme:        doc.Appearance.Theme,
				ColorPrimary: doc.Appearance.ColorPrimary,
				SidebarTheme: doc.Appearance.SidebarTheme,
				Layout:       doc.Appearance.Layout,
				ContentWidth: doc.Appearance.ContentWidth,
				HasLogo:      doc.LogoURL != "",
				HasICP:       doc.ICPNumber != "" || doc.ICPURL != "",
			})
			raw = string(b)
		}
	case SettingDocGroupLegal:
		var doc legalSettingDoc
		if err := decodeStrictJSON(payloadJSON, &doc); err == nil {
			b, _ := json.Marshal(struct {
				ShowLinks       bool   `json:"showLinks"`
				RequireCheckbox bool   `json:"requireCheckbox"`
				LoginNotice     bool   `json:"loginNotice"`
				TermsMode       string `json:"termsMode"`
				TermsVersion    string `json:"termsVer"`
				TermsLen        int    `json:"termsLen"`
				PrivacyMode     string `json:"privacyMode"`
				PrivacyVersion  string `json:"privacyVer"`
				PrivacyLen      int    `json:"privacyLen"`
			}{
				ShowLinks:       doc.ShowLinks,
				RequireCheckbox: doc.RequireCheckboxOnRegister,
				LoginNotice:     doc.ShowLoginImplicitNotice,
				TermsMode:       doc.Terms.Mode,
				TermsVersion:    truncateRunes(doc.Terms.Version, 32),
				TermsLen:        utf8.RuneCountInString(doc.Terms.Content),
				PrivacyMode:     doc.Privacy.Mode,
				PrivacyVersion:  truncateRunes(doc.Privacy.Version, 32),
				PrivacyLen:      utf8.RuneCountInString(doc.Privacy.Content),
			})
			raw = string(b)
		}
	case SettingDocGroupAuthSecurity:
		var doc authSecuritySettingDoc
		if err := decodeStrictJSON(payloadJSON, &doc); err == nil {
			b, _ := json.Marshal(doc)
			raw = string(b)
		}
	}
	if raw == "" {
		raw = "{}"
	}
	return truncateRunes(raw, maxSettingDocAuditValueRunes)
}

type gormSettingDocStore struct {
	db              *gorm.DB
	beforeAuditHook func(tx *gorm.DB) error
}

func newGormSettingDocStore(db *gorm.DB) *gormSettingDocStore {
	return &gormSettingDocStore{db: db}
}

func settingDocTenantFilter(db, query *gorm.DB, tenantID string) *gorm.DB {
	query = query.Where("tenant_id = ?", tenantID)
	if db != nil && db.Dialector != nil && db.Dialector.Name() == database.DriverPostgres {
		query = query.Where(`tenant_id COLLATE "C" = ?`, tenantID)
	}
	return query
}

func (s *gormSettingDocStore) Read(ctx context.Context, tenantID, group string, cacheMaxAgeSeconds int32) (*settingsv1.SettingDocRecord, error) {
	if s == nil || s.db == nil {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsUnavailable, xerr.MapErrMsg(xerr.SettingsUnavailable)))
	}
	readCtx := database.WithDataScope(tenant.WithTenant(ctx, tenantID), database.DataScope{Type: database.DataScopeAll})
	var rows []model.SystemSettingDoc
	q := settingDocTenantFilter(s.db, s.db.WithContext(readCtx).Model(&model.SystemSettingDoc{}), tenantID).
		Where("group_key = ? AND is_deleted = 0", group)
	if err := q.Limit(2).Find(&rows).Error; err != nil {
		return nil, mapSettingsStoreErr(ctx, err)
	}
	if len(rows) == 0 {
		return defaultSettingDocRecord(group, cacheMaxAgeSeconds)
	}
	if len(rows) > 1 {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsInvalidData, "同一租户存在重复的设置文档记录"))
	}
	return validateSettingDocRow(group, rows[0], cacheMaxAgeSeconds)
}

func (s *gormSettingDocStore) Update(
	ctx context.Context,
	tenantID string,
	actor settingsActor,
	group string,
	normalizedJSON string,
	expectedVersion int64,
	cacheMaxAgeSeconds int32,
) (settingDocWriteResult, error) {
	if s == nil || s.db == nil {
		return settingDocWriteResult{}, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsUnavailable, xerr.MapErrMsg(xerr.SettingsUnavailable)))
	}
	if expectedVersion < 0 {
		return settingDocWriteResult{}, settingDocInvalidErr("期望版本号不能为负数")
	}

	writeCtx := database.WithDataScope(tenant.WithTenant(ctx, tenantID), database.DataScope{Type: database.DataScopeAll})
	var out settingDocWriteResult
	err := s.db.WithContext(writeCtx).Transaction(func(tx *gorm.DB) error {
		var rows []model.SystemSettingDoc
		q := settingDocTenantFilter(tx, tx.Model(&model.SystemSettingDoc{}), tenantID).
			Where("group_key = ? AND is_deleted = 0", group).
			Clauses(clause.Locking{Strength: "UPDATE"})
		if err := q.Limit(2).Find(&rows).Error; err != nil {
			return mapSettingsStoreErr(ctx, err)
		}
		if len(rows) > 1 {
			return xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsInvalidData, "同一租户存在重复的设置文档记录"))
		}

		now := time.Now().UTC()
		auditKey := settingDocAuditKey(group)
		afterSummary := summarizeSettingDocForAudit(group, normalizedJSON)

		if len(rows) == 0 {
			if expectedVersion != 0 {
				return xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingDocConflict, xerr.MapErrMsg(xerr.SettingDocConflict)))
			}
			defaultJSON, defErr := defaultSettingDocJSON(group)
			if defErr != nil {
				return defErr
			}
			doc := model.SystemSettingDoc{
				TenantEntity: database.TenantEntity{
					BaseEntity: database.BaseEntity{
						ID:         snowflake.NextID(),
						CreateUser: snowflake.ID(actor.UserID),
						CreateDept: snowflake.ID(actor.DeptID),
						CreateTime: now,
						UpdateUser: snowflake.ID(actor.UserID),
						UpdateTime: now,
						Status:     1,
						IsDeleted:  0,
					},
					TenantID: tenantID,
				},
				GroupKey:    group,
				PayloadJSON: normalizedJSON,
				LockVersion: 1,
			}
			if err := tx.Create(&doc).Error; err != nil {
				if isUniqueConstraintErr(err) {
					return xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingDocConflict, xerr.MapErrMsg(xerr.SettingDocConflict)))
				}
				return mapSettingsStoreErr(ctx, err)
			}

			audit := buildSettingDocAudit(auditKey, doc.ID, tenantID, actor, settingDocSourceDefault,
				summarizeSettingDocForAudit(group, defaultJSON), afterSummary, 0, 1, now)
			if s.beforeAuditHook != nil {
				if err := s.beforeAuditHook(tx); err != nil {
					return err
				}
			}
			if err := tx.Create(&audit).Error; err != nil {
				if isUniqueConstraintErr(err) {
					return xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingDocConflict, xerr.MapErrMsg(xerr.SettingDocConflict)))
				}
				return mapSettingsStoreErr(ctx, err)
			}

			rec, err := buildProtoSettingDocRecord(group, settingDocSourceTenant, 1, now.Format(time.RFC3339Nano), actor.UserID, cacheMaxAgeSeconds, normalizedJSON)
			if err != nil {
				return err
			}
			out = settingDocWriteResult{Record: rec, Changed: true}
			return nil
		}

		existing := rows[0]
		parsedExisting, err := validateSettingDocRow(group, existing, cacheMaxAgeSeconds)
		if err != nil {
			return err
		}
		if existing.LockVersion != expectedVersion {
			return xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingDocConflict, xerr.MapErrMsg(xerr.SettingDocConflict)))
		}
		existingNormalized, err := marshalProtoSettingDocPayload(parsedExisting)
		if err != nil {
			return xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsInvalidData, "存量设置文档数据异常"))
		}
		if string(existingNormalized) == normalizedJSON {
			out = settingDocWriteResult{Record: parsedExisting, Changed: false}
			return nil
		}

		nextVersion := existing.LockVersion + 1
		res := settingDocTenantFilter(tx, tx.Model(&model.SystemSettingDoc{}), tenantID).
			Where("id = ? AND group_key = ? AND is_deleted = 0 AND lock_version = ?", existing.ID, group, expectedVersion).
			Updates(map[string]any{
				"payload_json": normalizedJSON,
				"lock_version": nextVersion,
				"update_user":  snowflake.ID(actor.UserID),
				"update_time":  now,
			})
		if res.Error != nil {
			return mapSettingsStoreErr(ctx, res.Error)
		}
		if res.RowsAffected != 1 {
			return xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingDocConflict, xerr.MapErrMsg(xerr.SettingDocConflict)))
		}

		audit := buildSettingDocAudit(auditKey, existing.ID, tenantID, actor, "explicit",
			summarizeSettingDocForAudit(group, string(existingNormalized)), afterSummary, existing.LockVersion, nextVersion, now)
		if s.beforeAuditHook != nil {
			if err := s.beforeAuditHook(tx); err != nil {
				return err
			}
		}
		if err := tx.Create(&audit).Error; err != nil {
			if isUniqueConstraintErr(err) {
				return xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingDocConflict, xerr.MapErrMsg(xerr.SettingDocConflict)))
			}
			return mapSettingsStoreErr(ctx, err)
		}

		rec, err := buildProtoSettingDocRecord(group, settingDocSourceTenant, nextVersion, now.Format(time.RFC3339Nano), actor.UserID, cacheMaxAgeSeconds, normalizedJSON)
		if err != nil {
			return err
		}
		out = settingDocWriteResult{Record: rec, Changed: true}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		if _, ok := status.FromError(err); !ok {
			return settingDocWriteResult{}, mapSettingsStoreErr(ctx, err)
		}
		return settingDocWriteResult{}, err
	}
	return out, nil
}

func validateSettingDocRow(group string, row model.SystemSettingDoc, cacheMaxAgeSeconds int32) (*settingsv1.SettingDocRecord, error) {
	if row.GroupKey != group || row.Status != 1 || row.LockVersion <= 0 {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsInvalidData, "设置文档记录状态、组键或版本号无效"))
	}
	updatedAt := ""
	if !row.UpdateTime.IsZero() {
		updatedAt = row.UpdateTime.UTC().Format(time.RFC3339Nano)
	}
	return buildProtoSettingDocRecord(group, settingDocSourceTenant, row.LockVersion, updatedAt, row.UpdateUser.Int64(), cacheMaxAgeSeconds, row.PayloadJSON)
}

func buildSettingDocAudit(
	auditKey string,
	docID snowflake.ID,
	tenantID string,
	actor settingsActor,
	beforeSource string,
	beforeValue string,
	afterValue string,
	beforeVersion int64,
	afterVersion int64,
	now time.Time,
) model.SettingAudit {
	return model.SettingAudit{
		ID:              snowflake.NextID(),
		SettingKey:      auditKey,
		StorageKey:      auditKey,
		ParamID:         docID,
		BeforeSource:    beforeSource,
		BeforeValue:     beforeValue,
		AfterSource:     "explicit",
		AfterValue:      afterValue,
		BeforeVersion:   beforeVersion,
		AfterVersion:    afterVersion,
		OperatorUserID:  snowflake.ID(actor.UserID),
		OperatorDeptID:  snowflake.ID(actor.DeptID),
		OperatorAccount: actor.Account,
		TraceID:         actor.TraceID,
		TenantID:        tenantID,
		CreateTime:      now,
	}
}

func parseSettingDocReadMode(raw string) (settings.ReadMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "cached":
		return settings.ReadCached, nil
	case "authoritative":
		return settings.ReadAuthoritative, nil
	default:
		return settings.ReadUnspecified, settingDocInvalidErr("读取模式仅支持 cached 或 authoritative")
	}
}

func (s *SystemServer) readSettingDocByMode(ctx context.Context, tenantID, group string, mode settings.ReadMode) (*settingsv1.SettingDocRecord, error) {
	if s.settingDocStore == nil {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsUnavailable, xerr.MapErrMsg(xerr.SettingsUnavailable)))
	}
	maxAge := s.settingDocCache.maxAgeSeconds()
	metricKey := settingDocAuditKey(group)
	if mode == settings.ReadAuthoritative {
		rec, err := s.settingDocStore.Read(ctx, tenantID, group, maxAge)
		if err != nil {
			metrics.RecordSettingsRead(settingDocMetricNS, metricKey, "authoritative", "error")
			return nil, err
		}
		metrics.RecordSettingsRead(settingDocMetricNS, metricKey, "authoritative", "ok")
		return rec, nil
	}
	return s.settingDocCache.GetDoc(ctx, tenantID, group, func(loadCtx context.Context) (*settingsv1.SettingDocRecord, error) {
		return s.settingDocStore.Read(loadCtx, tenantID, group, maxAge)
	})
}

// GetSettingDoc 按设置组键实时复核租户与精确查看权限后读取租户结构化设置文档。
func (s *SystemServer) GetSettingDoc(ctx context.Context, req *settingsv1.GetSettingDocRequest) (*settingsv1.SettingDocRecord, error) {
	if req == nil {
		return nil, settingDocInvalidErr("请求参数不能为空")
	}
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if err := validateBusinessIdentity(ctx); err != nil {
		return nil, err
	}

	group := strings.TrimSpace(req.GetGroup())
	viewPerm, _, ok := settingDocPermissions(group)
	if !ok {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingDocNotFound, xerr.MapErrMsg(xerr.SettingDocNotFound)))
	}
	mode, err := parseSettingDocReadMode(req.GetMode())
	if err != nil {
		return nil, err
	}
	if _, err := s.ensureManagedSettingAccess(ctx, viewPerm); err != nil {
		return nil, err
	}

	return s.readSettingDocByMode(ctx, tenant.FromTenant(ctx), group, mode)
}

// UpdateSettingDoc 按设置组键校验精确编辑权限、强类型边界与期望版本号后原子落库、写入审计并失效对应缓存。
func (s *SystemServer) UpdateSettingDoc(ctx context.Context, req *settingsv1.UpdateSettingDocRequest) (*settingsv1.SettingDocRecord, error) {
	if req == nil {
		return nil, settingDocInvalidErr("请求参数不能为空")
	}
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if err := validateBusinessIdentity(ctx); err != nil {
		return nil, err
	}

	group := strings.TrimSpace(req.GetGroup())
	_, editPerm, ok := settingDocPermissions(group)
	if !ok {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingDocNotFound, xerr.MapErrMsg(xerr.SettingDocNotFound)))
	}

	actor, err := s.ensureManagedSettingAccess(ctx, editPerm)
	if err != nil {
		return nil, err
	}
	if req.GetExpectedVersion() < 0 {
		return nil, settingDocInvalidErr("期望版本号不能为负数")
	}

	reqCopy := &settingsv1.UpdateSettingDocRequest{
		Group:           group,
		ExpectedVersion: req.GetExpectedVersion(),
		Payload:         req.Payload,
	}
	normalizedJSON, err := validateAndNormalizeSettingDocRequest(reqCopy, s.settingDocAllowDevLocalHTTP())
	if err != nil {
		return nil, err
	}
	if s.settingDocStore == nil {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsUnavailable, xerr.MapErrMsg(xerr.SettingsUnavailable)))
	}

	tid := tenant.FromTenant(ctx)
	maxAge := s.settingDocCache.maxAgeSeconds()
	written, err := s.settingDocStore.Update(ctx, tid, actor, group, normalizedJSON, req.GetExpectedVersion(), maxAge)
	if err != nil {
		return nil, err
	}
	if written.Changed {
		s.settingDocCache.InvalidateDoc(ctx, tid, group, written.Record.GetVersion())
		if group == SettingDocGroupGeneral || group == SettingDocGroupLegal {
			s.settingDocCache.InvalidatePublicSite(ctx, tid)
		}
	}
	return written.Record, nil
}

func clampInt32(val, minVal, maxVal, fallback int32) int32 {
	if val < minVal || val > maxVal {
		return fallback
	}
	return val
}

// GetRuntimeAuthSecurityPolicy 仅供 auth 服务读取租户防爆破与密码长度安全策略（支持 ReadCached / ReadAuthoritative）。
func (s *SystemServer) GetRuntimeAuthSecurityPolicy(
	ctx context.Context,
	req *settingsv1.GetRuntimeAuthSecurityPolicyRequest,
) (*settingsv1.GetRuntimeAuthSecurityPolicyResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}

	_, tenantID, err := rpc.AuthorizeServiceNamespace(ctx, "auth", s.settingsCallers)
	if err != nil {
		return nil, err
	}
	if jwt.FromClaims(ctx) == nil {
		md, _ := metadata.FromIncomingContext(ctx)
		if rpc.HasUserIdentityMetadata(md) {
			return nil, status.Error(codes.Unauthenticated, "机器主体请求包含用户身份")
		}
	} else if err := validateBusinessIdentity(ctx); err != nil {
		return nil, err
	}

	mode := settings.ReadCached
	if req != nil {
		switch req.GetReadMode() {
		case settings.ReadUnspecified, settings.ReadCached:
			mode = settings.ReadCached
		case settings.ReadAuthoritative:
			mode = settings.ReadAuthoritative
		default:
			return nil, status.Error(codes.InvalidArgument, "不支持的读取模式")
		}
	}

	rec, err := s.readSettingDocByMode(ctx, tenantID, SettingDocGroupAuthSecurity, mode)
	if err != nil {
		return nil, err
	}
	sec := rec.GetAuthSecurity()
	if sec == nil {
		def := defaultAuthSecuritySettingDoc()
		return &settingsv1.GetRuntimeAuthSecurityPolicyResponse{
			MaxLoginAttempts:    def.MaxLoginAttempts,
			LockDurationMinutes: def.LockDurationMinutes,
			PasswordMinLength:   def.PasswordMinLength,
			Version:             0,
		}, nil
	}
	return &settingsv1.GetRuntimeAuthSecurityPolicyResponse{
		MaxLoginAttempts:    clampInt32(sec.GetMaxLoginAttempts(), AuthSecurityMaxLoginAttemptsMin, AuthSecurityMaxLoginAttemptsMax, AuthSecurityMaxLoginAttemptsDefault),
		LockDurationMinutes: clampInt32(sec.GetLockDurationMinutes(), AuthSecurityLockDurationMin, AuthSecurityLockDurationMax, AuthSecurityLockDurationDefault),
		PasswordMinLength:   clampInt32(sec.GetPasswordMinLength(), AuthSecurityPasswordMinLenMin, AuthSecurityPasswordMinLenMax, AuthSecurityPasswordMinLenDefault),
		Version:             rec.GetVersion(),
	}, nil
}

// GetPublicSiteConfig 面向匿名访客与前端壳层返回当前租户公开白名单站点配置（品牌、默认外观与登录条款，Redis <=30s 缓存）。
func (s *SystemServer) GetPublicSiteConfig(
	ctx context.Context,
	req *settingsv1.GetPublicSiteConfigRequest,
) (*settingsv1.PublicSiteConfig, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}

	targetTenant := ""
	if req != nil {
		targetTenant = strings.TrimSpace(req.GetTenantId())
	}
	if targetTenant == "" {
		targetTenant = strings.TrimSpace(tenant.FromTenant(ctx))
	}
	if targetTenant == "" {
		targetTenant = tenant.DefaultTenantID
	}
	if jwt.RPCTenantScope(targetTenant) == "" {
		return nil, status.Error(codes.InvalidArgument, "租户标识格式无效")
	}

	if s.svcCtx != nil && s.svcCtx.DB != nil {
		active, err := s.isActiveTenantForPublicConfig(ctx, targetTenant)
		if err != nil {
			return nil, mapSettingsStoreErr(ctx, err)
		}
		if !active {
			return buildDefaultPublicSiteConfig(targetTenant), nil
		}
	}

	if s.settingDocStore == nil {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsUnavailable, xerr.MapErrMsg(xerr.SettingsUnavailable)))
	}

	return s.settingDocCache.GetPublicSite(ctx, targetTenant, func(loadCtx context.Context) (*settingsv1.PublicSiteConfig, error) {
		maxAge := s.settingDocCache.maxAgeSeconds()
		generalRec, err := s.settingDocStore.Read(loadCtx, targetTenant, SettingDocGroupGeneral, maxAge)
		if err != nil {
			return nil, err
		}
		legalRec, err := s.settingDocStore.Read(loadCtx, targetTenant, SettingDocGroupLegal, maxAge)
		if err != nil {
			return nil, err
		}
		return buildPublicSiteConfigFromRecords(targetTenant, generalRec, legalRec), nil
	})
}

func (s *SystemServer) isActiveTenantForPublicConfig(ctx context.Context, tenantID string) (bool, error) {
	checkCtx := database.WithDataScope(tenant.WithTenant(ctx, tenantID), database.DataScope{Type: database.DataScopeAll})
	var count int64
	if err := s.svcCtx.DB.WithContext(checkCtx).
		Model(&model.Tenant{}).
		Where("tenant_id = ? AND status = 1 AND is_deleted = 0", tenantID).
		Limit(1).
		Count(&count).Error; err != nil {
		return false, err
	}
	return count > 0, nil
}

func buildDefaultPublicSiteConfig(tenantID string) *settingsv1.PublicSiteConfig {
	gen := toProtoGeneralSettingDoc(defaultGeneralSettingDoc())
	leg := toProtoLegalSettingDoc(defaultLegalSettingDoc())
	return &settingsv1.PublicSiteConfig{
		TenantId:      tenantID,
		SiteName:      gen.GetSiteName(),
		LoginHeadline: gen.GetLoginHeadline(),
		LoginSubtitle: gen.GetLoginSubtitle(),
		LogoUrl:       gen.GetLogoUrl(),
		SupportEmail:  gen.GetSupportEmail(),
		Copyright:     gen.GetCopyright(),
		IcpNumber:     gen.GetIcpNumber(),
		IcpUrl:        gen.GetIcpUrl(),
		Appearance:    gen.GetAppearance(),
		Legal:         leg,
		DocVersions: &settingsv1.PublicSiteDocVersions{
			General: 0,
			Legal:   0,
		},
	}
}

func buildPublicSiteConfigFromRecords(tenantID string, generalRec, legalRec *settingsv1.SettingDocRecord) *settingsv1.PublicSiteConfig {
	gen := generalRec.GetGeneral()
	if gen == nil {
		gen = toProtoGeneralSettingDoc(defaultGeneralSettingDoc())
	}
	leg := legalRec.GetLegal()
	if leg == nil {
		leg = toProtoLegalSettingDoc(defaultLegalSettingDoc())
	}
	// 仅映射公开白名单字段，绝不透出 auth_security、审计元数据或内部状态。
	return &settingsv1.PublicSiteConfig{
		TenantId:      tenantID,
		SiteName:      gen.GetSiteName(),
		LoginHeadline: gen.GetLoginHeadline(),
		LoginSubtitle: gen.GetLoginSubtitle(),
		LogoUrl:       gen.GetLogoUrl(),
		SupportEmail:  gen.GetSupportEmail(),
		Copyright:     gen.GetCopyright(),
		IcpNumber:     gen.GetIcpNumber(),
		IcpUrl:        gen.GetIcpUrl(),
		Appearance: &settingsv1.AppearanceDefaults{
			Theme:        gen.GetAppearance().GetTheme(),
			ColorPrimary: gen.GetAppearance().GetColorPrimary(),
			SidebarTheme: gen.GetAppearance().GetSidebarTheme(),
			Layout:       gen.GetAppearance().GetLayout(),
			ContentWidth: gen.GetAppearance().GetContentWidth(),
			Tag:          gen.GetAppearance().GetTag(),
			Collapse:     gen.GetAppearance().GetCollapse(),
			Search:       gen.GetAppearance().GetSearch(),
		},
		Legal: &settingsv1.LegalSettingDoc{
			ShowLinks:                 leg.GetShowLinks(),
			RequireCheckboxOnRegister: leg.GetRequireCheckboxOnRegister(),
			ShowLoginImplicitNotice:   leg.GetShowLoginImplicitNotice(),
			Terms: &settingsv1.LegalDocumentItem{
				Mode:    leg.GetTerms().GetMode(),
				Title:   leg.GetTerms().GetTitle(),
				Version: leg.GetTerms().GetVersion(),
				Url:     leg.GetTerms().GetUrl(),
				Content: leg.GetTerms().GetContent(),
			},
			Privacy: &settingsv1.LegalDocumentItem{
				Mode:    leg.GetPrivacy().GetMode(),
				Title:   leg.GetPrivacy().GetTitle(),
				Version: leg.GetPrivacy().GetVersion(),
				Url:     leg.GetPrivacy().GetUrl(),
				Content: leg.GetPrivacy().GetContent(),
			},
		},
		DocVersions: &settingsv1.PublicSiteDocVersions{
			General: generalRec.GetVersion(),
			Legal:   legalRec.GetVersion(),
		},
	}
}

// clampTTLSeconds 仅作为配置上限一致性断言引用，确保本文件与 config.MaxRuntimeSettingCacheTTL 保持对齐。
var _ = config.MaxRuntimeSettingCacheTTL
