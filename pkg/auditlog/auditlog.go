// Package auditlog 提供敏感字段自动脱敏工具与 API 操作审计日志采集底座（对标 SpringBlade `blade_log_api`）。
// 支持对密码、令牌、验证码、手机号、身份证号等敏感键值自动掩码，并提供内存环形存储与基于 pkg/mq 的异步审计分发。
package auditlog

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/httputil"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logpipeline"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/zeromicro/go-zero/core/logx"
)

const (
	// AuditEventTopic API 操作审计日志投递至消息队列的默认主题名称。
	AuditEventTopic = "blade.audit.api"
	// MaskedPlaceholder 密码、密钥与令牌等高度敏感字段的统一掩码占位符。
	MaskedPlaceholder = crypto.MaskedPlaceholder
	// DefaultMaxMemoryEntries MemoryRecorder 默认保留的最大审计日志条数。
	DefaultMaxMemoryEntries = 1000
	// MaxRawBodyFallbackLen 通用非 JSON 文本的截断上限；请求正文必须使用 MaskRequestBody。
	MaxRawBodyFallbackLen = 512
	// OmittedRequestBody 表示无法安全结构化脱敏的请求正文已省略。
	OmittedRequestBody = "[request body omitted]"
)

var secretNormalizedKeys = map[string]struct{}{
	"credential":      {},
	"csrftoken":       {},
	"cookie":          {},
	"setcookie":       {},
	"password":        {},
	"oldpassword":     {},
	"newpassword":     {},
	"confirmpassword": {},
	"secret":          {},
	"token":           {},
	"accesstoken":     {},
	"refreshtoken":    {},
	"captchacode":     {},
	"emailcode":       {},
	"transaction":     {},
	"session":         {},
	"secretkey":       {},
	"accesskey":       {},
	"clientsecret":    {},
	"apikey":          {},
	"authorization":   {},
}

var (
	extraSecretKeysMu sync.RWMutex
	extraSecretKeys   = make(map[string]struct{})
)

var phoneNormalizedKeys = map[string]struct{}{
	"phone":         {},
	"mobile":        {},
	"contactnumber": {},
}

var idCardNormalizedKeys = map[string]struct{}{
	"idcard":   {},
	"idnumber": {},
}

// RegisterSensitiveKeys 注册业务方额外需要全量掩码为 MaskedPlaceholder 的敏感字段键名（忽略大小写、下划线与连字符）。
func RegisterSensitiveKeys(keys ...string) {
	if len(keys) == 0 {
		return
	}
	extraSecretKeysMu.Lock()
	defer extraSecretKeysMu.Unlock()
	for _, k := range keys {
		if norm := normalizeKey(k); norm != "" {
			extraSecretKeys[norm] = struct{}{}
		}
	}
}

// ResetSensitiveKeys 清空通过 RegisterSensitiveKeys 注册的额外敏感字段键名（主要用于单元测试隔离）。
func ResetSensitiveKeys() {
	extraSecretKeysMu.Lock()
	defer extraSecretKeysMu.Unlock()
	extraSecretKeys = make(map[string]struct{})
}

func isSecretNormalizedKey(norm string, scopedKeys map[string]struct{}) bool {
	if _, ok := secretNormalizedKeys[norm]; ok {
		return true
	}
	if len(scopedKeys) > 0 {
		if _, ok := scopedKeys[norm]; ok {
			return true
		}
	}
	extraSecretKeysMu.RLock()
	_, ok := extraSecretKeys[norm]
	extraSecretKeysMu.RUnlock()
	return ok
}

// MaskPhone 对手机号码字符串执行掩码脱敏，委托给 pkg/crypto.MaskPhone。
func MaskPhone(phone string) string {
	return crypto.MaskPhone(phone)
}

// MaskIDCard 对身份证号字符串执行掩码脱敏，委托给 pkg/crypto.MaskIDCard。
func MaskIDCard(idCard string) string {
	return crypto.MaskIDCard(idCard)
}

// MaskString 根据字段键名对单个字符串值执行敏感脱敏处理。
func MaskString(key, val string) string {
	norm := normalizeKey(key)
	if isSecretNormalizedKey(norm, nil) {
		return MaskedPlaceholder
	}
	if _, ok := phoneNormalizedKeys[norm]; ok {
		return MaskPhone(val)
	}
	if _, ok := idCardNormalizedKeys[norm]; ok {
		return MaskIDCard(val)
	}
	return val
}

// MaskJSON 解析 JSON 字节流（支持嵌套对象与数组），对敏感字段递归执行掩码脱敏：
// - 键名（忽略大小写、下划线与连字符）匹配 `password`、`old_password`、`new_password`、`secret`、`token`、`access_token`、`refresh_token`、`captcha_code` 及注册的业务敏感字段的值统一替换为 `"******"`；
// - 匹配 `phone`、`mobile` 的字符串字段执行 `MaskPhone` 脱敏；
// - 匹配 `id_card` 的字符串字段执行 `MaskIDCard` 脱敏；
// - 若输入不是合法 JSON，则仅截断长度；记录请求正文必须使用 MaskRequestBody。
func MaskJSON(raw []byte) string {
	return maskJSONWithScopedKeys(raw, nil)
}

func maskJSONWithScopedKeys(raw []byte, scopedKeys map[string]struct{}) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return ""
	}

	var data any
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.UseNumber()
	if err := decoder.Decode(&data); err != nil {
		return truncateSafeString(string(trimmed))
	}

	// 若输入不是合法 JSON，或仅是单段非 JSON 词法单元（如 "123 abc" 被 Decoder 读走首个 token），则做安全截断并返回字符串
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return truncateSafeString(string(trimmed))
	}

	masked := maskValue(data, scopedKeys)
	out, err := json.Marshal(masked)
	if err != nil {
		return truncateSafeString(string(trimmed))
	}
	return string(out)
}

// MaskRequestBody 仅记录可递归脱敏的 JSON 对象或数组，省略 CSV、表单、标量和损坏正文。
// 原始请求流由调用方保留给业务处理器，省略日志正文不影响文件导入。
func MaskRequestBody(raw []byte) string {
	return maskRequestBodyWithScopedKeys(raw, nil)
}

func maskRequestBodyWithScopedKeys(raw []byte, scopedKeys map[string]struct{}) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return ""
	}
	if (trimmed[0] != '{' && trimmed[0] != '[') || !json.Valid(trimmed) {
		return OmittedRequestBody
	}
	return maskJSONWithScopedKeys(trimmed, scopedKeys)
}

func normalizeKey(key string) string {
	var b strings.Builder
	b.Grow(len(key))
	for _, r := range strings.ToLower(strings.TrimSpace(key)) {
		if r == '_' || r == '-' || r == ' ' {
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

func maskValue(v any, scopedKeys map[string]struct{}) any {
	switch val := v.(type) {
	case map[string]any:
		res := make(map[string]any, len(val))
		for k, item := range val {
			norm := normalizeKey(k)
			if isSecretNormalizedKey(norm, scopedKeys) {
				res[k] = MaskedPlaceholder
				continue
			}
			if _, isPhone := phoneNormalizedKeys[norm]; isPhone {
				if strVal, ok := item.(string); ok {
					res[k] = MaskPhone(strVal)
					continue
				}
			}
			if _, isIDCard := idCardNormalizedKeys[norm]; isIDCard {
				if strVal, ok := item.(string); ok {
					res[k] = MaskIDCard(strVal)
					continue
				}
			}
			res[k] = maskValue(item, scopedKeys)
		}
		return res
	case []any:
		res := make([]any, len(val))
		for i, item := range val {
			res[i] = maskValue(item, scopedKeys)
		}
		return res
	default:
		return v
	}
}

func truncateSafeString(s string) string {
	runes := []rune(s)
	if len(runes) <= MaxRawBodyFallbackLen {
		return s
	}
	return string(runes[:MaxRawBodyFallbackLen]) + "...(truncated)"
}

// Entry 对标 SpringBlade `blade_log_api` 的 API 操作审计日志实体。
type Entry struct {
	// ID 审计记录唯一雪花主键
	ID snowflake.ID `json:"id"`
	// TenantID 租户编号
	TenantID string `json:"tenant_id"`
	// ServiceName 产生审计日志的服务名称（如 "service-gateway"）
	ServiceName string `json:"service_name"`
	// UserID 操作用户主键 ID
	UserID snowflake.ID `json:"user_id"`
	// Account 操作人登录账号
	Account string `json:"account"`
	// Method HTTP 请求方法（POST / PUT / DELETE / PATCH 等）
	Method string `json:"method"`
	// Path HTTP 请求路径
	Path string `json:"path"`
	// Query URL 查询参数字符串
	Query string `json:"query,omitempty"`
	// RequestBody 经过敏感字段掩码脱敏后的请求体摘要
	RequestBody string `json:"request_body,omitempty"`
	// StatusCode HTTP 响应状态码
	StatusCode int `json:"status_code"`
	// DurationMs 请求处理耗时（毫秒）
	DurationMs int64 `json:"duration_ms"`
	// ClientIP 客户端真实 IP 地址
	ClientIP string `json:"client_ip"`
	// TraceID 分布式链路追踪 TraceID
	TraceID string `json:"trace_id"`
	// CreatedAt 审计记录生成时间
	CreatedAt time.Time `json:"created_at"`
}

// Recorder 定义 API 操作审计日志记录器接口。
type Recorder = logpipeline.Recorder[Entry]

// MemoryRecorder 并发安全的内存环形/切片审计日志记录器，支持查询近期审计条目与测试断言。
type MemoryRecorder = logpipeline.MemoryRecorder[Entry]

// MQRecorder 将 API 操作审计日志通过 pkg/mq 分布式消息队列异步投递的记录器实现。
type MQRecorder = logpipeline.MQRecorder[Entry]

// AsyncMQOptions 定义有界异步审计日志消息队列记录器的可选配置。
type AsyncMQOptions = logpipeline.AsyncMQOptions[Entry]

// AsyncMQRecorder 使用有界异步缓冲通道将 API 操作审计日志投递至 pkg/mq 的记录器实现。
type AsyncMQRecorder = logpipeline.AsyncMQRecorder[Entry]

// MultiRecorder 组合多个 Recorder，支持同时写入内存审计缓存并投递异步领域事件。
type MultiRecorder = logpipeline.MultiRecorder[Entry]

func prepareAuditEntry(entry *Entry) {
	if entry.ID == 0 {
		entry.ID = snowflake.NextID()
	}
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = time.Now()
	}
}

func prepareAuditMQEntry(entry *Entry) string {
	prepareAuditEntry(entry)
	return entry.TenantID
}

// NewMemoryRecorder 创建并初始化一个指定最大容量的内存审计日志记录器。
func NewMemoryRecorder(maxEntries ...int) *MemoryRecorder {
	return logpipeline.NewMemoryRecorder(DefaultMaxMemoryEntries, prepareAuditEntry, maxEntries...)
}

// NewMQRecorder 创建一个基于 pkg/mq.Broker 的分布式审计日志记录器。
// 若传入的 broker 为 nil，则默认使用 mq.DefaultBroker()；默认主题为 AuditEventTopic ("blade.audit.api")。
func NewMQRecorder(broker mq.Broker, topic ...string) *MQRecorder {
	return logpipeline.NewMQRecorder(broker, AuditEventTopic, prepareAuditMQEntry, topic...)
}

// NewAsyncMQRecorder 创建一个基于有界异步缓冲与 pkg/mq.Broker 的审计日志记录器。
// 若传入的 broker 为 nil，则默认使用 mq.DefaultBroker()；默认主题为 AuditEventTopic ("blade.audit.api")。
func NewAsyncMQRecorder(broker mq.Broker, opts ...AsyncMQOptions) *AsyncMQRecorder {
	return logpipeline.NewAsyncMQRecorder(broker, AuditEventTopic, prepareAuditMQEntry, opts...)
}

// NewMultiRecorder 构造一个多路审计记录器。
func NewMultiRecorder(recorders ...Recorder) *MultiRecorder {
	return logpipeline.NewMultiRecorder(recorders...)
}

type auditOptions struct {
	trustedCIDRs []string
	scopedKeys   map[string]struct{}
	maxBodyBytes int64
}

// AuditOption 定义 AuditMiddleware 的可选行为配置。
type AuditOption func(*auditOptions)

// WithTrustedProxyCIDRs 配置提取客户端真实 IP 时可采信 X-Forwarded-For 的反向代理网段。
func WithTrustedProxyCIDRs(cidrs ...string) AuditOption {
	return func(o *auditOptions) {
		o.trustedCIDRs = append(o.trustedCIDRs, cidrs...)
	}
}

// WithSensitiveKeys 为当前中间件实例注入额外的业务敏感脱敏字段键名（例如商城卡密字段）。
func WithSensitiveKeys(keys ...string) AuditOption {
	return func(o *auditOptions) {
		if o.scopedKeys == nil {
			o.scopedKeys = make(map[string]struct{}, len(keys))
		}
		for _, k := range keys {
			if norm := normalizeKey(k); norm != "" {
				o.scopedKeys[norm] = struct{}{}
			}
		}
	}
}

// WithMaxBodyBytes 配置单次审计采样请求正文的最大字节数（默认为 64 KiB）。
func WithMaxBodyBytes(limit int64) AuditOption {
	return func(o *auditOptions) {
		if limit > 0 {
			o.maxBodyBytes = limit
		}
	}
}

// responseRecorder 包装 httputil.StatusWriter 以捕获业务结果码，同时保留 Flush 与 Unwrap 能力。
type responseRecorder struct {
	*httputil.StatusWriter
	resultCode int
}

func (r *responseRecorder) Write(b []byte) (int, error) {
	// 只解析统一结果码，不缓存任何响应材料。
	var result struct {
		Code int `json:"code"`
	}
	if json.Unmarshal(b, &result) == nil {
		r.resultCode = result.Code
	}
	return r.StatusWriter.Write(b)
}

// AuditMiddleware 构造 HTTP API 操作审计日志中间件：
// 拦截写请求（POST / PUT / DELETE / PATCH），有界采样请求体并在上下文中复用，
// 自动对请求体执行敏感字段脱敏，并在请求结束时采集状态码、耗时、租户、操作人及 TraceID 写入 Recorder。
func AuditMiddleware(serviceName string, recorder Recorder, opts ...AuditOption) func(http.HandlerFunc) http.HandlerFunc {
	if strings.TrimSpace(serviceName) == "" {
		serviceName = "go-blade-http"
	}
	var cfg auditOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if !isAuditableMethod(r.Method) && !PayloadOmitted(r.Context()) {
				next(w, r)
				return
			}

			start := time.Now()

			var bodyBytes []byte
			var bodyTruncated bool
			contentType := strings.ToLower(r.Header.Get("Content-Type"))
			isMultipart := strings.HasPrefix(contentType, "multipart/")

			if r.Body != nil && !isMultipart && !PayloadOmitted(r.Context()) {
				r, bodyBytes, bodyTruncated = httputil.CaptureRequestBody(r, cfg.maxBodyBytes)
			}

			// 捕获下游中间件或 Handler 更新后的最新 Context
			capturedCtx := r.Context()
			rec := &responseRecorder{
				StatusWriter: httputil.NewStatusWriter(w),
			}

			next(rec, r)

			ctx := capturedCtx
			tenantID := tenant.FromTenant(ctx)
			claims := jwt.FromClaims(ctx)
			traceID := trace.TraceIDFromContext(ctx)
			if traceID == "" {
				traceID = strings.TrimSpace(rec.Header().Get(trace.HeaderTraceID))
			}

			var userID int64
			var account string
			if claims != nil {
				userID = claims.UserID
				account = claims.Account
				if claims.TenantID != "" && (tenantID == "" || tenantID == tenant.DefaultTenantID) {
					tenantID = claims.TenantID
				}
			}

			maskedBody := ""
			if isMultipart {
				maskedBody = "[multipart/form-data]"
			} else if bodyTruncated {
				maskedBody = OmittedRequestBody
			} else if len(bodyBytes) > 0 {
				maskedBody = maskRequestBodyWithScopedKeys(bodyBytes, cfg.scopedKeys)
				// 若未登录（例如登录接口 /blade-auth/oauth/token），尝试从 JSON 请求体补充 account 与 tenant_id
				if account == "" || tenantID == "" || tenantID == tenant.DefaultTenantID {
					bodyTenant, bodyAcc := extractIdentityFromJSON(bodyBytes)
					if account == "" && bodyAcc != "" {
						account = bodyAcc
					}
					if (tenantID == "" || tenantID == tenant.DefaultTenantID) && bodyTenant != "" {
						tenantID = bodyTenant
					}
				}
			}

			query := r.URL.RawQuery
			if PayloadOmitted(ctx) {
				maskedBody = operationMetadataJSON(ctx, rec.resultCode)
				query = ""
			}
			entry := Entry{
				ID:          snowflake.NextID(),
				TenantID:    tenantID,
				ServiceName: serviceName,
				UserID:      snowflake.ID(userID),
				Account:     account,
				Method:      strings.ToUpper(r.Method),
				Path:        r.URL.Path,
				Query:       query,
				RequestBody: maskedBody,
				StatusCode:  rec.StatusCode(),
				DurationMs:  time.Since(start).Milliseconds(),
				ClientIP:    httputil.ExtractClientIP(r, cfg.trustedCIDRs...),
				TraceID:     traceID,
				CreatedAt:   time.Now(),
			}

			if recorder != nil {
				if err := recorder.Record(ctx, entry); err != nil {
					logx.WithContext(ctx).Errorf("[auditlog] record audit entry failed: %v", err)
				}
			}
		}
	}
}

func isAuditableMethod(method string) bool {
	switch strings.ToUpper(strings.TrimSpace(method)) {
	case http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch:
		return true
	default:
		return false
	}
}

func extractIdentityFromJSON(raw []byte) (tenantID string, account string) {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return "", ""
	}
	if v, ok := m["account"].(string); ok {
		account = strings.TrimSpace(v)
	}
	if v, ok := m["tenant_id"].(string); ok && strings.TrimSpace(v) != "" {
		tenantID = strings.TrimSpace(v)
	} else if v, ok := m["tenantId"].(string); ok && strings.TrimSpace(v) != "" {
		tenantID = strings.TrimSpace(v)
	}
	return tenantID, account
}
