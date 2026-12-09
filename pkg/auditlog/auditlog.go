// Package auditlog 提供敏感字段自动脱敏工具与 API 操作审计日志采集底座（对标 SpringBlade `blade_log_api`）。
// 支持对密码、令牌、验证码、手机号、身份证号等敏感键值自动掩码，并提供内存环形存储与基于 pkg/mq 的异步审计分发。
package auditlog

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/httputil"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/logpipeline"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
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
	// MaxQueryLen 脱敏后的 URL 查询串最大保留字符数（按 rune 截断，对齐数据库 query_params 列宽）。
	MaxQueryLen = 1024
	// OmittedRequestBody 表示无法安全结构化脱敏的请求正文已省略。
	OmittedRequestBody = "[request body omitted]"
	// MultipartRequestBody 表示 multipart/form-data 请求正文占位符。
	MultipartRequestBody = "[multipart/form-data]"

	maxResultCodeParseBytes = 64 << 10
)

var auditLogger = logger.Component("auditlog")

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
	extraSecretKeysWriteMu sync.Mutex
	extraSecretKeysPtr     atomic.Pointer[map[string]struct{}]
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
	extraSecretKeysWriteMu.Lock()
	defer extraSecretKeysWriteMu.Unlock()
	cur := extraSecretKeysPtr.Load()
	next := make(map[string]struct{}, len(keys)+func() int {
		if cur == nil {
			return 0
		}
		return len(*cur)
	}())
	if cur != nil {
		for k := range *cur {
			next[k] = struct{}{}
		}
	}
	for _, k := range keys {
		if norm := normalizeKey(k); norm != "" {
			next[norm] = struct{}{}
		}
	}
	extraSecretKeysPtr.Store(&next)
}

// ResetSensitiveKeys 清空通过 RegisterSensitiveKeys 注册的额外敏感字段键名（主要用于单元测试隔离）。
func ResetSensitiveKeys() {
	extraSecretKeysWriteMu.Lock()
	defer extraSecretKeysWriteMu.Unlock()
	extraSecretKeysPtr.Store(nil)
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
	if extra := extraSecretKeysPtr.Load(); extra != nil {
		if _, ok := (*extra)[norm]; ok {
			return true
		}
	}
	return false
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

// TruncateRunes 按 Unicode rune（字符）数量安全截断字符串，避免切断多字节 UTF-8 字符。
// maxRunes <= 0 时返回空串；当字符串 rune 数不超过 maxRunes 时原样返回。
func TruncateRunes(s string, maxRunes int) string {
	return logpipeline.TruncateRunes(s, maxRunes)
}

func buildScopedKeySet(keys []string) map[string]struct{} {
	if len(keys) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		if norm := normalizeKey(k); norm != "" {
			set[norm] = struct{}{}
		}
	}
	if len(set) == 0 {
		return nil
	}
	return set
}

// SensitiveKeySet 预构建的实例化敏感字段归一化集合，供热路径中间件启动期构建、请求期零分配复用。
type SensitiveKeySet struct {
	keys map[string]struct{}
}

// NewSensitiveKeySet 基于给定敏感键名预构建不可变归一化集合。
func NewSensitiveKeySet(keys ...string) *SensitiveKeySet {
	return &SensitiveKeySet{keys: buildScopedKeySet(keys)}
}

func (s *SensitiveKeySet) scopedMap() map[string]struct{} {
	if s == nil {
		return nil
	}
	return s.keys
}

// MaskRequestBody 使用预构建敏感键集合对请求正文执行单趟 JSON 脱敏。
func (s *SensitiveKeySet) MaskRequestBody(raw []byte) string {
	return maskRequestBodyWithScopedKeys(raw, s.scopedMap())
}

// MaskRawQuery 使用预构建敏感键集合对 URL 查询参数执行脱敏。
func (s *SensitiveKeySet) MaskRawQuery(rawQuery string) string {
	return maskRawQueryWithScopedKeys(rawQuery, s.scopedMap())
}

// MaskRequestBody 仅记录可递归脱敏的 JSON 对象或数组，省略 CSV、表单、标量和损坏正文。
// 原始请求流由调用方保留给业务处理器，省略日志正文不影响文件导入。
func MaskRequestBody(raw []byte) string {
	return maskRequestBodyWithScopedKeys(raw, nil)
}

// MaskRequestBodyWithScopedKeys 与 MaskRequestBody 语义一致，额外支持调用方传入实例级敏感字段键名。
func MaskRequestBodyWithScopedKeys(raw []byte, scopedKeys ...string) string {
	return maskRequestBodyWithScopedKeys(raw, buildScopedKeySet(scopedKeys))
}

func maskRequestBodyWithScopedKeys(raw []byte, scopedKeys map[string]struct{}) string {
	masked, _, _ := maskRequestBodyAndExtractIdentity(raw, scopedKeys, false)
	return masked
}

func maskRequestBodyAndExtractIdentity(raw []byte, scopedKeys map[string]struct{}, needIdentity bool) (maskedBody, tenantID, account string) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "", "", ""
	}
	if trimmed[0] != '{' && trimmed[0] != '[' {
		return OmittedRequestBody, "", ""
	}

	var data any
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.UseNumber()
	if err := decoder.Decode(&data); err != nil {
		return OmittedRequestBody, "", ""
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return OmittedRequestBody, "", ""
	}

	if needIdentity {
		if m, ok := data.(map[string]any); ok {
			if v, ok := m["account"].(string); ok {
				account = strings.TrimSpace(v)
			}
			if v, ok := m["tenant_id"].(string); ok && strings.TrimSpace(v) != "" {
				tenantID = strings.TrimSpace(v)
			} else if v, ok := m["tenantId"].(string); ok && strings.TrimSpace(v) != "" {
				tenantID = strings.TrimSpace(v)
			}
		}
	}

	masked := maskValue(data, scopedKeys)
	out, err := json.Marshal(masked)
	if err != nil {
		return OmittedRequestBody, tenantID, account
	}
	return string(out), tenantID, account
}

// SanitizeRecordedRequestBody 对即将写入本地日志的请求正文执行幂等脱敏，
// 同时完整保留已显式标记为 multipart 或省略态的安全占位符，避免降级输出覆盖原语义。
func SanitizeRecordedRequestBody(body string, scopedKeys ...string) string {
	trimmed := strings.TrimSpace(body)
	if trimmed == "" {
		return ""
	}
	if isPreservedRequestBodyPlaceholder(trimmed) {
		return trimmed
	}
	return MaskRequestBodyWithScopedKeys([]byte(body), scopedKeys...)
}

func isPreservedRequestBodyPlaceholder(trimmed string) bool {
	switch trimmed {
	case MultipartRequestBody, OmittedRequestBody:
		return true
	default:
		return false
	}
}

// MaskRawQuery 对 URL 查询字符串按键值结构执行敏感参数脱敏与 rune 安全长度截断：
// 命中内置敏感键、scopedKeys 或全局注册敏感键的参数值替换为 MaskedPlaceholder；
// 命中手机号或身份证号键名的参数值按对应规则脱敏；最终结果按 MaxQueryLen 进行 UTF-8 rune 安全截断。
func MaskRawQuery(rawQuery string, scopedKeys ...string) string {
	if rawQuery == "" {
		return ""
	}
	return maskRawQueryWithScopedKeys(rawQuery, buildScopedKeySet(scopedKeys))
}

func maskRawQueryWithScopedKeys(rawQuery string, scopedKeys map[string]struct{}) string {
	if rawQuery == "" {
		return ""
	}
	prefix := ""
	if strings.HasPrefix(rawQuery, "?") {
		prefix = "?"
		rawQuery = rawQuery[1:]
		if rawQuery == "" {
			return prefix
		}
	}

	parts := strings.Split(rawQuery, "&")
	for i, part := range parts {
		parts[i] = maskQuerySegment(part, scopedKeys, true)
	}
	return TruncateRunes(prefix+strings.Join(parts, "&"), MaxQueryLen)
}

func maskQuerySegment(seg string, scopedKeys map[string]struct{}, checkSemicolon bool) string {
	if seg == "" {
		return ""
	}
	rawKey, rawVal, hasEq := strings.Cut(seg, "=")
	if !hasEq {
		return seg
	}
	decodedKey, err := url.QueryUnescape(rawKey)
	if err != nil {
		decodedKey = rawKey
	}
	if isQueryKeySecret(decodedKey, scopedKeys) {
		return rawKey + "=" + MaskedPlaceholder
	}
	if checkSemicolon && strings.ContainsRune(seg, ';') {
		subParts := strings.Split(seg, ";")
		for j, sub := range subParts {
			subParts[j] = maskQuerySegment(sub, scopedKeys, false)
		}
		return strings.Join(subParts, ";")
	}
	if isQueryKeyInSet(decodedKey, phoneNormalizedKeys) {
		decodedVal, err := url.PathUnescape(rawVal)
		if err != nil {
			decodedVal = rawVal
		}
		return rawKey + "=" + MaskPhone(decodedVal)
	}
	if isQueryKeyInSet(decodedKey, idCardNormalizedKeys) {
		decodedVal, err := url.PathUnescape(rawVal)
		if err != nil {
			decodedVal = rawVal
		}
		return rawKey + "=" + MaskIDCard(decodedVal)
	}
	return seg
}

func isQueryKeySecret(decodedKey string, scopedKeys map[string]struct{}) bool {
	if isSecretNormalizedKey(normalizeKey(decodedKey), scopedKeys) {
		return true
	}
	if base, ok := strings.CutSuffix(strings.TrimSpace(decodedKey), "[]"); ok {
		return isSecretNormalizedKey(normalizeKey(base), scopedKeys)
	}
	return false
}

func isQueryKeyInSet(decodedKey string, set map[string]struct{}) bool {
	if _, ok := set[normalizeKey(decodedKey)]; ok {
		return true
	}
	if base, ok := strings.CutSuffix(strings.TrimSpace(decodedKey), "[]"); ok {
		_, ok = set[normalizeKey(base)]
		return ok
	}
	return false
}

func isASCIISpace(b byte) bool {
	switch b {
	case ' ', '\t', '\n', '\r', '\v', '\f':
		return true
	default:
		return false
	}
}

func normalizeKey(key string) string {
	start, end := 0, len(key)
	for start < end && isASCIISpace(key[start]) {
		start++
	}
	for end > start && isASCIISpace(key[end-1]) {
		end--
	}
	if start == end {
		return ""
	}
	s := key[start:end]
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			var b strings.Builder
			b.Grow(len(s))
			for _, r := range strings.ToLower(strings.TrimSpace(s)) {
				if r == '_' || r == '-' || r == ' ' {
					continue
				}
				b.WriteRune(r)
			}
			return b.String()
		}
	}
	var stackBuf [64]byte
	var buf []byte
	if len(s) <= len(stackBuf) {
		buf = stackBuf[:0]
	} else {
		buf = make([]byte, 0, len(s))
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c == '_' || c == '-' || c == ' ' {
			continue
		}
		buf = append(buf, c)
	}
	return string(buf)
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
	truncated := TruncateRunes(s, MaxRawBodyFallbackLen)
	if len(truncated) == len(s) {
		return s
	}
	return truncated + "...(truncated)"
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
		entry.CreatedAt = time.Now().UTC()
	} else {
		entry.CreatedAt = entry.CreatedAt.UTC()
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

// responseRecorder 包装 httputil.StatusWriter 以在 PayloadOmitted 场景按需捕获业务结果码，同时保留 Flush 与 Unwrap 能力。
type responseRecorder struct {
	*httputil.StatusWriter
	captureResultCode bool
	resultCodeParsed  bool
	resultCode        int
}

func (r *responseRecorder) Write(b []byte) (int, error) {
	// 仅在 PayloadOmitted 场景且响应体为合理大小的 JSON 对象时解析统一结果码，
	// 避免对全部普通写请求或大响应体执行无意义的 json.Unmarshal，且不缓存任何响应材料。
	if r.captureResultCode && !r.resultCodeParsed && len(b) > 0 && len(b) <= maxResultCodeParseBytes {
		trimmed := bytes.TrimSpace(b)
		if len(trimmed) > 0 && trimmed[0] == '{' {
			var result struct {
				Code int `json:"code"`
			}
			if json.Unmarshal(trimmed, &result) == nil {
				r.resultCode = result.Code
				r.resultCodeParsed = true
			}
		}
	}
	return r.StatusWriter.Write(b)
}

// AuditMiddleware 构造 HTTP API 操作审计日志中间件：
// 拦截写请求（POST / PUT / DELETE / PATCH），有界采样请求体并在上下文中复用，
// 自动对请求体与 URL 查询参数执行敏感字段脱敏，并在请求结束时采集状态码、耗时、租户、操作人及 TraceID 写入 Recorder。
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
	trustedNets := httputil.ParseTrustedCIDRs(cfg.trustedCIDRs)

	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			payloadOmitted := PayloadOmitted(r.Context())
			if !isAuditableMethod(r.Method) && !payloadOmitted {
				next(w, r)
				return
			}

			start := time.Now()

			var bodyBytes []byte
			var bodyTruncated bool
			contentType := strings.ToLower(r.Header.Get("Content-Type"))
			isMultipart := strings.HasPrefix(contentType, "multipart/")

			if r.Body != nil && r.Body != http.NoBody && !isMultipart && !payloadOmitted {
				r, bodyBytes, bodyTruncated = httputil.CaptureRequestBody(r, cfg.maxBodyBytes)
			}

			rec := &responseRecorder{
				StatusWriter:      httputil.NewStatusWriter(w),
				captureResultCode: payloadOmitted,
			}

			next(rec, r)

			// 在 next 返回后读取当前请求的最新 Context。
			// 注：由于 net/http 中 r.WithContext 会复制 *http.Request 而不会回写外层指针，
			// 上下文中的链路、租户、身份与 PayloadOmitted 标记须由上游中间件提前注入，
			// 下游处理器若需回填操作元数据则通过 context 中共享的可变载体（SetOperationMetadata）完成。
			ctx := r.Context()
			payloadOmitted = payloadOmitted || PayloadOmitted(ctx)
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
				maskedBody = MultipartRequestBody
			} else if bodyTruncated {
				maskedBody = OmittedRequestBody
			} else if len(bodyBytes) > 0 {
				// 仅在未认证请求（如登录接口）从单趟 JSON 解码结果中补充身份，避免已登录请求被请求体租户篡改或二次反序列化。
				needIdentity := claims == nil && (account == "" || tenantID == "" || tenantID == tenant.DefaultTenantID)
				var bodyTenant, bodyAcc string
				maskedBody, bodyTenant, bodyAcc = maskRequestBodyAndExtractIdentity(bodyBytes, cfg.scopedKeys, needIdentity)
				if needIdentity {
					if account == "" && bodyAcc != "" {
						account = bodyAcc
					}
					if (tenantID == "" || tenantID == tenant.DefaultTenantID) && bodyTenant != "" {
						tenantID = bodyTenant
					}
				}
			}

			query := ""
			if payloadOmitted {
				maskedBody = operationMetadataJSON(ctx, rec.resultCode)
			} else if r.URL != nil && r.URL.RawQuery != "" {
				query = maskRawQueryWithScopedKeys(r.URL.RawQuery, cfg.scopedKeys)
			}
			clientIP, hasClientIP := httputil.ClientIPFromContext(ctx)
			if !hasClientIP {
				clientIP = httputil.ExtractClientIPWithNets(r, trustedNets)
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
				ClientIP:    clientIP,
				TraceID:     traceID,
				CreatedAt:   time.Now().UTC(),
			}

			if recorder != nil {
				if err := recorder.Record(ctx, entry); err != nil {
					auditLogger.Error(ctx, "record audit entry failed",
						logger.Event("auditlog.record.failed"),
						logger.String(logger.FieldHTTPMethod, entry.Method),
						logger.String(logger.FieldHTTPRoute, entry.Path),
						logger.Err(err),
					)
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
