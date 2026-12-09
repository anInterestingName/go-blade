package handler

import (
	"bufio"
	"context"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/httputil"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/gateway/internal/svc"
)

const (
	httpAccessLogComponent = "http.access"
	maxAccessLogQueryRunes = 512
)

var httpAccessLogger = logger.Component(httpAccessLogComponent)

// gatewaySensitiveKeys 是网关审计、异常与访问日志共享的敏感字段脱敏清单。
var gatewaySensitiveKeys = []string{
	"contents", "card_content", "csv", "preview_digest", "download_url",
	"password", "api_key", "apiKey", "secret",
}

var gatewaySensitiveKeySet = auditlog.NewSensitiveKeySet(gatewaySensitiveKeys...)

type httpAccessMetaKey struct{}

// httpAccessMeta 是请求级共享可变元数据载体：
// 由外层 HTTP Access Log 中间件注入上下文，供下游 Auth、PermissionLoad、ContractRuntime 与 response 层
// 在不读取请求/响应体的前提下回填最终生效的 tenant_id、user_id、biz_code 与归一化路由模板。
type httpAccessMeta struct {
	mu       sync.Mutex
	tenantID string
	userID   int64
	bizCode  int
	hasBiz   bool
	route    string
}

func (m *httpAccessMeta) SetBizCode(code int) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.bizCode = code
	m.hasBiz = true
	m.mu.Unlock()
}

func (m *httpAccessMeta) SetIdentity(ctx context.Context) {
	if m == nil || ctx == nil {
		return
	}
	var tid string
	var uid int64
	if claims := jwt.FromClaims(ctx); claims != nil {
		if claims.UserID > 0 {
			uid = claims.UserID
		}
		if trimmed := strings.TrimSpace(claims.TenantID); trimmed != "" {
			tid = trimmed
		}
	}
	if explicit, ok := tenant.ExplicitFromTenant(ctx); ok && explicit != "" {
		tid = explicit
	}
	if tid == "" && uid == 0 {
		return
	}
	m.mu.Lock()
	if tid != "" {
		m.tenantID = tid
	}
	if uid > 0 {
		m.userID = uid
	}
	m.mu.Unlock()
}

func (m *httpAccessMeta) SetRoute(route string) {
	if m == nil {
		return
	}
	trimmed := strings.TrimSpace(route)
	if trimmed == "" {
		return
	}
	m.mu.Lock()
	m.route = trimmed
	m.mu.Unlock()
}

func (m *httpAccessMeta) snapshot() (tenantID string, userID int64, bizCode int, hasBiz bool, route string) {
	if m == nil {
		return "", 0, 0, false, ""
	}
	m.mu.Lock()
	tenantID = m.tenantID
	userID = m.userID
	bizCode = m.bizCode
	hasBiz = m.hasBiz
	route = m.route
	m.mu.Unlock()
	return tenantID, userID, bizCode, hasBiz, route
}

func withHTTPAccessMeta(ctx context.Context, meta *httpAccessMeta) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, httpAccessMetaKey{}, meta)
}

func httpAccessMetaFromContext(ctx context.Context) *httpAccessMeta {
	if ctx == nil {
		return nil
	}
	meta, _ := ctx.Value(httpAccessMetaKey{}).(*httpAccessMeta)
	return meta
}

func backfillHTTPAccessIdentity(ctx context.Context) {
	if meta := httpAccessMetaFromContext(ctx); meta != nil {
		meta.SetIdentity(ctx)
	}
}

// accessLogResponseWriter 仅拦截 HTTP 响应状态码，严禁缓冲或读取响应正文，
// 同时完整透传 Flusher、Hijacker 与 Unwrap 以兼容 SSE 流式响应与 http.ResponseController。
type accessLogResponseWriter struct {
	http.ResponseWriter
	statusCode  int
	wroteHeader bool
}

func (w *accessLogResponseWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		w.statusCode = code
		w.wroteHeader = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *accessLogResponseWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.statusCode = http.StatusOK
		w.wroteHeader = true
	}
	return w.ResponseWriter.Write(p)
}

func (w *accessLogResponseWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *accessLogResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if h, ok := w.ResponseWriter.(http.Hijacker); ok {
		return h.Hijack()
	}
	return nil, nil, http.ErrNotSupported
}

func (w *accessLogResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// httpAccessLogMiddleware 构造网关轻量脱敏 HTTP Access Log 中间件：
// 挂载在 TraceMiddleware / MetricsMiddleware 之后、限流/幂等/鉴权之前，
// 覆盖全部 GET 读请求及 401/403/429 拦截请求；严禁采集 Request/Response Body；
// 对 RawQuery 执行敏感键值脱敏与 rune 安全截断，并按探针/2xx/4xx/5xx 语义分级输出结构化宽事件。
func httpAccessLogMiddleware(svcCtx *svc.ServiceContext, contractRuntime *ContractRuntime) func(http.HandlerFunc) http.HandlerFunc {
	var trustedNets []*net.IPNet
	if svcCtx != nil {
		trustedNets = httputil.ParseTrustedCIDRs(svcCtx.Config.TrustedProxyCIDRs)
	}
	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			meta := &httpAccessMeta{}
			rawPath := ""
			if r.URL != nil {
				rawPath = r.URL.Path
			}
			if route := resolveAccessLogRoute(contractRuntime, r); route != "" {
				meta.SetRoute(route)
			}

			ctx := withHTTPAccessMeta(r.Context(), meta)
			ctx = response.WithBizCodeRecorder(ctx, meta.SetBizCode)
			reqWithMeta := r.WithContext(ctx)

			aw := &accessLogResponseWriter{
				ResponseWriter: w,
				statusCode:     http.StatusOK,
			}

			panicked := true
			defer func() {
				duration := time.Since(start)
				httpStatus := aw.statusCode
				if panicked {
					httpStatus = http.StatusInternalServerError
				} else if !aw.wroteHeader {
					httpStatus = http.StatusOK
				}

				tenantID, userID, bizCode, hasBiz, httpRoute := meta.snapshot()
				if tenantID == "" {
					if explicit, ok := tenant.ExplicitFromTenant(ctx); ok {
						tenantID = explicit
					} else if hdrTenant := strings.TrimSpace(r.Header.Get(tenant.HeaderTenantID)); tenant.IsValidTenantID(hdrTenant) {
						tenantID = hdrTenant
					}
				}
				if httpRoute == "" {
					httpRoute = metrics.NormalizePath(rawPath)
				}

				attrs := make([]logger.Attr, 0, 10)
				attrs = append(attrs,
					logger.Event("http.request"),
					logger.String(logger.FieldHTTPMethod, r.Method),
					logger.String(logger.FieldHTTPRoute, httpRoute),
					logger.Int(logger.FieldHTTPStatus, httpStatus),
					logger.DurationMs(duration),
				)
				if hasBiz {
					attrs = append(attrs, logger.Int(logger.FieldBizCode, bizCode))
				}
				clientIP, hasClientIP := httputil.ClientIPFromContext(ctx)
				if !hasClientIP {
					clientIP = httputil.ExtractClientIPWithNets(r, trustedNets)
				}
				if clientIP != "" {
					attrs = append(attrs, logger.String(logger.FieldClientIP, clientIP))
				}
				if tenantID != "" {
					attrs = append(attrs, logger.String(logger.FieldTenantID, tenantID))
				}
				if userID > 0 {
					attrs = append(attrs, logger.String(logger.FieldUserID, strconv.FormatInt(userID, 10)))
				}
				if r.URL != nil && r.URL.RawQuery != "" && !auditlog.PayloadOmitted(ctx) {
					maskedQuery := gatewaySensitiveKeySet.MaskRawQuery(r.URL.RawQuery)
					maskedQuery = auditlog.TruncateRunes(maskedQuery, maxAccessLogQueryRunes)
					if maskedQuery != "" {
						attrs = append(attrs, logger.String(logger.FieldQuery, maskedQuery))
					}
				}

				accessLog := httpAccessLogger
				level := accessLogLevel(rawPath, httpStatus, bizCode, hasBiz, panicked)
				switch level {
				case logger.LevelDebug:
					accessLog.Debug(ctx, "request completed", attrs...)
				case logger.LevelInfo:
					accessLog.Info(ctx, "request completed", attrs...)
				case logger.LevelWarn:
					accessLog.Warn(ctx, "request completed with client error", attrs...)
				default:
					if panicked {
						accessLog.Error(ctx, "request panicked", attrs...)
					} else {
						accessLog.Error(ctx, "request failed", attrs...)
					}
				}
			}()

			next(aw, reqWithMeta)
			panicked = false
		}
	}
}

func resolveAccessLogRoute(contractRuntime *ContractRuntime, r *http.Request) string {
	if contractRuntime != nil && r != nil {
		if route, ok := contractRuntime.LookupRoute(r); ok && strings.TrimSpace(route.Path) != "" {
			return route.Path
		}
	}
	if r != nil && r.URL != nil {
		return metrics.NormalizePath(r.URL.Path)
	}
	return ""
}

func isProbeAccessPath(path string) bool {
	return path == "/metrics" || path == "/healthz" || strings.HasPrefix(path, "/healthz/")
}

func accessLogLevel(rawPath string, httpStatus, bizCode int, hasBiz, panicked bool) logger.Level {
	if panicked {
		return logger.LevelError
	}
	if isProbeAccessPath(rawPath) {
		return logger.LevelDebug
	}
	if httpStatus >= http.StatusInternalServerError || (hasBiz && bizCode >= 500 && bizCode < 600) {
		return logger.LevelError
	}
	if httpStatus >= http.StatusBadRequest || (hasBiz && bizCode >= 400 && bizCode < 500) {
		return logger.LevelWarn
	}
	return logger.LevelInfo
}
