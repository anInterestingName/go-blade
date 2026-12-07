package logger

import (
	"context"
	"io"
	"log/slog"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	pkgtrace "github.com/go-blade/pkg/trace"
)

const (
	knownTraceID uint8 = 1 << iota
	knownSpanID
	knownTenantID
	knownUserID
	knownCaller
)

type groupScope struct {
	name  string
	attrs []slog.Attr
}

// Handler 是基于标准库 log/slog 的自定义结构化日志处理器。
// 负责统一输出 UTC RFC3339Nano 时间戳、4 级级别文本、全局服务元数据、
// 从 context.Context 自动提取链路与身份维度，以及按规则输出短格式 caller。
type Handler struct {
	base      slog.Handler
	addSource bool
	minLevel  *slog.Level
	known     uint8
	groups    []groupScope
}

// NewHandler 根据规范化后的配置构造自定义 slog.Handler。
func NewHandler(cfg Config) (*Handler, error) {
	resolved, err := normalizeConfig(cfg)
	if err != nil {
		return nil, err
	}
	return newHandlerFromResolved(resolved), nil
}

type resolvedConfig struct {
	service   string
	env       string
	version   string
	level     slog.Level
	format    string
	addSource bool
	output    io.Writer
}

func newHandlerFromResolved(cfg resolvedConfig) *Handler {
	opts := &slog.HandlerOptions{
		AddSource: false,
		Level:     cfg.level,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) > 0 {
				return a
			}
			switch a.Key {
			case slog.TimeKey:
				t := a.Value.Time()
				if t.IsZero() {
					return slog.Attr{}
				}
				return slog.String(FieldTimestamp, t.UTC().Format(time.RFC3339Nano))
			case slog.LevelKey:
				if lvl, ok := a.Value.Any().(slog.Level); ok {
					return slog.String(FieldLevel, formatLevel(lvl))
				}
				return slog.String(FieldLevel, strings.ToUpper(a.Value.String()))
			case slog.MessageKey:
				a.Key = FieldMessage
				return a
			case slog.SourceKey:
				return slog.Attr{}
			}
			return a
		},
	}

	out := cfg.output
	if out == nil {
		out = os.Stdout
	}

	var base slog.Handler
	if cfg.format == FormatText {
		base = slog.NewTextHandler(out, opts)
	} else {
		base = slog.NewJSONHandler(out, opts)
	}

	globalAttrs := make([]slog.Attr, 0, 3)
	if cfg.service != "" {
		globalAttrs = append(globalAttrs, slog.String(FieldService, cfg.service))
	}
	if cfg.env != "" {
		globalAttrs = append(globalAttrs, slog.String(FieldEnv, cfg.env))
	}
	if cfg.version != "" {
		globalAttrs = append(globalAttrs, slog.String(FieldVersion, cfg.version))
	}
	if len(globalAttrs) > 0 {
		base = base.WithAttrs(globalAttrs)
	}

	return &Handler{
		base:      base,
		addSource: cfg.addSource,
	}
}

func (h *Handler) withMinLevel(minLevel slog.Level) *Handler {
	cp := *h
	lvl := minLevel
	if h.minLevel != nil && *h.minLevel > lvl {
		lvl = *h.minLevel
	}
	cp.minLevel = &lvl
	return &cp
}

// Enabled 判断指定日志级别在当前处理器下是否启用。
func (h *Handler) Enabled(ctx context.Context, level slog.Level) bool {
	if h == nil || h.base == nil {
		return false
	}
	if h.minLevel != nil && level < *h.minLevel {
		return false
	}
	return h.base.Enabled(ctx, level)
}

// Handle 补齐上下文维度与短格式 caller，并将日志记录输出到底层编码处理器。
func (h *Handler) Handle(ctx context.Context, r slog.Record) error {
	if h == nil || h.base == nil {
		return nil
	}
	if h.minLevel != nil && r.Level < *h.minLevel {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	present := h.known
	if len(h.groups) == 0 {
		r.Attrs(func(a slog.Attr) bool {
			present |= attrKeyMask(a)
			return true
		})
	}

	var extraBuf [5]slog.Attr
	extra := extraBuf[:0]

	if present&knownCaller == 0 && (r.Level >= slog.LevelWarn || h.addSource) && r.PC != 0 {
		if caller := formatCaller(r.PC); caller != "" {
			extra = append(extra, slog.String(FieldCaller, caller))
		}
	}
	if present&knownTraceID == 0 {
		if traceID := pkgtrace.TraceIDFromContext(ctx); traceID != "" {
			extra = append(extra, slog.String(FieldTraceID, traceID))
		}
	}
	if present&knownSpanID == 0 {
		if spanID := pkgtrace.SpanIDFromContext(ctx); spanID != "" {
			extra = append(extra, slog.String(FieldSpanID, spanID))
		}
	}

	var claims *jwt.BladeClaims
	claimsLoaded := false
	loadClaims := func() *jwt.BladeClaims {
		if !claimsLoaded {
			claims = jwt.FromClaims(ctx)
			claimsLoaded = true
		}
		return claims
	}

	if present&knownTenantID == 0 {
		if tenantID, ok := tenant.ExplicitFromTenant(ctx); ok {
			extra = append(extra, slog.String(FieldTenantID, tenantID))
		} else if c := loadClaims(); c != nil {
			if tid := strings.TrimSpace(c.TenantID); tid != "" {
				extra = append(extra, slog.String(FieldTenantID, tid))
			}
		}
	}
	if present&knownUserID == 0 {
		if c := loadClaims(); c != nil && c.UserID > 0 {
			extra = append(extra, slog.String(FieldUserID, strconv.FormatInt(c.UserID, 10)))
		}
	}

	if len(h.groups) == 0 {
		rec := r.Clone()
		if !rec.Time.IsZero() {
			rec.Time = rec.Time.UTC()
		}
		if len(extra) > 0 {
			rec.AddAttrs(extra...)
		}
		return h.base.Handle(ctx, rec)
	}

	recTime := r.Time
	if !recTime.IsZero() {
		recTime = recTime.UTC()
	}
	rec := slog.NewRecord(recTime, r.Level, r.Message, r.PC)
	if len(extra) > 0 {
		rec.AddAttrs(extra...)
	}

	var inner []any
	r.Attrs(func(a slog.Attr) bool {
		if !isEmptyAttr(a) {
			inner = append(inner, a)
		}
		return true
	})

	for i := len(h.groups) - 1; i >= 0; i-- {
		g := h.groups[i]
		combined := make([]any, 0, len(g.attrs)+len(inner))
		for _, a := range g.attrs {
			if !isEmptyAttr(a) {
				combined = append(combined, a)
			}
		}
		combined = append(combined, inner...)
		if len(combined) == 0 {
			inner = nil
			continue
		}
		inner = []any{slog.Group(g.name, combined...)}
	}
	for _, item := range inner {
		if a, ok := item.(slog.Attr); ok {
			rec.AddAttrs(a)
		}
	}
	return h.base.Handle(ctx, rec)
}

// WithAttrs 返回附加了预设结构化属性的派生处理器。
func (h *Handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if h == nil || len(attrs) == 0 {
		return h
	}
	cp := *h
	if len(h.groups) == 0 {
		for _, a := range attrs {
			cp.known |= attrKeyMask(a)
		}
		cp.base = h.base.WithAttrs(attrs)
		return &cp
	}
	cp.groups = make([]groupScope, len(h.groups))
	copy(cp.groups, h.groups)
	last := &cp.groups[len(cp.groups)-1]
	merged := make([]slog.Attr, len(last.attrs)+len(attrs))
	copy(merged, last.attrs)
	copy(merged[len(last.attrs):], attrs)
	last.attrs = merged
	return &cp
}

// WithGroup 返回开启新属性分组的派生处理器，同时保持上下文维度与 caller 位于日志顶层。
func (h *Handler) WithGroup(name string) slog.Handler {
	if h == nil || name == "" {
		return h
	}
	cp := *h
	cp.groups = make([]groupScope, len(h.groups)+1)
	copy(cp.groups, h.groups)
	cp.groups[len(h.groups)] = groupScope{name: name}
	return &cp
}

func attrKeyMask(a slog.Attr) uint8 {
	if a.Key == "" && a.Value.Kind() == slog.KindGroup {
		var mask uint8
		for _, sub := range a.Value.Group() {
			mask |= attrKeyMask(sub)
		}
		return mask
	}
	switch a.Key {
	case FieldTraceID:
		return knownTraceID
	case FieldSpanID:
		return knownSpanID
	case FieldTenantID:
		return knownTenantID
	case FieldUserID:
		return knownUserID
	case FieldCaller:
		return knownCaller
	default:
		return 0
	}
}

func isEmptyAttr(a slog.Attr) bool {
	if a.Equal(slog.Attr{}) {
		return true
	}
	v := a.Value.Resolve()
	if v.Kind() == slog.KindGroup {
		for _, sub := range v.Group() {
			if !isEmptyAttr(sub) {
				return false
			}
		}
		return true
	}
	return false
}

func formatLevel(l slog.Level) string {
	switch {
	case l < slog.LevelInfo:
		return "DEBUG"
	case l < slog.LevelWarn:
		return "INFO"
	case l < slog.LevelError:
		return "WARN"
	default:
		return "ERROR"
	}
}

func formatCaller(pc uintptr) string {
	if pc == 0 {
		return ""
	}
	frames := runtime.CallersFrames([]uintptr{pc})
	frame, _ := frames.Next()
	return formatFileLine(frame.File, frame.Line)
}

func formatFileLine(file string, line int) string {
	if file == "" || line <= 0 {
		return ""
	}
	normalized := strings.ReplaceAll(file, "\\", "/")
	short := normalized
	if idx := strings.LastIndexByte(normalized, '/'); idx >= 0 {
		if prev := strings.LastIndexByte(normalized[:idx], '/'); prev >= 0 {
			short = normalized[prev+1:]
		}
	}
	return short + ":" + strconv.Itoa(line)
}
