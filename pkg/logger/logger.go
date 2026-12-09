package logger

import (
	"context"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
)

// Level 是 slog.Level 的类型别名，对齐标准库四级日志语义。
type Level = slog.Level

const (
	// LevelDebug 表示调试级别日志。
	LevelDebug Level = slog.LevelDebug
	// LevelInfo 表示常规信息级别日志。
	LevelInfo Level = slog.LevelInfo
	// LevelWarn 表示告警与预期异常级别日志。
	LevelWarn Level = slog.LevelWarn
	// LevelError 表示系统错误与故障级别日志。
	LevelError Level = slog.LevelError

	// FormatJSON 表示单行结构化 JSON 输出格式（生产默认）。
	FormatJSON = "json"
	// FormatText 表示面向本地开发调试的键值对文本输出格式。
	FormatText = "text"

	defaultServiceName = "go-blade"
	defaultEnvName     = "prod"
)

// BuildVersion 表示服务默认构建版本，可在编译期通过 -ldflags "-X github.com/go-blade/pkg/logger.BuildVersion=..." 覆盖。
var BuildVersion = "5.0.1"

// Config 定义运行日志内核的初始化参数。
type Config struct {
	// Service 逻辑服务标准名（如 service-gateway、service-system；留空默认 go-blade）。
	Service string
	// Env 运行环境等级（dev、test、prod；留空按 Fail-Closed 默认 prod）。
	Env string
	// Version 构建版本号（留空默认取 BuildVersion）。
	Version string
	// Level 最低输出日志级别（debug、info、warn、error；留空默认 info）。
	Level string
	// Format 日志输出格式（json、text；留空默认 json）。
	Format string
	// AddSource 是否为所有级别附加 caller 源码位置（false 时仍默认在 WARN/ERROR 附加）。
	AddSource bool
	// Output 日志输出目标（nil 时默认写入 os.Stdout；若处于 CaptureForTest 隔离期则自动路由至捕获器）。
	Output io.Writer
}

type runtimeState struct {
	gen       uint64
	cfg       resolvedConfig
	handler   *Handler
	logxLevel uint32
}

type cachedHandler struct {
	gen     uint64
	handler slog.Handler
}

// Logger 是面向业务与底座包的结构化日志记录器。
// 通过 Default/With/Component/WithCallerSkip 派生的实例会自动跟随全局 Init 与 CaptureForTest 状态变化；
// 通过 New 构造的实例独立持有专属 Handler，不受全局状态切换影响。
type Logger struct {
	fixed      slog.Handler
	attrs      []slog.Attr
	callerSkip int
	minLevel   *slog.Level
	cache      atomic.Pointer[cachedHandler]
}

var (
	initMu         sync.Mutex
	globalState    atomic.Pointer[runtimeState]
	stateGen       atomic.Uint64
	defaultLogger  = &Logger{}
	testOutputSink atomic.Pointer[io.Writer]
)

func init() {
	resolved := resolvedConfig{
		service:   defaultServiceName,
		env:       defaultEnvName,
		version:   BuildVersion,
		level:     LevelInfo,
		format:    FormatJSON,
		addSource: false,
		output:    os.Stdout,
	}
	globalState.Store(&runtimeState{
		gen:       stateGen.Add(1),
		cfg:       resolved,
		handler:   newHandlerFromResolved(resolved),
		logxLevel: logx.InfoLevel,
	})
}

// ParseLevel 解析并校验四级日志级别字符串（仅允许 debug、info、warn、error；空串默认 info）。
func ParseLevel(raw string) (Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "info":
		return LevelInfo, nil
	case "debug":
		return LevelDebug, nil
	case "warn":
		return LevelWarn, nil
	case "error":
		return LevelError, nil
	default:
		return LevelInfo, fmt.Errorf("无效的日志级别 %q（仅允许 debug、info、warn、error）", raw)
	}
}

// ParseFormat 解析并校验日志输出格式字符串（仅允许 json、text；空串默认 json）。
func ParseFormat(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", FormatJSON:
		return FormatJSON, nil
	case FormatText:
		return FormatText, nil
	default:
		return "", fmt.Errorf("无效的日志格式 %q（仅允许 json、text）", raw)
	}
}

func normalizeConfig(cfg Config) (resolvedConfig, error) {
	lvl, err := ParseLevel(cfg.Level)
	if err != nil {
		return resolvedConfig{}, err
	}
	format, err := ParseFormat(cfg.Format)
	if err != nil {
		return resolvedConfig{}, err
	}
	service := strings.TrimSpace(cfg.Service)
	if service == "" {
		service = defaultServiceName
	}
	env := strings.ToLower(strings.TrimSpace(cfg.Env))
	if env == "" {
		env = defaultEnvName
	}
	version := strings.TrimSpace(cfg.Version)
	if version == "" {
		version = BuildVersion
	}
	out := cfg.Output
	if out == nil {
		if override := testOutputSink.Load(); override != nil && *override != nil {
			out = *override
		} else {
			out = os.Stdout
		}
	}
	return resolvedConfig{
		service:   service,
		env:       env,
		version:   version,
		level:     lvl,
		format:    format,
		addSource: cfg.AddSource,
		output:    out,
	}, nil
}

// Init 初始化全局统一运行日志内核，并一次性完成四路日志出口接管：
//  1. 构建并安装全局 pkg/logger 自定义 slog.Handler；
//  2. 先调用 logx.SetUp 消费 go-zero 的 setupOnce，随后设置级别并挂载 logx.SetWriter(slogBridge)，
//     防止后续 rest.MustNewServer -> ServiceConf.SetUp 覆写自定义桥接；
//  3. 调用 slog.SetDefault 接管标准库 log.*（Fatal/Panic 仍保留标准退出/恐慌语义）；
//  4. 所有通过 logger.Slog(component) 派生的 *slog.Logger 自动路由至最新全局处理器。
func Init(cfg Config) error {
	resolved, err := normalizeConfig(cfg)
	if err != nil {
		return err
	}

	initMu.Lock()
	defer initMu.Unlock()

	applyGlobalStateLocked(resolved)
	return nil
}

func applyGlobalStateLocked(resolved resolvedConfig) {
	h := newHandlerFromResolved(resolved)
	logxLvl := toLogxLevel(resolved.level)
	globalState.Store(&runtimeState{
		gen:       stateGen.Add(1),
		cfg:       resolved,
		handler:   h,
		logxLevel: logxLvl,
	})

	// 先消费 go-zero 的 setupOnce，避免后续 ServiceConf.SetUp / rest.MustNewServer 覆写 Writer。
	_ = logx.SetUp(logx.LogConf{
		ServiceName: resolved.service,
		Mode:        "console",
		Encoding:    "json",
		Level:       logxLevelName(resolved.level),
		Stat:        true,
	})
	logx.SetLevel(logxLvl)
	logx.SetWriter(newLogxBridge())

	// 先开启 Lshortfile 让 slog.SetDefault 构造的 handlerWriter 启用 capturePC，
	// 随后 slog.SetDefault 会立即把 log.Flags 重置为 0，确保无重复纯文本前缀且支持真实 caller。
	log.SetFlags(log.Lshortfile)
	slog.SetDefault(slog.New(&dynamicSlogHandler{}))
}

// New 创建一个独立于全局状态的 Logger 实例（不修改 slog.Default 与 logx.SetWriter）。
func New(cfg Config) (*Logger, error) {
	h, err := NewHandler(cfg)
	if err != nil {
		return nil, err
	}
	return &Logger{fixed: h}, nil
}

// Default 返回指向全局统一日志内核的默认 Logger。
func Default() *Logger {
	return defaultLogger
}

// Debug 使用全局默认日志记录器输出 DEBUG 级别结构化日志。
func Debug(ctx context.Context, msg string, attrs ...slog.Attr) {
	defaultLogger.log(ctx, LevelDebug, msg, attrs...)
}

// Info 使用全局默认日志记录器输出 INFO 级别结构化日志。
func Info(ctx context.Context, msg string, attrs ...slog.Attr) {
	defaultLogger.log(ctx, LevelInfo, msg, attrs...)
}

// Warn 使用全局默认日志记录器输出 WARN 级别结构化日志。
func Warn(ctx context.Context, msg string, attrs ...slog.Attr) {
	defaultLogger.log(ctx, LevelWarn, msg, attrs...)
}

// Error 使用全局默认日志记录器输出 ERROR 级别结构化日志。
func Error(ctx context.Context, msg string, attrs ...slog.Attr) {
	defaultLogger.log(ctx, LevelError, msg, attrs...)
}

// With 基于全局默认日志记录器派生携带预设结构化属性的新 Logger。
func With(attrs ...slog.Attr) *Logger {
	return defaultLogger.With(attrs...)
}

// Component 基于全局默认日志记录器派生携带 component 字段的新 Logger。
func Component(name string) *Logger {
	return defaultLogger.Component(name)
}

// WithCallerSkip 基于全局默认日志记录器派生跳过额外调用栈帧的新 Logger。
func WithCallerSkip(skip int) *Logger {
	return defaultLogger.WithCallerSkip(skip)
}

// Enabled 判断全局默认日志记录器在指定级别下是否启用输出。
func Enabled(ctx context.Context, level Level) bool {
	return defaultLogger.Enabled(ctx, level)
}

// Slog 返回挂载到当前统一日志内核的标准库 *slog.Logger（附带指定 component 字段），
// 供 River 等第三方接收 *slog.Logger 的组件无缝复用并自动跟随全局配置与 CaptureForTest。
func Slog(component string) *slog.Logger {
	return newDynamicSlogLogger(component, nil)
}

// SlogWithLevel 返回带最低级别下限约束的 *slog.Logger（如 River 默认使用 LevelWarn），
// 实际生效门槛为全局级别与 minLevel 中的较高值。
func SlogWithLevel(component string, minLevel Level) *slog.Logger {
	lvl := minLevel
	return newDynamicSlogLogger(component, &lvl)
}

// Debug 输出 DEBUG 级别结构化日志。
func (l *Logger) Debug(ctx context.Context, msg string, attrs ...slog.Attr) {
	l.log(ctx, LevelDebug, msg, attrs...)
}

// Info 输出 INFO 级别结构化日志。
func (l *Logger) Info(ctx context.Context, msg string, attrs ...slog.Attr) {
	l.log(ctx, LevelInfo, msg, attrs...)
}

// Warn 输出 WARN 级别结构化日志。
func (l *Logger) Warn(ctx context.Context, msg string, attrs ...slog.Attr) {
	l.log(ctx, LevelWarn, msg, attrs...)
}

// Error 输出 ERROR 级别结构化日志。
func (l *Logger) Error(ctx context.Context, msg string, attrs ...slog.Attr) {
	l.log(ctx, LevelError, msg, attrs...)
}

// With 返回追加了预设结构化属性的派生 Logger（不会修改原 Logger）。
func (l *Logger) With(attrs ...slog.Attr) *Logger {
	if l == nil {
		l = defaultLogger
	}
	if len(attrs) == 0 {
		return l
	}
	return &Logger{
		fixed:      l.fixed,
		attrs:      mergePresetAttrs(l.attrs, attrs),
		callerSkip: l.callerSkip,
		minLevel:   cloneLevelPtr(l.minLevel),
	}
}

// Component 返回设置了 component 属性的派生 Logger；重复调用时覆盖旧 component 避免重复键。
func (l *Logger) Component(name string) *Logger {
	if l == nil {
		l = defaultLogger
	}
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return l
	}
	return l.With(slog.String(FieldComponent, trimmed))
}

// WithCallerSkip 返回在当前基础上叠加跳过栈帧数的派生 Logger（用于 GORM/中间件等二次封装）。
func (l *Logger) WithCallerSkip(skip int) *Logger {
	if l == nil {
		l = defaultLogger
	}
	nextSkip := l.callerSkip + skip
	if nextSkip < 0 {
		nextSkip = 0
	}
	return &Logger{
		fixed:      l.fixed,
		attrs:      cloneAttrs(l.attrs),
		callerSkip: nextSkip,
		minLevel:   cloneLevelPtr(l.minLevel),
	}
}

// WithMinLevel 返回施加最低级别下限约束的派生 Logger。
func (l *Logger) WithMinLevel(minLevel Level) *Logger {
	if l == nil {
		l = defaultLogger
	}
	lvl := minLevel
	if l.minLevel != nil && *l.minLevel > lvl {
		lvl = *l.minLevel
	}
	return &Logger{
		fixed:      l.fixed,
		attrs:      cloneAttrs(l.attrs),
		callerSkip: l.callerSkip,
		minLevel:   &lvl,
	}
}

// Slog 返回与当前 Logger 共享属性与级别约束的标准库 *slog.Logger。
func (l *Logger) Slog() *slog.Logger {
	if l == nil {
		l = defaultLogger
	}
	if l.fixed != nil {
		return slog.New(l.resolveHandler())
	}
	return slog.New(&dynamicSlogHandler{
		attrs:    cloneAttrs(l.attrs),
		minLevel: cloneLevelPtr(l.minLevel),
	})
}

// Enabled 判断当前 Logger 在指定级别下是否启用输出。
func (l *Logger) Enabled(ctx context.Context, level Level) bool {
	if l == nil {
		l = defaultLogger
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return l.resolveHandler().Enabled(ctx, level)
}

// NeedsSource 判断当前 Logger 在指定级别下是否需要采集 caller 源码位置。
// 当 level >= slog.LevelWarn 时始终返回 true；其余级别解包 *minLevelHandler 读取 *Handler.addSource。
func (l *Logger) NeedsSource(level slog.Level) bool {
	if l == nil {
		l = defaultLogger
	}
	return needsSource(l.resolveHandler(), level)
}

func (l *Logger) log(ctx context.Context, level Level, msg string, attrs ...slog.Attr) {
	if l == nil {
		l = defaultLogger
	}
	if ctx == nil {
		ctx = context.Background()
	}
	h := l.resolveHandler()
	if !h.Enabled(ctx, level) {
		return
	}

	var pc uintptr
	if needsSource(h, level) {
		// 栈帧：0=runtime.Callers, 1=(*Logger).log, 2=公开方法/包函数(Debug/Info/Warn/Error), 3=真实调用点
		var pcs [1]uintptr
		runtime.Callers(3+l.callerSkip, pcs[:])
		pc = pcs[0]
	}

	rec := slog.NewRecord(time.Now().UTC(), level, msg, pc)
	if len(attrs) > 0 {
		rec.AddAttrs(attrs...)
	}
	_ = h.Handle(ctx, rec)
}

func needsSource(h slog.Handler, level slog.Level) bool {
	if level >= slog.LevelWarn {
		return true
	}
	for {
		switch typed := h.(type) {
		case nil:
			return false
		case *minLevelHandler:
			h = typed.next
		case *Handler:
			return typed.addSource
		default:
			return true
		}
	}
}

func (l *Logger) resolveHandler() slog.Handler {
	if l.fixed != nil {
		if len(l.attrs) == 0 && l.minLevel == nil {
			return l.fixed
		}
		if cached := l.cache.Load(); cached != nil {
			return cached.handler
		}
		h := l.fixed
		if l.minLevel != nil {
			if custom, ok := h.(*Handler); ok {
				h = custom.withMinLevel(*l.minLevel)
			} else {
				h = &minLevelHandler{next: h, minLevel: *l.minLevel}
			}
		}
		if len(l.attrs) > 0 {
			h = h.WithAttrs(l.attrs)
		}
		l.cache.Store(&cachedHandler{gen: 1, handler: h})
		return h
	}
	state := globalState.Load()
	if len(l.attrs) == 0 && l.minLevel == nil {
		return state.handler
	}
	if cached := l.cache.Load(); cached != nil && cached.gen == state.gen {
		return cached.handler
	}
	var h slog.Handler = state.handler
	if l.minLevel != nil {
		h = state.handler.withMinLevel(*l.minLevel)
	}
	if len(l.attrs) > 0 {
		h = h.WithAttrs(l.attrs)
	}
	l.cache.Store(&cachedHandler{gen: state.gen, handler: h})
	return h
}

func newDynamicSlogLogger(component string, minLevel *slog.Level) *slog.Logger {
	var attrs []slog.Attr
	if trimmed := strings.TrimSpace(component); trimmed != "" {
		attrs = []slog.Attr{slog.String(FieldComponent, trimmed)}
	}
	return slog.New(&dynamicSlogHandler{
		attrs:    attrs,
		minLevel: cloneLevelPtr(minLevel),
	})
}

type dynamicSlogHandler struct {
	attrs    []slog.Attr
	groups   []string
	minLevel *slog.Level
	cache    atomic.Pointer[cachedHandler]
}

func (d *dynamicSlogHandler) resolve() slog.Handler {
	state := globalState.Load()
	if len(d.attrs) == 0 && len(d.groups) == 0 && d.minLevel == nil {
		return state.handler
	}
	if cached := d.cache.Load(); cached != nil && cached.gen == state.gen {
		return cached.handler
	}
	var h slog.Handler = state.handler
	if d.minLevel != nil {
		h = state.handler.withMinLevel(*d.minLevel)
	}
	if len(d.attrs) > 0 {
		h = h.WithAttrs(d.attrs)
	}
	for _, g := range d.groups {
		h = h.WithGroup(g)
	}
	d.cache.Store(&cachedHandler{gen: state.gen, handler: h})
	return h
}

func (d *dynamicSlogHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return d.resolve().Enabled(ctx, level)
}

func (d *dynamicSlogHandler) Handle(ctx context.Context, r slog.Record) error {
	return d.resolve().Handle(ctx, r)
}

func (d *dynamicSlogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return d
	}
	if len(d.groups) > 0 {
		// 处于分组内部时，保留分组层级语义委托给派生快照；分组后很少跨越 Init 边界。
		return d.resolve().WithAttrs(attrs)
	}
	return &dynamicSlogHandler{
		attrs:    mergePresetAttrs(d.attrs, attrs),
		minLevel: cloneLevelPtr(d.minLevel),
	}
}

func (d *dynamicSlogHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return d
	}
	nextGroups := make([]string, len(d.groups)+1)
	copy(nextGroups, d.groups)
	nextGroups[len(d.groups)] = name
	return &dynamicSlogHandler{
		attrs:    cloneAttrs(d.attrs),
		groups:   nextGroups,
		minLevel: cloneLevelPtr(d.minLevel),
	}
}

type minLevelHandler struct {
	next     slog.Handler
	minLevel slog.Level
}

func (m *minLevelHandler) Enabled(ctx context.Context, level slog.Level) bool {
	if level < m.minLevel {
		return false
	}
	return m.next.Enabled(ctx, level)
}

func (m *minLevelHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level < m.minLevel {
		return nil
	}
	return m.next.Handle(ctx, r)
}

func (m *minLevelHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &minLevelHandler{next: m.next.WithAttrs(attrs), minLevel: m.minLevel}
}

func (m *minLevelHandler) WithGroup(name string) slog.Handler {
	return &minLevelHandler{next: m.next.WithGroup(name), minLevel: m.minLevel}
}

func mergePresetAttrs(base, extra []slog.Attr) []slog.Attr {
	out := make([]slog.Attr, 0, len(base)+len(extra))
	for _, a := range base {
		if a.Key == FieldComponent && hasAttrKey(extra, FieldComponent) {
			continue
		}
		out = append(out, a)
	}
	out = append(out, extra...)
	return out
}

func hasAttrKey(attrs []slog.Attr, key string) bool {
	for _, a := range attrs {
		if a.Key == key {
			return true
		}
	}
	return false
}

func cloneAttrs(in []slog.Attr) []slog.Attr {
	if len(in) == 0 {
		return nil
	}
	out := make([]slog.Attr, len(in))
	copy(out, in)
	return out
}

func cloneLevelPtr(in *slog.Level) *slog.Level {
	if in == nil {
		return nil
	}
	v := *in
	return &v
}
