package logger

import (
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
)

const (
	logxBridgeComponent = "logx"
	pkgLoggerImportPath = "github.com/go-blade/pkg/logger"
	logxImportPath      = "github.com/zeromicro/go-zero/core/logx"
)

// slogBridge 实现 go-zero 的 logx.Writer 接口，将 go-zero 内部及尚未迁移的 logx 日志统一路由至 pkg/logger。
type slogBridge struct{}

func newLogxBridge() logx.Writer {
	return &slogBridge{}
}

func (b *slogBridge) Alert(v any) {
	b.emit(LevelError, "alert", v)
}

func (b *slogBridge) Close() error {
	return nil
}

func (b *slogBridge) Debug(v any, fields ...logx.LogField) {
	b.emit(LevelDebug, "", v, fields...)
}

func (b *slogBridge) Error(v any, fields ...logx.LogField) {
	b.emit(LevelError, "", v, fields...)
}

func (b *slogBridge) Info(v any, fields ...logx.LogField) {
	b.emit(LevelInfo, "", v, fields...)
}

func (b *slogBridge) Severe(v any) {
	b.emit(LevelError, "severe", v)
}

func (b *slogBridge) Slow(v any, fields ...logx.LogField) {
	b.emit(LevelWarn, "slow", v, fields...)
}

func (b *slogBridge) Stack(v any) {
	b.emit(LevelError, "stack", v)
}

func (b *slogBridge) Stat(v any, fields ...logx.LogField) {
	b.emit(LevelInfo, "stat", v, fields...)
}

func (b *slogBridge) emit(level Level, kind string, v any, fields ...logx.LogField) {
	state := globalState.Load()
	if state == nil || state.handler == nil {
		return
	}
	h := state.handler
	ctx := context.Background()
	if !h.Enabled(ctx, level) {
		return
	}

	msg := formatLogxMessage(v)
	attrs := make([]slog.Attr, 0, len(fields)+2)
	var hasComponent, hasEvent, hasCaller, hasTraceID, hasSpanID bool

	for _, f := range fields {
		key := strings.TrimSpace(f.Key)
		if key == "" {
			continue
		}
		switch key {
		case FieldCaller:
			hasCaller = true
			if level >= LevelWarn || h.addSource {
				if caller := strings.TrimSpace(fmt.Sprint(f.Value)); caller != "" && caller != "<nil>" {
					attrs = append(attrs, slog.String(FieldCaller, caller))
				}
			}
		case "trace":
			if !hasTraceID {
				if tid := strings.TrimSpace(fmt.Sprint(f.Value)); tid != "" && tid != "<nil>" {
					attrs = append(attrs, slog.String(FieldTraceID, tid))
					hasTraceID = true
				}
			}
		case "span":
			if !hasSpanID {
				if sid := strings.TrimSpace(fmt.Sprint(f.Value)); sid != "" && sid != "<nil>" {
					attrs = append(attrs, slog.String(FieldSpanID, sid))
					hasSpanID = true
				}
			}
		case FieldTraceID:
			hasTraceID = true
			attrs = append(attrs, slog.Any(FieldTraceID, f.Value))
		case FieldSpanID:
			hasSpanID = true
			attrs = append(attrs, slog.Any(FieldSpanID, f.Value))
		case FieldComponent:
			hasComponent = true
			attrs = append(attrs, slog.Any(FieldComponent, f.Value))
		case FieldEvent:
			hasEvent = true
			attrs = append(attrs, slog.Any(FieldEvent, f.Value))
		default:
			attrs = append(attrs, slog.Any(key, f.Value))
		}
	}

	if !hasComponent {
		attrs = append(attrs, slog.String(FieldComponent, logxBridgeComponent))
	}
	if kind != "" && !hasEvent {
		attrs = append(attrs, slog.String(FieldEvent, logxBridgeComponent+"."+kind))
	}

	var pc uintptr
	if !hasCaller && (level >= LevelWarn || h.addSource) {
		pc = findExternalCallerPC()
	}

	rec := slog.NewRecord(time.Now().UTC(), level, msg, pc)
	if len(attrs) > 0 {
		rec.AddAttrs(attrs...)
	}
	_ = h.Handle(ctx, rec)
}

func formatLogxMessage(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func findExternalCallerPC() uintptr {
	var pcs [16]uintptr
	n := runtime.Callers(3, pcs[:])
	if n == 0 {
		return 0
	}
	frames := runtime.CallersFrames(pcs[:n])
	for {
		frame, more := frames.Next()
		fn := frame.Function
		if strings.HasSuffix(frame.File, "_test.go") ||
			(!strings.HasPrefix(fn, pkgLoggerImportPath+".") &&
				!strings.HasPrefix(fn, pkgLoggerImportPath+"/") &&
				!strings.HasPrefix(fn, logxImportPath+".") &&
				!strings.HasPrefix(fn, logxImportPath+"/")) {
			return frame.PC
		}
		if !more {
			break
		}
	}
	return 0
}

func toLogxLevel(level Level) uint32 {
	switch {
	case level <= LevelDebug:
		return logx.DebugLevel
	case level <= LevelInfo:
		return logx.InfoLevel
	default:
		// go-zero logx 无独立 WarnLevel，Slow/Error 均要求 logLevel <= ErrorLevel
		return logx.ErrorLevel
	}
}

func logxLevelName(level Level) string {
	switch {
	case level <= LevelDebug:
		return "debug"
	case level <= LevelInfo:
		return "info"
	default:
		return "error"
	}
}
