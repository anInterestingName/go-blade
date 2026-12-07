// Package errorlog 提供无需消息队列的本地结构化异常日志记录器。
package errorlog

import (
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/logpipeline"
)

// LogRecorder 将已脱敏的系统异常条目写入 pkg/logger，由应用日志配置决定输出目标与格式。
type LogRecorder = logpipeline.LogRecorder[Entry]

// NewLogRecorder 创建无需外部连接或后台任务的异常日志记录器。
func NewLogRecorder() *LogRecorder {
	return logpipeline.NewErrorLogRecorder("system error", "error_log", func(entry *Entry) {
		prepareErrorEntry(entry)
		if entry.Query != "" {
			entry.Query = auditlog.MaskRawQuery(entry.Query)
		}
		if entry.RequestBody != "" {
			entry.RequestBody = auditlog.SanitizeRecordedRequestBody(entry.RequestBody)
		}
	})
}
